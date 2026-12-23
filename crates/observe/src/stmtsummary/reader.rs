//! go-file: pkg/util/stmtsummary/reader.go
//!
//! Reads the statements summary into rows of `information_schema.STATEMENTS_SUMMARY` /
//! `STATEMENTS_SUMMARY_HISTORY` (one factory per column, `columnValueFactoryMap`).
//!
//! Carriers: Go's factories return `any`, which `types.NewDatum` turns into a datum; here a
//! factory returns the [`GoValue`] that Go's value would be. A column whose input the new
//! stack does not collect (spec §3.4) is refused when the reader is created, with the boundary
//! error naming what is missing — except the `commitCount` averages, which Go computes as 0
//! while no statement of the row committed: those return 0 then (as Go) and the boundary
//! error otherwise.

// Constants and the global map keep their Go names (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::collections::HashSet;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::gostd::time::{self as gotime, Location};
use tidb_base::mysql;
use tidb_types::datum::{Datum, GoValue, new_datum};
use tidb_types::time::{from_go_time, new_time};

use super::evicted::StmtSummaryByDigestEvicted;
use super::statement_summary::{
    DigestInner, ElementInner, StmtSummaryByDigest, StmtSummaryByDigestElement,
    StmtSummaryByDigestMap, avg_float, avg_int, avg_sum_float, format_backoff_types, history_size,
};
use crate::plancodec::codec::decode_plan;

/// The value of one column for one element (Go `columnValueFactory`). `begin_time` is the
/// element's `beginTime` (outside its lock).
type ColumnValueFactory = fn(
    reader: &StmtSummaryReader,
    begin_time: i64,
    ss_element: &ElementInner,
    ssbd: &DigestInner,
) -> Result<GoValue, Error>;

/// stmtSummaryReader uses to read the statement summaries data and convert to []datum row.
pub struct StmtSummaryReader {
    /// The user name of `user *auth.UserIdentity` (`None` is a nil user).
    user: Option<String>,
    /// If the user has the 'PROCESS' privilege, he can read all the statements.
    has_process_priv: bool,
    instance_addr: String,
    ss_map: &'static StmtSummaryByDigestMap,
    column_value_factories: Vec<ColumnValueFactory>,
    checker: Option<StmtSummaryChecker>,
    tz: Arc<Location>,
}

/// NewStmtSummaryReader return a new statement summaries reader. `cols` are the upper-case
/// column names (`col.Name.O`). A column the new stack cannot fill is a boundary error here.
// go: NewStmtSummaryReader L2 (a column of spec §3.4 is refused with a boundary error; the reader reads the global map, or ss_map in tests)
pub fn new_stmt_summary_reader(
    user: Option<String>,
    has_process_priv: bool,
    cols: &[&str],
    instance_addr: String,
    tz: Arc<Location>,
) -> Result<StmtSummaryReader, Error> {
    new_stmt_summary_reader_of(
        *StmtSummaryByDigestMap,
        user,
        has_process_priv,
        cols,
        instance_addr,
        tz,
    )
}

/// [`new_stmt_summary_reader`] over the given map (Go tests assign `reader.ssMap`).
// glue: the map parameter of NewStmtSummaryReader (Go tests overwrite the field)
pub fn new_stmt_summary_reader_of(
    ss_map: &'static StmtSummaryByDigestMap,
    user: Option<String>,
    has_process_priv: bool,
    cols: &[&str],
    instance_addr: String,
    tz: Arc<Location>,
) -> Result<StmtSummaryReader, Error> {
    // initialize column value factories.
    let mut column_value_factories = Vec::with_capacity(cols.len());
    for col in cols {
        let factory = match column_value_factory(col) {
            Some(Ok(factory)) => factory,
            Some(Err(err)) => return Err(err),
            None => panic!(
                "should never happen, should register new column {col} into columnValueFactoryMap"
            ),
        };
        column_value_factories.push(factory);
    }
    Ok(StmtSummaryReader {
        user,
        has_process_priv,
        instance_addr,
        ss_map,
        column_value_factories,
        checker: None,
        tz,
    })
}

impl StmtSummaryReader {
    /// GetStmtSummaryCurrentRows gets all current statement summaries rows.
    // go: stmtSummaryReader.GetStmtSummaryCurrentRows L1
    pub fn get_stmt_summary_current_rows(&self) -> Result<Vec<Vec<Datum>>, Error> {
        let (values, begin_time) = self.ss_map.snapshot();
        let other = &self.ss_map.other;

        let mut rows = Vec::with_capacity(values.len());
        for ssbd in &values {
            if let Some(checker) = &self.checker
                && !checker.is_digest_valid(&ssbd.inner.lock().digest)
            {
                continue;
            }
            if let Some(record) = self.get_stmt_by_digest_row(ssbd, begin_time)? {
                rows.push(record);
            }
        }
        if self.checker.is_none()
            && let Some(other_datum) = self.get_stmt_evicted_other_row(other)?
        {
            rows.push(other_datum);
        }
        Ok(rows)
    }

    /// GetStmtSummaryHistoryRows gets all history statement summaries rows.
    // go: stmtSummaryReader.GetStmtSummaryHistoryRows L1
    pub fn get_stmt_summary_history_rows(&self) -> Result<Vec<Vec<Datum>>, Error> {
        let (values, _) = self.ss_map.snapshot();
        let other = &self.ss_map.other;
        let history_size = history_size();

        let mut rows = Vec::with_capacity(values.len() * history_size);
        for value in &values {
            let records = self.get_stmt_by_digest_history_row(value, history_size)?;
            rows.extend(records);
        }
        if self.checker.is_none() {
            let other_datum = self.get_stmt_evicted_other_history_row(other, history_size)?;
            rows.extend(other_datum);
        }
        Ok(rows)
    }

    // go: stmtSummaryReader.SetChecker L1
    pub fn set_checker(&mut self, checker: Option<StmtSummaryChecker>) {
        self.checker = checker;
    }

    // go: stmtSummaryReader.getStmtByDigestRow L1
    fn get_stmt_by_digest_row(
        &self,
        ssbd: &StmtSummaryByDigest,
        begin_time_for_cur_interval: i64,
    ) -> Result<Option<Vec<Datum>>, Error> {
        let ss_element = {
            let inner = ssbd.inner.lock();
            if inner.initialized && !inner.history.is_empty() {
                inner.history.back().map(Arc::clone)
            } else {
                None
            }
        };

        // `ssElement` is lazy expired, so expired elements could also be read.
        // `beginTime` won't change since `ssElement` is created, so locking is not needed here.
        let Some(ss_element) = ss_element else {
            return Ok(None);
        };
        if ss_element.begin_time < begin_time_for_cur_interval {
            return Ok(None);
        }
        let ssbd_inner = ssbd.inner.lock();
        self.get_stmt_by_digest_element_row(&ss_element, &ssbd_inner)
    }

    /// Go reads the digest's common fields without its lock (they never change once set);
    /// here they are read under it, after the element's own lock is released by the caller.
    // go: stmtSummaryReader.getStmtByDigestElementRow L1
    fn get_stmt_by_digest_element_row(
        &self,
        ss_element: &StmtSummaryByDigestElement,
        ssbd: &DigestInner,
    ) -> Result<Option<Vec<Datum>>, Error> {
        let e = ss_element.inner.lock();
        let mut is_authed = true;
        if let Some(user) = &self.user
            && !self.has_process_priv
        {
            is_authed = e.auth_users.contains(user);
        }
        if !is_authed {
            return Ok(None);
        }

        let mut datums = Vec::with_capacity(self.column_value_factories.len());
        for factory in &self.column_value_factories {
            datums.push(new_datum(factory(self, ss_element.begin_time, &e, ssbd)?));
        }
        Ok(Some(datums))
    }

    // go: stmtSummaryReader.getStmtByDigestHistoryRow L1
    fn get_stmt_by_digest_history_row(
        &self,
        ssbd: &StmtSummaryByDigest,
        history_size: usize,
    ) -> Result<Vec<Vec<Datum>>, Error> {
        // Collect all history summaries to an array.
        let ss_elements = ssbd.collect_history_summaries(self.checker.as_ref(), history_size);
        let mut rows = Vec::with_capacity(ss_elements.len());
        let ssbd_inner = ssbd.inner.lock();
        for ss_element in &ss_elements {
            if let Some(record) = self.get_stmt_by_digest_element_row(ss_element, &ssbd_inner)? {
                rows.push(record);
            }
        }
        Ok(rows)
    }

    // go: stmtSummaryReader.getStmtEvictedOtherRow L1
    fn get_stmt_evicted_other_row(
        &self,
        ssbde: &StmtSummaryByDigestEvicted,
    ) -> Result<Option<Vec<Datum>>, Error> {
        let Some(se_element) = ssbde.back() else {
            return Ok(None);
        };
        self.get_stmt_by_digest_element_row(&se_element.other_summary, &DigestInner::default())
    }

    // go: stmtSummaryReader.getStmtEvictedOtherHistoryRow L1
    fn get_stmt_evicted_other_history_row(
        &self,
        ssbde: &StmtSummaryByDigestEvicted,
        history_size: usize,
    ) -> Result<Vec<Vec<Datum>>, Error> {
        // Collect all history summaries to an array.
        let se_elements = ssbde.collect_history_summaries(history_size);
        let mut rows = Vec::with_capacity(se_elements.len());
        let ssbd = DigestInner::default();
        for se_element in &se_elements {
            if let Some(record) =
                self.get_stmt_by_digest_element_row(&se_element.other_summary, &ssbd)?
            {
                rows.push(record);
            }
        }
        Ok(rows)
    }
}

/// stmtSummaryChecker: the digests a `digest = ...` / `digest in (...)` predicate keeps.
#[derive(Clone, Debug, Default)]
pub struct StmtSummaryChecker {
    digests: HashSet<String>,
}

/// NewStmtSummaryChecker return a new statement summaries checker.
// go: NewStmtSummaryChecker L1
pub fn new_stmt_summary_checker(digests: HashSet<String>) -> StmtSummaryChecker {
    StmtSummaryChecker { digests }
}

impl StmtSummaryChecker {
    // go: stmtSummaryChecker.isDigestValid L1
    pub fn is_digest_valid(&self, digest: &str) -> bool {
        self.digests.contains(digest)
    }
}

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
pub const PlanInBindingStr: &str = "PLAN_IN_BINDING";
pub const QuerySampleTextStr: &str = "QUERY_SAMPLE_TEXT";
pub const PrevSampleTextStr: &str = "PREV_SAMPLE_TEXT";
pub const PlanDigestStr: &str = "PLAN_DIGEST";
pub const PlanStr: &str = "PLAN";
pub const AvgRequestUnitReadStr: &str = "AVG_REQUEST_UNIT_READ";
pub const MaxRequestUnitReadStr: &str = "MAX_REQUEST_UNIT_READ";
pub const AvgRequestUnitWriteStr: &str = "AVG_REQUEST_UNIT_WRITE";
pub const MaxRequestUnitWriteStr: &str = "MAX_REQUEST_UNIT_WRITE";
pub const AvgQueuedRcTimeStr: &str = "AVG_QUEUED_RC_TIME";
pub const MaxQueuedRcTimeStr: &str = "MAX_QUEUED_RC_TIME";
pub const PlanCacheUnqualifiedStr: &str = "PLAN_CACHE_UNQUALIFIED";
pub const PlanCacheUnqualifiedLastReasonStr: &str = "PLAN_CACHE_UNQUALIFIED_LAST_REASON";
pub const StorageKVStr: &str = "STORAGE_KV";
pub const StorageMPPStr: &str = "STORAGE_MPP";
pub const BinaryPlan: &str = "BINARY_PLAN";
pub const Charset: &str = "CHARSET";
pub const Collation: &str = "COLLATION";
pub const PlanHint: &str = "PLAN_HINT";
pub const ResourceGroupName: &str = "RESOURCE_GROUP";

/// convertEmptyToNil converts empty string to nil.
// go: pkg/util/stmtsummary/statement_summary.go convertEmptyToNil L1
pub fn convert_empty_to_nil(s: &str) -> GoValue {
    if s.is_empty() {
        return GoValue::Nil;
    }
    GoValue::String(s.as_bytes().to_vec())
}

// glue: Go `string` as `any`
fn s(v: &str) -> GoValue {
    GoValue::String(v.as_bytes().to_vec())
}

/// A `types.Time` timestamp of `t` in the reader's time zone (`if t.Location() != reader.tz
/// { t = t.In(reader.tz) }`: `In` with the same location gives the same instant and zone).
// glue: the time conversion shared by the four time factories
fn timestamp(reader: &StmtSummaryReader, t: &gotime::Time) -> GoValue {
    let t = t.in_loc(&reader.tz);
    GoValue::Time(new_time(from_go_time(&t), mysql::TypeTimestamp, 0))
}

/// Returns any boundary error for an uncollected summary column (currently none: all 109
/// `STATEMENTS_SUMMARY` columns including the 6 RU columns are collected after D15.2).
// glue: uncollected column boundary hook (empty after D15.2 RU wiring)
pub(crate) fn uncollected_err(_column: &str) -> Option<Error> {
    None
}

// glue: column-factory wrapper over uncollected_err for v1 StmtSummaryReader
fn uncollected(column: &str) -> Option<Result<ColumnValueFactory, Error>> {
    uncollected_err(column).map(Err)
}

/// columnValueFactoryMap: `None` for an unknown column, `Some(Err)` for a column of spec §3.4.
// glue: the Go variable columnValueFactoryMap as a match (the uncollected columns are boundaries)
fn column_value_factory(column: &str) -> Option<Result<ColumnValueFactory, Error>> {
    if let Some(boundary) = uncollected(column) {
        return Some(boundary);
    }
    let f: ColumnValueFactory = match column {
        ClusterTableInstanceColumnNameStr => |reader, _, _, _| Ok(s(&reader.instance_addr)),
        SummaryBeginTimeStr => {
            |reader, begin_time, _, _| Ok(timestamp(reader, &gotime::unix(begin_time, 0)))
        }
        SummaryEndTimeStr => |reader, _, e, _| Ok(timestamp(reader, &gotime::unix(e.end_time, 0))),
        StmtTypeStr => |_, _, _, ssbd| Ok(s(&ssbd.stmt_type)),
        SchemaNameStr => |_, _, _, ssbd| Ok(convert_empty_to_nil(&ssbd.schema_name)),
        DigestStr => |_, _, _, ssbd| Ok(convert_empty_to_nil(&ssbd.digest)),
        DigestTextStr => |_, _, _, ssbd| Ok(GoValue::String(ssbd.normalized_sql.clone())),
        TableNamesStr => |_, _, _, ssbd| Ok(convert_empty_to_nil(&ssbd.table_names)),
        IndexNamesStr => |_, _, e, _| Ok(convert_empty_to_nil(&e.index_names.join(","))),
        SampleUserStr => |_, _, e, _| {
            let sample_user = e.auth_users.iter().next().map(String::as_str).unwrap_or("");
            Ok(convert_empty_to_nil(sample_user))
        },
        ExecCountStr => |_, _, e, _| Ok(GoValue::Int64(e.exec_count)),
        SumErrorsStr => |_, _, e, _| Ok(GoValue::Int64(e.sum_errors)),
        SumWarningsStr => |_, _, e, _| Ok(GoValue::Int64(e.sum_warnings)),
        SumLatencyStr => |_, _, e, _| Ok(GoValue::Int64(e.sum_latency)),
        MaxLatencyStr => |_, _, e, _| Ok(GoValue::Int64(e.max_latency)),
        MinLatencyStr => |_, _, e, _| Ok(GoValue::Int64(e.min_latency)),
        AvgLatencyStr => |_, _, e, _| Ok(GoValue::Int64(avg_int(e.sum_latency, e.exec_count))),
        AvgParseLatencyStr => {
            |_, _, e, _| Ok(GoValue::Int64(avg_int(e.sum_parse_latency, e.exec_count)))
        }
        MaxParseLatencyStr => |_, _, e, _| Ok(GoValue::Int64(e.max_parse_latency)),
        AvgCompileLatencyStr => {
            |_, _, e, _| Ok(GoValue::Int64(avg_int(e.sum_compile_latency, e.exec_count)))
        }
        MaxCompileLatencyStr => |_, _, e, _| Ok(GoValue::Int64(e.max_compile_latency)),
        SumCopTaskNumStr => |_, _, e, _| Ok(GoValue::Int64(e.sum_num_cop_tasks)),
        MaxCopProcessTimeStr => |_, _, e, _| Ok(GoValue::Int64(e.max_cop_process_time)),
        MaxCopProcessAddressStr => {
            |_, _, e, _| Ok(convert_empty_to_nil(&e.max_cop_process_address))
        }
        MaxCopWaitTimeStr => |_, _, e, _| Ok(GoValue::Int64(e.max_cop_wait_time)),
        MaxCopWaitAddressStr => |_, _, e, _| Ok(convert_empty_to_nil(&e.max_cop_wait_address)),
        AvgProcessTimeStr => {
            |_, _, e, _| Ok(GoValue::Int64(avg_int(e.sum_process_time, e.exec_count)))
        }
        MaxProcessTimeStr => |_, _, e, _| Ok(GoValue::Int64(e.max_process_time)),
        AvgWaitTimeStr => |_, _, e, _| Ok(GoValue::Int64(avg_int(e.sum_wait_time, e.exec_count))),
        MaxWaitTimeStr => |_, _, e, _| Ok(GoValue::Int64(e.max_wait_time)),
        AvgBackoffTimeStr => {
            |_, _, e, _| Ok(GoValue::Int64(avg_int(e.sum_backoff_time, e.exec_count)))
        }
        MaxBackoffTimeStr => |_, _, e, _| Ok(GoValue::Int64(e.max_backoff_time)),
        AvgTotalKeysStr => |_, _, e, _| Ok(GoValue::Int64(avg_int(e.sum_total_keys, e.exec_count))),
        MaxTotalKeysStr => |_, _, e, _| Ok(GoValue::Int64(e.max_total_keys)),
        AvgProcessedKeysStr => {
            |_, _, e, _| Ok(GoValue::Int64(avg_int(e.sum_processed_keys, e.exec_count)))
        }
        MaxProcessedKeysStr => |_, _, e, _| Ok(GoValue::Int64(e.max_processed_keys)),
        AvgRocksdbDeleteSkippedCountStr => |_, _, e, _| {
            Ok(GoValue::Int64(avg_int(
                e.sum_rocksdb_delete_skipped_count as i64,
                e.exec_count,
            )))
        },
        MaxRocksdbDeleteSkippedCountStr => {
            |_, _, e, _| Ok(GoValue::Uint64(e.max_rocksdb_delete_skipped_count))
        }
        AvgRocksdbKeySkippedCountStr => |_, _, e, _| {
            Ok(GoValue::Int64(avg_int(
                e.sum_rocksdb_key_skipped_count as i64,
                e.exec_count,
            )))
        },
        MaxRocksdbKeySkippedCountStr => {
            |_, _, e, _| Ok(GoValue::Uint64(e.max_rocksdb_key_skipped_count))
        }
        AvgRocksdbBlockCacheHitCountStr => |_, _, e, _| {
            Ok(GoValue::Int64(avg_int(
                e.sum_rocksdb_block_cache_hit_count as i64,
                e.exec_count,
            )))
        },
        MaxRocksdbBlockCacheHitCountStr => {
            |_, _, e, _| Ok(GoValue::Uint64(e.max_rocksdb_block_cache_hit_count))
        }
        AvgRocksdbBlockReadCountStr => |_, _, e, _| {
            Ok(GoValue::Int64(avg_int(
                e.sum_rocksdb_block_read_count as i64,
                e.exec_count,
            )))
        },
        MaxRocksdbBlockReadCountStr => {
            |_, _, e, _| Ok(GoValue::Uint64(e.max_rocksdb_block_read_count))
        }
        AvgRocksdbBlockReadByteStr => |_, _, e, _| {
            Ok(GoValue::Int64(avg_int(
                e.sum_rocksdb_block_read_byte as i64,
                e.exec_count,
            )))
        },
        MaxRocksdbBlockReadByteStr => {
            |_, _, e, _| Ok(GoValue::Uint64(e.max_rocksdb_block_read_byte))
        }
        AvgPrewriteTimeStr => {
            |_, _, e, _| Ok(GoValue::Int64(avg_int(e.sum_prewrite_time, e.commit_count)))
        }
        MaxPrewriteTimeStr => |_, _, e, _| Ok(GoValue::Int64(e.max_prewrite_time)),
        AvgCommitTimeStr => {
            |_, _, e, _| Ok(GoValue::Int64(avg_int(e.sum_commit_time, e.commit_count)))
        }
        MaxCommitTimeStr => |_, _, e, _| Ok(GoValue::Int64(e.max_commit_time)),
        AvgGetCommitTsTimeStr => |_, _, e, _| {
            Ok(GoValue::Int64(avg_int(
                e.sum_get_commit_ts_time,
                e.commit_count,
            )))
        },
        MaxGetCommitTsTimeStr => |_, _, e, _| Ok(GoValue::Int64(e.max_get_commit_ts_time)),
        AvgCommitBackoffTimeStr => |_, _, e, _| {
            Ok(GoValue::Int64(avg_int(
                e.sum_commit_backoff_time,
                e.commit_count,
            )))
        },
        MaxCommitBackoffTimeStr => |_, _, e, _| Ok(GoValue::Int64(e.max_commit_backoff_time)),
        AvgResolveLockTimeStr => |_, _, e, _| {
            Ok(GoValue::Int64(avg_int(
                e.sum_resolve_lock_time,
                e.commit_count,
            )))
        },
        MaxResolveLockTimeStr => |_, _, e, _| Ok(GoValue::Int64(e.max_resolve_lock_time)),
        AvgLocalLatchWaitTimeStr => |_, _, e, _| {
            Ok(GoValue::Int64(avg_int(
                e.sum_local_latch_time,
                e.commit_count,
            )))
        },
        MaxLocalLatchWaitTimeStr => |_, _, e, _| Ok(GoValue::Int64(e.max_local_latch_time)),
        AvgWriteKeysStr => |_, _, e, _| {
            Ok(GoValue::Float64(avg_float(
                e.sum_write_keys,
                e.commit_count,
            )))
        },
        MaxWriteKeysStr => |_, _, e, _| Ok(GoValue::Int64(e.max_write_keys)),
        AvgWriteSizeStr => |_, _, e, _| {
            Ok(GoValue::Float64(avg_float(
                e.sum_write_size,
                e.commit_count,
            )))
        },
        MaxWriteSizeStr => |_, _, e, _| Ok(GoValue::Int64(e.max_write_size)),
        AvgPrewriteRegionsStr => |_, _, e, _| {
            Ok(GoValue::Float64(avg_float(
                e.sum_prewrite_region_num,
                e.commit_count,
            )))
        },
        MaxPrewriteRegionsStr => {
            |_, _, e, _| Ok(GoValue::Int(i64::from(e.max_prewrite_region_num)))
        }
        AvgTxnRetryStr => {
            |_, _, e, _| Ok(GoValue::Float64(avg_float(e.sum_txn_retry, e.commit_count)))
        }
        MaxTxnRetryStr => |_, _, e, _| Ok(GoValue::Int64(e.max_txn_retry)),
        SumExecRetryStr => |_, _, e, _| Ok(GoValue::Int(e.exec_retry_count as i64)),
        SumExecRetryTimeStr => |_, _, e, _| Ok(GoValue::Int64(e.exec_retry_time)),
        SumBackoffTimesStr => |_, _, e, _| Ok(GoValue::Int64(e.sum_backoff_times)),
        BackoffTypesStr => |_, _, e, _| {
            Ok(match format_backoff_types(&e.backoff_types) {
                Some(v) => GoValue::String(v.into_bytes()),
                None => GoValue::Nil,
            })
        },
        AvgMemStr => |_, _, e, _| Ok(GoValue::Int64(avg_int(e.sum_mem, e.exec_count))),
        MaxMemStr => |_, _, e, _| Ok(GoValue::Int64(e.max_mem)),
        AvgDiskStr => |_, _, e, _| Ok(GoValue::Int64(avg_int(e.sum_disk, e.exec_count))),
        MaxDiskStr => |_, _, e, _| Ok(GoValue::Int64(e.max_disk)),
        AvgKvTimeStr => |_, _, e, _| Ok(GoValue::Int64(avg_int(e.sum_kv_total, e.commit_count))),
        AvgPdTimeStr => |_, _, e, _| Ok(GoValue::Int64(avg_int(e.sum_pd_total, e.commit_count))),
        AvgBackoffTotalTimeStr => {
            |_, _, e, _| Ok(GoValue::Int64(avg_int(e.sum_backoff_total, e.commit_count)))
        }
        AvgWriteSQLRespTimeStr => |_, _, e, _| {
            Ok(GoValue::Int64(avg_int(
                e.sum_write_sql_resp_total,
                e.commit_count,
            )))
        },
        AvgTidbCPUTimeStr => |_, _, e, _| Ok(GoValue::Int64(avg_int(e.sum_tidb_cpu, e.exec_count))),
        AvgTikvCPUTimeStr => |_, _, e, _| Ok(GoValue::Int64(avg_int(e.sum_tikv_cpu, e.exec_count))),
        MaxResultRowsStr => |_, _, e, _| Ok(GoValue::Int64(e.max_result_rows)),
        MinResultRowsStr => |_, _, e, _| Ok(GoValue::Int64(e.min_result_rows)),
        AvgResultRowsStr => {
            |_, _, e, _| Ok(GoValue::Int64(avg_int(e.sum_result_rows, e.exec_count)))
        }
        PreparedStr => |_, _, e, _| Ok(GoValue::Bool(e.prepared)),
        AvgAffectedRowsStr => |_, _, e, _| {
            Ok(GoValue::Float64(avg_float(
                e.sum_affected_rows as i64,
                e.exec_count,
            )))
        },
        FirstSeenStr => |reader, _, e, _| Ok(timestamp(reader, &e.first_seen)),
        LastSeenStr => |reader, _, e, _| Ok(timestamp(reader, &e.last_seen)),
        PlanInCacheStr => |_, _, e, _| Ok(GoValue::Bool(e.plan_in_cache)),
        PlanCacheHitsStr => |_, _, e, _| Ok(GoValue::Int64(e.plan_cache_hits)),
        PlanInBindingStr => |_, _, e, _| Ok(GoValue::Bool(e.plan_in_binding)),
        QuerySampleTextStr => |_, _, e, _| match &e.sample_sql_err {
            Some(err) => Err(err.clone()),
            None => Ok(GoValue::String(e.sample_sql.clone())),
        },
        PrevSampleTextStr => |_, _, e, _| Ok(s(&e.prev_sql)),
        PlanDigestStr => |_, _, _, ssbd| Ok(s(&ssbd.plan_digest)),
        PlanStr => |_, _, e, _| {
            let plan = match decode_plan(&e.sample_plan) {
                Ok(plan) => plan,
                Err(err) => {
                    tidb_base::log_error!(
                        "decode plan in statement summary failed",
                        "plan" => e.sample_plan.as_str(),
                        "query" => e.sample_sql.as_slice(),
                        "error" => &err
                    );
                    Vec::new()
                }
            };
            Ok(GoValue::String(plan))
        },
        BinaryPlan => |_, _, e, _| match &e.sample_binary_plan_err {
            Some(err) => Err(err.clone()),
            None => Ok(s(&e.sample_binary_plan)),
        },
        PlanHint => |_, _, e, _| Ok(s(&e.plan_hint)),
        Charset => |_, _, e, _| Ok(s(&e.charset)),
        Collation => |_, _, e, _| Ok(s(&e.collation)),
        AvgRequestUnitReadStr => |_, _, e, _| {
            Ok(GoValue::Float64(avg_sum_float(
                e.ru_summary.sum_rru,
                e.exec_count,
            )))
        },
        MaxRequestUnitReadStr => |_, _, e, _| Ok(GoValue::Float64(e.ru_summary.max_rru)),
        AvgRequestUnitWriteStr => |_, _, e, _| {
            Ok(GoValue::Float64(avg_sum_float(
                e.ru_summary.sum_wru,
                e.exec_count,
            )))
        },
        MaxRequestUnitWriteStr => |_, _, e, _| Ok(GoValue::Float64(e.ru_summary.max_wru)),
        AvgQueuedRcTimeStr => |_, _, e, _| {
            Ok(GoValue::Int64(avg_int(
                e.ru_summary.sum_ru_wait_duration,
                e.exec_count,
            )))
        },
        MaxQueuedRcTimeStr => |_, _, e, _| Ok(GoValue::Int64(e.ru_summary.max_ru_wait_duration)),
        ResourceGroupName => |_, _, e, _| Ok(s(&e.resource_group_name)),
        PlanCacheUnqualifiedStr => |_, _, e, _| Ok(GoValue::Int64(e.plan_cache_unqualified_count)),
        PlanCacheUnqualifiedLastReasonStr => |_, _, e, _| Ok(s(&e.last_plan_cache_unqualified)),
        StorageKVStr => |_, _, e, _| Ok(GoValue::Bool(e.storage_kv)),
        StorageMPPStr => |_, _, e, _| Ok(GoValue::Bool(e.storage_mpp)),
        _ => return None,
    };
    Some(Ok(f))
}

#[cfg(test)]
#[path = "reader_tests.rs"]
mod tests;
