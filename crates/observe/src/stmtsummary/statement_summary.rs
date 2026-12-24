//! go-file: pkg/util/stmtsummary/statement_summary.go
//!
//! The statements summary v1 (`tidb_stmt_summary_enable_persistent` OFF, the default): an LRU
//! map from (SQL digest, schema, previous SQL digest, plan digest, resource group) to the
//! per-interval summaries of the statements of that key (specs/D14.2-stmtsummary spec §3).
//!
//! Carriers:
//! - The options (`optEnabled`, ...) are the atomics of
//!   `tidb_sessionctx::variable::hook_state::stmt_summary`, which the SetGlobal hooks write;
//!   the map registers itself there ([`MapOps`]) for the setters' side effects.
//! - Go's `sync.Mutex` embedded in each struct is a `parking_lot::Mutex` around the mutable
//!   fields; the fields Go reads without the lock because they never change after creation
//!   (`beginTime` of an element) are outside it.
//! - `container/list` is a `VecDeque` (only the ends are touched).
//! - SQL texts are bytes: `formatSQL` cuts at a byte offset as Go does, which may split a
//!   UTF-8 character.
//! - The fields whose inputs the new stack does not collect (resource-control RU details,
//!   the TiDB CPU time, the session memory/disk trackers) are not kept; the reader
//!   returns a boundary error for their columns (spec §3.4).

// Constants and the global map keep their Go names (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};

use parking_lot::Mutex;
use tidb_base::Error;
use tidb_base::gostd::time::{self as gotime, Duration};
use tidb_execdetails::clientgo::{ExecDetails as TiKVExecDetails, RUDetails};
use tidb_execdetails::execdetails::{CopTasksSummary, ExecDetails, StmtExecDetails};
use tidb_execdetails::ppcpuusage::CPUUsages;
use tidb_sessionctx::kvcache::{Key, SimpleLRUCache, new_simple_lru_cache};
use tidb_sessionctx::stmtctx::StatementContext;
use tidb_sessionctx::variable::hook_state::stmt_summary as opts;

use crate::plancodec::codec::{BinaryPlanDiscardedEncoded, PlanDiscardedEncoded};

/// StmtDigestKey defines key for stmtSummaryByDigestMap.summaryMap.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StmtDigestKey {
    /// `hash` is the hash value of this object.
    hash: Vec<u8>,
}

impl StmtDigestKey {
    /// Init initialize the hash key.
    // go: StmtDigestKey.Init L1
    pub fn init(
        &mut self,
        schema_name: &str,
        digest: &str,
        prev_digest: &str,
        plan_digest: &str,
        resource_group_name: &str,
    ) {
        let length = schema_name.len()
            + digest.len()
            + prev_digest.len()
            + plan_digest.len()
            + resource_group_name.len();
        if self.hash.capacity() < length {
            self.hash = Vec::with_capacity(length);
        } else {
            self.hash.clear();
        }
        self.hash.extend_from_slice(digest.as_bytes());
        self.hash.extend_from_slice(schema_name.as_bytes());
        self.hash.extend_from_slice(prev_digest.as_bytes());
        self.hash.extend_from_slice(plan_digest.as_bytes());
        self.hash.extend_from_slice(resource_group_name.as_bytes());
    }
}

impl Key for StmtDigestKey {
    /// Hash implements SimpleLRUCache.Key.
    /// Only when current SQL is `commit` do we record `prevSQL`. Otherwise, `prevSQL` is empty.
    /// `prevSQL` is included in the key To distinguish different transactions.
    // go: StmtDigestKey.Hash L1
    fn hash(&self) -> Vec<u8> {
        self.hash.clone()
    }
}

/// The lock-protected part of `stmtSummaryByDigestMap`.
struct MapInner {
    summary_map: SimpleLRUCache<StmtDigestKey, Arc<StmtSummaryByDigest>>,
    /// beginTimeForCurInterval is the begin time for current summary.
    begin_time_for_cur_interval: i64,
}

/// stmtSummaryByDigestMap is a LRU cache that stores statement summaries.
pub struct StmtSummaryByDigestMap {
    /// It's rare to read concurrently, so RWMutex is not needed.
    inner: Mutex<MapInner>,
    /// other stores summary of evicted data.
    pub(crate) other: Arc<super::evicted::StmtSummaryByDigestEvicted>,
}

/// StmtSummaryByDigestMap is a global map containing all statement summaries.
pub static StmtSummaryByDigestMap: LazyLock<&'static StmtSummaryByDigestMap> =
    LazyLock::new(|| {
        let m: &'static StmtSummaryByDigestMap =
            Box::leak(Box::new(new_stmt_summary_by_digest_map()));
        // The setters of the options reach the map through this registration (the options
        // are in a lower crate). A second map (tests) is not registered.
        let _ = opts::MAP.set(m);
        m
    });

/// The lock-protected part of `stmtSummaryByDigest`.
#[derive(Default)]
pub(crate) struct DigestInner {
    pub(crate) initialized: bool,
    /// Each element in history is a summary in one interval.
    pub(crate) history: VecDeque<Arc<StmtSummaryByDigestElement>>,
    // Following fields are common for each summary element.
    // They won't change once this object is created, so locking is not needed.
    pub(crate) schema_name: String,
    pub(crate) digest: String,
    pub(crate) plan_digest: String,
    pub(crate) stmt_type: String,
    pub(crate) normalized_sql: Vec<u8>,
    pub(crate) table_names: String,
}

/// stmtSummaryByDigest is the summary for each type of statements.
#[derive(Default)]
pub struct StmtSummaryByDigest {
    /// It's rare to read concurrently, so RWMutex is not needed.
    /// Mutex is only used to lock `history`.
    pub(crate) inner: Mutex<DigestInner>,
    /// `isInternal`, written under the map's lock (Go reads it without the entry's lock).
    pub(crate) is_internal: AtomicBool,
}

/// The lock-protected part of `stmtSummaryByDigestElement`.
#[derive(Clone, Debug, Default)]
pub(crate) struct ElementInner {
    pub(crate) end_time: i64,
    // basic
    pub(crate) sample_sql: Vec<u8>,
    /// The error of `GetOriginalSQL` (the Rust lazy text can fail where Go cannot); the
    /// reader returns it for `QUERY_SAMPLE_TEXT`.
    pub(crate) sample_sql_err: Option<Error>,
    pub(crate) charset: String,
    pub(crate) collation: String,
    pub(crate) prev_sql: String,
    /// The encoded plan (`plancodec.Compress` of the flat plan), decoded by the reader.
    pub(crate) sample_plan: String,
    /// The generated optimizer hint string (`GenHintsFromFlatPlan` + `RestoreOptimizerHints`).
    pub(crate) plan_hint: String,
    /// The encoded binary plan (`GetBinaryPlan`).
    pub(crate) sample_binary_plan: String,
    /// The boundary error of `GetBinaryPlan` (a branch of the binary plan the new stack cannot
    /// follow yet, where Go always has a string); the reader returns it for `BINARY_PLAN`.
    pub(crate) sample_binary_plan_err: Option<Error>,
    pub(crate) index_names: Vec<String>,
    pub(crate) exec_count: i64,
    pub(crate) sum_errors: i64,
    pub(crate) sum_warnings: i64,
    // latency
    pub(crate) sum_latency: Duration,
    pub(crate) max_latency: Duration,
    pub(crate) min_latency: Duration,
    pub(crate) sum_parse_latency: Duration,
    pub(crate) max_parse_latency: Duration,
    pub(crate) sum_compile_latency: Duration,
    pub(crate) max_compile_latency: Duration,
    // coprocessor
    pub(crate) sum_num_cop_tasks: i64,
    pub(crate) max_cop_process_time: Duration,
    pub(crate) max_cop_process_address: String,
    pub(crate) max_cop_wait_time: Duration,
    pub(crate) max_cop_wait_address: String,
    // TiKV
    pub(crate) sum_process_time: Duration,
    pub(crate) max_process_time: Duration,
    pub(crate) sum_wait_time: Duration,
    pub(crate) max_wait_time: Duration,
    pub(crate) sum_backoff_time: Duration,
    pub(crate) max_backoff_time: Duration,
    pub(crate) sum_total_keys: i64,
    pub(crate) max_total_keys: i64,
    pub(crate) sum_processed_keys: i64,
    pub(crate) max_processed_keys: i64,
    pub(crate) sum_rocksdb_delete_skipped_count: u64,
    pub(crate) max_rocksdb_delete_skipped_count: u64,
    pub(crate) sum_rocksdb_key_skipped_count: u64,
    pub(crate) max_rocksdb_key_skipped_count: u64,
    pub(crate) sum_rocksdb_block_cache_hit_count: u64,
    pub(crate) max_rocksdb_block_cache_hit_count: u64,
    pub(crate) sum_rocksdb_block_read_count: u64,
    pub(crate) max_rocksdb_block_read_count: u64,
    pub(crate) sum_rocksdb_block_read_byte: u64,
    pub(crate) max_rocksdb_block_read_byte: u64,
    // txn
    pub(crate) commit_count: i64,
    pub(crate) sum_get_commit_ts_time: Duration,
    pub(crate) max_get_commit_ts_time: Duration,
    pub(crate) sum_prewrite_time: Duration,
    pub(crate) max_prewrite_time: Duration,
    pub(crate) sum_commit_time: Duration,
    pub(crate) max_commit_time: Duration,
    pub(crate) sum_local_latch_time: Duration,
    pub(crate) max_local_latch_time: Duration,
    pub(crate) sum_commit_backoff_time: i64,
    pub(crate) max_commit_backoff_time: i64,
    pub(crate) sum_resolve_lock_time: i64,
    pub(crate) max_resolve_lock_time: i64,
    pub(crate) sum_write_keys: i64,
    pub(crate) max_write_keys: i64,
    pub(crate) sum_write_size: i64,
    pub(crate) max_write_size: i64,
    pub(crate) sum_prewrite_region_num: i64,
    pub(crate) max_prewrite_region_num: i32,
    pub(crate) sum_txn_retry: i64,
    pub(crate) max_txn_retry: i64,
    pub(crate) sum_backoff_times: i64,
    /// Go `map[string]int` (iteration order irrelevant: formatBackoffTypes sorts).
    pub(crate) backoff_types: BTreeMap<String, i64>,
    /// Go `map[string]struct{}`; `SAMPLE_USER` takes any key (M-MAPORDER: the smallest).
    pub(crate) auth_users: BTreeSet<String>,
    // other
    pub(crate) sum_affected_rows: u64,
    pub(crate) sum_kv_total: Duration,
    pub(crate) sum_pd_total: Duration,
    pub(crate) sum_backoff_total: Duration,
    pub(crate) sum_write_sql_resp_total: Duration,
    pub(crate) sum_tidb_cpu: Duration,
    pub(crate) sum_tikv_cpu: Duration,
    pub(crate) sum_mem: i64,
    pub(crate) max_mem: i64,
    pub(crate) sum_disk: i64,
    pub(crate) max_disk: i64,
    pub(crate) sum_result_rows: i64,
    pub(crate) max_result_rows: i64,
    pub(crate) min_result_rows: i64,
    pub(crate) prepared: bool,
    /// The first time this type of SQL executes.
    pub(crate) first_seen: gotime::Time,
    /// The last time this type of SQL executes.
    pub(crate) last_seen: gotime::Time,
    // plan cache
    pub(crate) plan_in_cache: bool,
    pub(crate) plan_cache_hits: i64,
    pub(crate) plan_in_binding: bool,
    // pessimistic execution retry information.
    pub(crate) exec_retry_count: u64,
    pub(crate) exec_retry_time: Duration,
    // request-units
    pub(crate) resource_group_name: String,

    pub(crate) plan_cache_unqualified_count: i64,
    /// the reason why this query is unqualified for the plan cache
    pub(crate) last_plan_cache_unqualified: String,

    /// query read from TiKV
    pub(crate) storage_kv: bool,
    /// query read from TiFlash
    pub(crate) storage_mpp: bool,
    /// Request-unit summary (`StmtRUSummary`).
    pub(crate) ru_summary: StmtRUSummary,
}

/// stmtSummaryByDigestElement is the summary for each type of statements in current interval.
#[derive(Debug, Default)]
pub struct StmtSummaryByDigestElement {
    /// Each summary is summarized between [beginTime, endTime). `beginTime` won't change
    /// since the element is created, so locking is not needed.
    pub(crate) begin_time: i64,
    pub(crate) inner: Mutex<ElementInner>,
}

/// StmtExecInfo records execution information of each statement.
///
/// Go's fields `RUDetail`, `KeyspaceName` and `KeyspaceID` are not here: the new stack does not
/// collect them (their columns are boundary errors, spec §3.4; the keyspace is not used by v1).
/// `cpu_usages.tidb_cpu_time` stays 0 while Top SQL is unported (`AVG_TIDB_CPU_TIME` remains a
/// boundary error).
pub struct StmtExecInfo<'a> {
    pub schema_name: String,
    pub charset: String,
    pub collation: String,
    pub normalized_sql: String,
    pub digest: String,
    pub prev_sql: String,
    pub prev_sql_digest: String,
    pub plan_digest: String,
    pub user: String,
    pub total_latency: Duration,
    pub parse_latency: Duration,
    pub compile_latency: Duration,
    pub stmt_ctx: &'a StatementContext,
    pub cop_tasks: Option<CopTasksSummary>,
    pub exec_detail: ExecDetails,
    pub mem_max: i64,
    pub disk_max: i64,
    pub start_time: gotime::Time,
    pub is_internal: bool,
    pub succeed: bool,
    pub plan_in_cache: bool,
    pub plan_in_binding: bool,
    pub exec_retry_count: u64,
    pub exec_retry_time: Duration,
    pub stmt_exec_details: StmtExecDetails,
    pub result_rows: i64,
    pub tikv_exec_details: TiKVExecDetails,
    pub cpu_usages: CPUUsages,
    pub prepared: bool,
    pub resource_group_name: String,
    pub ru_details: Option<RUDetails>,

    pub plan_cache_unqualified: String,

    pub lazy_info: &'a dyn StmtExecLazyInfo,
}

/// StmtExecLazyInfo is the interface about getting lazy information for StmtExecInfo.
pub trait StmtExecLazyInfo {
    /// `GetOriginalSQL`. An error is a boundary of the caller (the redacted text).
    // glue: interface method of StmtExecLazyInfo
    fn get_original_sql(&self) -> Result<String, Error>;
    /// `GetEncodedPlan`: the encoded plan, the plan hint and the recovered panic (Go's
    /// `e any`, here its message).
    // glue: interface method of StmtExecLazyInfo
    fn get_encoded_plan(&self) -> (String, String, Option<String>);
    /// `GetBinaryPlan`. An error is a boundary stub of the binary plan.
    // glue: interface method of StmtExecLazyInfo
    fn get_binary_plan(&self) -> Result<String, Error>;
    /// `GetPlanDigest`.
    // glue: interface method of StmtExecLazyInfo
    fn get_plan_digest(&self) -> String;
}

/// MaxEncodedPlanSizeInBytes is the upper limit of the size of the plan and the binary plan in the stmt summary.
pub static MaxEncodedPlanSizeInBytes: AtomicUsize = AtomicUsize::new(1024 * 1024);

/// newStmtSummaryByDigestMap creates an empty stmtSummaryByDigestMap.
// go: newStmtSummaryByDigestMap L2 (the options are the hook_state atomics, initialized to the same compiled defaults)
pub fn new_stmt_summary_by_digest_map() -> StmtSummaryByDigestMap {
    let ssbde = Arc::new(super::evicted::new_stmt_summary_by_digest_evicted());

    // This initializes the stmtSummaryByDigestMap with "compiled defaults" (the atomics'
    // initial values); the SetGlobal hooks apply the global values.
    let max_stmt_count = opts::MaxStmtCount.load(Ordering::SeqCst) as usize;
    let mut summary_map = new_simple_lru_cache(max_stmt_count, 0.0, 0);
    let other = Arc::clone(&ssbde);
    summary_map.set_on_evict(Box::new(
        move |k: &StmtDigestKey, v: &Arc<StmtSummaryByDigest>| {
            let history_size = history_size();
            other.add_evicted(Some(k), Some(v), history_size);
        },
    ));
    StmtSummaryByDigestMap {
        inner: Mutex::new(MapInner {
            summary_map,
            begin_time_for_cur_interval: 0,
        }),
        other: ssbde,
    }
}

/// `refreshInterval` gets the refresh interval for summaries.
// go: stmtSummaryByDigestMap.refreshInterval L1
fn refresh_interval() -> i64 {
    opts::RefreshInterval.load(Ordering::SeqCst)
}

/// historySize gets the history size for summaries.
// go: stmtSummaryByDigestMap.historySize L1
pub(crate) fn history_size() -> usize {
    opts::HistorySize.load(Ordering::SeqCst).max(0) as usize
}

/// `maxSQLLength`.
// go: stmtSummaryByDigestMap.maxSQLLength L1
fn max_sql_length() -> usize {
    opts::MaxSQLLength.load(Ordering::SeqCst).max(0) as usize
}

impl StmtSummaryByDigestMap {
    /// AddStatement adds a statement to StmtSummaryByDigestMap.
    // go: stmtSummaryByDigestMap.AddStatement L1
    pub fn add_statement(&self, sei: &StmtExecInfo<'_>) {
        // All times are counted in seconds.
        self.add_statement_at(sei, gotime::now().unix());
    }

    /// [`Self::add_statement`] at `now` (Go's `mockTimeForStatementsSummary` failpoint).
    // glue: clock injection of AddStatement (Go's failpoint mockTimeForStatementsSummary)
    pub fn add_statement_at(&self, sei: &StmtExecInfo<'_>, now: i64) {
        let interval_seconds = refresh_interval();
        let history_size = history_size();

        let mut key = StmtDigestKey::default();
        // Init hash value in advance, to reduce the time holding the lock.
        key.init(
            &sei.schema_name,
            &sei.digest,
            &sei.prev_sql_digest,
            &sei.plan_digest,
            &sei.resource_group_name,
        );

        // Enclose the block in a function to ensure the lock will always be released.
        let (summary, begin_time) = {
            let mut m = self.inner.lock();

            // Check again. Statements could be added before disabling the flag and after Clear().
            if !enabled() {
                return;
            }
            if sei.is_internal && !enabled_internal() {
                return;
            }

            if m.begin_time_for_cur_interval + interval_seconds <= now {
                // `beginTimeForCurInterval` is a multiple of intervalSeconds, so that when the
                // interval is a multiple of 60 (or 600, 1800, 3600, etc), begin time shows
                // 'XX:XX:00', not 'XX:XX:01'~'XX:XX:59'.
                m.begin_time_for_cur_interval = now / interval_seconds * interval_seconds;
            }

            let begin_time = m.begin_time_for_cur_interval;
            let summary = match m.summary_map.get(&key) {
                Some(v) => Arc::clone(v),
                None => {
                    // Lazy initialize it to release ssMap.mutex ASAP.
                    let summary = Arc::new(StmtSummaryByDigest::default());
                    m.summary_map.put(key, Arc::clone(&summary));
                    summary
                }
            };
            let is_internal = summary.is_internal.load(Ordering::SeqCst) && sei.is_internal;
            summary.is_internal.store(is_internal, Ordering::SeqCst);
            (summary, begin_time)
        };
        // Lock a single entry, not the whole cache.
        summary.add(sei, begin_time, interval_seconds, history_size);
    }

    /// Clear removes all statement summaries.
    // go: stmtSummaryByDigestMap.Clear L1
    pub fn clear(&self) {
        let mut m = self.inner.lock();
        m.summary_map.delete_all();
        self.other.clear();
        m.begin_time_for_cur_interval = 0;
    }

    /// clearInternal removes all statement summaries which are internal summaries.
    // go: stmtSummaryByDigestMap.clearInternal L1
    pub fn clear_internal(&self) {
        let mut m = self.inner.lock();
        let keys: Vec<StmtDigestKey> = m.summary_map.keys().into_iter().cloned().collect();
        for key in keys {
            let Some(summary) = m.summary_map.get(&key) else {
                continue;
            };
            if summary.is_internal.load(Ordering::SeqCst) {
                m.summary_map.delete(&key);
            }
        }
    }

    /// SetMaxStmtCount: the capacity part (`ssMap.summaryMap.SetCapacity(value)` under the
    /// map's lock; the option is stored by the caller).
    // go: stmtSummaryByDigestMap.SetMaxStmtCount L2 (the option store is the SetGlobal hook's)
    pub fn set_max_stmt_count(&self, value: u32) -> Result<(), Error> {
        let mut m = self.inner.lock();
        m.summary_map.set_capacity(value as usize)
    }

    /// The values and the begin time of the current interval, read under the map's lock
    /// (the start of `GetStmtSummaryCurrentRows` / `GetStmtSummaryHistoryRows`).
    // glue: the locked block of the readers
    pub(crate) fn snapshot(&self) -> (Vec<Arc<StmtSummaryByDigest>>, i64) {
        let m = self.inner.lock();
        (
            m.summary_map.values().into_iter().cloned().collect(),
            m.begin_time_for_cur_interval,
        )
    }

    /// Resolves normalized SQL texts for a map of SQL digests from the local in-memory
    /// statement summary table (used by `TIDB_TRX` and `DEADLOCKS` local digest text lookup).
    // glue: local in-memory digest text lookup replacing SQLDigestTextRetriever.RetrieveLocal
    pub fn lookup_digest_texts(&self, digests: &mut std::collections::HashMap<String, String>) {
        if digests.is_empty() {
            return;
        }
        let (values, _) = self.snapshot();
        for ssbd in &values {
            let inner = ssbd.inner.lock();
            if let Some(slot) = digests.get_mut(&inner.digest)
                && slot.is_empty()
                && !inner.normalized_sql.is_empty()
            {
                *slot = String::from_utf8_lossy(&inner.normalized_sql).into_owned();
            }
        }
    }

    /// Returns bindable statements whose history length or latest-interval `exec_count` exceeds
    /// `cnt` (`D13.2` Slice 6, Go `stmtSummaryByDigestMap.GetMoreThanCntBindableStmt`).
    // go: pkg/util/stmtsummary/statement_summary.go stmtSummaryByDigestMap.GetMoreThanCntBindableStmt L1
    pub fn get_more_than_cnt_bindable_stmt(&self, cnt: i64) -> Vec<BindableStmt> {
        let (values, _) = self.snapshot();
        let mut stmts = Vec::with_capacity(values.len());
        for ssbd in &values {
            let inner = ssbd.inner.lock();
            if inner.initialized
                && matches!(
                    inner.stmt_type.as_str(),
                    "Select" | "Delete" | "Update" | "Insert" | "Replace"
                )
                && let Some(back) = inner.history.back()
            {
                let el = back.inner.lock();
                // Empty auth_users means an internal query.
                if !el.auth_users.is_empty()
                    && (inner.history.len() as i64 > cnt || el.exec_count > cnt)
                {
                    let query = if el.prepared {
                        String::from_utf8_lossy(&inner.normalized_sql).into_owned()
                    } else {
                        String::from_utf8_lossy(&el.sample_sql).into_owned()
                    };
                    stmts.push(BindableStmt {
                        schema: inner.schema_name.clone(),
                        query,
                        plan_hint: el.plan_hint.clone(),
                        charset: el.charset.clone(),
                        collation: el.collation.clone(),
                        users: el.auth_users.clone(),
                    });
                }
            }
        }
        stmts
    }
}

/// BindableStmt holds statement-summary fields needed for baseline capture and `CREATE BINDING
/// FROM HISTORY` (`pkg/util/stmtsummary/statement_summary.go:BindableStmt`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BindableStmt {
    pub schema: String,
    pub query: String,
    pub plan_hint: String,
    pub charset: String,
    pub collation: String,
    pub users: BTreeSet<String>,
}

/// Projected row from `information_schema.cluster_statements_summary[_history]` passed to
/// [`get_bindable_stmt_from_cluster`] (columns match Go `fetchRecordFromClusterStmtSummary`).
#[derive(Clone, Debug, Default)]
pub struct ClusterStmtSummaryRow {
    pub stmt_type: String,
    pub schema_name: String,
    pub sample_user: String,
    pub prepared: i64,
    pub query_sample_text: String,
    pub charset: String,
    pub collation: String,
    pub plan_hint: String,
}

/// Extracts the first non-internal bindable statement from `cluster_statements_summary[_history]`
/// rows (`D13.2` Slice 6, Go `pkg/util/stmtsummary/statement_summary.go:537-561`).
// go: pkg/util/stmtsummary/statement_summary.go GetBindableStmtFromCluster L1
pub fn get_bindable_stmt_from_cluster(rows: &[ClusterStmtSummaryRow]) -> Option<BindableStmt> {
    for row in rows {
        if !row.sample_user.is_empty()
            && matches!(
                row.stmt_type.as_str(),
                "Select" | "Delete" | "Update" | "Insert" | "Replace"
            )
        {
            let mut query = row.query_sample_text.clone();
            if row.prepared == 1
                && let Some(idx) = query.rfind("[arguments:")
            {
                query.truncate(idx);
            }
            return Some(BindableStmt {
                schema: row.schema_name.clone(),
                query,
                plan_hint: row.plan_hint.clone(),
                charset: row.charset.clone(),
                collation: row.collation.clone(),
                users: BTreeSet::new(),
            });
        }
    }
    None
}

impl opts::MapOps for StmtSummaryByDigestMap {
    // glue: MapOps dispatch to Clear
    fn clear(&self) {
        StmtSummaryByDigestMap::clear(self);
    }
    // glue: MapOps dispatch to clearInternal
    fn clear_internal(&self) {
        StmtSummaryByDigestMap::clear_internal(self);
    }
    // glue: MapOps dispatch to the capacity part of SetMaxStmtCount
    fn set_capacity(&self, value: u32) -> Result<(), Error> {
        self.set_max_stmt_count(value)
    }
}

/// Enabled returns whether statement summary is enabled.
// go: stmtSummaryByDigestMap.Enabled L1
pub fn enabled() -> bool {
    opts::Enabled.load(Ordering::SeqCst)
}

/// EnabledInternal returns whether internal statement summary is enabled.
// go: stmtSummaryByDigestMap.EnabledInternal L1
pub fn enabled_internal() -> bool {
    opts::EnableInternalQuery.load(Ordering::SeqCst)
}

impl StmtSummaryByDigest {
    /// newStmtSummaryByDigest creates a stmtSummaryByDigest from StmtExecInfo.
    // go: stmtSummaryByDigest.init L1
    fn init(inner: &mut DigestInner, sei: &StmtExecInfo<'_>) {
        // Use "," to separate table names to support FIND_IN_SET.
        let mut buffer = String::new();
        let tables = &sei.stmt_ctx.tables;
        for (i, value) in tables.iter().enumerate() {
            // In `create database` statement, DB name is not empty but table name is empty.
            if value.table.is_empty() {
                continue;
            }
            buffer.push_str(&value.db.to_lowercase());
            buffer.push('.');
            buffer.push_str(&value.table.to_lowercase());
            if i < tables.len() - 1 {
                buffer.push(',');
            }
        }
        let table_names = buffer;

        let mut plan_digest = sei.plan_digest.clone();
        if plan_digest.is_empty() {
            // It comes here only when the plan is 'Point_Get'.
            plan_digest = sei.lazy_info.get_plan_digest();
        }
        inner.schema_name = sei.schema_name.clone();
        inner.digest = sei.digest.clone();
        inner.plan_digest = plan_digest;
        inner.stmt_type = sei.stmt_ctx.stmt_type();
        inner.normalized_sql = format_sql(sei.normalized_sql.as_bytes());
        inner.table_names = table_names;
        inner.history = VecDeque::new();
        inner.initialized = true;
    }

    // go: stmtSummaryByDigest.add L1
    fn add(
        &self,
        sei: &StmtExecInfo<'_>,
        begin_time: i64,
        interval_seconds: i64,
        history_size: usize,
    ) {
        // Enclose this block in a function to ensure the lock will always be released.
        let (ss_element, is_element_new) = {
            let mut inner = self.inner.lock();

            if !inner.initialized {
                Self::init(&mut inner, sei);
            }

            let mut ss_element = None;
            let mut is_element_new = true;
            if let Some(last_element) = inner.history.back() {
                if last_element.begin_time >= begin_time {
                    ss_element = Some(Arc::clone(last_element));
                    is_element_new = false;
                } else {
                    // The last elements expires to the history.
                    last_element.on_expire(interval_seconds);
                }
            }
            if is_element_new {
                // If the element is new created, `ssElement.add(sei)` should be done inside
                // the lock of `ssbd`.
                let Some(e) = new_stmt_summary_by_digest_element(sei, begin_time, interval_seconds)
                else {
                    return;
                };
                let e = Arc::new(e);
                inner.history.push_back(Arc::clone(&e));
                ss_element = Some(e);
            }

            // `historySize` might be modified anytime, so check expiration every time.
            // Even if history is set to 0, current summary is still needed.
            while inner.history.len() > history_size && inner.history.len() > 1 {
                inner.history.pop_front();
            }

            (ss_element, is_element_new)
        };

        // Lock a single entry, not the whole `ssbd`.
        if !is_element_new && let Some(e) = ss_element {
            e.add(sei, interval_seconds);
        }
    }

    /// collectHistorySummaries puts at most `historySize` summaries to an array.
    // go: stmtSummaryByDigest.collectHistorySummaries L1
    pub(crate) fn collect_history_summaries(
        &self,
        checker: Option<&super::reader::StmtSummaryChecker>,
        history_size: usize,
    ) -> Vec<Arc<StmtSummaryByDigestElement>> {
        let inner = self.inner.lock();

        if !inner.initialized {
            return Vec::new();
        }
        if let Some(checker) = checker
            && !checker.is_digest_valid(&inner.digest)
        {
            return Vec::new();
        }

        inner
            .history
            .iter()
            .take(history_size)
            .map(Arc::clone)
            .collect()
    }
}

/// newStmtSummaryByDigestElement. `None` is Go's nil (the plan encoding panicked). A boundary
/// error of the binary plan is kept for the reader's `BINARY_PLAN` column.
// go: newStmtSummaryByDigestElement L2 (the binary plan's boundary error is kept)
fn new_stmt_summary_by_digest_element(
    sei: &StmtExecInfo<'_>,
    begin_time: i64,
    interval_seconds: i64,
) -> Option<StmtSummaryByDigestElement> {
    // sampleSQL / authUsers(sampleUser) / samplePlan / prevSQL / indexNames store the values
    // shown at the first time, because it compacts performance to update every time.
    let (mut sample_plan, plan_hint, e) = sei.lazy_info.get_encoded_plan();
    if e.is_some() {
        return None;
    }
    if sample_plan.len() > MaxEncodedPlanSizeInBytes.load(Ordering::Relaxed) {
        sample_plan = PlanDiscardedEncoded.to_owned();
    }
    let (mut bin_plan, sample_binary_plan_err) = match sei.lazy_info.get_binary_plan() {
        Ok(bin_plan) => (bin_plan, None),
        Err(e) => (String::new(), Some(e)),
    };
    if bin_plan.len() > MaxEncodedPlanSizeInBytes.load(Ordering::Relaxed) {
        bin_plan = BinaryPlanDiscardedEncoded.clone();
    }
    let (sample_sql, sample_sql_err) = match sei.lazy_info.get_original_sql() {
        Ok(s) => (format_sql(s.as_bytes()), None),
        Err(e) => (Vec::new(), Some(e)),
    };
    let ss_element = StmtSummaryByDigestElement {
        begin_time,
        inner: Mutex::new(ElementInner {
            sample_sql,
            sample_sql_err,
            charset: sei.charset.clone(),
            collation: sei.collation.clone(),
            // PrevSQL is already truncated to cfg.Log.QueryLogMaxLen.
            prev_sql: sei.prev_sql.clone(),
            // samplePlan needs to be decoded so it can't be truncated.
            sample_plan,
            plan_hint,
            sample_binary_plan: bin_plan,
            sample_binary_plan_err,
            index_names: sei.stmt_ctx.index_names(),
            min_latency: sei.total_latency,
            first_seen: sei.start_time.clone(),
            last_seen: sei.start_time.clone(),
            backoff_types: BTreeMap::new(),
            auth_users: BTreeSet::new(),
            plan_in_cache: false,
            plan_cache_hits: 0,
            plan_in_binding: false,
            prepared: sei.prepared,
            min_result_rows: i64::MAX,
            resource_group_name: sei.resource_group_name.clone(),
            ..ElementInner::default()
        }),
    };
    ss_element.add(sei, interval_seconds);
    Some(ss_element)
}

impl StmtSummaryByDigestElement {
    /// onExpire is called when this element expires to history.
    // go: stmtSummaryByDigestElement.onExpire L1
    fn on_expire(&self, interval_seconds: i64) {
        let mut e = self.inner.lock();

        // refreshInterval may change anytime, so we need to update endTime.
        if self.begin_time + interval_seconds > e.end_time {
            // // If interval changes to a bigger value, update endTime to beginTime + interval.
            e.end_time = self.begin_time + interval_seconds;
        } else if self.begin_time + interval_seconds < e.end_time {
            let now = gotime::now().unix();
            // If interval changes to a smaller value and now > beginTime + interval, update
            // endTime to current time.
            if now > self.begin_time + interval_seconds {
                e.end_time = now;
            }
        }
    }

    // go: stmtSummaryByDigestElement.add L2 (the inputs the new stack does not collect are not added, see StmtExecInfo)
    fn add(&self, sei: &StmtExecInfo<'_>, interval_seconds: i64) {
        let mut e = self.inner.lock();

        // add user to auth users set
        if !sei.user.is_empty() {
            e.auth_users.insert(sei.user.clone());
        }

        // refreshInterval may change anytime, update endTime ASAP.
        e.end_time = self.begin_time + interval_seconds;
        e.exec_count += 1;
        if !sei.succeed {
            e.sum_errors += 1;
        }
        e.sum_warnings += i64::from(sei.stmt_ctx.warning_count());

        // latency
        e.sum_latency += sei.total_latency;
        if sei.total_latency > e.max_latency {
            e.max_latency = sei.total_latency;
        }
        if sei.total_latency < e.min_latency {
            e.min_latency = sei.total_latency;
        }
        e.sum_parse_latency += sei.parse_latency;
        if sei.parse_latency > e.max_parse_latency {
            e.max_parse_latency = sei.parse_latency;
        }
        e.sum_compile_latency += sei.compile_latency;
        if sei.compile_latency > e.max_compile_latency {
            e.max_compile_latency = sei.compile_latency;
        }

        // coprocessor
        if let Some(cop_tasks) = &sei.cop_tasks {
            e.sum_num_cop_tasks += cop_tasks.num_cop_tasks;
            if cop_tasks.max_process_time > e.max_cop_process_time {
                e.max_cop_process_time = cop_tasks.max_process_time;
                e.max_cop_process_address = cop_tasks.max_process_address.clone();
            }
            if cop_tasks.max_wait_time > e.max_cop_wait_time {
                e.max_cop_wait_time = cop_tasks.max_wait_time;
                e.max_cop_wait_address = cop_tasks.max_wait_address.clone();
            }
        }

        // TiKV
        let td = &sei.exec_detail.details_need_p90.time_detail;
        e.sum_process_time += td.process_time;
        if td.process_time > e.max_process_time {
            e.max_process_time = td.process_time;
        }
        e.sum_wait_time += td.wait_time;
        if td.wait_time > e.max_wait_time {
            e.max_wait_time = td.wait_time;
        }
        e.sum_backoff_time += sei.exec_detail.backoff_time;
        if sei.exec_detail.backoff_time > e.max_backoff_time {
            e.max_backoff_time = sei.exec_detail.backoff_time;
        }

        if let Some(sd) = &sei.exec_detail.scan_detail {
            e.sum_total_keys += sd.total_keys;
            if sd.total_keys > e.max_total_keys {
                e.max_total_keys = sd.total_keys;
            }
            e.sum_processed_keys += sd.processed_keys;
            if sd.processed_keys > e.max_processed_keys {
                e.max_processed_keys = sd.processed_keys;
            }
            e.sum_rocksdb_delete_skipped_count += sd.rocksdb_delete_skipped_count;
            if sd.rocksdb_delete_skipped_count > e.max_rocksdb_delete_skipped_count {
                e.max_rocksdb_delete_skipped_count = sd.rocksdb_delete_skipped_count;
            }
            e.sum_rocksdb_key_skipped_count += sd.rocksdb_key_skipped_count;
            if sd.rocksdb_key_skipped_count > e.max_rocksdb_key_skipped_count {
                e.max_rocksdb_key_skipped_count = sd.rocksdb_key_skipped_count;
            }
            e.sum_rocksdb_block_cache_hit_count += sd.rocksdb_block_cache_hit_count;
            if sd.rocksdb_block_cache_hit_count > e.max_rocksdb_block_cache_hit_count {
                e.max_rocksdb_block_cache_hit_count = sd.rocksdb_block_cache_hit_count;
            }
            e.sum_rocksdb_block_read_count += sd.rocksdb_block_read_count;
            if sd.rocksdb_block_read_count > e.max_rocksdb_block_read_count {
                e.max_rocksdb_block_read_count = sd.rocksdb_block_read_count;
            }
            e.sum_rocksdb_block_read_byte += sd.rocksdb_block_read_byte;
            if sd.rocksdb_block_read_byte > e.max_rocksdb_block_read_byte {
                e.max_rocksdb_block_read_byte = sd.rocksdb_block_read_byte;
            }
        }

        // txn
        if let Some(commit_details) = &sei.exec_detail.commit_detail {
            e.commit_count += 1;
            e.sum_prewrite_time += commit_details.prewrite_time;
            if commit_details.prewrite_time > e.max_prewrite_time {
                e.max_prewrite_time = commit_details.prewrite_time;
            }
            e.sum_commit_time += commit_details.commit_time;
            if commit_details.commit_time > e.max_commit_time {
                e.max_commit_time = commit_details.commit_time;
            }
            e.sum_get_commit_ts_time += commit_details.get_commit_ts_time;
            if commit_details.get_commit_ts_time > e.max_get_commit_ts_time {
                e.max_get_commit_ts_time = commit_details.get_commit_ts_time;
            }
            let resolve_lock_time = commit_details.resolve_lock.resolve_lock_time;
            e.sum_resolve_lock_time += resolve_lock_time;
            if resolve_lock_time > e.max_resolve_lock_time {
                e.max_resolve_lock_time = resolve_lock_time;
            }
            e.sum_local_latch_time += commit_details.local_latch_time;
            if commit_details.local_latch_time > e.max_local_latch_time {
                e.max_local_latch_time = commit_details.local_latch_time;
            }
            e.sum_write_keys += commit_details.write_keys;
            if commit_details.write_keys > e.max_write_keys {
                e.max_write_keys = commit_details.write_keys;
            }
            e.sum_write_size += commit_details.write_size;
            if commit_details.write_size > e.max_write_size {
                e.max_write_size = commit_details.write_size;
            }
            let prewrite_region_num = commit_details.prewrite_region_num;
            e.sum_prewrite_region_num += i64::from(prewrite_region_num);
            if prewrite_region_num > e.max_prewrite_region_num {
                e.max_prewrite_region_num = prewrite_region_num;
            }
            e.sum_txn_retry += commit_details.txn_retry;
            if commit_details.txn_retry > e.max_txn_retry {
                e.max_txn_retry = commit_details.txn_retry;
            }
            let mu = &commit_details.mu;
            let commit_backoff_time = mu.commit_backoff_time;
            e.sum_commit_backoff_time += commit_backoff_time;
            if commit_backoff_time > e.max_commit_backoff_time {
                e.max_commit_backoff_time = commit_backoff_time;
            }
            e.sum_backoff_times += mu.prewrite_backoff_types.len() as i64;
            for backoff_type in &mu.prewrite_backoff_types {
                *e.backoff_types.entry(backoff_type.clone()).or_insert(0) += 1;
            }
            e.sum_backoff_times += mu.commit_backoff_types.len() as i64;
            for backoff_type in &mu.commit_backoff_types {
                *e.backoff_types.entry(backoff_type.clone()).or_insert(0) += 1;
            }
        }

        // plan cache
        if sei.plan_in_cache {
            e.plan_in_cache = true;
            e.plan_cache_hits += 1;
        } else {
            e.plan_in_cache = false;
        }
        if !sei.plan_cache_unqualified.is_empty() {
            e.plan_cache_unqualified_count += 1;
            e.last_plan_cache_unqualified = sei.plan_cache_unqualified.clone();
        }

        // SPM
        e.plan_in_binding = sei.plan_in_binding;

        // other
        e.sum_affected_rows = e
            .sum_affected_rows
            .wrapping_add(sei.stmt_ctx.affected_rows());
        e.sum_mem += sei.mem_max;
        if sei.mem_max > e.max_mem {
            e.max_mem = sei.mem_max;
        }
        e.sum_disk += sei.disk_max;
        if sei.disk_max > e.max_disk {
            e.max_disk = sei.disk_max;
        }
        if sei.start_time.before(&e.first_seen) {
            e.first_seen = sei.start_time.clone();
        }
        if e.last_seen.before(&sei.start_time) {
            e.last_seen = sei.start_time.clone();
        }
        if sei.exec_retry_count > 0 {
            e.exec_retry_count += sei.exec_retry_count;
            e.exec_retry_time += sei.exec_retry_time;
        }
        if sei.result_rows > 0 {
            e.sum_result_rows += sei.result_rows;
            if e.max_result_rows < sei.result_rows {
                e.max_result_rows = sei.result_rows;
            }
            if e.min_result_rows > sei.result_rows {
                e.min_result_rows = sei.result_rows;
            }
        } else {
            e.min_result_rows = 0;
        }
        e.sum_kv_total += sei.tikv_exec_details.wait_kv_resp_duration;
        e.sum_pd_total += sei.tikv_exec_details.wait_pd_resp_duration;
        e.sum_backoff_total += sei.tikv_exec_details.backoff_duration;
        e.sum_write_sql_resp_total += sei.stmt_exec_details.write_sql_resp_duration;
        e.sum_tidb_cpu +=
            i64::try_from(sei.cpu_usages.tidb_cpu_time.as_nanos()).unwrap_or(i64::MAX);
        e.sum_tikv_cpu +=
            i64::try_from(sei.cpu_usages.tikv_cpu_time.as_nanos()).unwrap_or(i64::MAX);
        e.ru_summary.add(sei.ru_details.as_ref());

        e.storage_kv = sei.stmt_ctx.is_tikv.load(Ordering::SeqCst);
        e.storage_mpp = sei.stmt_ctx.is_tiflash.load(Ordering::SeqCst);
    }
}

/// Truncate SQL to maxSQLLength.
// go: formatSQL L1
pub fn format_sql(sql: &[u8]) -> Vec<u8> {
    let max_sql_length = max_sql_length();
    let length = sql.len();
    if length > max_sql_length {
        let mut result = sql[..max_sql_length].to_vec();
        result.extend_from_slice(format!("(len:{length})").as_bytes());
        return result;
    }
    sql.to_vec()
}

/// Format the backoffType map to a string or nil. Go sorts by count, descending, with an
/// unstable sort; ties are in name order here (M-MAPORDER).
// go: formatBackoffTypes L1
pub fn format_backoff_types(backoff_map: &BTreeMap<String, i64>) -> Option<String> {
    let size = backoff_map.len();
    if size == 0 {
        return None;
    }

    let mut backoff_array: Vec<(&String, i64)> = backoff_map.iter().map(|(t, c)| (t, *c)).collect();
    backoff_array.sort_by_key(|stat| std::cmp::Reverse(stat.1));

    let mut buffer = String::new();
    for (index, (backoff_type, count)) in backoff_array.iter().enumerate() {
        buffer.push_str(&format!("{backoff_type}:{count}"));
        if index < backoff_array.len() - 1 {
            buffer.push(',');
        }
    }
    Some(buffer)
}

// go: avgInt L1
pub fn avg_int(sum: i64, count: i64) -> i64 {
    if count > 0 {
        return sum / count;
    }
    0
}

// go: avgFloat L1
pub fn avg_float(sum: i64, count: i64) -> f64 {
    if count > 0 {
        return sum as f64 / count as f64;
    }
    0.0
}

// go: avgSumFloat L1
pub fn avg_sum_float(sum: f64, count: i64) -> f64 {
    if count > 0 {
        return sum / count as f64;
    }
    0.0
}

/// `StmtRUSummary` is the request-units summary for each type of statements
/// (`pkg/util/stmtsummary/statement_summary.go:1014-1058`).
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct StmtRUSummary {
    pub sum_rru: f64,
    pub sum_wru: f64,
    pub sum_ru_wait_duration: Duration,
    pub max_rru: f64,
    pub max_wru: f64,
    pub max_ru_wait_duration: Duration,
}

impl StmtRUSummary {
    /// Adds a new sample value to the RU summary record.
    // go: StmtRUSummary.Add L1
    pub fn add(&mut self, info: Option<&RUDetails>) {
        if let Some(info) = info {
            let rru = info.rru();
            self.sum_rru += rru;
            if self.max_rru < rru {
                self.max_rru = rru;
            }
            let wru = info.wru();
            self.sum_wru += wru;
            if self.max_wru < wru {
                self.max_wru = wru;
            }
            let ru_wait_dur = info.ru_wait_duration();
            self.sum_ru_wait_duration = self.sum_ru_wait_duration.wrapping_add(ru_wait_dur);
            if self.max_ru_wait_duration < ru_wait_dur {
                self.max_ru_wait_duration = ru_wait_dur;
            }
        }
    }

    /// Merges the value of 2 RU summary records.
    // go: StmtRUSummary.Merge L1
    pub fn merge(&mut self, other: &StmtRUSummary) {
        self.sum_rru += other.sum_rru;
        self.sum_wru += other.sum_wru;
        self.sum_ru_wait_duration = self
            .sum_ru_wait_duration
            .wrapping_add(other.sum_ru_wait_duration);
        if self.max_rru < other.max_rru {
            self.max_rru = other.max_rru;
        }
        if self.max_wru < other.max_wru {
            self.max_wru = other.max_wru;
        }
        if self.max_ru_wait_duration < other.max_ru_wait_duration {
            self.max_ru_wait_duration = other.max_ru_wait_duration;
        }
    }
}

#[cfg(test)]
#[path = "statement_summary_tests.rs"]
pub(crate) mod tests;
