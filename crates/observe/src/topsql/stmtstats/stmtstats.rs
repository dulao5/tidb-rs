//! go-file: pkg/util/topsql/stmtstats/stmtstats.go
//!
//! Per-session Top SQL statement execution statistics (`StatementStats`, `StatementStatsMap`,
//! `StatementStatsItem`, `KvStatementStatsItem`).

use std::collections::HashMap;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use parking_lot::Mutex;

use super::aggregator::global_aggregator;

/// Scales `val` by `sample_weight` with an exact integer fast path when `sample_weight == 1.0`
/// (spec §4.2: default 100% rate avoids floating-point ops; `< 100%` rounds and saturates).
// glue: sample_weight extrapolation helper (N9 D3 #116)
#[inline]
pub(crate) fn scale_u64(val: u64, sample_weight: f64) -> u64 {
    if sample_weight.to_bits() == 1.0_f64.to_bits() {
        return val;
    }
    if val == 0 || !sample_weight.is_finite() || sample_weight <= 0.0 {
        return 0;
    }
    let scaled = (val as f64 * sample_weight).round();
    if !scaled.is_finite() || scaled >= u64::MAX as f64 {
        u64::MAX
    } else if scaled <= 0.0 {
        0
    } else {
        scaled as u64
    }
}

/// StatementObserver is an abstract interface as a callback to the corresponding
/// position of TiDB's SQL statement execution process.
pub trait StatementObserver: Send + Sync {
    /// OnExecutionBegin should be called before statement execution.
    // glue: StatementObserver trait method
    fn on_execution_begin(&self, sql_digest: &[u8], plan_digest: &[u8], in_network_bytes: u64);

    /// OnExecutionFinished should be called after the statement is executed.
    // glue: StatementObserver trait method
    fn on_execution_finished(
        &self,
        sql_digest: &[u8],
        plan_digest: &[u8],
        exec_duration: Duration,
        out_network_bytes: u64,
    );
}

/// StatementStats is a counter used locally in each session.
pub struct StatementStats {
    data: Mutex<StatementStatsMap>,
    finished: AtomicBool,
}

/// CreateStatementStats creates and registers a `StatementStats` in the global aggregator.
// go: CreateStatementStats L1
pub fn create_statement_stats() -> Arc<StatementStats> {
    let stats = StatementStats::new_unregistered();
    global_aggregator().register(Arc::clone(&stats));
    stats
}

impl StatementStats {
    /// Creates an unregistered `StatementStats` (for isolated unit tests or custom aggregators).
    // glue: unregistered constructor
    pub fn new_unregistered() -> Arc<Self> {
        Arc::new(Self {
            data: Mutex::new(StatementStatsMap::new()),
            finished: AtomicBool::new(false),
        })
    }

    /// OnExecutionBegin implements StatementObserver.OnExecutionBegin (weight = 1.0).
    // go: StatementStats.OnExecutionBegin L1
    pub fn on_execution_begin(&self, sql_digest: &[u8], plan_digest: &[u8], in_network_bytes: u64) {
        self.on_execution_begin_weighted(sql_digest, plan_digest, in_network_bytes, 1.0);
    }

    /// Extrapolating variant of [`Self::on_execution_begin`] for dynamic Top SQL sampling
    /// (`sample_weight == 1.0` uses the exact integer fast path).
    // glue: N9 D3 #116 weighted OnExecutionBegin
    pub fn on_execution_begin_weighted(
        &self,
        sql_digest: &[u8],
        plan_digest: &[u8],
        in_network_bytes: u64,
        sample_weight: f64,
    ) {
        let mut data = self.data.lock();
        let item = Self::get_or_create_statement_stats_item(&mut data, sql_digest, plan_digest);
        item.exec_count = item.exec_count.saturating_add(scale_u64(1, sample_weight));
        item.network_in_bytes = item
            .network_in_bytes
            .saturating_add(scale_u64(in_network_bytes, sample_weight));
    }

    /// OnExecutionFinished implements StatementObserver.OnExecutionFinished (weight = 1.0).
    // go: StatementStats.OnExecutionFinished L1
    pub fn on_execution_finished(
        &self,
        sql_digest: &[u8],
        plan_digest: &[u8],
        exec_duration: Duration,
        out_network_bytes: u64,
    ) {
        let ns = i64::try_from(exec_duration.as_nanos()).unwrap_or(i64::MAX);
        self.on_execution_finished_ns_weighted(sql_digest, plan_digest, ns, out_network_bytes, 1.0);
    }

    /// Signed-nanosecond variant matching Go `time.Duration` (`ns < 0` is ignored) with
    /// snapshotted `sample_weight` extrapolation (`#116`).
    // glue: Go negative-duration parity + N9 D3 #116 weighted OnExecutionFinished
    pub fn on_execution_finished_ns_weighted(
        &self,
        sql_digest: &[u8],
        plan_digest: &[u8],
        exec_duration_ns: i64,
        out_network_bytes: u64,
        sample_weight: f64,
    ) {
        if exec_duration_ns < 0 {
            return;
        }
        let mut data = self.data.lock();
        let item = Self::get_or_create_statement_stats_item(&mut data, sql_digest, plan_digest);
        item.sum_duration_ns = item
            .sum_duration_ns
            .saturating_add(scale_u64(exec_duration_ns as u64, sample_weight));
        item.duration_count = item
            .duration_count
            .saturating_add(scale_u64(1, sample_weight));
        item.network_out_bytes = item
            .network_out_bytes
            .saturating_add(scale_u64(out_network_bytes, sample_weight));
    }

    /// GetOrCreateStatementStatsItem creates the corresponding `StatementStatsItem`
    /// for `(sql_digest, plan_digest)` if it does not exist. Caller holds the lock.
    // go: StatementStats.GetOrCreateStatementStatsItem L1
    pub fn get_or_create_statement_stats_item<'a>(
        data: &'a mut StatementStatsMap,
        sql_digest: &[u8],
        plan_digest: &[u8],
    ) -> &'a mut StatementStatsItem {
        let key = SQLPlanDigest {
            sql_digest: BinaryDigest::from(sql_digest),
            plan_digest: BinaryDigest::from(plan_digest),
        };
        data.0.entry(key).or_insert_with(new_statement_stats_item)
    }

    /// addKvExecCount counts the number of executions of `(sql_digest, plan_digest)` for `target`.
    // go: StatementStats.addKvExecCount L1
    pub(crate) fn add_kv_exec_count(
        &self,
        sql_digest: &[u8],
        plan_digest: &[u8],
        target: &str,
        n: u64,
    ) {
        let mut data = self.data.lock();
        let item = Self::get_or_create_statement_stats_item(&mut data, sql_digest, plan_digest);
        let entry = item
            .kv_stats_item
            .kv_exec_count
            .entry(target.to_owned())
            .or_insert(0);
        *entry = entry.saturating_add(n);
    }

    /// Take takes out all existing `StatementStatsMap` data from `StatementStats`.
    // go: StatementStats.Take L1
    pub fn take(&self) -> StatementStatsMap {
        let mut data = self.data.lock();
        std::mem::take(&mut *data)
    }

    /// SetFinished marks this `StatementStats` as finished so the background aggregator
    /// unregisters it on the next tick.
    // go: StatementStats.SetFinished L1
    pub fn set_finished(&self) {
        self.finished.store(true, Ordering::SeqCst);
    }

    /// Finished returns whether the `StatementStats` has been finished.
    // go: StatementStats.Finished L1
    pub fn finished(&self) -> bool {
        self.finished.load(Ordering::SeqCst)
    }
}

impl StatementObserver for StatementStats {
    // glue: StatementObserver impl
    fn on_execution_begin(&self, sql_digest: &[u8], plan_digest: &[u8], in_network_bytes: u64) {
        StatementStats::on_execution_begin(self, sql_digest, plan_digest, in_network_bytes);
    }

    // glue: StatementObserver impl
    fn on_execution_finished(
        &self,
        sql_digest: &[u8],
        plan_digest: &[u8],
        exec_duration: Duration,
        out_network_bytes: u64,
    ) {
        StatementStats::on_execution_finished(
            self,
            sql_digest,
            plan_digest,
            exec_duration,
            out_network_bytes,
        );
    }
}

/// BinaryDigest holds raw digest bytes (`Digest.Bytes()`), used as a map key.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct BinaryDigest(pub Vec<u8>);

impl BinaryDigest {
    /// Raw bytes slice.
    // glue: slice accessor
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// Reports whether the digest is empty.
    // glue: emptiness predicate
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl From<&[u8]> for BinaryDigest {
    // glue: From<&[u8]>
    fn from(bytes: &[u8]) -> Self {
        Self(bytes.to_vec())
    }
}

impl From<Vec<u8>> for BinaryDigest {
    // glue: From<Vec<u8>>
    fn from(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }
}

impl From<&str> for BinaryDigest {
    // glue: From<&str>
    fn from(s: &str) -> Self {
        Self(s.as_bytes().to_vec())
    }
}

/// SQLPlanDigest is used as the key of `StatementStatsMap` to distinguish different SQLs.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct SQLPlanDigest {
    pub sql_digest: BinaryDigest,
    pub plan_digest: BinaryDigest,
}

/// StatementStatsMap is the local data type of `StatementStats`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StatementStatsMap(pub HashMap<SQLPlanDigest, StatementStatsItem>);

impl StatementStatsMap {
    /// Creates an empty `StatementStatsMap`.
    // glue: constructor
    pub fn new() -> Self {
        Self(HashMap::new())
    }

    /// Merge merges `other` into `self`. Values with the same `SQLPlanDigest` are merged.
    // go: StatementStatsMap.Merge L1
    pub fn merge(&mut self, other: StatementStatsMap) {
        for (new_digest, new_item) in other.0 {
            match self.0.get_mut(&new_digest) {
                Some(item) => item.merge(new_item),
                None => {
                    self.0.insert(new_digest, new_item);
                }
            }
        }
    }
}

impl Deref for StatementStatsMap {
    type Target = HashMap<SQLPlanDigest, StatementStatsItem>;

    // glue: Deref
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for StatementStatsMap {
    // glue: DerefMut
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

/// StatementStatsItem represents a set of mergeable statistics for one `SQLPlanDigest`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StatementStatsItem {
    /// KvStatsItem contains all indicators of the KV layer.
    pub kv_stats_item: KvStatementStatsItem,
    /// ExecCount represents the number of SQL executions of TiDB.
    pub exec_count: u64,
    /// SumDurationNs is the total number of durations in nanoseconds.
    pub sum_duration_ns: u64,
    /// DurationCount represents the number of SQL executions used to calculate SQLDuration.
    pub duration_count: u64,
    /// NetworkInBytes represents the total number of network input bytes from client.
    pub network_in_bytes: u64,
    /// NetworkOutBytes represents the total number of network output bytes to client.
    pub network_out_bytes: u64,
}

/// NewStatementStatsItem creates an empty `StatementStatsItem`.
// go: NewStatementStatsItem L1
pub fn new_statement_stats_item() -> StatementStatsItem {
    StatementStatsItem {
        kv_stats_item: new_kv_statement_stats_item(),
        exec_count: 0,
        sum_duration_ns: 0,
        duration_count: 0,
        network_in_bytes: 0,
        network_out_bytes: 0,
    }
}

impl StatementStatsItem {
    /// Merge merges `other` into `self`.
    // go: StatementStatsItem.Merge L1
    pub fn merge(&mut self, other: StatementStatsItem) {
        self.exec_count = self.exec_count.saturating_add(other.exec_count);
        self.sum_duration_ns = self.sum_duration_ns.saturating_add(other.sum_duration_ns);
        self.duration_count = self.duration_count.saturating_add(other.duration_count);
        self.network_in_bytes = self.network_in_bytes.saturating_add(other.network_in_bytes);
        self.network_out_bytes = self
            .network_out_bytes
            .saturating_add(other.network_out_bytes);
        self.kv_stats_item.merge(other.kv_stats_item);
    }
}

/// KvStatementStatsItem contains indicators of the KV layer.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KvStatementStatsItem {
    /// KvExecCount represents the number of SQL executions of TiKV per store target.
    pub kv_exec_count: HashMap<String, u64>,
}

/// NewKvStatementStatsItem creates an empty `KvStatementStatsItem`.
// go: NewKvStatementStatsItem L1
pub fn new_kv_statement_stats_item() -> KvStatementStatsItem {
    KvStatementStatsItem {
        kv_exec_count: HashMap::new(),
    }
}

impl KvStatementStatsItem {
    /// Merge merges `other` into `self`.
    // go: KvStatementStatsItem.Merge L1
    pub fn merge(&mut self, other: KvStatementStatsItem) {
        if self.kv_exec_count.is_empty() {
            self.kv_exec_count = other.kv_exec_count;
        } else {
            for (target, count) in other.kv_exec_count {
                let entry = self.kv_exec_count.entry(target).or_insert(0);
                *entry = entry.saturating_add(count);
            }
        }
    }
}
