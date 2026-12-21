//! go-file: pkg/util/topsql/reporter/datamodel.go
//!
//! Top SQL time-series data model (`TsItem`, `TsItems`, `Record`, `Records`, `Collecting`,
//! `CpuRecords`, `NormalizedSqlMap`, `NormalizedPlanMap`) and protobuf conversions.

use std::collections::{HashMap, HashSet};
use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use arc_swap::ArcSwap;
use parking_lot::Mutex;
use protobuf::RepeatedField;
use tidb_sessionctx::topsql_state;

use super::datasink::SqlMetaItem;
use super::metrics::reporter_metrics;
use crate::topsql::collector::SqlCpuTimeRecord;
use crate::topsql::stmtstats::{KvStatementStatsItem, StatementStatsItem};

/// Special key for aggregating all records evicted from Top-N (Go `keyOthers = ""`).
pub(crate) const KEY_OTHERS: &[u8] = b"";

/// Protection against excessive `ts_items` pre-allocation from misconfiguration
/// (Go `maxTsItemsCapacity = 1000`).
pub(crate) const MAX_TS_ITEMS_CAPACITY: usize = 1000;

/// Callback decoding a binary normalized plan into its text representation
/// (Go `planBinaryDecodeFunc`).
pub type PlanBinaryDecodeFunc = Arc<dyn Fn(&str) -> Result<String, String> + Send + Sync>;

/// Callback compressing a large binary normalized plan into base64+snappy text
/// (Go `planBinaryCompressFunc`).
pub type PlanBinaryCompressFunc = Arc<dyn Fn(&[u8]) -> String + Send + Sync>;

/// Self-contained data point for one timestamp second (Go `tsItem`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct TsItem {
    pub stmt_stats: StatementStatsItem,
    pub timestamp: u64,
    pub cpu_time_ms: u32,
}

/// Creates a zero-initialized [`TsItem`] (Go `zeroTsItem`).
// go: zeroTsItem L1
pub(crate) fn zero_ts_item() -> TsItem {
    TsItem {
        stmt_stats: StatementStatsItem {
            kv_stats_item: KvStatementStatsItem {
                kv_exec_count: HashMap::new(),
            },
            exec_count: 0,
            sum_duration_ns: 0,
            duration_count: 0,
            network_in_bytes: 0,
            network_out_bytes: 0,
        },
        timestamp: 0,
        cpu_time_ms: 0,
    }
}

impl TsItem {
    /// Converts this item to `tipb::TopSqlRecordItem` (Go `tsItem.toProto`).
    // go: tsItem.toProto L1
    pub(crate) fn to_proto(&self) -> tipb::TopSqlRecordItem {
        let mut pb = tipb::TopSqlRecordItem::new();
        pb.set_timestamp_sec(self.timestamp);
        pb.set_cpu_time_ms(self.cpu_time_ms);
        pb.set_stmt_exec_count(self.stmt_stats.exec_count);
        pb.set_stmt_kv_exec_count(self.stmt_stats.kv_stats_item.kv_exec_count.clone());
        pb.set_stmt_duration_sum_ns(self.stmt_stats.sum_duration_ns);
        pb.set_stmt_duration_count(self.stmt_stats.duration_count);
        pb.set_stmt_network_in_bytes(self.stmt_stats.network_in_bytes);
        pb.set_stmt_network_out_bytes(self.stmt_stats.network_out_bytes);
        pb
    }
}

/// Sortable list of [`TsItem`] ordered by `timestamp` ascending (Go `tsItems`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct TsItems(pub Vec<TsItem>);

impl TsItems {
    // go: tsItems.Len L1
    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    // go: tsItems.Less L1
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn less(&self, i: usize, j: usize) -> bool {
        self.0[i].timestamp < self.0[j].timestamp
    }

    // go: tsItems.Swap L1
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn swap(&mut self, i: usize, j: usize) {
        self.0.swap(i, j);
    }

    /// Reports whether items are sorted in non-decreasing timestamp order.
    // go: tsItems.sorted L1
    pub(crate) fn sorted(&self) -> bool {
        for n in 0..self.0.len().saturating_sub(1) {
            if self.0[n].timestamp > self.0[n + 1].timestamp {
                return false;
            }
        }
        true
    }

    /// Converts items to protobuf repeated field (Go `tsItems.toProto`).
    // go: tsItems.toProto L1
    pub(crate) fn to_proto(&self) -> RepeatedField<tipb::TopSqlRecordItem> {
        if self.0.is_empty() {
            return RepeatedField::new();
        }
        let mut items = Vec::with_capacity(self.0.len());
        for item in &self.0 {
            items.push(item.to_proto());
        }
        RepeatedField::from_vec(items)
    }

    /// Sorts items in-place by timestamp ascending (used by tests and `Record`).
    // glue: sort helper matching Go sort.Sort(tsItems)
    #[cfg(test)]
    pub(crate) fn sort_by_ts(&mut self) {
        self.0.sort_by_key(|item| item.timestamp);
    }
}

impl Deref for TsItems {
    type Target = Vec<TsItem>;

    // glue: Deref
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for TsItems {
    // glue: DerefMut
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

/// Cumulative per-second [`TsItem`]s for one `(sql_digest, plan_digest)` within the current
/// report window (Go `record`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Record {
    pub ts_index: HashMap<u64, usize>,
    pub sql_digest: Vec<u8>,
    pub plan_digest: Vec<u8>,
    pub ts_items: TsItems,
    pub total_cpu_time_ms: u64,
}

/// Creates a new [`Record`] pre-sized from `ReportIntervalSeconds / PrecisionSeconds + 1`
/// capped at [`MAX_TS_ITEMS_CAPACITY`] (Go `newRecord`).
// go: newRecord L1
pub(crate) fn new_record(sql_digest: &[u8], plan_digest: &[u8]) -> Record {
    let report_interval = topsql_state::TopSQLReportIntervalSeconds
        .load(Ordering::Relaxed)
        .max(0) as usize;
    let precision = topsql_state::TopSQLPrecisionSeconds
        .load(Ordering::Relaxed)
        .max(1) as usize;
    let list_cap = (report_interval / precision + 1).min(MAX_TS_ITEMS_CAPACITY);
    Record {
        sql_digest: sql_digest.to_vec(),
        plan_digest: plan_digest.to_vec(),
        ts_items: TsItems(Vec::with_capacity(list_cap)),
        ts_index: HashMap::with_capacity(list_cap),
        total_cpu_time_ms: 0,
    }
}

impl Record {
    // go: record.Len L1
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn len(&self) -> usize {
        self.ts_items.len()
    }

    // go: record.Less L1
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn less(&self, i: usize, j: usize) -> bool {
        self.ts_items.less(i, j)
    }

    // go: record.Swap L1
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn swap(&mut self, i: usize, j: usize) {
        let ts_i = self.ts_items.0[i].timestamp;
        let ts_j = self.ts_items.0[j].timestamp;
        let idx_i = self.ts_index.get(&ts_i).copied();
        let idx_j = self.ts_index.get(&ts_j).copied();
        if let Some(v) = idx_j {
            self.ts_index.insert(ts_i, v);
        }
        if let Some(v) = idx_i {
            self.ts_index.insert(ts_j, v);
        }
        self.ts_items.swap(i, j);
    }

    /// Sorts `ts_items` by timestamp ascending while keeping `ts_index` in sync.
    // glue: sort helper matching Go sort.Sort(record)
    pub(crate) fn sort_by_ts(&mut self) {
        self.ts_items.0.sort_by_key(|item| item.timestamp);
        self.rebuild_ts_index();
    }

    /// Appends or adds `cpu_time_ms` at `timestamp` (Go `record.appendCPUTime`).
    // go: record.appendCPUTime L1
    pub(crate) fn append_cpu_time(&mut self, timestamp: u64, cpu_time_ms: u32) {
        if let Some(&index) = self.ts_index.get(&timestamp) {
            self.ts_items.0[index].cpu_time_ms =
                self.ts_items.0[index].cpu_time_ms.wrapping_add(cpu_time_ms);
        } else {
            let mut new_item = zero_ts_item();
            new_item.timestamp = timestamp;
            new_item.cpu_time_ms = cpu_time_ms;
            self.ts_index.insert(timestamp, self.ts_items.len());
            self.ts_items.0.push(new_item);
        }
        self.total_cpu_time_ms = self.total_cpu_time_ms.wrapping_add(cpu_time_ms as u64);
    }

    /// Appends or merges a `StatementStatsItem` at `timestamp` (Go `record.appendStmtStatsItem`).
    // go: record.appendStmtStatsItem L1
    pub(crate) fn append_stmt_stats_item(&mut self, timestamp: u64, item: StatementStatsItem) {
        if let Some(&index) = self.ts_index.get(&timestamp) {
            self.ts_items.0[index].stmt_stats.merge(item);
        } else {
            let mut new_item = zero_ts_item();
            new_item.timestamp = timestamp;
            new_item.stmt_stats = item;
            self.ts_index.insert(timestamp, self.ts_items.len());
            self.ts_items.0.push(new_item);
        }
    }

    /// Merges `other` into `self` by timestamp (Go `record.merge`).
    // go: record.merge L1
    pub(crate) fn merge(&mut self, other: &mut Record) {
        if other.ts_items.is_empty() {
            return;
        }
        if !other.ts_items.sorted() {
            other.sort_by_ts();
        }
        if self.ts_items.is_empty() {
            self.total_cpu_time_ms = other.total_cpu_time_ms;
            self.ts_items = other.ts_items.clone();
            self.ts_index = other.ts_index.clone();
            return;
        }
        let mut new_ts_items = Vec::with_capacity(self.ts_items.len() + other.ts_items.len());
        let (mut i, mut j) = (0usize, 0usize);
        while i < self.ts_items.len() && j < other.ts_items.len() {
            let left = &self.ts_items.0[i];
            let right = &other.ts_items.0[j];
            if left.timestamp == right.timestamp {
                let mut merged_stats = left.stmt_stats.clone();
                merged_stats.merge(right.stmt_stats.clone());
                new_ts_items.push(TsItem {
                    timestamp: left.timestamp,
                    cpu_time_ms: left.cpu_time_ms.wrapping_add(right.cpu_time_ms),
                    stmt_stats: merged_stats,
                });
                i += 1;
                j += 1;
            } else if left.timestamp < right.timestamp {
                new_ts_items.push(left.clone());
                i += 1;
            } else {
                new_ts_items.push(right.clone());
                j += 1;
            }
        }
        if i < self.ts_items.len() {
            new_ts_items.extend_from_slice(&self.ts_items.0[i..]);
        }
        if j < other.ts_items.len() {
            new_ts_items.extend_from_slice(&other.ts_items.0[j..]);
        }
        self.ts_items = TsItems(new_ts_items);
        self.total_cpu_time_ms = self.total_cpu_time_ms.wrapping_add(other.total_cpu_time_ms);
        self.rebuild_ts_index();
    }

    /// Rebuilds `ts_index` from `ts_items` (Go `record.rebuildTsIndex`).
    // go: record.rebuildTsIndex L1
    pub(crate) fn rebuild_ts_index(&mut self) {
        if self.ts_items.is_empty() {
            self.ts_index.clear();
            return;
        }
        self.ts_index = HashMap::with_capacity(self.ts_items.len());
        for (index, item) in self.ts_items.0.iter().enumerate() {
            self.ts_index.insert(item.timestamp, index);
        }
    }

    /// Converts this record to `tipb::TopSqlRecord` (Go `record.toProto`).
    /// `keyspace_name` (field 4) stays empty (N11 API v1-only).
    // go: record.toProto L1
    pub(crate) fn to_proto(&self) -> tipb::TopSqlRecord {
        let mut pb = tipb::TopSqlRecord::new();
        pb.set_sql_digest(self.sql_digest.clone());
        pb.set_plan_digest(self.plan_digest.clone());
        pb.set_items(self.ts_items.to_proto());
        pb
    }
}

/// Sortable list of [`Record`] ordered by `total_cpu_time_ms` descending (Go `records`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Records(pub Vec<Record>);

impl Records {
    // go: records.Len L1
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    // go: records.Less L1
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn less(&self, i: usize, j: usize) -> bool {
        self.0[i].total_cpu_time_ms > self.0[j].total_cpu_time_ms
    }

    // go: records.Swap L1
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn swap(&mut self, i: usize, j: usize) {
        self.0.swap(i, j);
    }

    /// Returns the largest `n` records by `total_cpu_time_ms` and the evicted remainder
    /// (Go `records.topN`).
    // go: records.topN L1
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn top_n(mut self, n: usize) -> (Records, Records) {
        if self.0.len() <= n || n == 0 {
            return (self, Records(Vec::new()));
        }
        self.0
            .select_nth_unstable_by(n - 1, |a, b| b.total_cpu_time_ms.cmp(&a.total_cpu_time_ms));
        let evicted = self.0.split_off(n);
        (self, Records(evicted))
    }

    /// Converts all records to `Vec<tipb::TopSqlRecord>` (Go `records.toProto`).
    // go: records.toProto L1
    pub(crate) fn to_proto(&self) -> Vec<tipb::TopSqlRecord> {
        let mut pb = Vec::with_capacity(self.0.len());
        for r in &self.0 {
            pb.push(r.to_proto());
        }
        pb
    }

    // glue: sort helper matching Go sort.Sort(records)
    #[cfg(test)]
    pub(crate) fn sort_desc(&mut self) {
        self.0
            .sort_by_key(|a| std::cmp::Reverse(a.total_cpu_time_ms));
    }
}

/// Collecting window state held by `RemoteTopSqlReporter` (Go `collecting`).
pub(crate) struct Collecting {
    pub records: HashMap<Vec<u8>, Record>,
    pub evicted: HashMap<u64, HashSet<Vec<u8>>>,
    pub key_buf: Vec<u8>,
}

/// Creates an empty [`Collecting`] (Go `newCollecting`).
// go: newCollecting L1
pub(crate) fn new_collecting() -> Collecting {
    Collecting {
        records: HashMap::new(),
        evicted: HashMap::new(),
        key_buf: Vec::with_capacity(64),
    }
}

impl Collecting {
    /// Looks up or creates the [`Record`] for `(sql_digest, plan_digest)`.
    // go: collecting.getOrCreateRecord L1
    pub(crate) fn get_or_create_record(
        &mut self,
        sql_digest: &[u8],
        plan_digest: &[u8],
    ) -> &mut Record {
        let key = encode_key(&mut self.key_buf, sql_digest, plan_digest);
        self.records
            .entry(key)
            .or_insert_with(|| new_record(sql_digest, plan_digest))
    }

    /// Marks `(sql_digest, plan_digest)` as evicted at `timestamp`.
    // go: collecting.markAsEvicted L1
    pub(crate) fn mark_as_evicted(
        &mut self,
        timestamp: u64,
        sql_digest: &[u8],
        plan_digest: &[u8],
    ) {
        let key = encode_key(&mut self.key_buf, sql_digest, plan_digest);
        self.evicted.entry(timestamp).or_default().insert(key);
    }

    /// Reports whether `(sql_digest, plan_digest)` was evicted at `timestamp`.
    // go: collecting.hasEvicted L1
    pub(crate) fn has_evicted(
        &mut self,
        timestamp: u64,
        sql_digest: &[u8],
        plan_digest: &[u8],
    ) -> bool {
        let key = encode_key(&mut self.key_buf, sql_digest, plan_digest);
        self.evicted
            .get(&timestamp)
            .is_some_and(|set| set.contains(&key))
    }

    /// Appends evicted CPU time into the special `others` bucket, skipping `0ms`
    /// (Go `collecting.appendOthersCPUTime`, `datamodel.go:500`).
    // go: collecting.appendOthersCPUTime L1
    pub(crate) fn append_others_cpu_time(&mut self, timestamp: u64, total_cpu_time_ms: u32) {
        if total_cpu_time_ms == 0 {
            return;
        }
        let others = self
            .records
            .entry(KEY_OTHERS.to_vec())
            .or_insert_with(|| new_record(&[], &[]));
        others.append_cpu_time(timestamp, total_cpu_time_ms);
    }

    /// Appends an evicted `StatementStatsItem` into the special `others` bucket
    /// (Go `collecting.appendOthersStmtStatsItem`).
    // go: collecting.appendOthersStmtStatsItem L1
    pub(crate) fn append_others_stmt_stats_item(
        &mut self,
        timestamp: u64,
        item: StatementStatsItem,
    ) {
        let others = self
            .records
            .entry(KEY_OTHERS.to_vec())
            .or_insert_with(|| new_record(&[], &[]));
        others.append_stmt_stats_item(timestamp, item);
    }

    /// Merges an empty-plan record into the unique valid plan record when a `sql_digest` has
    /// exactly 2 records and one of them has an empty `plan_digest`
    /// (Go `collecting.removeInvalidPlanRecord`).
    // go: collecting.removeInvalidPlanRecord L1
    pub(crate) fn remove_invalid_plan_record(&mut self) {
        let mut sql_to_plans: HashMap<Vec<u8>, Vec<Vec<u8>>> =
            HashMap::with_capacity(self.records.len());
        for record in self.records.values() {
            sql_to_plans
                .entry(record.sql_digest.clone())
                .or_default()
                .push(record.plan_digest.clone());
        }
        for (sql_digest, plans) in sql_to_plans {
            if plans.len() != 2 {
                continue;
            }
            if !plans[0].is_empty() && !plans[1].is_empty() {
                continue;
            }
            let (valid_plan, empty_plan) = if !plans[0].is_empty() {
                (&plans[0], &plans[1])
            } else {
                (&plans[1], &plans[0])
            };
            let valid_key = encode_key(&mut self.key_buf, &sql_digest, valid_plan);
            let empty_key = encode_key(&mut self.key_buf, &sql_digest, empty_plan);
            if !self.records.contains_key(&valid_key) {
                continue;
            }
            if let Some(mut empty_rec) = self.records.remove(&empty_key)
                && let Some(valid_rec) = self.records.get_mut(&valid_key)
            {
                valid_rec.merge(&mut empty_rec);
            }
        }
    }

    /// Packs all records for reporting, removing `others` before `remove_invalid_plan_record`
    /// and appending `others` at the end (Go `collecting.getReportRecords`, `datamodel.go:556-570`).
    // go: collecting.getReportRecords L1
    pub(crate) fn get_report_records(&mut self) -> Records {
        let others = self.records.remove(KEY_OTHERS);
        self.remove_invalid_plan_record();

        let mut rs = Vec::with_capacity(self.records.len() + usize::from(others.is_some()));
        for (_, rec) in self.records.drain() {
            rs.push(rec);
        }
        if let Some(others_rec) = others {
            rs.push(others_rec);
        }
        Records(rs)
    }

    /// Swaps out all collected records and eviction sets, returning them in a new [`Collecting`]
    /// (Go `collecting.take`).
    // go: collecting.take L1
    pub(crate) fn take(&mut self) -> Collecting {
        Collecting {
            records: std::mem::take(&mut self.records),
            evicted: std::mem::take(&mut self.evicted),
            key_buf: Vec::with_capacity(64),
        }
    }
}

/// Sortable list of [`SqlCpuTimeRecord`] ordered by `cpu_time_ms` descending (Go `cpuRecords`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct CpuRecords(pub Vec<SqlCpuTimeRecord>);

impl CpuRecords {
    // go: cpuRecords.Len L1
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    // go: cpuRecords.Less L1
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn less(&self, i: usize, j: usize) -> bool {
        self.0[i].cpu_time_ms > self.0[j].cpu_time_ms
    }

    // go: cpuRecords.Swap L1
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn swap(&mut self, i: usize, j: usize) {
        self.0.swap(i, j);
    }

    /// Returns the largest `n` CPU records and the evicted remainder (Go `cpuRecords.topN`).
    // go: cpuRecords.topN L1
    pub(crate) fn top_n(mut self, n: usize) -> (CpuRecords, CpuRecords) {
        if self.0.len() <= n || n == 0 {
            return (self, CpuRecords(Vec::new()));
        }
        self.0
            .select_nth_unstable_by(n - 1, |a, b| b.cpu_time_ms.cmp(&a.cpu_time_ms));
        let evicted = self.0.split_off(n);
        (self, CpuRecords(evicted))
    }

    // glue: sort helper matching Go sort.Sort(cpuRecords)
    #[cfg(test)]
    pub(crate) fn sort_desc(&mut self) {
        self.0.sort_by_key(|a| std::cmp::Reverse(a.cpu_time_ms));
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SqlMetaEntry {
    pub normalized_sql: Vec<u8>,
    pub is_internal: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PlanMetaEntry {
    pub binary_normalized_plan: String,
    pub is_large: bool,
}

/// Number of shards per metadata table (power of two) for concurrent cold-key inserts.
pub(crate) const META_MAP_SHARDS: usize = 64;

// glue: fast FNV-1a shard selector hashing the full digest slice so keys differing anywhere
// (e.g. hex digests or formatted test keys) distribute uniformly across all 64 shards.
#[inline]
pub(crate) fn meta_shard_index(key: &[u8]) -> usize {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in key {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    (h as usize) & (META_MAP_SHARDS - 1)
}

type ShardMap<V> = HashMap<Arc<[u8]>, Arc<V>>;

struct DirtyShard<V> {
    /// When `Some`, always a strict superset of `MetaShard::read` (Go `sync.Map` invariant).
    map: Option<ShardMap<V>>,
    /// Misses served from `dirty` since last promotion to `read` (amortized O(1)).
    misses: usize,
}

/// One shard of a read-mostly concurrent map modeled after Go's `sync.Map`:
/// - Existing keys hit `read.load().contains_key(key)` with zero locks, zero shared atomic
///   writes (thread-local `ArcSwap` debt guard), and zero heap allocations.
/// - Cold keys insert into `dirty` under a per-shard mutex and promote into `read` once
///   `misses >= dirty.len()` (or immediately on the first entry in the shard).
/// - Both keys (`Arc<[u8]>`) and values (`Arc<V>`) are ref-counted so seeding `dirty` from
///   `read` never copies digest bytes or SQL/plan `String`s.
struct MetaShard<V> {
    read: ArcSwap<ShardMap<V>>,
    dirty: Mutex<DirtyShard<V>>,
}

struct MetaTable<V> {
    shards: [MetaShard<V>; META_MAP_SHARDS],
    len: AtomicI64,
}

impl<V> MetaTable<V> {
    // glue: fresh double-buffered table sharing one empty read map across all 64 shards
    fn new() -> Self {
        let empty = Arc::new(HashMap::new());
        let shards = std::array::from_fn(|_| MetaShard {
            read: ArcSwap::from(Arc::clone(&empty)),
            dirty: Mutex::new(DirtyShard {
                map: None,
                misses: 0,
            }),
        });
        Self {
            shards,
            len: AtomicI64::new(0),
        }
    }

    // glue: lock-free read fast path + sharded Go sync.Map-style dirty promotion on miss
    #[inline]
    fn load_or_store(&self, key: &[u8], make_val: impl FnOnce() -> V) -> bool {
        let shard = &self.shards[meta_shard_index(key)];
        if shard.read.load().contains_key(key) {
            return true;
        }
        self.load_or_store_slow(shard, key, make_val)
    }

    #[cold]
    // glue: slow path for keys not yet promoted into shard.read
    fn load_or_store_slow(
        &self,
        shard: &MetaShard<V>,
        key: &[u8],
        make_val: impl FnOnce() -> V,
    ) -> bool {
        let mut guard = shard.dirty.lock();
        let dirty = &mut *guard;
        if shard.read.load().contains_key(key) {
            return true;
        }
        if let Some(map) = dirty.map.as_mut() {
            if map.contains_key(key) {
                let map_len = map.len();
                dirty.misses += 1;
                if dirty.misses >= map_len {
                    let promoted = dirty.map.take().expect("checked Some above");
                    shard.read.store(Arc::new(promoted));
                    dirty.misses = 0;
                }
                return true;
            }
            map.insert(Arc::from(key), Arc::new(make_val()));
            self.len.fetch_add(1, Ordering::Relaxed);
            false
        } else {
            let read_guard = shard.read.load();
            let mut map = HashMap::with_capacity(read_guard.len() + 1);
            for (k, v) in read_guard.iter() {
                map.insert(Arc::clone(k), Arc::clone(v));
            }
            map.insert(Arc::from(key), Arc::new(make_val()));
            self.len.fetch_add(1, Ordering::Relaxed);
            if read_guard.is_empty() {
                shard.read.store(Arc::new(map));
                dirty.misses = 0;
            } else {
                dirty.map = Some(map);
                dirty.misses = 0;
            }
            false
        }
    }

    // glue: visits every entry across all shards without duplicates (used by toProto)
    fn for_each(&self, mut f: impl FnMut(&[u8], &V)) {
        for shard in &self.shards {
            let dirty = shard.dirty.lock();
            if let Some(map) = dirty.map.as_ref() {
                for (k, v) in map {
                    f(k, v);
                }
            } else {
                let read = shard.read.load();
                for (k, v) in read.iter() {
                    f(k, v);
                }
            }
        }
    }

    // glue: test lookup helper consistent across both read and dirty maps
    #[cfg(test)]
    fn get(&self, key: &[u8]) -> Option<V>
    where
        V: Clone,
    {
        let shard = &self.shards[meta_shard_index(key)];
        let dirty = shard.dirty.lock();
        if let Some(map) = dirty.map.as_ref() {
            map.get(key).map(|v| (**v).clone())
        } else {
            shard.read.load().get(key).map(|v| (**v).clone())
        }
    }
}

/// Double-buffered concurrent map storing `sql_digest -> (normalized_sql, is_internal)`
/// capped by `TopSQLMaxCollect` (Go `normalizedSQLMap`).
pub(crate) struct NormalizedSqlMap {
    data: ArcSwap<MetaTable<SqlMetaEntry>>,
}

/// Creates an empty [`NormalizedSqlMap`] (Go `newNormalizedSQLMap`).
// go: newNormalizedSQLMap L1
pub(crate) fn new_normalized_sql_map() -> NormalizedSqlMap {
    NormalizedSqlMap {
        data: ArcSwap::from_pointee(MetaTable::new()),
    }
}

impl NormalizedSqlMap {
    /// Registers `(sql_digest, normalized_sql, is_internal)` unless `MaxCollect` is reached
    /// (Go `normalizedSQLMap.register`). Allocates `Vec<u8>` only when inserting a new key.
    // go: normalizedSQLMap.register L1
    pub(crate) fn register(&self, sql_digest: &[u8], normalized_sql: &[u8], is_internal: bool) {
        let table = self.data.load();
        if table.len.load(Ordering::Relaxed)
            >= topsql_state::TopSQLMaxCollect.load(Ordering::Relaxed)
        {
            reporter_metrics().ignore_exceed_sql_counter.inc();
            return;
        }
        table.load_or_store(sql_digest, || SqlMetaEntry {
            normalized_sql: normalized_sql.to_vec(),
            is_internal,
        });
    }

    /// Swaps out the underlying table and length into a new [`NormalizedSqlMap`]
    /// (Go `normalizedSQLMap.take`).
    // go: normalizedSQLMap.take L1
    pub(crate) fn take(&self) -> NormalizedSqlMap {
        let old_table = self.data.swap(Arc::new(MetaTable::new()));
        NormalizedSqlMap {
            data: ArcSwap::from(old_table),
        }
    }

    /// Converts all entries to `Vec<SqlMetaItem>` (Go `normalizedSQLMap.toProto`).
    /// `keyspace_name` (field 4) stays empty (N11 API v1-only).
    // go: normalizedSQLMap.toProto L1
    pub(crate) fn to_proto(&self) -> Vec<SqlMetaItem> {
        let table = self.data.load();
        let cap = usize::try_from(table.len.load(Ordering::Relaxed)).unwrap_or(0);
        let mut metas = Vec::with_capacity(cap);
        table.for_each(|digest, meta| {
            metas.push(SqlMetaItem {
                sql_digest: digest.to_vec(),
                normalized_sql: meta.normalized_sql.clone(),
                is_internal_sql: meta.is_internal,
                keyspace_name: Vec::new(),
            });
        });
        metas
    }

    // glue: length accessor for unit tests
    #[cfg(test)]
    pub(crate) fn len(&self) -> i64 {
        self.data.load().len.load(Ordering::Relaxed)
    }

    // glue: lookup helper for unit tests
    #[cfg(test)]
    pub(crate) fn get(&self, sql_digest: &[u8]) -> Option<SqlMetaEntry> {
        self.data.load().get(sql_digest)
    }
}

/// Double-buffered concurrent map storing `plan_digest -> (binary_normalized_plan, is_large)`
/// capped by `TopSQLMaxCollect` (Go `normalizedPlanMap`).
pub(crate) struct NormalizedPlanMap {
    data: ArcSwap<MetaTable<PlanMetaEntry>>,
}

/// Creates an empty [`NormalizedPlanMap`] (Go `newNormalizedPlanMap`).
// go: newNormalizedPlanMap L1
pub(crate) fn new_normalized_plan_map() -> NormalizedPlanMap {
    NormalizedPlanMap {
        data: ArcSwap::from_pointee(MetaTable::new()),
    }
}

impl NormalizedPlanMap {
    /// Registers `(plan_digest, binary_normalized_plan, is_large)` unless `MaxCollect` is
    /// reached (Go `normalizedPlanMap.register`). Allocates `String` only when inserting a new key.
    // go: normalizedPlanMap.register L1
    pub(crate) fn register(
        &self,
        plan_digest: &[u8],
        binary_normalized_plan: &str,
        is_large: bool,
    ) {
        let table = self.data.load();
        if table.len.load(Ordering::Relaxed)
            >= topsql_state::TopSQLMaxCollect.load(Ordering::Relaxed)
        {
            reporter_metrics().ignore_exceed_plan_counter.inc();
            return;
        }
        table.load_or_store(plan_digest, || PlanMetaEntry {
            binary_normalized_plan: binary_normalized_plan.to_owned(),
            is_large,
        });
    }

    /// Swaps out the underlying table and length into a new [`NormalizedPlanMap`]
    /// (Go `normalizedPlanMap.take`).
    // go: normalizedPlanMap.take L1
    pub(crate) fn take(&self) -> NormalizedPlanMap {
        let old_table = self.data.swap(Arc::new(MetaTable::new()));
        NormalizedPlanMap {
            data: ArcSwap::from(old_table),
        }
    }

    /// Converts all entries to `Vec<tipb::PlanMeta>`, compressing large plans via `compress_plan`
    /// and decoding normal plans via `decode_plan` (Go `normalizedPlanMap.toProto`).
    /// `keyspace_name` (field 4) stays empty (N11 API v1-only).
    // go: normalizedPlanMap.toProto L1
    pub(crate) fn to_proto(
        &self,
        decode_plan: &PlanBinaryDecodeFunc,
        compress_plan: &PlanBinaryCompressFunc,
    ) -> Vec<tipb::PlanMeta> {
        let table = self.data.load();
        let cap = usize::try_from(table.len.load(Ordering::Relaxed)).unwrap_or(0);
        let mut metas = Vec::with_capacity(cap);
        table.for_each(|digest, original_meta| {
            let mut pb = tipb::PlanMeta::new();
            pb.set_plan_digest(digest.to_vec());
            if original_meta.is_large {
                pb.set_encoded_normalized_plan(compress_plan(
                    original_meta.binary_normalized_plan.as_bytes(),
                ));
            } else {
                match decode_plan(&original_meta.binary_normalized_plan) {
                    Ok(decoded) => pb.set_normalized_plan(decoded),
                    Err(err) => {
                        tidb_base::log_warn!(
                            "decode plan failed",
                            "category" => "top-sql",
                            "error" => err.as_str(),
                        );
                        return;
                    }
                }
            }
            metas.push(pb);
        });
        metas
    }

    // glue: length accessor for unit tests
    #[cfg(test)]
    pub(crate) fn len(&self) -> i64 {
        self.data.load().len.load(Ordering::Relaxed)
    }

    // glue: lookup helper for unit tests
    #[cfg(test)]
    pub(crate) fn get(&self, plan_digest: &[u8]) -> Option<PlanMetaEntry> {
        self.data.load().get(plan_digest)
    }
}

/// Concatenates `sql_digest` and `plan_digest` into a map key reusing `buf` (Go `encodeKey`).
// go: encodeKey L1
pub(crate) fn encode_key(buf: &mut Vec<u8>, sql_digest: &[u8], plan_digest: &[u8]) -> Vec<u8> {
    buf.clear();
    buf.extend_from_slice(sql_digest);
    buf.extend_from_slice(plan_digest);
    buf.clone()
}
