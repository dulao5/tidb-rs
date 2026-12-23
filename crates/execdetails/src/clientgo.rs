//! go-dep-file: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb util/execdetails.go, util/misc.go
//!
//! The client-go `util` execution-detail types that `pkg/util/execdetails` embeds and
//! prints (L1 port of the dependency, only what TiDB's execdetails uses). They carry what
//! the storage client measured; tidb-rs's client (client-rust, ADR 0007 / L3) fills them in
//! D07.1/D07.2, the slow log, `EXPLAIN ANALYZE` and the statement summary print them with
//! these exact formats.
//!
//! Mapping:
//! - `time.Duration` is `i64` nanoseconds ([`Duration`]).
//! - The `Mu struct { sync.Mutex; ... }` of [`CommitDetails`] and [`LockKeysDetails`] is a
//!   plain field: Go locks it inside `String` / `MergeReqDetails`; in Rust the owner that
//!   shares a detail between tasks wraps it in a mutex (M-SYNC), and `&mut self` / `&self`
//!   give the same exclusion.
//! - `atomic.AddInt64` in `Merge` is a plain `+=` under `&mut self` (Go's wrap-around is
//!   reproduced with wrapping arithmetic).
//! - `*TimeDetail` / `*ScanDetail` / `*WriteDetail` in [`TiKVExecDetails`] are shared,
//!   read-only pointers: `Option<Arc<..>>`.
//! - `RUDetails.Update` (TiFlash RU consumption, kvproto `resource_manager.Consumption`) is
//!   not ported with `MergeTiFlashRUConsumption` (block spec §4).
//! - [`RUDetails`]'s `*uatomic.Float64` / `*uatomic.Duration` are plain values; `Clone` is a
//!   deep copy, as Go's.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use tidb_base::gostd::strconv::format_float;
use tidb_base::gostd::time::{Duration, duration_string};

/// `TiKVExecDetails` contains detailed information about TiKV execution.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TiKVExecDetails {
    pub time_detail: Option<Arc<TimeDetail>>,
    pub scan_detail: Option<Arc<ScanDetail>>,
    pub write_detail: Option<Arc<WriteDetail>>,
}

impl TiKVExecDetails {
    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.TiKVExecDetails.String L1
    pub fn string(&self) -> String {
        let mut buf = String::with_capacity(16);
        if let Some(td) = &self.time_detail {
            buf.push_str(&td.string());
        }
        if let Some(sd) = &self.scan_detail {
            if !buf.is_empty() {
                buf.push_str(", ");
            }
            buf.push_str(&sd.string());
        }
        if let Some(wd) = &self.write_detail {
            if !buf.is_empty() {
                buf.push_str(", ");
            }
            buf.push_str(&wd.string());
        }
        buf
    }
}

/// `ReqDetailInfo` contains diagnose information about `TiKVExecDetails`, region, store and
/// backoff.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ReqDetailInfo {
    pub req_total_time: Duration,
    pub region: u64,
    pub store_addr: String,
    pub exec_details: TiKVExecDetails,
}

/// `CommitTSLagDetails` contain the detail when the commit timestamp from PD lags the
/// expected ts set by `SetCommitWaitUntilTSO`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CommitTSLagDetails {
    pub wait_time: Duration,
    pub backoff_cnt: i64,
    pub first_lag_ts: u64,
    pub wait_until_ts: u64,
}

impl CommitTSLagDetails {
    /// `Merge` merges CommitTSLagDetails with another one.
    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.CommitTSLagDetails.Merge L1
    pub fn merge(&mut self, other: Option<&CommitTSLagDetails>) {
        let Some(other) = other else { return };
        if other.first_lag_ts == 0 {
            // other.FirstLagTS <= 0 indicates no lag happen, do not need to merge the new details.
            return;
        }
        self.wait_time = self.wait_time.wrapping_add(other.wait_time);
        self.backoff_cnt = self.backoff_cnt.wrapping_add(other.backoff_cnt);
        // For sample, we use the last lag timestamps after merge
        self.first_lag_ts = other.first_lag_ts;
        self.wait_until_ts = other.wait_until_ts;
    }
}

/// The `Mu` part of [`CommitDetails`] (Go: guarded by `Mu.Mutex`).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct CommitDetailsMu {
    /// The total backoff time used in both the prewrite and commit phases.
    pub commit_backoff_time: i64,
    pub prewrite_backoff_types: Vec<String>,
    pub commit_backoff_types: Vec<String>,
    /// The prewrite requests are executed concurrently so the slowest request information
    /// would be recorded.
    pub slowest_prewrite: ReqDetailInfo,
    /// It's recorded only when the commit mode is 2pc.
    pub commit_primary: ReqDetailInfo,
}

/// `CommitDetails` contains commit detail information.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct CommitDetails {
    pub get_commit_ts_time: Duration,
    pub get_latest_ts_time: Duration,
    pub lag_details: CommitTSLagDetails,
    pub prewrite_time: Duration,
    pub wait_prewrite_binlog_time: Duration,
    pub commit_time: Duration,
    pub local_latch_time: Duration,
    pub mu: CommitDetailsMu,
    pub write_keys: i64,
    pub write_size: i64,
    pub prewrite_region_num: i32,
    pub txn_retry: i64,
    pub resolve_lock: ResolveLockDetail,
    pub prewrite_req_num: i64,
}

impl CommitDetails {
    /// `Merge` merges commit details into itself.
    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.CommitDetails.Merge L1
    pub fn merge(&mut self, other: &CommitDetails) {
        self.get_commit_ts_time = self
            .get_commit_ts_time
            .wrapping_add(other.get_commit_ts_time);
        self.get_latest_ts_time = self
            .get_latest_ts_time
            .wrapping_add(other.get_latest_ts_time);
        self.prewrite_time = self.prewrite_time.wrapping_add(other.prewrite_time);
        self.lag_details.merge(Some(&other.lag_details));
        self.wait_prewrite_binlog_time = self
            .wait_prewrite_binlog_time
            .wrapping_add(other.wait_prewrite_binlog_time);
        self.commit_time = self.commit_time.wrapping_add(other.commit_time);
        self.local_latch_time = self.local_latch_time.wrapping_add(other.local_latch_time);
        self.resolve_lock.resolve_lock_time = self
            .resolve_lock
            .resolve_lock_time
            .wrapping_add(other.resolve_lock.resolve_lock_time);
        self.write_keys = self.write_keys.wrapping_add(other.write_keys);
        self.write_size = self.write_size.wrapping_add(other.write_size);
        self.prewrite_region_num = self
            .prewrite_region_num
            .wrapping_add(other.prewrite_region_num);
        self.txn_retry = self.txn_retry.wrapping_add(other.txn_retry);
        self.mu.commit_backoff_time = self
            .mu
            .commit_backoff_time
            .wrapping_add(other.mu.commit_backoff_time);

        self.mu
            .prewrite_backoff_types
            .extend_from_slice(&other.mu.prewrite_backoff_types);
        if self.mu.slowest_prewrite.req_total_time < other.mu.slowest_prewrite.req_total_time {
            self.mu.slowest_prewrite = other.mu.slowest_prewrite.clone();
        }

        self.mu
            .commit_backoff_types
            .extend_from_slice(&other.mu.commit_backoff_types);
        if self.mu.commit_primary.req_total_time < other.mu.commit_primary.req_total_time {
            self.mu.commit_primary = other.mu.commit_primary.clone();
        }
    }

    /// `Clone` returns a deep copy of itself. `PrewriteReqNum` is not copied (as in Go).
    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.CommitDetails.Clone L1
    pub fn clone_details(&self) -> CommitDetails {
        CommitDetails {
            get_commit_ts_time: self.get_commit_ts_time,
            get_latest_ts_time: self.get_latest_ts_time,
            lag_details: self.lag_details,
            prewrite_time: self.prewrite_time,
            wait_prewrite_binlog_time: self.wait_prewrite_binlog_time,
            commit_time: self.commit_time,
            local_latch_time: self.local_latch_time,
            write_keys: self.write_keys,
            write_size: self.write_size,
            prewrite_region_num: self.prewrite_region_num,
            txn_retry: self.txn_retry,
            resolve_lock: self.resolve_lock,
            mu: CommitDetailsMu {
                commit_backoff_time: self.mu.commit_backoff_time,
                prewrite_backoff_types: self.mu.prewrite_backoff_types.clone(),
                commit_backoff_types: self.mu.commit_backoff_types.clone(),
                slowest_prewrite: self.mu.slowest_prewrite.clone(),
                commit_primary: self.mu.commit_primary.clone(),
            },
            prewrite_req_num: 0,
        }
    }
}

/// The `Mu` part of [`LockKeysDetails`] (Go: guarded by `Mu.Mutex`).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct LockKeysDetailsMu {
    pub backoff_types: Vec<String>,
    pub slowest_req_total_time: Duration,
    pub slowest_region: u64,
    pub slowest_store_addr: String,
    pub slowest_exec_details: TiKVExecDetails,
}

/// `LockKeysDetails` contains pessimistic lock keys detail information.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct LockKeysDetails {
    pub total_time: Duration,
    pub region_num: i32,
    pub lock_keys: i32,
    pub aggressive_lock_new_count: i64,
    pub aggressive_lock_derived_count: i64,
    pub locked_with_conflict_count: i64,
    pub resolve_lock: ResolveLockDetail,
    pub backoff_time: i64,
    pub mu: LockKeysDetailsMu,
    pub lock_rpc_time: i64,
    pub lock_rpc_count: i64,
    pub retry_count: i64,
}

impl LockKeysDetails {
    /// `Merge` merges lock keys execution details into self.
    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.LockKeysDetails.Merge L1
    pub fn merge(&mut self, lock_key: &LockKeysDetails) {
        self.total_time = self.total_time.wrapping_add(lock_key.total_time);
        self.region_num = self.region_num.wrapping_add(lock_key.region_num);
        self.lock_keys = self.lock_keys.wrapping_add(lock_key.lock_keys);
        self.aggressive_lock_new_count = self
            .aggressive_lock_new_count
            .wrapping_add(lock_key.aggressive_lock_new_count);
        self.aggressive_lock_derived_count = self
            .aggressive_lock_derived_count
            .wrapping_add(lock_key.aggressive_lock_derived_count);
        self.locked_with_conflict_count = self
            .locked_with_conflict_count
            .wrapping_add(lock_key.locked_with_conflict_count);
        self.resolve_lock.resolve_lock_time = self
            .resolve_lock
            .resolve_lock_time
            .wrapping_add(lock_key.resolve_lock.resolve_lock_time);
        self.backoff_time = self.backoff_time.wrapping_add(lock_key.backoff_time);
        self.lock_rpc_time = self.lock_rpc_time.wrapping_add(lock_key.lock_rpc_time);
        self.lock_rpc_count = self.lock_rpc_count.wrapping_add(lock_key.lock_rpc_count);
        self.mu
            .backoff_types
            .extend_from_slice(&lock_key.mu.backoff_types);
        self.retry_count = self.retry_count.wrapping_add(1);
        if self.mu.slowest_req_total_time < lock_key.mu.slowest_req_total_time {
            self.mu.slowest_req_total_time = lock_key.mu.slowest_req_total_time;
            self.mu.slowest_region = lock_key.mu.slowest_region;
            self.mu.slowest_store_addr = lock_key.mu.slowest_store_addr.clone();
            self.mu.slowest_exec_details = lock_key.mu.slowest_exec_details.clone();
        }
    }

    /// `Clone` returns a deep copy of itself.
    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.LockKeysDetails.Clone L1
    pub fn clone_details(&self) -> LockKeysDetails {
        self.clone()
    }
}

/// `FormatDuration` uses to format duration, this function will prune precision before
/// format duration (the same as `execdetails.FormatDuration`).
// go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.FormatDuration L1
pub fn format_duration(d: Duration) -> String {
    crate::execdetails::format_duration(d)
}

/// `ScanDetail` contains coprocessor scan detail information.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ScanDetail {
    /// TotalKeys is the approximate number of MVCC keys meet during scanning.
    pub total_keys: i64,
    /// ProcessedKeys is the number of user keys scanned from the storage.
    pub processed_keys: i64,
    /// Number of bytes of user key-value pairs scanned from the storage.
    pub processed_keys_size: i64,
    pub rocksdb_delete_skipped_count: u64,
    pub rocksdb_key_skipped_count: u64,
    pub rocksdb_block_cache_hit_count: u64,
    pub rocksdb_block_read_count: u64,
    pub rocksdb_block_read_byte: u64,
    pub rocksdb_block_read_duration: Duration,
    pub get_snapshot_duration: Duration,
}

impl ScanDetail {
    /// `Merge` merges scan detail execution details into self.
    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.ScanDetail.Merge L1
    pub fn merge(&mut self, scan_detail: &ScanDetail) {
        self.total_keys = self.total_keys.wrapping_add(scan_detail.total_keys);
        self.processed_keys = self.processed_keys.wrapping_add(scan_detail.processed_keys);
        self.processed_keys_size = self
            .processed_keys_size
            .wrapping_add(scan_detail.processed_keys_size);
        self.rocksdb_delete_skipped_count = self
            .rocksdb_delete_skipped_count
            .wrapping_add(scan_detail.rocksdb_delete_skipped_count);
        self.rocksdb_key_skipped_count = self
            .rocksdb_key_skipped_count
            .wrapping_add(scan_detail.rocksdb_key_skipped_count);
        self.rocksdb_block_cache_hit_count = self
            .rocksdb_block_cache_hit_count
            .wrapping_add(scan_detail.rocksdb_block_cache_hit_count);
        self.rocksdb_block_read_count = self
            .rocksdb_block_read_count
            .wrapping_add(scan_detail.rocksdb_block_read_count);
        self.rocksdb_block_read_byte = self
            .rocksdb_block_read_byte
            .wrapping_add(scan_detail.rocksdb_block_read_byte);
        self.rocksdb_block_read_duration = self
            .rocksdb_block_read_duration
            .wrapping_add(scan_detail.rocksdb_block_read_duration);
        self.get_snapshot_duration = self
            .get_snapshot_duration
            .wrapping_add(scan_detail.get_snapshot_duration);
    }

    /// `String` implements the fmt.Stringer interface (a nil detail prints "").
    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.ScanDetail.String L1
    pub fn string(&self) -> String {
        if *self == ScanDetail::default() {
            return String::new();
        }
        let mut buf = String::with_capacity(16);
        buf.push_str("scan_detail: {");
        if self.processed_keys > 0 {
            buf.push_str("total_process_keys: ");
            buf.push_str(&self.processed_keys.to_string());
            buf.push_str(", ");
        }
        if self.processed_keys_size > 0 {
            buf.push_str("total_process_keys_size: ");
            buf.push_str(&self.processed_keys_size.to_string());
            buf.push_str(", ");
        }
        if self.total_keys > 0 {
            buf.push_str("total_keys: ");
            buf.push_str(&self.total_keys.to_string());
            buf.push_str(", ");
        }
        if self.get_snapshot_duration > 0 {
            buf.push_str("get_snapshot_time: ");
            buf.push_str(&format_duration(self.get_snapshot_duration));
            buf.push_str(", ");
        }
        buf.push_str("rocksdb: {");
        if self.rocksdb_delete_skipped_count > 0 {
            buf.push_str("delete_skipped_count: ");
            buf.push_str(&self.rocksdb_delete_skipped_count.to_string());
            buf.push_str(", ");
        }
        if self.rocksdb_key_skipped_count > 0 {
            buf.push_str("key_skipped_count: ");
            buf.push_str(&self.rocksdb_key_skipped_count.to_string());
            buf.push_str(", ");
        }
        buf.push_str("block: {");
        if self.rocksdb_block_cache_hit_count > 0 {
            buf.push_str("cache_hit_count: ");
            buf.push_str(&self.rocksdb_block_cache_hit_count.to_string());
            buf.push_str(", ");
        }
        if self.rocksdb_block_read_count > 0 {
            buf.push_str("read_count: ");
            buf.push_str(&self.rocksdb_block_read_count.to_string());
            buf.push_str(", ");
        }
        if self.rocksdb_block_read_byte > 0 {
            buf.push_str("read_byte: ");
            buf.push_str(&format_bytes(self.rocksdb_block_read_byte as i64));
            buf.push_str(", ");
        }
        if self.rocksdb_block_read_duration > 0 {
            buf.push_str("read_time: ");
            buf.push_str(&format_duration(self.rocksdb_block_read_duration));
        }
        if buf.as_bytes()[buf.len() - 2] == b',' {
            buf.truncate(buf.len() - 2);
        }
        buf.push_str("}}}");
        buf
    }
}

/// `WriteDetail` contains the detailed time breakdown of a write operation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WriteDetail {
    pub store_batch_wait_duration: Duration,
    pub propose_send_wait_duration: Duration,
    pub persist_log_duration: Duration,
    pub raft_db_write_leader_wait_duration: Duration,
    pub raft_db_sync_log_duration: Duration,
    pub raft_db_write_memtable_duration: Duration,
    pub commit_log_duration: Duration,
    pub apply_batch_wait_duration: Duration,
    pub apply_log_duration: Duration,
    pub apply_mutex_lock_duration: Duration,
    pub apply_write_leader_wait_duration: Duration,
    pub apply_write_wal_duration: Duration,
    pub apply_write_memtable_duration: Duration,
}

impl WriteDetail {
    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.WriteDetail.String L1
    pub fn string(&self) -> String {
        if *self == WriteDetail::default() {
            return String::new();
        }
        let f = format_duration;
        let mut buf = String::with_capacity(64);
        buf.push_str("write_detail: {");
        buf.push_str("store_batch_wait: ");
        buf.push_str(&f(self.store_batch_wait_duration));
        buf.push_str(", propose_send_wait: ");
        buf.push_str(&f(self.propose_send_wait_duration));
        buf.push_str(", persist_log: {total: ");
        buf.push_str(&f(self.persist_log_duration));
        buf.push_str(", write_leader_wait: ");
        buf.push_str(&f(self.raft_db_write_leader_wait_duration));
        buf.push_str(", sync_log: ");
        buf.push_str(&f(self.raft_db_sync_log_duration));
        buf.push_str(", write_memtable: ");
        buf.push_str(&f(self.raft_db_write_memtable_duration));
        buf.push_str("}, commit_log: ");
        buf.push_str(&f(self.commit_log_duration));
        buf.push_str(", apply_batch_wait: ");
        buf.push_str(&f(self.apply_batch_wait_duration));
        buf.push_str(", apply: {total:");
        buf.push_str(&f(self.apply_log_duration));
        buf.push_str(", mutex_lock: ");
        buf.push_str(&f(self.apply_mutex_lock_duration));
        buf.push_str(", write_leader_wait: ");
        buf.push_str(&f(self.apply_write_leader_wait_duration));
        buf.push_str(", write_wal: ");
        buf.push_str(&f(self.apply_write_wal_duration));
        buf.push_str(", write_memtable: ");
        buf.push_str(&f(self.apply_write_memtable_duration));
        buf.push_str("}}");
        buf
    }
}

/// `TimeDetail` contains coprocessor time detail information.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TimeDetail {
    /// Off-cpu and on-cpu wall time elapsed to actually process the request payload.
    pub process_time: Duration,
    /// Time elapsed when a coprocessor task yields itself.
    pub suspend_time: Duration,
    /// Off-cpu wall time elapsed in TiKV side.
    pub wait_time: Duration,
    /// KvReadWallTime is the time used in KV Scan/Get.
    pub kv_read_wall_time: Duration,
    /// TotalRPCWallTime is Total wall clock time spent on this RPC in TiKV.
    pub total_rpc_wall_time: Duration,
}

impl TimeDetail {
    /// `String` implements the fmt.Stringer interface.
    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.TimeDetail.String L1
    pub fn string(&self) -> String {
        let mut buf = String::with_capacity(16);
        let items = [
            (self.process_time, "total_process_time: "),
            (self.suspend_time, "total_suspend_time: "),
            (self.wait_time, "total_wait_time: "),
            (self.kv_read_wall_time, "total_kv_read_wall_time: "),
            (self.total_rpc_wall_time, "tikv_wall_time: "),
        ];
        for (d, label) in items {
            if d > 0 {
                if !buf.is_empty() {
                    buf.push_str(", ");
                }
                buf.push_str(label);
                buf.push_str(&format_duration(d));
            }
        }
        if buf.is_empty() {
            return String::new();
        }
        format!("time_detail: {{{buf}}}")
    }

    /// `Merge` merges the time detail into itself.
    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.TimeDetail.Merge L1
    pub fn merge(&mut self, detail: Option<&TimeDetail>) {
        if let Some(d) = detail {
            self.process_time = self.process_time.wrapping_add(d.process_time);
            self.suspend_time = self.suspend_time.wrapping_add(d.suspend_time);
            self.wait_time = self.wait_time.wrapping_add(d.wait_time);
            self.kv_read_wall_time = self.kv_read_wall_time.wrapping_add(d.kv_read_wall_time);
            self.total_rpc_wall_time = self.total_rpc_wall_time.wrapping_add(d.total_rpc_wall_time);
        }
    }
}

/// `RPCRuntimeStats` indicates the RPC request count and consume time
/// (`client-go` `locate.RPCRuntimeStats`, `internal/locate/region_request.go:151-156`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RPCRuntimeStats {
    pub cmd: String,
    pub count: u32,
    pub consume: Duration,
}

/// `RequestErrorStats` records request error (region error label and RPC error) counts
/// (`client-go` `locate.RequestErrorStats`, `internal/locate/region_request.go:136-141`).
///
/// Uses `BTreeMap` for deterministic output ordering (`M-MAPORDER`, D12.12 §9.2 item 5).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RequestErrorStats {
    pub err_stats: BTreeMap<String, usize>,
    pub other_err_cnt: usize,
}

impl RequestErrorStats {
    /// Records an error label, checking `err_stats.len() < 16` first (matching `client-go`
    /// `RequestErrorStats.RecordRPCErrorStats`, `internal/locate/region_request.go:195-200`):
    /// once 16 distinct keys exist, every subsequent error increments `other_err_cnt`.
    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.RequestErrorStats.RecordRPCErrorStats L1
    pub fn record_rpc_error_stats(&mut self, err_label: &str) {
        if self.err_stats.len() < 16 {
            *self.err_stats.entry(err_label.to_owned()).or_insert(0) += 1;
        } else {
            self.other_err_cnt += 1;
        }
    }

    /// Merges `other`'s error counts into `self`.
    // glue: RequestErrorStats merge helper used by RegionRequestRuntimeStats::merge
    pub fn merge(&mut self, other: &RequestErrorStats) {
        for (err, &cnt) in &other.err_stats {
            *self.err_stats.entry(err.clone()).or_insert(0) += cnt;
        }
        self.other_err_cnt += other.other_err_cnt;
    }

    /// Formats error counts (`"{err1:1, err2:2, other_error:1}"`, or `""` when empty).
    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.RequestErrorStats.String L1 [M-MAPORDER]
    pub fn string(&self) -> String {
        if self.err_stats.is_empty() {
            return String::new();
        }
        let mut buf = String::from("{");
        for (err, &cnt) in &self.err_stats {
            if buf.len() > 2 {
                buf.push_str(", ");
            }
            buf.push_str(err);
            buf.push(':');
            buf.push_str(&cnt.to_string());
        }
        if self.other_err_cnt > 0 {
            buf.push_str(", other_error:");
            buf.push_str(&self.other_err_cnt.to_string());
        }
        buf.push('}');
        buf
    }
}

/// `RegionRequestRuntimeStats` records RPC request counts, durations, and error counts
/// (`client-go` `locate.RegionRequestRuntimeStats`, `internal/locate/region_request.go:129-302`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RegionRequestRuntimeStats {
    pub rpc_stats_list: Vec<RPCRuntimeStats>,
    pub error_stats: RequestErrorStats,
}

impl RegionRequestRuntimeStats {
    /// Creates an empty [`RegionRequestRuntimeStats`].
    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.NewRegionRequestRuntimeStats L1
    pub fn new() -> Self {
        Self::default()
    }

    /// Records one RPC attempt of command `cmd` taking `d` nanoseconds.
    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.RegionRequestRuntimeStats.RecordRPCRuntimeStats L1
    pub fn record_rpc_runtime_stats(&mut self, cmd: &str, d: Duration) {
        for stat in &mut self.rpc_stats_list {
            if stat.cmd == cmd {
                stat.count = stat.count.saturating_add(1);
                stat.consume = stat.consume.wrapping_add(d);
                return;
            }
        }
        self.rpc_stats_list.push(RPCRuntimeStats {
            cmd: cmd.to_owned(),
            count: 1,
            consume: d,
        });
    }

    /// Returns the total RPC count for `cmd`.
    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.RegionRequestRuntimeStats.GetCmdRPCCount L1
    pub fn get_cmd_rpc_count(&self, cmd: &str) -> u32 {
        self.rpc_stats_list
            .iter()
            .find(|s| s.cmd == cmd)
            .map_or(0, |s| s.count)
    }

    /// Merges `other` into `self`.
    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.RegionRequestRuntimeStats.Merge L1
    pub fn merge(&mut self, other: &RegionRequestRuntimeStats) {
        for stat in &other.rpc_stats_list {
            if let Some(existing) = self.rpc_stats_list.iter_mut().find(|s| s.cmd == stat.cmd) {
                existing.count = existing.count.saturating_add(stat.count);
                existing.consume = existing.consume.wrapping_add(stat.consume);
            } else {
                self.rpc_stats_list.push(stat.clone());
            }
        }
        if !other.error_stats.err_stats.is_empty() || other.error_stats.other_err_cnt > 0 {
            self.error_stats.merge(&other.error_stats);
        }
    }

    /// Formats RPC counts, durations, and error counts (`Get:{num_rpc:1, total_time:324.3µs}`).
    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.RegionRequestRuntimeStats.String L1
    pub fn string(&self) -> String {
        let mut buf = String::new();
        for stat in &self.rpc_stats_list {
            if !buf.is_empty() {
                buf.push(',');
            }
            buf.push_str(&stat.cmd);
            buf.push_str(":{num_rpc:");
            buf.push_str(&stat.count.to_string());
            buf.push_str(", total_time:");
            buf.push_str(&format_duration(stat.consume));
            buf.push('}');
        }
        let err_str = self.error_stats.string();
        if !err_str.is_empty() {
            buf.push_str(", rpc_errors:");
            buf.push_str(&err_str);
        }
        buf
    }
}

#[derive(Clone, Debug, Default)]
struct SnapshotStatsInner {
    rpc_stats: Option<RegionRequestRuntimeStats>,
    backoff_sleep_ms: BTreeMap<String, usize>,
    backoff_times: BTreeMap<String, usize>,
    scan_detail: ScanDetail,
    resolve_lock_detail: ResolveLockDetail,
}

/// `SnapshotRuntimeStats` records the runtime stats of a KV snapshot
/// (`client-go` `txnsnapshot.SnapshotRuntimeStats`, `txnkv/txnsnapshot/snapshot.go:1274-1382`).
///
/// Accumulates TiKV `TimeDetail`, `ScanDetail`, `RegionRequestRuntimeStats` (RPC counts,
/// durations, and error counts), per-type backoff counts/sleeps, and `ResolveLockDetail`.
/// [`Clone`] returns a deep copy of the current counters, matching Go's
/// `SnapshotRuntimeStats.Clone()`.
#[derive(Debug, Default)]
pub struct SnapshotRuntimeStats {
    process_time: AtomicI64,
    suspend_time: AtomicI64,
    wait_time: AtomicI64,
    kv_read_wall_time: AtomicI64,
    total_rpc_wall_time: AtomicI64,
    inner: Mutex<SnapshotStatsInner>,
}

impl Clone for SnapshotRuntimeStats {
    // glue: deep-copy Clone delegating to clone_snapshot
    fn clone(&self) -> Self {
        self.clone_snapshot()
    }
}

impl SnapshotRuntimeStats {
    /// Creates an empty [`SnapshotRuntimeStats`].
    // glue: constructor
    pub fn new() -> Self {
        Self::default()
    }

    /// Deep-copies all accumulated counters (`SnapshotRuntimeStats.Clone`).
    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.SnapshotRuntimeStats.Clone L1
    pub fn clone_snapshot(&self) -> Self {
        let td = self.get_time_detail();
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner()).clone();
        Self {
            process_time: AtomicI64::new(td.process_time),
            suspend_time: AtomicI64::new(td.suspend_time),
            wait_time: AtomicI64::new(td.wait_time),
            kv_read_wall_time: AtomicI64::new(td.kv_read_wall_time),
            total_rpc_wall_time: AtomicI64::new(td.total_rpc_wall_time),
            inner: Mutex::new(inner),
        }
    }

    /// Atomically adds `td` into this snapshot's `TimeDetail` counters.
    // glue: atomic TimeDetail merge into SnapshotRuntimeStats
    pub fn record_time_detail(&self, td: TimeDetail) {
        if td.process_time != 0 {
            self.process_time
                .fetch_add(td.process_time, Ordering::Relaxed);
        }
        if td.suspend_time != 0 {
            self.suspend_time
                .fetch_add(td.suspend_time, Ordering::Relaxed);
        }
        if td.wait_time != 0 {
            self.wait_time.fetch_add(td.wait_time, Ordering::Relaxed);
        }
        if td.kv_read_wall_time != 0 {
            self.kv_read_wall_time
                .fetch_add(td.kv_read_wall_time, Ordering::Relaxed);
        }
        if td.total_rpc_wall_time != 0 {
            self.total_rpc_wall_time
                .fetch_add(td.total_rpc_wall_time, Ordering::Relaxed);
        }
    }

    /// Merges `sd` into this snapshot's `ScanDetail` counters.
    // glue: ScanDetail merge into SnapshotRuntimeStats
    pub fn record_scan_detail(&self, sd: ScanDetail) {
        if sd == ScanDetail::default() {
            return;
        }
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .scan_detail
            .merge(&sd);
    }

    /// Merges `other`'s `RegionRequestRuntimeStats` into this snapshot's `rpc_stats`.
    // glue: RegionRequestRuntimeStats merge into SnapshotRuntimeStats
    pub fn record_rpc_stats(&self, other: &RegionRequestRuntimeStats) {
        if other.rpc_stats_list.is_empty()
            && other.error_stats.err_stats.is_empty()
            && other.error_stats.other_err_cnt == 0
        {
            return;
        }
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        match &mut g.rpc_stats {
            Some(existing) => existing.merge(other),
            None => g.rpc_stats = Some(other.clone()),
        }
    }

    /// Records a single RPC attempt of command `cmd` taking `d` nanoseconds.
    // glue: single-RPC helper for SnapshotRuntimeStats
    pub fn record_rpc(&self, cmd: &str, d: Duration) {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.rpc_stats
            .get_or_insert_with(RegionRequestRuntimeStats::new)
            .record_rpc_runtime_stats(cmd, d);
    }

    /// Records a single RPC or region error label.
    // glue: single-error helper for SnapshotRuntimeStats
    pub fn record_rpc_error(&self, err_label: &str) {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.rpc_stats
            .get_or_insert_with(RegionRequestRuntimeStats::new)
            .error_stats
            .record_rpc_error_stats(err_label);
    }

    /// Records `times` backoffs of kind `kind` totalling `sleep_ms` milliseconds.
    // glue: backoff recording helper for SnapshotRuntimeStats
    pub fn record_backoff(&self, kind: &str, times: usize, sleep_ms: usize) {
        if times == 0 {
            return;
        }
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        *g.backoff_times.entry(kind.to_owned()).or_insert(0) += times;
        *g.backoff_sleep_ms.entry(kind.to_owned()).or_insert(0) += sleep_ms;
    }

    /// Adds lock-resolution wall time in nanoseconds.
    // glue: resolve-lock recording helper for SnapshotRuntimeStats
    pub fn record_resolve_lock_time(&self, nanos: i64) {
        if nanos == 0 {
            return;
        }
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.resolve_lock_detail.merge(&ResolveLockDetail {
            resolve_lock_time: nanos,
        });
    }

    /// Returns a point-in-time snapshot of the accumulated `TimeDetail`.
    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.SnapshotRuntimeStats.GetTimeDetail L1
    pub fn get_time_detail(&self) -> TimeDetail {
        TimeDetail {
            process_time: self.process_time.load(Ordering::Relaxed),
            suspend_time: self.suspend_time.load(Ordering::Relaxed),
            wait_time: self.wait_time.load(Ordering::Relaxed),
            kv_read_wall_time: self.kv_read_wall_time.load(Ordering::Relaxed),
            total_rpc_wall_time: self.total_rpc_wall_time.load(Ordering::Relaxed),
        }
    }

    /// Returns a point-in-time snapshot of the accumulated `ScanDetail`.
    // glue: ScanDetail getter for SnapshotRuntimeStats
    pub fn get_scan_detail(&self) -> ScanDetail {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .scan_detail
    }

    /// Returns a point-in-time snapshot of the accumulated `ResolveLockDetail`.
    // glue: ResolveLockDetail getter for SnapshotRuntimeStats
    pub fn get_resolve_lock_detail(&self) -> ResolveLockDetail {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .resolve_lock_detail
    }

    /// Merges `other`'s accumulated counters into `self`.
    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.SnapshotRuntimeStats.Merge L1
    pub fn merge(&self, other: &SnapshotRuntimeStats) {
        self.record_time_detail(other.get_time_detail());
        let other_inner = other
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(other_rpc) = &other_inner.rpc_stats {
            g.rpc_stats
                .get_or_insert_with(RegionRequestRuntimeStats::new)
                .merge(other_rpc);
        }
        for (k, v) in other_inner.backoff_sleep_ms {
            *g.backoff_sleep_ms.entry(k).or_insert(0) += v;
        }
        for (k, v) in other_inner.backoff_times {
            *g.backoff_times.entry(k).or_insert(0) += v;
        }
        g.scan_detail.merge(&other_inner.scan_detail);
        g.resolve_lock_detail
            .merge(&other_inner.resolve_lock_detail);
    }

    /// Formats the snapshot's runtime stats for `EXPLAIN ANALYZE` (`SnapshotRuntimeStats.String`).
    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.SnapshotRuntimeStats.String L1 [M-MAPORDER]
    pub fn string(&self) -> String {
        let td = self.get_time_detail();
        let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mut buf = String::new();
        if let Some(rpc_stats) = &g.rpc_stats {
            buf.push_str(&rpc_stats.string());
        }
        for (k, &v) in &g.backoff_times {
            if !buf.is_empty() {
                buf.push(',');
            }
            let ms = g.backoff_sleep_ms.get(k).copied().unwrap_or(0);
            let d = (ms as i64).saturating_mul(1_000_000);
            buf.push_str(k);
            buf.push_str("_backoff:{num:");
            buf.push_str(&v.to_string());
            buf.push_str(", total_time:");
            buf.push_str(&format_duration(d));
            buf.push('}');
        }
        let time_detail = td.string();
        if !time_detail.is_empty() {
            if !buf.is_empty() {
                buf.push_str(", ");
            }
            buf.push_str(&time_detail);
        }
        if g.resolve_lock_detail.resolve_lock_time > 0 {
            if !buf.is_empty() {
                buf.push_str(", ");
            }
            buf.push_str("resolve_lock_time:");
            buf.push_str(&format_duration(g.resolve_lock_detail.resolve_lock_time));
        }
        let scan_detail = g.scan_detail.string();
        if !scan_detail.is_empty() {
            if !buf.is_empty() {
                buf.push_str(", ");
            }
            buf.push_str(&scan_detail);
        }
        buf
    }

    /// Returns the RPC count for command `cmd` (`SnapshotRuntimeStats.GetCmdRPCCount`).
    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.SnapshotRuntimeStats.GetCmdRPCCount L1
    pub fn get_cmd_rpc_count(&self, cmd: &str) -> i64 {
        let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.rpc_stats
            .as_ref()
            .map_or(0, |s| i64::from(s.get_cmd_rpc_count(cmd)))
    }

    /// `GetCmdRPCCount(tikvrpc.CmdGet)`.
    // glue: typed wrapper for SnapshotRuntimeStats::get_cmd_rpc_count("Get")
    pub fn get_cmd_rpc_count_get(&self) -> i64 {
        self.get_cmd_rpc_count("Get")
    }

    /// `GetCmdRPCCount(tikvrpc.CmdBatchGet)`.
    // glue: typed wrapper for SnapshotRuntimeStats::get_cmd_rpc_count("BatchGet")
    pub fn get_cmd_rpc_count_batch_get(&self) -> i64 {
        self.get_cmd_rpc_count("BatchGet")
    }
}

/// `ResolveLockDetail` contains the resolve lock detail information.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ResolveLockDetail {
    /// ResolveLockTime is the total duration of resolving lock.
    pub resolve_lock_time: i64,
}

impl ResolveLockDetail {
    /// `Merge` merges resolve lock detail details into self.
    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.ResolveLockDetail.Merge L1
    pub fn merge(&mut self, resolve_lock: &ResolveLockDetail) {
        self.resolve_lock_time = self
            .resolve_lock_time
            .wrapping_add(resolve_lock.resolve_lock_time);
    }
}

/// `ExecDetails` contains execution detail info (the request context value `ExecDetailsKey`
/// that the slow log's `KV_total`, `PD_total` and `Backoff_total` read). The fields are
/// nanosecond counts, as in Go.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ExecDetails {
    pub backoff_count: i64,
    pub backoff_duration: i64,
    pub wait_kv_resp_duration: i64,
    pub wait_pd_resp_duration: i64,
}

/// Shared atomic accumulator for [`ExecDetails`] attached to a statement's KV context
/// (M-GOCTX, analogous to `*util.ExecDetails` stored under `util.ExecDetailsKey`).
#[derive(Debug, Default)]
pub struct AtomicExecDetails {
    backoff_count: AtomicI64,
    backoff_duration: AtomicI64,
    wait_kv_resp_duration: AtomicI64,
    wait_pd_resp_duration: AtomicI64,
}

impl AtomicExecDetails {
    /// Returns a point-in-time snapshot of the four counters.
    // glue: atomic snapshot of client-go util.ExecDetails
    pub fn snapshot(&self) -> ExecDetails {
        ExecDetails {
            backoff_count: self.backoff_count.load(Ordering::Relaxed),
            backoff_duration: self.backoff_duration.load(Ordering::Relaxed),
            wait_kv_resp_duration: self.wait_kv_resp_duration.load(Ordering::Relaxed),
            wait_pd_resp_duration: self.wait_pd_resp_duration.load(Ordering::Relaxed),
        }
    }

    /// Accumulates `delta` into the atomic counters.
    // glue: atomic.AddInt64 merge into client-go util.ExecDetails
    pub fn add(&self, delta: ExecDetails) {
        if delta.backoff_count != 0 {
            self.backoff_count
                .fetch_add(delta.backoff_count, Ordering::Relaxed);
        }
        if delta.backoff_duration != 0 {
            self.backoff_duration
                .fetch_add(delta.backoff_duration, Ordering::Relaxed);
        }
        if delta.wait_kv_resp_duration != 0 {
            self.wait_kv_resp_duration
                .fetch_add(delta.wait_kv_resp_duration, Ordering::Relaxed);
        }
        if delta.wait_pd_resp_duration != 0 {
            self.wait_pd_resp_duration
                .fetch_add(delta.wait_pd_resp_duration, Ordering::Relaxed);
        }
    }
}

/// `RUDetails` contains RU detail info.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct RUDetails {
    read_ru: f64,
    write_ru: f64,
    ru_wait_duration: Duration,
}

impl RUDetails {
    /// `NewRUDetails` creates a new RUDetails.
    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.NewRUDetails L1
    pub fn new() -> RUDetails {
        RUDetails::default()
    }

    /// `NewRUDetailsWith` creates a new RUDetails with specifical values.
    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.NewRUDetailsWith L1
    pub fn new_with(rru: f64, wru: f64, wait_dur: Duration) -> RUDetails {
        RUDetails {
            read_ru: rru,
            write_ru: wru,
            ru_wait_duration: wait_dur,
        }
    }

    /// `Clone`: a deep copy.
    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.RUDetails.Clone L1
    pub fn clone_details(&self) -> RUDetails {
        *self
    }

    /// `Merge` adds other's values.
    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.RUDetails.Merge L1
    pub fn merge(&mut self, other: &RUDetails) {
        self.read_ru += other.read_ru;
        self.write_ru += other.write_ru;
        self.ru_wait_duration = self.ru_wait_duration.wrapping_add(other.ru_wait_duration);
    }

    /// `String`: `RRU:%f, WRU:%f, WaitDuration:%v`.
    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.RUDetails.String L1
    pub fn string(&self) -> String {
        format!(
            "RRU:{}, WRU:{}, WaitDuration:{}",
            format_float(self.read_ru, b'f', 6, 64),
            format_float(self.write_ru, b'f', 6, 64),
            duration_string(self.ru_wait_duration)
        )
    }

    /// `RRU` returns the read RU.
    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.RUDetails.RRU L1
    pub fn rru(&self) -> f64 {
        self.read_ru
    }

    /// `WRU` returns the write RU.
    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.RUDetails.WRU L1
    pub fn wru(&self) -> f64 {
        self.write_ru
    }

    /// `RUWaitDuration` returns the time duration waiting for available RU.
    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.RUDetails.RUWaitDuration L1
    pub fn ru_wait_duration(&self) -> Duration {
        self.ru_wait_duration
    }
}

/// Shared lock-free atomic accumulator for [`RUDetails`] attached to a statement's KV context
/// (M-GOCTX, analogous to `*util.RUDetails` stored under `util.RUDetailsCtxKey`).
#[derive(Debug, Default)]
pub struct AtomicRUDetails {
    read_ru_bits: std::sync::atomic::AtomicU64,
    write_ru_bits: std::sync::atomic::AtomicU64,
    ru_wait_duration: AtomicI64,
}

impl AtomicRUDetails {
    /// Returns a point-in-time snapshot as [`RUDetails`].
    // glue: atomic snapshot of client-go util.RUDetails
    pub fn snapshot(&self) -> RUDetails {
        RUDetails {
            read_ru: f64::from_bits(self.read_ru_bits.load(Ordering::Relaxed)),
            write_ru: f64::from_bits(self.write_ru_bits.load(Ordering::Relaxed)),
            ru_wait_duration: self.ru_wait_duration.load(Ordering::Relaxed),
        }
    }

    /// Accumulates `delta` into the atomic RU counters.
    // glue: atomic merge into client-go util.RUDetails
    pub fn add(&self, delta: RUDetails) {
        if delta.read_ru != 0.0 {
            atomic_add_f64(&self.read_ru_bits, delta.read_ru);
        }
        if delta.write_ru != 0.0 {
            atomic_add_f64(&self.write_ru_bits, delta.write_ru);
        }
        if delta.ru_wait_duration != 0 {
            self.ru_wait_duration
                .fetch_add(delta.ru_wait_duration, Ordering::Relaxed);
        }
    }

    /// Returns the accumulated read RU.
    // glue: atomic reader for RUDetails.RRU
    pub fn rru(&self) -> f64 {
        f64::from_bits(self.read_ru_bits.load(Ordering::Relaxed))
    }

    /// Returns the accumulated write RU.
    // glue: atomic reader for RUDetails.WRU
    pub fn wru(&self) -> f64 {
        f64::from_bits(self.write_ru_bits.load(Ordering::Relaxed))
    }

    /// Returns the accumulated RU wait duration (ns).
    // glue: atomic reader for RUDetails.RUWaitDuration
    pub fn ru_wait_duration(&self) -> Duration {
        self.ru_wait_duration.load(Ordering::Relaxed)
    }
}

// glue: lock-free CAS f64 addition for AtomicRUDetails
fn atomic_add_f64(slot: &std::sync::atomic::AtomicU64, delta: f64) {
    let mut cur = slot.load(Ordering::Relaxed);
    loop {
        let next = (f64::from_bits(cur) + delta).to_bits();
        match slot.compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(observed) => cur = observed,
        }
    }
}

const BYTE_SIZE_GB: i64 = 1 << 30;
const BYTE_SIZE_MB: i64 = 1 << 20;
const BYTE_SIZE_KB: i64 = 1 << 10;
const BYTE_SIZE_BB: i64 = 1;

/// `FormatBytes` uses to format bytes, this function will prune precision before format
/// bytes.
// go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.FormatBytes L1
pub fn format_bytes(num_bytes: i64) -> String {
    if num_bytes <= BYTE_SIZE_KB {
        return bytes_to_string(num_bytes);
    }
    let (unit, unit_str) = get_byte_unit(num_bytes);
    if unit == BYTE_SIZE_BB {
        return bytes_to_string(num_bytes);
    }
    let v = num_bytes as f64 / unit as f64;
    let mut decimal = 1;
    if num_bytes % unit == 0 {
        decimal = 0;
    } else if v < 10.0 {
        decimal = 2;
    }
    format!("{} {}", format_float(v, b'f', decimal, 64), unit_str)
}

// go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.getByteUnit L1
fn get_byte_unit(b: i64) -> (i64, &'static str) {
    if b > BYTE_SIZE_GB {
        (BYTE_SIZE_GB, "GB")
    } else if b > BYTE_SIZE_MB {
        (BYTE_SIZE_MB, "MB")
    } else if b > BYTE_SIZE_KB {
        (BYTE_SIZE_KB, "KB")
    } else {
        (BYTE_SIZE_BB, "Bytes")
    }
}

/// `BytesToString` converts the memory consumption to a readable string (`%v` of a float64
/// is `strconv.FormatFloat(f, 'g', -1, 64)`).
// go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb.BytesToString L1
pub fn bytes_to_string(num_bytes: i64) -> String {
    let gb = num_bytes as f64 / BYTE_SIZE_GB as f64;
    if gb > 1.0 {
        return format!("{} GB", format_float(gb, b'g', -1, 64));
    }
    let mb = num_bytes as f64 / BYTE_SIZE_MB as f64;
    if mb > 1.0 {
        return format!("{} MB", format_float(mb, b'g', -1, 64));
    }
    let kb = num_bytes as f64 / BYTE_SIZE_KB as f64;
    if kb > 1.0 {
        return format!("{} KB", format_float(kb, b'g', -1, 64));
    }
    format!("{num_bytes} Bytes")
}

#[cfg(test)]
mod snapshot_runtime_stats_tests {
    use super::*;

    #[test]
    fn request_error_stats_caps_at_16_and_formats_deterministically() {
        let mut stats = RequestErrorStats::default();
        assert_eq!(stats.string(), "");
        // Before 16 distinct keys, repeating "err_00" increments its own counter.
        stats.record_rpc_error_stats("err_00");
        stats.record_rpc_error_stats("err_00");
        for i in (1..16).rev() {
            stats.record_rpc_error_stats(&format!("err_{i:02}"));
        }
        // Once len == 16, even an already-recorded key increments other_err_cnt (Go order).
        stats.record_rpc_error_stats("err_00");
        stats.record_rpc_error_stats("overflow_a");
        stats.record_rpc_error_stats("overflow_b");
        assert_eq!(stats.err_stats.len(), 16);
        assert_eq!(stats.err_stats.get("err_00"), Some(&2));
        assert_eq!(stats.other_err_cnt, 3);
        let s = stats.string();
        assert!(s.starts_with("{err_00:2, err_01:1, "), "{s}");
        assert!(s.ends_with(", other_error:3}"), "{s}");
    }

    #[test]
    fn region_request_runtime_stats_records_merges_and_formats() {
        let mut a = RegionRequestRuntimeStats::new();
        a.record_rpc_runtime_stats("Get", 200_000);
        a.record_rpc_runtime_stats("Get", 124_300);
        assert_eq!(a.get_cmd_rpc_count("Get"), 2);
        assert_eq!(a.get_cmd_rpc_count("BatchGet"), 0);
        assert_eq!(a.string(), "Get:{num_rpc:2, total_time:324.3µs}");

        let mut b = RegionRequestRuntimeStats::new();
        b.record_rpc_runtime_stats("BatchGet", 500_000);
        b.error_stats.record_rpc_error_stats("not_leader");
        a.merge(&b);
        assert_eq!(a.get_cmd_rpc_count("Get"), 2);
        assert_eq!(a.get_cmd_rpc_count("BatchGet"), 1);
        assert_eq!(
            a.string(),
            "Get:{num_rpc:2, total_time:324.3µs},BatchGet:{num_rpc:1, total_time:500µs}, rpc_errors:{not_leader:1}"
        );
    }

    #[test]
    fn snapshot_runtime_stats_full_string_clone_and_merge() {
        let s = SnapshotRuntimeStats::new();
        s.record_rpc("Get", 324_300);
        s.record_backoff("txnLockFast", 1, 2);
        s.record_backoff("regionMiss", 2, 5);
        s.record_time_detail(TimeDetail {
            process_time: 44_300,
            wait_time: 60_400,
            kv_read_wall_time: 108_900,
            total_rpc_wall_time: 159_500,
            ..Default::default()
        });
        s.record_resolve_lock_time(1_500_000);
        s.record_scan_detail(ScanDetail {
            total_keys: 1,
            processed_keys: 1,
            processed_keys_size: 41,
            get_snapshot_duration: 15_700,
            rocksdb_block_cache_hit_count: 2,
            ..Default::default()
        });

        assert_eq!(s.get_cmd_rpc_count_get(), 1);
        assert_eq!(s.get_cmd_rpc_count_batch_get(), 0);
        assert_eq!(
            s.string(),
            "Get:{num_rpc:1, total_time:324.3µs},regionMiss_backoff:{num:2, total_time:5ms},txnLockFast_backoff:{num:1, total_time:2ms}, time_detail: {total_process_time: 44.3µs, total_wait_time: 60.4µs, total_kv_read_wall_time: 108.9µs, tikv_wall_time: 159.5µs}, resolve_lock_time:1.5ms, scan_detail: {total_process_keys: 1, total_process_keys_size: 41, total_keys: 1, get_snapshot_time: 15.7µs, rocksdb: {block: {cache_hit_count: 2}}}"
        );

        let cloned = s.clone();
        s.merge(&cloned);
        assert_eq!(s.get_cmd_rpc_count_get(), 2);
        assert_eq!(s.get_scan_detail().processed_keys, 2);
        assert_eq!(s.get_resolve_lock_detail().resolve_lock_time, 3_000_000);

        // TimeDetail-only fallback (no RPC stats recorded) does not emit a leading comma.
        let td_only = SnapshotRuntimeStats::new();
        td_only.record_time_detail(TimeDetail {
            process_time: 10_000,
            ..Default::default()
        });
        assert_eq!(td_only.string(), "time_detail: {total_process_time: 10µs}");
    }
}
