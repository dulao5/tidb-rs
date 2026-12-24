//! go-file: pkg/session/txninfo/summary.go
//! go-file: pkg/session/txninfo/txn_info.go
//!
//! Transaction runtime metadata (`TxnInfo.ToDatum`) and bounded LRU summary recorder
//! (`TrxHistoryRecorder`) backing `INFORMATION_SCHEMA.TIDB_TRX` and
//! `INFORMATION_SCHEMA.TRX_SUMMARY` (`D05.4` / `D12.13` `RL3`).
//!
//! Placed in `tidb-sessionctx` (N0 rank 7) so both `tidb-executor` (rank 14, readers) and
//! `tidb-session` (rank 15, `LazyTxn` lifecycle hooks) share one recorder without violating
//! crate layering.

#![allow(non_upper_case_globals)]

use std::collections::{HashMap, VecDeque};
use std::sync::LazyLock;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;
use tidb_base::gostd::json;
use tidb_base::gostd::time as gotime;
use tidb_base::mysql;
use tidb_types::datum::{
    Datum, new_float64_datum, new_mysql_enum_datum, new_string_datum, new_time_datum,
    new_uint_datum,
};
use tidb_types::enum_type::parse_enum_value;
use tidb_types::fsp::MaxFsp;
use tidb_types::time::{from_go_time, new_time};

use crate::session_mgr::TxnInfoSnapshot;

/// Column name constants for `INFORMATION_SCHEMA.TIDB_TRX`.
pub const IDStr: &str = "ID";
pub const StartTimeStr: &str = "START_TIME";
pub const CurrentSQLDigestStr: &str = "CURRENT_SQL_DIGEST";
pub const CurrentSQLDigestTextStr: &str = "CURRENT_SQL_DIGEST_TEXT";
pub const StateStr: &str = "STATE";
pub const WaitingStartTimeStr: &str = "WAITING_START_TIME";
pub const MemBufferKeysStr: &str = "MEM_BUFFER_KEYS";
pub const MemBufferBytesStr: &str = "MEM_BUFFER_BYTES";
pub const SessionIDStr: &str = "SESSION_ID";
pub const UserStr: &str = "USER";
pub const DBStr: &str = "DB";
pub const AllSQLDigestsStr: &str = "ALL_SQL_DIGESTS";
pub const RelatedTableIDsStr: &str = "RELATED_TABLE_IDS";
pub const WaitingTimeStr: &str = "WAITING_TIME";

/// `txninfo.TxnRunningState` integer values matching Go `iota`.
pub const TxnIdle: i32 = 0;
pub const TxnRunning: i32 = 1;
pub const TxnLockAcquiring: i32 = 2;
pub const TxnCommitting: i32 = 3;
pub const TxnRollingBack: i32 = 4;
/// Marker for the number of transaction running states (`pkg/session/txninfo/txn_info.go:47`).
pub const TxnStateCounter: usize = 5;

pub struct TxnMetricsVars {
    duration_histogram_for_state: [[tidb_metrics::Histogram; 2]; TxnStateCounter],
    status_entering_counter_for_state: [tidb_metrics::IntCounter; TxnStateCounter],
}

static TXN_METRICS: LazyLock<TxnMetricsVars> = LazyLock::new(init);

// go: pkg/session/txninfo/txn_info.go init L1
fn init() -> TxnMetricsVars {
    init_metrics_vars()
}

/// Initializes transaction state duration histograms and entering counters (`pkg/session/txninfo/txn_info.go:60`).
// go: pkg/session/txninfo/txn_info.go InitMetricsVars L1
pub fn init_metrics_vars() -> TxnMetricsVars {
    let states = [
        "idle",
        "executing_sql",
        "acquiring_lock",
        "committing",
        "rolling_back",
    ];
    let duration_histogram_for_state = states.map(|s| {
        [
            tidb_metrics::txn_duration_histogram(s, false),
            tidb_metrics::txn_duration_histogram(s, true),
        ]
    });
    let status_entering_counter_for_state = states.map(tidb_metrics::txn_status_entering_counter);
    TxnMetricsVars {
        duration_histogram_for_state,
        status_entering_counter_for_state,
    }
}

/// Returns the observer for the given state and `has_lock` flag (`pkg/session/txninfo/txn_info.go:101`).
// go: pkg/session/txninfo/txn_info.go TxnDurationHistogram L1
pub fn txn_duration_histogram(state: i32, has_lock: bool) -> &'static tidb_metrics::Histogram {
    let idx = usize::try_from(state).expect("valid TxnRunningState");
    &TXN_METRICS.duration_histogram_for_state[idx][usize::from(has_lock)]
}

/// Returns the counter for the given state (`pkg/session/txninfo/txn_info.go:110`).
// go: pkg/session/txninfo/txn_info.go TxnStatusEnteringCounter L1
pub fn txn_status_entering_counter(state: i32) -> &'static tidb_metrics::IntCounter {
    let idx = usize::try_from(state).expect("valid TxnRunningState");
    &TXN_METRICS.status_entering_counter_for_state[idx]
}

/// `txninfo.TxnRunningStateStrs` — enum element strings for `TIDB_TRX.STATE`.
pub const TxnRunningStateStrs: &[&str] = &[
    "Idle",
    "Running",
    "LockWaiting",
    "Committing",
    "RollingBack",
];

static TXN_RUNNING_STATE_ELEMS: LazyLock<Vec<Vec<u8>>> = LazyLock::new(|| {
    TxnRunningStateStrs
        .iter()
        .map(|s| s.as_bytes().to_vec())
        .collect()
});

/// Encodes a slice of strings as a Go `json.Marshal([]string)` JSON array (`["a","b"]`).
// glue: Go json.Marshal([]string) helper for ALL_SQL_DIGESTS
fn marshal_string_slice(items: &[String]) -> String {
    let mut out = String::with_capacity(2 + items.len() * 16);
    out.push('[');
    for (i, s) in items.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        json::append_string(&mut out, s);
    }
    out.push(']');
    out
}

/// Converts a `SystemTime` to a `gotime::Time` in local time zone.
// glue: SystemTime -> gotime::Time conversion for WAITING_START_TIME
fn system_time_to_go_time(st: SystemTime) -> gotime::Time {
    match st.duration_since(UNIX_EPOCH) {
        Ok(d) => gotime::unix(d.as_secs() as i64, d.subsec_nanos() as i64).in_loc(&gotime::local()),
        Err(e) => {
            let d = e.duration();
            let secs = -(d.as_secs() as i64);
            let nanos = -(d.subsec_nanos() as i64);
            gotime::unix(secs, nanos).in_loc(&gotime::local())
        }
    }
}

impl TxnInfoSnapshot {
    /// Converts the specified `TIDB_TRX` column to a [`Datum`] (`pkg/session/txninfo/txn_info.go:285`).
    // go: TxnInfo.ToDatum L1
    pub fn to_datum(&self, column: &str) -> Datum {
        match column {
            IDStr => new_uint_datum(self.start_ts),
            StartTimeStr => {
                let physical_ms = (self.start_ts >> 18) as i64;
                let sec = physical_ms.div_euclid(1000);
                let ms = physical_ms.rem_euclid(1000);
                let t = gotime::unix(sec, ms * 1_000_000).in_loc(&gotime::local());
                new_time_datum(new_time(from_go_time(&t), mysql::TypeTimestamp, MaxFsp))
            }
            CurrentSQLDigestStr => {
                if self.current_sql_digest.is_empty() {
                    Datum::default()
                } else {
                    new_string_datum(self.current_sql_digest.clone())
                }
            }
            StateStr => {
                let idx = (self.running_state.clamp(TxnIdle, TxnRollingBack) + 1) as u64;
                let e = parse_enum_value(&TXN_RUNNING_STATE_ELEMS, idx)
                    .expect("TxnRunningState enum value out of range");
                new_mysql_enum_datum(e)
            }
            WaitingStartTimeStr => match self.block_start_time {
                Some(st) => {
                    let t = system_time_to_go_time(st);
                    new_time_datum(new_time(from_go_time(&t), mysql::TypeTimestamp, MaxFsp))
                }
                None => Datum::default(),
            },
            MemBufferKeysStr => new_uint_datum(self.entries_count),
            SessionIDStr => new_uint_datum(self.connection_id),
            UserStr => new_string_datum(self.username.clone()),
            DBStr => new_string_datum(self.current_db.clone()),
            AllSQLDigestsStr => new_string_datum(marshal_string_slice(&self.all_sql_digests)),
            RelatedTableIDsStr => {
                let mut out = String::new();
                for (i, tbl_id) in self.related_table_ids.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    use std::fmt::Write;
                    let _ = write!(&mut out, "{tbl_id}");
                }
                new_string_datum(out)
            }
            WaitingTimeStr => match self.block_start_time {
                Some(st) => {
                    let secs = SystemTime::now()
                        .duration_since(st)
                        .unwrap_or_default()
                        .as_secs_f64();
                    new_float64_datum(secs)
                }
                None => Datum::default(),
            },
            _ => Datum::default(),
        }
    }
}

/// FNV-1a 64-bit hash over a slice of SQL digests (`pkg/session/txninfo/summary.go:29`).
// go: digest L1
fn digest(digests: &[String]) -> u64 {
    const OFFSET_64: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME_64: u64 = 0x0100_0000_01b3;
    let mut hash = OFFSET_64;
    for d in digests {
        for &b in d.as_bytes() {
            hash ^= u64::from(b);
            hash = hash.wrapping_mul(PRIME_64);
        }
    }
    hash
}

#[derive(Clone, Debug)]
struct TrxSummaryEntry {
    trx_digest: u64,
    digests: Vec<String>,
}

/// Bounded LRU cache of transaction SQL digest sequences (`pkg/session/txninfo/summary.go:45`).
struct TrxSummaries {
    capacity: usize,
    /// Front = most recently used; Back = least recently used.
    cache: VecDeque<TrxSummaryEntry>,
    present: HashMap<u64, ()>,
}

// go: newTrxSummaries L1
fn new_trx_summaries(capacity: usize) -> TrxSummaries {
    TrxSummaries {
        capacity,
        cache: VecDeque::new(),
        present: HashMap::new(),
    }
}

impl TrxSummaries {
    // go: trxSummaries.onTrxEnd L1
    fn on_trx_end(&mut self, digests: Vec<String>) {
        let key = digest(&digests);
        if self.present.contains_key(&key) {
            if let Some(pos) = self.cache.iter().position(|e| e.trx_digest == key)
                && let Some(entry) = self.cache.remove(pos)
            {
                self.cache.push_front(entry);
            }
            return;
        }
        self.present.insert(key, ());
        self.cache.push_front(TrxSummaryEntry {
            trx_digest: key,
            digests,
        });
        if self.cache.len() > self.capacity
            && let Some(last) = self.cache.pop_back()
        {
            self.present.remove(&last.trx_digest);
        }
    }

    // go: trxSummaries.dumpTrxSummary L1
    fn dump_trx_summary(&self) -> Vec<Vec<Datum>> {
        let mut result = Vec::with_capacity(self.cache.len());
        for entry in &self.cache {
            let digest_hex = format!("{:x}", entry.trx_digest);
            let digests_json = marshal_string_slice(&entry.digests);
            result.push(vec![
                new_string_datum(digest_hex),
                new_string_datum(digests_json),
            ]);
        }
        result
    }

    // go: trxSummaries.resize L1
    fn resize(&mut self, capacity: usize) {
        self.capacity = capacity;
        while self.cache.len() > self.capacity {
            if let Some(last) = self.cache.pop_back() {
                self.present.remove(&last.trx_digest);
            }
        }
    }
}

struct TrxHistoryInner {
    min_duration: Duration,
    summaries: TrxSummaries,
}

/// History recorder for completed transactions backing `INFORMATION_SCHEMA.TRX_SUMMARY`
/// (`pkg/session/txninfo/summary.go:110`).
pub struct TrxHistoryRecorder {
    mu: Mutex<TrxHistoryInner>,
}

// go: newTrxHistoryRecorder L1
pub fn new_trx_history_recorder(summaries_cap: usize) -> TrxHistoryRecorder {
    TrxHistoryRecorder {
        mu: Mutex::new(TrxHistoryInner {
            min_duration: Duration::from_secs(1),
            summaries: new_trx_summaries(summaries_cap),
        }),
    }
}

impl TrxHistoryRecorder {
    /// Dumps recorded transaction summaries as `TRX_SUMMARY` datum rows.
    // go: TrxHistoryRecorder.DumpTrxSummary L1
    pub fn dump_trx_summary(&self) -> Vec<Vec<Datum>> {
        let inner = self.mu.lock();
        inner.summaries.dump_trx_summary()
    }

    /// Records a completed transaction if its elapsed duration meets `min_duration`.
    // go: TrxHistoryRecorder.OnTrxEnd L1
    pub fn on_trx_end(&self, start_ts: u64, all_sql_digests: &[String]) {
        let physical_ms = (start_ts >> 18) as i64;
        if physical_ms < 0 {
            return;
        }
        let start_time = UNIX_EPOCH + Duration::from_millis(physical_ms as u64);
        let elapsed = SystemTime::now()
            .duration_since(start_time)
            .unwrap_or_default();
        let mut inner = self.mu.lock();
        if inner.summaries.capacity == 0 || elapsed < inner.min_duration {
            return;
        }
        inner.summaries.on_trx_end(all_sql_digests.to_vec());
    }

    /// Clears the history recorder (for tests).
    // go: TrxHistoryRecorder.Clean L1
    pub fn clean(&self) {
        let mut inner = self.mu.lock();
        inner.summaries.cache.clear();
        inner.summaries.present.clear();
    }

    /// Sets the minimum duration required for a transaction to be recorded.
    // go: TrxHistoryRecorder.SetMinDuration L1
    pub fn set_min_duration(&self, d: Duration) {
        let mut inner = self.mu.lock();
        inner.min_duration = d;
    }

    /// Resizes the summary LRU cache capacity.
    // go: TrxHistoryRecorder.ResizeSummaries L1
    pub fn resize_summaries(&self, capacity: usize) {
        let mut inner = self.mu.lock();
        inner.summaries.resize(capacity);
    }
}

/// Global transaction history recorder (`txninfo.Recorder`, default capacity 0).
pub static RECORDER: LazyLock<TrxHistoryRecorder> = LazyLock::new(|| new_trx_history_recorder(0));

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn fnv1a_digest_and_lru_eviction() {
        let rec = new_trx_history_recorder(2);
        rec.set_min_duration(Duration::ZERO);
        let old_ts = 1_700_000_000_000u64 << 18;

        rec.on_trx_end(old_ts, &["d1".to_owned(), "d2".to_owned()]);
        rec.on_trx_end(old_ts, &["d3".to_owned()]);
        // Touch first entry to promote it to MRU before adding third.
        rec.on_trx_end(old_ts, &["d1".to_owned(), "d2".to_owned()]);
        rec.on_trx_end(old_ts, &["d4".to_owned()]);

        let rows = rec.dump_trx_summary();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0][1].get_string(), br#"["d4"]"#);
        assert_eq!(rows[1][1].get_string(), br#"["d1","d2"]"#);
        assert_eq!(
            rows[1][0].get_string(),
            format!("{:x}", digest(&["d1".to_owned(), "d2".to_owned()])).as_bytes()
        );

        rec.resize_summaries(1);
        assert_eq!(rec.dump_trx_summary().len(), 1);
        rec.clean();
        assert!(rec.dump_trx_summary().is_empty());
    }

    #[test]
    fn txn_info_to_datum_formats_all_columns() {
        let mut related = BTreeSet::new();
        related.insert(10);
        related.insert(20);
        let snap = TxnInfoSnapshot {
            connection_id: 99,
            username: "root".to_owned(),
            current_db: "test".to_owned(),
            start_ts: 1_700_000_000_123u64 << 18,
            state: "Running".to_owned(),
            running_state: TxnRunning,
            current_sql_digest: "abc123".to_owned(),
            all_sql_digests: vec!["d0".to_owned(), "abc123".to_owned()],
            related_table_ids: related,
            entries_count: 3,
            block_start_time: None,
            process_info: None,
        };
        assert_eq!(snap.to_datum(IDStr).get_uint64(), snap.start_ts);
        assert!(!snap.to_datum(StartTimeStr).is_null());
        assert_eq!(snap.to_datum(CurrentSQLDigestStr).get_string(), b"abc123");
        assert_eq!(snap.to_datum(StateStr).get_mysql_enum().name, b"Running");
        assert!(snap.to_datum(WaitingStartTimeStr).is_null());
        assert_eq!(snap.to_datum(MemBufferKeysStr).get_uint64(), 3);
        assert_eq!(snap.to_datum(SessionIDStr).get_uint64(), 99);
        assert_eq!(snap.to_datum(UserStr).get_string(), b"root");
        assert_eq!(snap.to_datum(DBStr).get_string(), b"test");
        assert_eq!(
            snap.to_datum(AllSQLDigestsStr).get_string(),
            br#"["d0","abc123"]"#
        );
        assert_eq!(snap.to_datum(RelatedTableIDsStr).get_string(), b"10,20");
        assert!(snap.to_datum(WaitingTimeStr).is_null());
    }
}
