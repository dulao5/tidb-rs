//! go-file: pkg/util/deadlockhistory/deadlock_history.go
//!
//! Global ring buffer of recent deadlock events for `INFORMATION_SCHEMA.DEADLOCKS`
//! (`D00.3` ON-DEMAND, ported for `D12.13 RL4`).

// Constants keep their Go names (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::sync::{Arc, LazyLock};

use parking_lot::RwLock;
use tidb_base::gostd::time as gotime;
use tidb_base::mysql;
use tidb_store::util::resourcegrouptag::decode_resource_group_tag;
use tidb_types::datum::{Datum, new_int_datum, new_string_datum, new_time_datum, new_uint_datum};
use tidb_types::fsp::MaxFsp;
use tidb_types::time::{from_go_time, new_time};

/// ColDeadlockIDStr is the name of the DEADLOCK_ID column in INFORMATION_SCHEMA.(CLUSTER_)DEADLOCKS.
pub const ColDeadlockIDStr: &str = "DEADLOCK_ID";
/// ColOccurTimeStr is the name of the OCCUR_TIME column in INFORMATION_SCHEMA.(CLUSTER_)DEADLOCKS.
pub const ColOccurTimeStr: &str = "OCCUR_TIME";
/// ColRetryableStr is the name of the RETRYABLE column in INFORMATION_SCHEMA.(CLUSTER_)DEADLOCKS.
pub const ColRetryableStr: &str = "RETRYABLE";
/// ColTryLockTrxIDStr is the name of the TRY_LOCK_TRX_ID column in INFORMATION_SCHEMA.(CLUSTER_)DEADLOCKS.
pub const ColTryLockTrxIDStr: &str = "TRY_LOCK_TRX_ID";
/// ColCurrentSQLDigestStr is the name of the CURRENT_SQL_DIGEST column in INFORMATION_SCHEMA.(CLUSTER_)DEADLOCKS.
pub const ColCurrentSQLDigestStr: &str = "CURRENT_SQL_DIGEST";
/// ColCurrentSQLDigestTextStr is the name of the CURRENT_SQL_DIGEST_TEXT column in INFORMATION_SCHEMA.(CLUSTER_)DEADLOCKS.
pub const ColCurrentSQLDigestTextStr: &str = "CURRENT_SQL_DIGEST_TEXT";
/// ColKeyStr is the name of the KEY column in INFORMATION_SCHEMA.(CLUSTER_)DEADLOCKS.
pub const ColKeyStr: &str = "KEY";
/// ColKeyInfoStr is the name of the KEY_INFO column in INFORMATION_SCHEMA.(CLUSTER_)DEADLOCKS.
pub const ColKeyInfoStr: &str = "KEY_INFO";
/// ColTrxHoldingLockStr is the name of the TRX_HOLDING_LOCK column in INFORMATION_SCHEMA.(CLUSTER_)DEADLOCKS.
pub const ColTrxHoldingLockStr: &str = "TRX_HOLDING_LOCK";

/// WaitChainItem represents an entry in a deadlock's wait chain.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WaitChainItem {
    pub sql_digest: String,
    pub key: Vec<u8>,
    pub all_sql_digests: Vec<String>,
    pub try_lock_txn: u64,
    pub txn_holding_lock: u64,
}

/// DeadlockRecord represents a deadlock event containing multiple transactions' information.
#[derive(Clone, Debug)]
pub struct DeadlockRecord {
    pub occur_time: gotime::Time,
    pub wait_chain: Vec<WaitChainItem>,
    /// Allocated monotonically when added into `DeadlockHistory` via `push`.
    pub id: u64,
    pub is_retryable: bool,
}

// glue: hex encoding helper (matching Go hex.EncodeToString / strings.ToUpper)
fn hex_encode(bytes: &[u8], upper: bool) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        if upper {
            use std::fmt::Write;
            let _ = write!(&mut s, "{b:02X}");
        } else {
            use std::fmt::Write;
            let _ = write!(&mut s, "{b:02x}");
        }
    }
    s
}

impl DeadlockRecord {
    /// ToDatum creates the datum for the specified column of `INFORMATION_SCHEMA.DEADLOCKS`.
    // go: DeadlockRecord.ToDatum L1
    pub fn to_datum(&self, wait_chain_idx: usize, column_name: &str) -> Datum {
        match column_name {
            ColDeadlockIDStr => new_uint_datum(self.id),
            ColOccurTimeStr => new_time_datum(new_time(
                from_go_time(&self.occur_time),
                mysql::TypeTimestamp,
                MaxFsp,
            )),
            ColRetryableStr => new_int_datum(if self.is_retryable { 1 } else { 0 }),
            ColTryLockTrxIDStr => new_uint_datum(self.wait_chain[wait_chain_idx].try_lock_txn),
            ColCurrentSQLDigestStr => {
                let digest = &self.wait_chain[wait_chain_idx].sql_digest;
                if digest.is_empty() {
                    Datum::default()
                } else {
                    new_string_datum(digest.as_str())
                }
            }
            ColKeyStr => {
                let key = &self.wait_chain[wait_chain_idx].key;
                if key.is_empty() {
                    Datum::default()
                } else {
                    new_string_datum(hex_encode(key, true))
                }
            }
            ColTrxHoldingLockStr => {
                new_uint_datum(self.wait_chain[wait_chain_idx].txn_holding_lock)
            }
            _ => Datum::default(),
        }
    }
}

struct DeadlockHistoryInner {
    deadlocks: Vec<Option<Arc<DeadlockRecord>>>,
    head: usize,
    size: usize,
    current_id: u64,
}

impl DeadlockHistoryInner {
    /// getAll is the lock-held helper of `GetAll`.
    // go: DeadlockHistory.getAll L1
    fn get_all(&self) -> Vec<Arc<DeadlockRecord>> {
        let mut res = Vec::with_capacity(self.size);
        let capacity = self.deadlocks.len();
        if capacity == 0 || self.size == 0 {
            return res;
        }
        if self.head + self.size <= capacity {
            for rec in self.deadlocks[self.head..self.head + self.size]
                .iter()
                .flatten()
            {
                res.push(Arc::clone(rec));
            }
        } else {
            for rec in self.deadlocks[self.head..].iter().flatten() {
                res.push(Arc::clone(rec));
            }
            let tail_end = (self.head + self.size) % capacity;
            for rec in self.deadlocks[..tail_end].iter().flatten() {
                res.push(Arc::clone(rec));
            }
        }
        res
    }
}

/// DeadlockHistory is a thread-safe ring buffer maintaining recent deadlock events.
pub struct DeadlockHistory {
    inner: RwLock<DeadlockHistoryInner>,
}

/// NewDeadlockHistory creates an instance of `DeadlockHistory`.
// go: NewDeadlockHistory L1
pub fn new_deadlock_history(capacity: usize) -> DeadlockHistory {
    DeadlockHistory {
        inner: RwLock::new(DeadlockHistoryInner {
            deadlocks: vec![None; capacity],
            head: 0,
            size: 0,
            current_id: 1,
        }),
    }
}

/// GlobalDeadlockHistory is the global instance of `DeadlockHistory`.
#[allow(non_upper_case_globals)]
pub static GlobalDeadlockHistory: LazyLock<DeadlockHistory> =
    LazyLock::new(|| new_deadlock_history(0));

impl DeadlockHistory {
    /// Resize updates the `DeadlockHistory` max capacity to `new_capacity`.
    // go: DeadlockHistory.Resize L1
    pub fn resize(&self, new_capacity: usize) {
        let mut inner = self.inner.write();
        if new_capacity != inner.deadlocks.len() {
            let current = inner.get_all();
            inner.head = 0;
            if current.len() < new_capacity {
                let mut next = vec![None; new_capacity];
                for (i, rec) in current.into_iter().enumerate() {
                    next[i] = Some(rec);
                }
                inner.deadlocks = next;
            } else {
                let drop_count = current.len() - new_capacity;
                inner.deadlocks = current.into_iter().skip(drop_count).map(Some).collect();
                inner.size = new_capacity;
            }
        }
    }

    /// Push pushes a record into the ring buffer, assigning its monotonic `id`.
    // go: DeadlockHistory.Push L1
    pub fn push(&self, mut record: DeadlockRecord) {
        let mut inner = self.inner.write();
        let capacity = inner.deadlocks.len();
        if capacity == 0 {
            return;
        }
        record.id = inner.current_id;
        inner.current_id += 1;
        let rec = Arc::new(record);
        if inner.size == capacity {
            let idx = inner.head;
            inner.deadlocks[idx] = Some(rec);
            inner.head = (inner.head + 1) % capacity;
        } else {
            let idx = (inner.head + inner.size) % capacity;
            inner.deadlocks[idx] = Some(rec);
            inner.size += 1;
        }
    }

    /// GetAll gets all collected deadlock events in oldest-to-newest order.
    // go: DeadlockHistory.GetAll L1
    pub fn get_all(&self) -> Vec<Arc<DeadlockRecord>> {
        self.inner.read().get_all()
    }

    /// Clear clears content from deadlock histories (keeping `current_id` monotonic).
    // go: DeadlockHistory.Clear L1
    pub fn clear(&self) {
        let mut inner = self.inner.write();
        inner.deadlocks.fill(None);
        inner.head = 0;
        inner.size = 0;
    }
}

/// Raw wait-chain entry from a TiKV deadlock error (`kvrpcpb.WaitForEntry`).
#[derive(Clone, Debug, Default)]
pub struct RawDeadlockWaitEntry {
    pub txn: u64,
    pub wait_for_txn: u64,
    pub key: Vec<u8>,
    pub resource_group_tag: Vec<u8>,
}

/// Raw deadlock error input (substitute for client-go `*tikverr.ErrDeadlock` on read-only node).
#[derive(Clone, Debug, Default)]
pub struct RawDeadlockError {
    pub is_retryable: bool,
    pub wait_chain: Vec<RawDeadlockWaitEntry>,
}

/// ErrDeadlockToDeadlockRecord converts a raw deadlock error into a `DeadlockRecord`.
// go: ErrDeadlockToDeadlockRecord L2 (accepts RawDeadlockError instead of client-go *tikverr.ErrDeadlock on read-only node)
pub fn err_deadlock_to_deadlock_record(dl: &RawDeadlockError) -> DeadlockRecord {
    let mut wait_chain = Vec::with_capacity(dl.wait_chain.len());
    for raw_item in &dl.wait_chain {
        let sql_digest = match decode_resource_group_tag(&raw_item.resource_group_tag) {
            Ok(d) => d,
            Err(err) => {
                tidb_base::log_warn!(
                    "decoding resource group tag encounters error",
                    "error" => &err,
                );
                Vec::new()
            }
        };
        wait_chain.push(WaitChainItem {
            try_lock_txn: raw_item.txn,
            sql_digest: hex_encode(&sql_digest, false),
            key: raw_item.key.clone(),
            all_sql_digests: Vec::new(),
            txn_holding_lock: raw_item.wait_for_txn,
        });
    }
    DeadlockRecord {
        occur_time: gotime::now(),
        is_retryable: dl.is_retryable,
        wait_chain,
        id: 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_rec(txn: u64, retryable: bool) -> DeadlockRecord {
        DeadlockRecord {
            occur_time: gotime::unix(1_700_000_000, 123_456_000),
            wait_chain: vec![WaitChainItem {
                sql_digest: "deadbeef".to_string(),
                key: vec![0x74, 0x80, 0x00, 0x0a],
                all_sql_digests: Vec::new(),
                try_lock_txn: txn,
                txn_holding_lock: txn + 1,
            }],
            id: 0,
            is_retryable: retryable,
        }
    }

    #[test]
    fn ring_buffer_push_wrap_resize_and_clear() {
        let h = new_deadlock_history(0);
        h.push(mk_rec(1, false));
        assert!(h.get_all().is_empty());

        h.resize(2);
        h.push(mk_rec(10, false));
        h.push(mk_rec(20, true));
        h.push(mk_rec(30, false));
        let all = h.get_all();
        assert_eq!(all.len(), 2);
        assert_eq!(all[0].id, 2);
        assert_eq!(all[0].wait_chain[0].try_lock_txn, 20);
        assert_eq!(all[1].id, 3);
        assert_eq!(all[1].wait_chain[0].try_lock_txn, 30);

        // Grow preserves order
        h.resize(4);
        h.push(mk_rec(40, true));
        let grown: Vec<u64> = h.get_all().iter().map(|r| r.id).collect();
        assert_eq!(grown, vec![2, 3, 4]);

        // Shrink keeps newest N
        h.resize(2);
        let shrunk: Vec<u64> = h.get_all().iter().map(|r| r.id).collect();
        assert_eq!(shrunk, vec![3, 4]);

        // Clear empties buffer while preserving monotonic current_id
        h.clear();
        assert!(h.get_all().is_empty());
        h.push(mk_rec(50, false));
        let after_clear: Vec<u64> = h.get_all().iter().map(|r| r.id).collect();
        assert_eq!(after_clear, vec![5]);
    }

    #[test]
    fn record_to_datum_matches_go() {
        let mut rec = mk_rec(100, true);
        rec.id = 7;
        assert_eq!(rec.to_datum(0, ColDeadlockIDStr).get_uint64(), 7);
        assert_eq!(rec.to_datum(0, ColRetryableStr).get_int64(), 1);
        assert_eq!(rec.to_datum(0, ColTryLockTrxIDStr).get_uint64(), 100);
        assert_eq!(rec.to_datum(0, ColTrxHoldingLockStr).get_uint64(), 101);
        assert_eq!(
            rec.to_datum(0, ColCurrentSQLDigestStr).get_string(),
            b"deadbeef"
        );
        assert_eq!(rec.to_datum(0, ColKeyStr).get_string(), b"7480000A");
        assert_eq!(
            rec.to_datum(0, ColOccurTimeStr).get_mysql_time().tp(),
            mysql::TypeTimestamp
        );
        assert_eq!(
            rec.to_datum(0, ColOccurTimeStr).get_mysql_time().fsp(),
            MaxFsp
        );
        assert!(rec.to_datum(0, "UNKNOWN_COL").is_null());

        rec.is_retryable = false;
        rec.wait_chain[0].sql_digest.clear();
        rec.wait_chain[0].key.clear();
        assert_eq!(rec.to_datum(0, ColRetryableStr).get_int64(), 0);
        assert!(rec.to_datum(0, ColCurrentSQLDigestStr).is_null());
        assert!(rec.to_datum(0, ColKeyStr).is_null());
    }
}
