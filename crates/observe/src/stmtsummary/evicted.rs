//! go-file: pkg/util/stmtsummary/evicted.go
//!
//! The summary of the digests evicted from the LRU map: per interval, the sum of every evicted
//! element (the `other` row of `STATEMENTS_SUMMARY`, all key columns NULL).
//!
//! `container/list` is a `VecDeque` (front = oldest, back = latest); Go's list cursor `h` in
//! `AddEvicted` is an index that follows insertions and removals at the front. When the
//! trimming loop removes the element the cursor is on, Go keeps using the detached element:
//! adding to it is lost, `InsertAfter` on it is a no-op and `Prev()` is nil — nothing visible
//! happens for the rest of the call. That state is [`Cursor::Detached`].
//! `ToEvictedCountDatum` backs the `information_schema.STATEMENTS_SUMMARY_EVICTED` table.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use parking_lot::Mutex;
use tidb_base::gostd::time as gotime;
use tidb_base::mysql;
use tidb_types::datum::{Datum, new_int_datum, new_time_datum};
use tidb_types::time::{from_go_time, new_time};

use super::statement_summary::{
    ElementInner, StmtDigestKey, StmtSummaryByDigest, StmtSummaryByDigestElement,
    StmtSummaryByDigestMap,
};

/// stmtSummaryByDigestEvicted contents digests evicted from stmtSummaryByDigestMap
#[derive(Default)]
pub struct StmtSummaryByDigestEvicted {
    /// record evicted data in intervals
    /// latest history data is Back()
    history: Mutex<VecDeque<Arc<StmtSummaryByDigestEvictedElement>>>,
}

/// element being stored in stmtSummaryByDigestEvicted
pub struct StmtSummaryByDigestEvictedElement {
    /// beginTime is the begin time of current interval
    begin_time: i64,
    /// endTime is the end time of current interval
    end_time: i64,
    /// count is the number of digest being evicted (written under the evicted list's lock)
    count: AtomicI64,
    /// otherSummary contains summed up information of evicted elements
    pub(crate) other_summary: StmtSummaryByDigestElement,
}

/// spawn a new pointer to stmtSummaryByDigestEvicted
// go: newStmtSummaryByDigestEvicted L1
pub fn new_stmt_summary_by_digest_evicted() -> StmtSummaryByDigestEvicted {
    StmtSummaryByDigestEvicted {
        history: Mutex::new(VecDeque::new()),
    }
}

/// spawn a new pointer to stmtSummaryByDigestEvictedElement
// go: newStmtSummaryByDigestEvictedElement L1
fn new_stmt_summary_by_digest_evicted_element(
    begin_time: i64,
    end_time: i64,
) -> StmtSummaryByDigestEvictedElement {
    StmtSummaryByDigestEvictedElement {
        begin_time,
        end_time,
        count: AtomicI64::new(0),
        other_summary: StmtSummaryByDigestElement {
            begin_time,
            inner: Mutex::new(ElementInner {
                end_time,
                min_latency: i64::MAX,
                first_seen: gotime::unix(end_time, 0),
                ..ElementInner::default()
            }),
        },
    }
}

/// Go's list cursor `h` in `AddEvicted`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cursor {
    /// `h == nil`.
    Nil,
    /// `h` is the element at this index of the history.
    At(usize),
    /// `h` was removed from the list (see the module doc).
    Detached,
}

/// matchAndAdd results.
const IS_MATCH: i32 = 0;
const IS_TOO_OLD: i32 = 1;
const IS_TOO_YOUNG: i32 = 2;

impl StmtSummaryByDigestEvicted {
    /// AddEvicted is used add an evicted record to stmtSummaryByDigestEvicted
    // go: stmtSummaryByDigestEvicted.AddEvicted L2 (the list cursor is an index, see Cursor)
    pub fn add_evicted(
        &self,
        evicted_key: Option<&StmtDigestKey>,
        evicted_value: Option<&Arc<StmtSummaryByDigest>>,
        history_size: usize,
    ) {
        let Some(evicted_value) = evicted_value else {
            return;
        };

        let evicted_inner = evicted_value.inner.lock();
        let mut history = self.history.lock();

        // `evictedValue.history == nil`: a summary whose `init` has not run yet.
        if !evicted_inner.initialized {
            return;
        }

        let mut h = match history.len() {
            0 => Cursor::Nil,
            n => Cursor::At(n - 1),
        };
        for evicted_element in evicted_inner.history.iter().rev() {
            // use closure to minimize time holding lock
            {
                let e = evicted_element.inner.lock();
                // no record in ssbde.history, direct insert
                if history.is_empty() && history_size != 0 {
                    let record = new_stmt_summary_by_digest_evicted_element(
                        evicted_element.begin_time,
                        e.end_time,
                    );
                    record.add_evicted(evicted_key, &e);
                    history.push_front(Arc::new(record));
                    h = Cursor::At(history.len() - 1);
                } else {
                    // look for matching history interval
                    'matching: loop {
                        let i = match h {
                            Cursor::Nil => break 'matching,
                            // Adding to a detached element is lost, InsertAfter on it is a
                            // no-op, and its Prev() is nil.
                            Cursor::Detached => break 'matching,
                            Cursor::At(i) => i,
                        };
                        let history_element = Arc::clone(&history[i]);
                        match history_element.match_and_add(
                            evicted_key,
                            evicted_element.begin_time,
                            &e,
                        ) {
                            IS_MATCH => {
                                // automatically added
                                break 'matching;
                            }
                            // not matching, create a new record and insert
                            IS_TOO_YOUNG => {
                                let record = new_stmt_summary_by_digest_evicted_element(
                                    evicted_element.begin_time,
                                    e.end_time,
                                );
                                record.add_evicted(evicted_key, &e);
                                history.insert(i + 1, Arc::new(record));
                                break 'matching;
                            }
                            _ => {
                                // isTooOld
                                if i == 0 {
                                    // if digest older than all records in ssbde.history.
                                    let record = new_stmt_summary_by_digest_evicted_element(
                                        evicted_element.begin_time,
                                        e.end_time,
                                    );
                                    record.add_evicted(evicted_key, &e);
                                    history.push_front(Arc::new(record));
                                    h = Cursor::At(1);
                                    break 'matching;
                                }
                                h = Cursor::At(i - 1);
                            }
                        }
                    }
                }
            }

            // prevent exceeding history size
            while history.len() > history_size && !history.is_empty() {
                history.pop_front();
                h = match h {
                    Cursor::At(0) => Cursor::Detached,
                    Cursor::At(i) => Cursor::At(i - 1),
                    other => other,
                };
            }
        }
    }

    /// Clear up all records in stmtSummaryByDigestEvicted
    // go: stmtSummaryByDigestEvicted.Clear L1
    pub fn clear(&self) {
        self.history.lock().clear();
    }

    /// ToEvictedCountDatum converts history evicted record to `evicted count` record's datum.
    // go: stmtSummaryByDigestEvicted.ToEvictedCountDatum L1
    pub fn to_evicted_count_datum(&self) -> Vec<Vec<Datum>> {
        let history = self.history.lock();
        let mut records = Vec::with_capacity(history.len());
        for se_element in history.iter().rev() {
            let record = se_element.to_evicted_count_datum();
            if !record.is_empty() {
                records.push(record);
            }
        }
        records
    }

    // go: stmtSummaryByDigestEvicted.collectHistorySummaries L1
    pub(crate) fn collect_history_summaries(
        &self,
        history_size: usize,
    ) -> Vec<Arc<StmtSummaryByDigestEvictedElement>> {
        self.history
            .lock()
            .iter()
            .take(history_size)
            .map(Arc::clone)
            .collect()
    }

    /// The latest record (`ssbde.history.Back()` under the lock, in `getStmtEvictedOtherRow`).
    // glue: the locked block of getStmtEvictedOtherRow
    pub(crate) fn back(&self) -> Option<Arc<StmtSummaryByDigestEvictedElement>> {
        self.history.lock().back().map(Arc::clone)
    }
}

impl StmtSummaryByDigestEvictedElement {
    /// add an evicted record to stmtSummaryByDigestEvictedElement
    // go: stmtSummaryByDigestEvictedElement.addEvicted L1
    fn add_evicted(&self, digest_key: Option<&StmtDigestKey>, digest_value: &ElementInner) {
        if digest_key.is_some() {
            self.count.fetch_add(1, Ordering::SeqCst);
            add_info(&self.other_summary, digest_value);
        }
    }

    /// matchAndAdd check time interval of seElement and digestValue.
    /// if matches, it will add the digest and return enum match
    /// if digest too old, it will return enum tooOld and do nothing
    /// if digest too young, it will return enum tooYoung and do nothing
    // go: stmtSummaryByDigestEvictedElement.matchAndAdd L1
    fn match_and_add(
        &self,
        digest_key: Option<&StmtDigestKey>,
        digest_begin_time: i64,
        digest_value: &ElementInner,
    ) -> i32 {
        let (s_begin_time, s_end_time) = (self.begin_time, self.end_time);
        let (e_begin_time, e_end_time) = (digest_begin_time, digest_value.end_time);
        if s_begin_time <= e_begin_time && e_end_time <= s_end_time {
            self.add_evicted(digest_key, digest_value);
            return IS_MATCH;
        } else if e_end_time <= s_begin_time {
            return IS_TOO_OLD;
        }
        IS_TOO_YOUNG
    }

    /// toEvictedCountDatum converts evicted record to `EvictedCount` record's datum.
    // go: stmtSummaryByDigestEvictedElement.toEvictedCountDatum L1
    pub(crate) fn to_evicted_count_datum(&self) -> Vec<Datum> {
        let local = gotime::local();
        vec![
            new_time_datum(new_time(
                from_go_time(&gotime::unix(self.begin_time, 0).in_loc(&local)),
                mysql::TypeTimestamp,
                0,
            )),
            new_time_datum(new_time(
                from_go_time(&gotime::unix(self.end_time, 0).in_loc(&local)),
                mysql::TypeTimestamp,
                0,
            )),
            new_int_datum(self.count()),
        ]
    }

    /// The number of digests evicted into this record.
    // glue: read of count (Go reads the field in toEvictedCountDatum)
    pub fn count(&self) -> i64 {
        self.count.load(Ordering::SeqCst)
    }
}

impl StmtSummaryByDigestMap {
    /// ToEvictedCountDatum returns evicted-count rows for `STATEMENTS_SUMMARY_EVICTED`.
    // go: stmtSummaryByDigestMap.ToEvictedCountDatum L1
    pub fn to_evicted_count_datum(&self) -> Vec<Vec<Datum>> {
        self.other.to_evicted_count_datum()
    }
}

/// addInfo adds information in addWith into addTo.
// go: addInfo L2 (the inputs the new stack does not collect are not kept, see StmtExecInfo)
fn add_info(add_to: &StmtSummaryByDigestElement, add_with: &ElementInner) {
    let mut add_to = add_to.inner.lock();

    // user
    for user in &add_with.auth_users {
        add_to.auth_users.insert(user.clone());
    }

    // execCount and sumWarnings
    add_to.exec_count += add_with.exec_count;
    add_to.sum_warnings += add_with.sum_warnings;

    // latency
    add_to.sum_latency += add_with.sum_latency;
    if add_to.max_latency < add_with.max_latency {
        add_to.max_latency = add_with.max_latency;
    }
    if add_to.min_latency > add_with.min_latency {
        add_to.min_latency = add_with.min_latency;
    }
    add_to.sum_parse_latency += add_with.sum_parse_latency;
    if add_to.max_parse_latency < add_with.max_parse_latency {
        add_to.max_parse_latency = add_with.max_parse_latency;
    }
    add_to.sum_compile_latency += add_with.sum_compile_latency;
    if add_to.max_compile_latency < add_with.max_compile_latency {
        add_to.max_compile_latency = add_with.max_compile_latency;
    }

    // coprocessor
    add_to.sum_num_cop_tasks += add_with.sum_num_cop_tasks;
    if add_to.max_cop_process_time < add_with.max_cop_process_time {
        add_to.max_cop_process_time = add_with.max_cop_process_time;
        add_to.max_cop_process_address = add_with.max_cop_process_address.clone();
    }
    if add_to.max_cop_wait_time < add_with.max_cop_wait_time {
        add_to.max_cop_wait_time = add_with.max_cop_wait_time;
        add_to.max_cop_wait_address = add_with.max_cop_wait_address.clone();
    }

    // TiKV
    add_to.sum_process_time += add_with.sum_process_time;
    if add_to.max_process_time < add_with.max_process_time {
        add_to.max_process_time = add_with.max_process_time;
    }
    add_to.sum_wait_time += add_with.sum_wait_time;
    if add_to.max_wait_time < add_with.max_wait_time {
        add_to.max_wait_time = add_with.max_wait_time;
    }
    add_to.sum_backoff_time += add_with.sum_backoff_time;
    if add_to.max_backoff_time < add_with.max_backoff_time {
        add_to.max_backoff_time = add_with.max_backoff_time;
    }

    add_to.sum_total_keys += add_with.sum_total_keys;
    if add_to.max_total_keys < add_with.max_total_keys {
        add_to.max_total_keys = add_with.max_total_keys;
    }
    add_to.sum_processed_keys += add_with.sum_processed_keys;
    if add_to.max_processed_keys < add_with.max_processed_keys {
        add_to.max_processed_keys = add_with.max_processed_keys;
    }
    add_to.sum_rocksdb_delete_skipped_count += add_with.sum_rocksdb_delete_skipped_count;
    if add_to.max_rocksdb_delete_skipped_count < add_with.max_rocksdb_delete_skipped_count {
        add_to.max_rocksdb_delete_skipped_count = add_with.max_rocksdb_delete_skipped_count;
    }
    add_to.sum_rocksdb_key_skipped_count += add_with.sum_rocksdb_key_skipped_count;
    if add_to.max_rocksdb_key_skipped_count < add_with.max_rocksdb_key_skipped_count {
        add_to.max_rocksdb_key_skipped_count = add_with.max_rocksdb_key_skipped_count;
    }
    add_to.sum_rocksdb_block_cache_hit_count += add_with.sum_rocksdb_block_cache_hit_count;
    if add_to.max_rocksdb_block_cache_hit_count < add_with.max_rocksdb_block_cache_hit_count {
        add_to.max_rocksdb_block_cache_hit_count = add_with.max_rocksdb_block_cache_hit_count;
    }
    add_to.sum_rocksdb_block_read_count += add_with.sum_rocksdb_block_read_count;
    if add_to.max_rocksdb_block_read_count < add_with.max_rocksdb_block_read_count {
        add_to.max_rocksdb_block_read_count = add_with.max_rocksdb_block_read_count;
    }
    add_to.sum_rocksdb_block_read_byte += add_with.sum_rocksdb_block_read_byte;
    if add_to.max_rocksdb_block_read_byte < add_with.max_rocksdb_block_read_byte {
        add_to.max_rocksdb_block_read_byte = add_with.max_rocksdb_block_read_byte;
    }

    // txn
    add_to.commit_count += add_with.commit_count;
    add_to.sum_prewrite_time += add_with.sum_prewrite_time;
    if add_to.max_prewrite_time < add_with.max_prewrite_time {
        add_to.max_prewrite_time = add_with.max_prewrite_time;
    }
    add_to.sum_commit_time += add_with.sum_commit_time;
    if add_to.max_commit_time < add_with.max_commit_time {
        add_to.max_commit_time = add_with.max_commit_time;
    }
    add_to.sum_get_commit_ts_time += add_with.sum_get_commit_ts_time;
    if add_to.max_get_commit_ts_time < add_with.max_get_commit_ts_time {
        add_to.max_get_commit_ts_time = add_with.max_get_commit_ts_time;
    }
    add_to.sum_commit_backoff_time += add_with.sum_commit_backoff_time;
    if add_to.max_commit_backoff_time < add_with.max_commit_backoff_time {
        add_to.max_commit_backoff_time = add_with.max_commit_backoff_time;
    }
    add_to.sum_resolve_lock_time += add_with.sum_resolve_lock_time;
    if add_to.max_resolve_lock_time < add_with.max_resolve_lock_time {
        add_to.max_resolve_lock_time = add_with.max_resolve_lock_time;
    }
    add_to.sum_local_latch_time += add_with.sum_local_latch_time;
    if add_to.max_local_latch_time < add_with.max_local_latch_time {
        add_to.max_local_latch_time = add_with.max_local_latch_time;
    }
    add_to.sum_write_keys += add_with.sum_write_keys;
    if add_to.max_write_keys < add_with.max_write_keys {
        add_to.max_write_keys = add_with.max_write_keys;
    }
    add_to.sum_write_size += add_with.sum_write_size;
    if add_to.max_write_size < add_with.max_write_size {
        add_to.max_write_size = add_with.max_write_size;
    }
    add_to.sum_prewrite_region_num += add_with.sum_prewrite_region_num;
    if add_to.max_prewrite_region_num < add_with.max_prewrite_region_num {
        add_to.max_prewrite_region_num = add_with.max_prewrite_region_num;
    }
    add_to.sum_txn_retry += add_with.sum_txn_retry;
    if add_to.max_txn_retry < add_with.max_txn_retry {
        add_to.max_txn_retry = add_with.max_txn_retry;
    }
    add_to.sum_backoff_times += add_with.sum_backoff_times;
    for (backoff_type, backoff_value) in &add_with.backoff_types {
        *add_to
            .backoff_types
            .entry(backoff_type.clone())
            .or_insert(0) += backoff_value;
    }

    // plan cache
    add_to.plan_cache_hits += add_with.plan_cache_hits;

    // other
    add_to.sum_affected_rows += add_with.sum_affected_rows;
    add_to.sum_mem += add_with.sum_mem;
    if add_to.max_mem < add_with.max_mem {
        add_to.max_mem = add_with.max_mem;
    }
    add_to.sum_disk += add_with.sum_disk;
    if add_to.max_disk < add_with.max_disk {
        add_to.max_disk = add_with.max_disk;
    }
    if add_to.first_seen.after(&add_with.first_seen) {
        add_to.first_seen = add_with.first_seen.clone();
    }
    if add_to.last_seen.before(&add_with.last_seen) {
        add_to.last_seen = add_with.last_seen.clone();
    }
    add_to.exec_retry_count += add_with.exec_retry_count;
    add_to.exec_retry_time += add_with.exec_retry_time;
    add_to.sum_kv_total += add_with.sum_kv_total;
    add_to.sum_pd_total += add_with.sum_pd_total;
    add_to.sum_backoff_total += add_with.sum_backoff_total;
    add_to.sum_write_sql_resp_total += add_with.sum_write_sql_resp_total;
    add_to.sum_tidb_cpu += add_with.sum_tidb_cpu;
    add_to.sum_tikv_cpu += add_with.sum_tikv_cpu;
    add_to.ru_summary.merge(&add_with.ru_summary);
    add_to.sum_errors += add_with.sum_errors;

    // resourceGroupName might not be inited because when it is a evicted item.
    add_to.resource_group_name = add_with.resource_group_name.clone();
}

#[cfg(test)]
#[path = "evicted_tests.rs"]
mod tests;
