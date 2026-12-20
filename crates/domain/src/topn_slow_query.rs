//! go-file: pkg/domain/topn_slow_query.go
//!
//! In-memory top-N and recent slow query tracking (`ADMIN SHOW SLOW`, `D06.5` / `D14.2 O-4a`).

use std::sync::Arc;

use parking_lot::Mutex;
use tidb_base::gostd::time::{self as gotime, Duration, Time};
use tidb_parser::ast::{ShowSlow, ShowSlowKind, ShowSlowType};
pub use tidb_sessionctx::context::SlowQueryInfo;

// glue: pkg/domain/topn_slow_query.go slowQueryHeap
#[derive(Debug, Default)]
struct SlowQueryHeap {
    data: Vec<Arc<SlowQueryInfo>>,
}

impl SlowQueryHeap {
    // go: slowQueryHeap.Len L1
    fn len(&self) -> usize {
        self.data.len()
    }

    // go: slowQueryHeap.Less L1
    fn less(&self, i: usize, j: usize) -> bool {
        self.data[i].duration < self.data[j].duration
    }

    // go: slowQueryHeap.Swap L1
    fn swap(&mut self, i: usize, j: usize) {
        self.data.swap(i, j);
    }

    // go: slowQueryHeap.Push L1
    fn push(&mut self, x: Arc<SlowQueryInfo>) {
        self.data.push(x);
    }

    // go: slowQueryHeap.Pop L1
    fn pop(&mut self) -> Option<Arc<SlowQueryInfo>> {
        self.data.pop()
    }

    // go-std: container/heap.up L1
    fn sift_up(&mut self, mut j: usize) {
        loop {
            if j == 0 {
                break;
            }
            let i = (j - 1) / 2;
            if !self.less(j, i) {
                break;
            }
            self.swap(i, j);
            j = i;
        }
    }

    // go-std: container/heap.down L1
    fn sift_down(&mut self, i0: usize, n: usize) {
        let mut i = i0;
        loop {
            let j1 = 2 * i + 1;
            if j1 >= n {
                break;
            }
            let mut j = j1;
            let j2 = j1 + 1;
            if j2 < n && self.less(j2, j1) {
                j = j2;
            }
            if !self.less(j, i) {
                break;
            }
            self.swap(i, j);
            i = j;
        }
    }

    // go-std: container/heap.Init L1
    fn heap_init(&mut self) {
        let n = self.len();
        for i in (0..n / 2).rev() {
            self.sift_down(i, n);
        }
    }

    // go-std: container/heap.Push L1
    fn heap_push(&mut self, x: Arc<SlowQueryInfo>) {
        self.push(x);
        let last = self.len() - 1;
        self.sift_up(last);
    }

    // go-std: container/heap.Pop L1
    fn heap_pop(&mut self) -> Option<Arc<SlowQueryInfo>> {
        let n = self.len();
        if n == 0 {
            return None;
        }
        self.swap(0, n - 1);
        self.sift_down(0, n - 1);
        self.pop()
    }

    // go: slowQueryHeap.RemoveExpired L1
    fn remove_expired(&mut self, now: &Time, period: Duration) {
        // Remove outdated slow query element.
        let mut idx = 0usize;
        for i in 0..self.data.len() {
            let outdate_time = self.data[i].start.add(period);
            if outdate_time.after(now) {
                if idx != i {
                    self.data[idx] = Arc::clone(&self.data[i]);
                }
                idx += 1;
            }
        }
        if self.data.len() == idx {
            return;
        }

        // Rebuild the heap.
        self.data.truncate(idx);
        self.heap_init();
    }

    // go: slowQueryHeap.Query L1
    fn query(&mut self, count: usize) -> Vec<Arc<SlowQueryInfo>> {
        // The sorted array still maintains the heap property.
        self.data.sort_by_key(|item| item.duration);

        // The result should be in decrease order.
        take_last_n(&self.data, count)
    }
}

// glue: pkg/domain/topn_slow_query.go slowQueryQueue
#[derive(Debug, Default)]
struct SlowQueryQueue {
    data: Vec<Arc<SlowQueryInfo>>,
    size: usize,
}

impl SlowQueryQueue {
    // go: slowQueryQueue.Enqueue L1
    fn enqueue(&mut self, info: Arc<SlowQueryInfo>) {
        if self.size == 0 {
            return;
        }
        if self.data.len() < self.size {
            self.data.push(info);
            return;
        }
        self.data.push(info);
        self.data.remove(0);
    }

    // go: slowQueryQueue.Query L1
    fn query(&self, count: usize) -> Vec<Arc<SlowQueryInfo>> {
        // Queue is empty.
        if self.data.is_empty() {
            return Vec::new();
        }
        take_last_n(&self.data, count)
    }
}

// go: takeLastN L1
fn take_last_n(data: &[Arc<SlowQueryInfo>], count: usize) -> Vec<Arc<SlowQueryInfo>> {
    let count = count.min(data.len());
    let mut ret = Vec::with_capacity(count);
    for item in data.iter().rev().take(count) {
        ret.push(Arc::clone(item));
    }
    ret
}

// glue: inner state guarded by Mutex in TopNSlowQueries (replaces Go actor channels ch/msgCh)
#[derive(Debug)]
struct TopNSlowQueriesInner {
    recent: SlowQueryQueue,
    user: SlowQueryHeap,
    internal: SlowQueryHeap,
    closed: bool,
}

/// Maintains two heaps to store recent slow queries (one for user's and one for internal)
/// and a FIFO recent queue (`pkg/domain/topn_slow_query.go:110`).
///
/// N = 30, period = 7 days by default.
#[derive(Debug)]
pub(crate) struct TopNSlowQueries {
    top_n: usize,
    period: Duration,
    inner: Mutex<TopNSlowQueriesInner>,
}

impl TopNSlowQueries {
    // go: newTopNSlowQueries L2 (uses Mutex-guarded state instead of Go ch/msgCh actor channels)
    pub(crate) fn new(top_n: usize, period: Duration, queue_size: usize) -> Self {
        Self {
            top_n,
            period,
            inner: Mutex::new(TopNSlowQueriesInner {
                recent: SlowQueryQueue {
                    data: Vec::with_capacity(queue_size),
                    size: queue_size,
                },
                user: SlowQueryHeap {
                    data: Vec::with_capacity(top_n),
                },
                internal: SlowQueryHeap {
                    data: Vec::with_capacity(top_n),
                },
                closed: false,
            }),
        }
    }

    // go: topNSlowQueries.Append L2 (acquires inner Mutex and drops writes after Close)
    pub(crate) fn append(&self, info: SlowQueryInfo) {
        let mut inner = self.inner.lock();
        if inner.closed {
            return;
        }
        let info = Arc::new(info);

        // Put into the recent queue.
        inner.recent.enqueue(Arc::clone(&info));

        if self.top_n == 0 {
            return;
        }
        let h = if info.internal {
            &mut inner.internal
        } else {
            &mut inner.user
        };

        // Heap is not full.
        if h.len() < self.top_n {
            h.heap_push(info);
            return;
        }

        // Replace the heap top.
        if info.duration > h.data[0].duration {
            h.heap_pop();
            h.heap_push(info);
        }
    }

    // go: topNSlowQueries.QueryAll L1
    #[allow(dead_code)] // parity with Go topNSlowQueries.QueryAll (default arm in topNSlowQueryLoop)
    pub(crate) fn query_all(&self) -> Vec<SlowQueryInfo> {
        let inner = self.inner.lock();
        inner.recent.data.iter().map(|i| (**i).clone()).collect()
    }

    // go: topNSlowQueries.RemoveExpired L1
    pub(crate) fn remove_expired(&self, now: &Time) {
        let mut inner = self.inner.lock();
        inner.user.remove_expired(now, self.period);
        inner.internal.remove_expired(now, self.period);
    }

    // go: topNSlowQueries.QueryRecent L1
    pub(crate) fn query_recent(&self, count: usize) -> Vec<SlowQueryInfo> {
        let inner = self.inner.lock();
        inner
            .recent
            .query(count)
            .into_iter()
            .map(|i| (*i).clone())
            .collect()
    }

    // go: topNSlowQueries.QueryTop L1
    pub(crate) fn query_top(&self, count: usize, kind: ShowSlowKind) -> Vec<SlowQueryInfo> {
        let mut inner = self.inner.lock();
        let ret = match kind {
            ShowSlowKind::ShowSlowKindDefault => inner.user.query(count),
            ShowSlowKind::ShowSlowKindInternal => inner.internal.query(count),
            ShowSlowKind::ShowSlowKindAll => {
                let mut tmp = Vec::with_capacity(inner.user.len() + inner.internal.len());
                tmp.extend(inner.user.data.iter().map(Arc::clone));
                tmp.extend(inner.internal.data.iter().map(Arc::clone));
                // Note: Rust's `sort_by_key` is stable whereas Go's `sort.Sort` is unstable
                // (ties on identical `Duration` preserve insertion order rather than pdqsort order).
                tmp.sort_by_key(|item| item.duration);
                take_last_n(&tmp, count)
            }
        };
        ret.into_iter().map(|i| (*i).clone()).collect()
    }

    // glue: dispatch ShowSlow request (matches Domain.topNSlowQueryLoop msgCh switch)
    // Go: `Domain.topNSlowQueryLoop` (`pkg/domain/domain.go:908,910`) casts `req.Count` (uint64)
    // to signed `int(req.Count)`. For count >= 2^63, `int(req.Count)` becomes negative and
    // `takeLastN` panics (`makeslice: cap out of range`), terminating `topNSlowQueryLoop` and
    // hanging the statement and every subsequent `ADMIN SHOW SLOW`. Per ruling R108 (#1352,
    // Constitution Art. 9.3, go-bug-fixed), tidb-rs saturates to `usize::MAX` and returns all
    // available rows safely.
    pub(crate) fn query(&self, show_slow: &ShowSlow) -> Vec<SlowQueryInfo> {
        let count = usize::try_from(show_slow.count).unwrap_or(usize::MAX);
        match show_slow.tp {
            ShowSlowType::ShowSlowTop => self.query_top(count, show_slow.kind),
            ShowSlowType::ShowSlowRecent => self.query_recent(count),
        }
    }

    // go: topNSlowQueries.Close L2 (marks closed under Mutex instead of closing Go channel)
    pub(crate) fn close(&self) {
        let mut inner = self.inner.lock();
        inner.closed = true;
    }

    // glue: default 7-day retention period matching Go domain.go:1356
    pub(crate) const DEFAULT_PERIOD: Duration = gotime::HOUR * 24 * 7;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk(sql: &str, dur_ms: i64, start_sec: i64, internal: bool) -> SlowQueryInfo {
        SlowQueryInfo {
            sql: sql.to_owned(),
            start: gotime::unix(start_sec, 0),
            duration: dur_ms * gotime::MILLISECOND,
            internal,
            ..Default::default()
        }
    }

    #[test]
    fn topn_and_recent_ordering_and_eviction() {
        let q = TopNSlowQueries::new(2, 100 * gotime::SECOND, 3);
        q.append(mk("u1", 10, 1000, false));
        q.append(mk("u2", 50, 1001, false));
        q.append(mk("u3", 30, 1002, false));
        q.append(mk("i1", 40, 1003, true));
        q.append(mk("i2", 20, 1004, true));
        q.append(mk("i3", 60, 1005, true));

        // Recent queue keeps last 3 in reverse arrival order.
        let recent: Vec<String> = q.query_recent(10).into_iter().map(|s| s.sql).collect();
        assert_eq!(recent, vec!["i3", "i2", "i1"]);
        let recent_one: Vec<String> = q.query_recent(1).into_iter().map(|s| s.sql).collect();
        assert_eq!(recent_one, vec!["i3"]);

        // Top user keeps top 2 by duration (descending).
        let top_user: Vec<String> = q
            .query_top(10, ShowSlowKind::ShowSlowKindDefault)
            .into_iter()
            .map(|s| s.sql)
            .collect();
        assert_eq!(top_user, vec!["u2", "u3"]);

        // Top internal keeps top 2 by duration (descending).
        let top_int: Vec<String> = q
            .query_top(10, ShowSlowKind::ShowSlowKindInternal)
            .into_iter()
            .map(|s| s.sql)
            .collect();
        assert_eq!(top_int, vec!["i3", "i1"]);

        // Top all merges user + internal heaps, sorted descending.
        let top_all: Vec<String> = q
            .query_top(3, ShowSlowKind::ShowSlowKindAll)
            .into_iter()
            .map(|s| s.sql)
            .collect();
        assert_eq!(top_all, vec!["i3", "u2", "i1"]);

        // QueryAll returns raw FIFO order of recent queue.
        let all: Vec<String> = q.query_all().into_iter().map(|s| s.sql).collect();
        assert_eq!(all, vec!["i1", "i2", "i3"]);
    }

    #[test]
    fn remove_expired_and_close() {
        let q = TopNSlowQueries::new(5, 10 * gotime::SECOND, 5);
        q.append(mk("old_user", 100, 1000, false));
        q.append(mk("fresh_user", 50, 1005, false));
        q.append(mk("old_int", 200, 1000, true));

        // At t=1010: old (1000+10 == 1010, NOT After(1010)) expires; fresh (1005+10=1015 > 1010) stays.
        q.remove_expired(&gotime::unix(1010, 0));
        let top_user: Vec<String> = q
            .query_top(5, ShowSlowKind::ShowSlowKindDefault)
            .into_iter()
            .map(|s| s.sql)
            .collect();
        assert_eq!(top_user, vec!["fresh_user"]);
        assert!(
            q.query_top(5, ShowSlowKind::ShowSlowKindInternal)
                .is_empty()
        );

        // After close, further appends are ignored.
        q.close();
        q.append(mk("after_close", 999, 1020, false));
        let top_user_after: Vec<String> = q
            .query_top(5, ShowSlowKind::ShowSlowKindDefault)
            .into_iter()
            .map(|s| s.sql)
            .collect();
        assert_eq!(top_user_after, vec!["fresh_user"]);
    }

    #[test]
    fn zero_capacity_does_not_panic() {
        let q = TopNSlowQueries::new(0, TopNSlowQueries::DEFAULT_PERIOD, 0);
        q.append(mk("q1", 10, 1000, false));
        assert!(q.query_recent(5).is_empty());
        assert!(q.query_top(5, ShowSlowKind::ShowSlowKindAll).is_empty());
    }

    /// Ruling R108 (#1352, Constitution Art. 9.3): counts >= 2^63 return all available rows
    /// instead of overflowing to negative `int` and panicking/killing `topNSlowQueryLoop`.
    #[test]
    fn count_ge_i64_max_returns_all_rows_without_panic() {
        let q = TopNSlowQueries::new(5, TopNSlowQueries::DEFAULT_PERIOD, 5);
        q.append(mk("u1", 10, 1000, false));
        q.append(mk("u2", 50, 1001, false));
        q.append(mk("i1", 30, 1002, true));

        for count in [1u64 << 63, u64::MAX] {
            let recent: Vec<String> = q
                .query(&ShowSlow {
                    tp: ShowSlowType::ShowSlowRecent,
                    count,
                    kind: ShowSlowKind::ShowSlowKindDefault,
                })
                .into_iter()
                .map(|s| s.sql)
                .collect();
            assert_eq!(recent, vec!["i1", "u2", "u1"]);

            let top_user: Vec<String> = q
                .query(&ShowSlow {
                    tp: ShowSlowType::ShowSlowTop,
                    count,
                    kind: ShowSlowKind::ShowSlowKindDefault,
                })
                .into_iter()
                .map(|s| s.sql)
                .collect();
            assert_eq!(top_user, vec!["u2", "u1"]);

            let top_int: Vec<String> = q
                .query(&ShowSlow {
                    tp: ShowSlowType::ShowSlowTop,
                    count,
                    kind: ShowSlowKind::ShowSlowKindInternal,
                })
                .into_iter()
                .map(|s| s.sql)
                .collect();
            assert_eq!(top_int, vec!["i1"]);

            let top_all: Vec<String> = q
                .query(&ShowSlow {
                    tp: ShowSlowType::ShowSlowTop,
                    count,
                    kind: ShowSlowKind::ShowSlowKindAll,
                })
                .into_iter()
                .map(|s| s.sql)
                .collect();
            assert_eq!(top_all, vec!["u2", "i1", "u1"]);
        }

        // Subsequent appends and queries keep working after count >= 2^63.
        q.append(mk("u3", 100, 1003, false));
        let top1: Vec<String> = q
            .query(&ShowSlow {
                tp: ShowSlowType::ShowSlowTop,
                count: 1,
                kind: ShowSlowKind::ShowSlowKindDefault,
            })
            .into_iter()
            .map(|s| s.sql)
            .collect();
        assert_eq!(top1, vec!["u3"]);
    }
}
