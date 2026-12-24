//! go-file: pkg/table/tables/cache.go
//!
//! Cached table implementation (`CachedTableImpl`), immutable sorted KV snapshot
//! (`ImmutableKvCache`), lock-free read hot path (`TryReadFromCache`), and background
//! control-plane lease/load orchestration (`UpdateLockForRead`, `renewLease`), block D06.4 part 2
//! (`specs/D06.4-table/cached-table-spec.md` §3–§4).
//!
//! Write-path-only methods (`AddRecord`, `txnCtxAddCachedTable`, `UpdateRecord`, `RemoveRecord`,
//! `WriteLockAndKeepAlive`, `renew`, `lockForWrite`) are permanently exempted (`X`, Rule 11).

use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};

use arc_swap::ArcSwapOption;
use async_trait::async_trait;
use tidb_base::Error;
use tidb_kv::error::is_txn_retryable_error;
use tidb_kv::key::Key;
use tidb_model::TableInfo;
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};
use tokio_util::sync::CancellationToken;

use crate::autoid::Allocators;
use crate::table::{
    CachedTable, ColumnRef, IndexRef, PartitionedTable, PhysicalTable, Table, TableRef, Type,
};
use crate::tables::TableCommon;
use crate::tables::state_remote::{StateRemote, TableCacheMetaStore, new_state_remote};

// go-exception: X cachedTable.AddRecord (write path only, D06.4 spec §1.2)
// go-exception: X txnCtxAddCachedTable (write path only, D06.4 spec §1.2)
// go-exception: X cachedTable.UpdateRecord (write path only, D06.4 spec §1.2)
// go-exception: X cachedTable.RemoveRecord (write path only, D06.4 spec §1.2)
// go-exception: X cachedTable.WriteLockAndKeepAlive (write path only, D06.4 cached-table-spec.md §1.2, Rule 11)
// go-exception: X cachedTable.renew (write path only, D06.4 cached-table-spec.md §1.2, Rule 11)
// go-exception: X cachedTable.lockForWrite (write path only, D06.4 cached-table-spec.md §1.2, Rule 11)

/// Protective upper bound on raw KV bytes loaded into an [`ImmutableKvCache`] (256 MiB).
///
/// TiDB's write path caps cached tables at 64 MiB (`cachedTableSizeLimit`); this 4x load-side
/// guardrail prevents control-plane OOM if another node bypasses the write cap and also guarantees
/// that `u32` byte offsets inside [`ImmutableKvCache`] never overflow
/// (`specs/D06.4-table/cached-table-spec.md` §4.1.4 & §5).
pub const MAX_CACHED_TABLE_LOAD_BYTES: usize = 256 * 1024 * 1024;

/// Contiguous, immutable, lexicographically sorted KV snapshot of a cached table
/// (`specs/D06.4-table/cached-table-spec.md` §4.1).
///
/// Replaces Go's red-black tree `kv.MemBuffer` on the read-only hot path: ~1.05x raw KV bytes,
/// zero per-key heap allocations, zero locks on reads, O(log N) binary-search point lookups, and
/// zero-copy `&[u8]` slice range iteration.
#[derive(Debug)]
pub struct ImmutableKvCache {
    key_bytes: Box<[u8]>,
    val_bytes: Box<[u8]>,
    /// Cumulative `(key_end, val_end)` offsets for each entry; start offset is the previous entry's
    /// end (or 0 for entry 0).
    ends: Box<[(u32, u32)]>,
    raw_kv_bytes: i64,
}

/// Builder that constructs an [`ImmutableKvCache`] in a single ascending pass over `[t{tid}, t{tid+1})`.
#[derive(Debug)]
pub struct ImmutableKvCacheBuilder {
    key_bytes: Vec<u8>,
    val_bytes: Vec<u8>,
    ends: Vec<(u32, u32)>,
    raw_kv_bytes: usize,
    max_bytes: usize,
}

/// Creates a new [`ImmutableKvCacheBuilder`] bounded by `max_bytes` (Go `newMemBuffer` L2).
// go: newMemBuffer L2 (builds immutable flat sorted KV snapshot instead of empty txn MemBuffer)
pub fn new_mem_buffer(max_bytes: usize) -> ImmutableKvCacheBuilder {
    ImmutableKvCacheBuilder::new(max_bytes)
}

impl ImmutableKvCacheBuilder {
    /// Creates an empty builder enforcing `max_bytes` (clamped below `u32::MAX` so offsets cannot
    /// overflow).
    // glue: constructor for ImmutableKvCacheBuilder
    pub fn new(max_bytes: usize) -> Self {
        Self {
            key_bytes: Vec::new(),
            val_bytes: Vec::new(),
            ends: Vec::new(),
            raw_kv_bytes: 0,
            max_bytes: max_bytes.min(u32::MAX as usize),
        }
    }

    /// Appends one `(key, value)` pair. Keys MUST be strictly ascending in byte lexicographical
    /// order (as returned by TiKV range scans).
    // glue: single-pass sorted append with OOM guardrail
    pub fn push(&mut self, key: &[u8], val: &[u8]) -> Result<(), Error> {
        if let Some(prev_key) = self.last_key()
            && key <= prev_key
        {
            return Err(tidb_base::errors::new(
                "cached table KV scan returned out-of-order or duplicate key",
            ));
        }
        let next_raw = self
            .raw_kv_bytes
            .checked_add(key.len())
            .and_then(|n| n.checked_add(val.len()))
            .ok_or_else(|| tidb_base::errors::new("cached table KV size overflow"))?;
        if next_raw > self.max_bytes {
            return Err(tidb_base::errors::new(format!(
                "cached table load exceeded safety limit ({next_raw} > {} bytes)",
                self.max_bytes
            )));
        }
        let next_key_end = self
            .key_bytes
            .len()
            .checked_add(key.len())
            .and_then(|n| u32::try_from(n).ok())
            .ok_or_else(|| tidb_base::errors::new("cached table key buffer u32 overflow"))?;
        let next_val_end = self
            .val_bytes
            .len()
            .checked_add(val.len())
            .and_then(|n| u32::try_from(n).ok())
            .ok_or_else(|| tidb_base::errors::new("cached table value buffer u32 overflow"))?;

        self.key_bytes.extend_from_slice(key);
        self.val_bytes.extend_from_slice(val);
        self.ends.push((next_key_end, next_val_end));
        self.raw_kv_bytes = next_raw;
        Ok(())
    }

    // glue: inspect previous key slice to enforce sorted invariant
    fn last_key(&self) -> Option<&[u8]> {
        let len = self.ends.len();
        if len == 0 {
            return None;
        }
        let k_end = self.ends[len - 1].0 as usize;
        let k_start = if len == 1 {
            0
        } else {
            self.ends[len - 2].0 as usize
        };
        Some(&self.key_bytes[k_start..k_end])
    }

    /// Freezes the collected buffers into an [`ImmutableKvCache`].
    // glue: finalize builder into compact boxed slices
    pub fn finish(self) -> ImmutableKvCache {
        ImmutableKvCache {
            key_bytes: self.key_bytes.into_boxed_slice(),
            val_bytes: self.val_bytes.into_boxed_slice(),
            ends: self.ends.into_boxed_slice(),
            raw_kv_bytes: self.raw_kv_bytes as i64,
        }
    }
}

impl ImmutableKvCache {
    /// Returns an empty [`ImmutableKvCache`].
    // glue: empty snapshot helper
    pub fn empty() -> Self {
        Self {
            key_bytes: Box::new([]),
            val_bytes: Box::new([]),
            ends: Box::new([]),
            raw_kv_bytes: 0,
        }
    }

    /// Number of KV entries stored in this snapshot.
    // glue: entry count
    pub fn len(&self) -> usize {
        self.ends.len()
    }

    /// Whether the snapshot contains zero KV entries.
    // glue: emptiness check
    pub fn is_empty(&self) -> bool {
        self.ends.is_empty()
    }

    /// Total raw `key.len() + val.len()` bytes recorded at load time (matches Go `totalSize`).
    // glue: raw KV byte count
    pub fn raw_kv_bytes(&self) -> i64 {
        self.raw_kv_bytes
    }

    /// Approximate heap footprint of this snapshot in bytes.
    // glue: heap footprint estimate
    pub fn mem_size(&self) -> usize {
        self.key_bytes.len()
            + self.val_bytes.len()
            + self.ends.len() * std::mem::size_of::<(u32, u32)>()
    }

    // glue: slice key bytes at index
    #[inline]
    fn key_at(&self, idx: usize) -> &[u8] {
        let k_start = if idx == 0 {
            0
        } else {
            self.ends[idx - 1].0 as usize
        };
        let k_end = self.ends[idx].0 as usize;
        &self.key_bytes[k_start..k_end]
    }

    /// Returns the raw value slice at `idx`. Panics if `idx >= self.len()`.
    // glue: slice value bytes at index (rs-native-opt, #658)
    #[inline]
    pub fn val_at(&self, idx: usize) -> &[u8] {
        let v_start = if idx == 0 {
            0
        } else {
            self.ends[idx - 1].1 as usize
        };
        let v_end = self.ends[idx].1 as usize;
        &self.val_bytes[v_start..v_end]
    }

    /// Returns the `(key, value)` pair at `idx`, if in bounds.
    // glue: indexed entry lookup
    #[inline]
    pub fn entry_at(&self, idx: usize) -> Option<(&[u8], &[u8])> {
        if idx < self.ends.len() {
            Some((self.key_at(idx), self.val_at(idx)))
        } else {
            None
        }
    }

    /// Lower-bound binary search within `[lo, hi)`: returns the first index `i` in `[lo, hi]`
    /// such that `key_at(i) >= target` (or `hi` if all keys in `[lo, hi)` are `< target`).
    // glue: bounded binary search lower bound (D16.1 Item 2, rs-native-opt)
    #[inline]
    pub fn partition_point_in(&self, lo: usize, hi: usize, target: &[u8]) -> usize {
        let mut hi = hi.min(self.ends.len());
        let mut lo = lo.min(hi);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.key_at(mid) < target {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    }

    /// Lower-bound binary search: returns the first index `i` such that `key_at(i) >= target`
    /// (or `self.len()` if all keys are `< target`).
    // glue: binary search lower bound
    #[inline]
    pub fn partition_point(&self, target: &[u8]) -> usize {
        self.partition_point_in(0, self.ends.len(), target)
    }

    // glue: single-key lookup within non-empty `[lo, hi)` with O(1) adjacent fast path (D16.1 Item 2)
    #[inline]
    fn lookup_one_in(&self, lo: usize, hi: usize, key: &[u8]) -> (usize, Option<usize>) {
        debug_assert!(lo < hi && hi <= self.ends.len());
        match self.key_at(lo).cmp(key) {
            std::cmp::Ordering::Equal => (lo, Some(lo)),
            std::cmp::Ordering::Greater => (lo, None),
            std::cmp::Ordering::Less => {
                let pos = self.partition_point_in(lo + 1, hi, key);
                if pos < hi && self.key_at(pos) == key {
                    (pos, Some(pos))
                } else {
                    (pos, None)
                }
            }
        }
    }

    // glue: divide-and-conquer recursive step for lookup_sorted_exact_by (D16.1 Item 2)
    fn lookup_sorted_exact_rec<'a, F>(
        &self,
        k_lo: usize,
        k_hi: usize,
        key_fn: &F,
        lo: usize,
        hi: usize,
        out: &mut [Option<usize>],
    ) where
        F: Fn(usize) -> &'a [u8],
    {
        if k_lo >= k_hi {
            return;
        }
        if lo >= hi {
            out[k_lo..k_hi].fill(None);
            return;
        }
        let mid = k_lo + (k_hi - k_lo) / 2;
        let key = key_fn(mid);

        let mut dup_l = mid;
        while dup_l > k_lo && key_fn(dup_l - 1) == key {
            dup_l -= 1;
        }
        let mut dup_r = mid + 1;
        while dup_r < k_hi && key_fn(dup_r) == key {
            dup_r += 1;
        }

        let (pos, res) = self.lookup_one_in(lo, hi, key);
        out[dup_l..dup_r].fill(res);

        if k_lo < dup_l {
            self.lookup_sorted_exact_rec(k_lo, dup_l, key_fn, lo, pos, out);
        }
        if dup_r < k_hi {
            let right_lo = pos + usize::from(res.is_some());
            self.lookup_sorted_exact_rec(dup_r, k_hi, key_fn, right_lo, hi, out);
        }
    }

    /// Batch exact-key lookup for keys in non-decreasing lexicographical order supplied by
    /// `key_fn(0..k_len)` within `[lo, hi)` (D16.1 Item 2, `rs-native-opt`).
    ///
    /// Narrows `[lo, hi)` using the first and last keys first, then recurses by divide-and-conquer
    /// on the remaining keys so both uniformly distributed and clustered batches minimize
    /// comparisons and cache misses without allocating a temporary slice of key references.
    // glue: zero-allocation divide-and-conquer sorted batch lookup (D16.1 Item 2, rs-native-opt)
    pub fn lookup_sorted_exact_by<'a, F>(
        &self,
        k_len: usize,
        key_fn: &F,
        lo: usize,
        hi: usize,
        out: &mut [Option<usize>],
    ) where
        F: Fn(usize) -> &'a [u8],
    {
        assert_eq!(out.len(), k_len);
        if k_len == 0 {
            return;
        }
        let hi = hi.min(self.ends.len());
        let lo = lo.min(hi);
        if lo >= hi {
            out.fill(None);
            return;
        }

        // Narrow search window with first key and propagate across leading duplicates.
        let first_key = key_fn(0);
        let mut first_end = 1usize;
        while first_end < k_len && key_fn(first_end) == first_key {
            first_end += 1;
        }
        let (pos_first, res_first) = self.lookup_one_in(lo, hi, first_key);
        out[..first_end].fill(res_first);
        if first_end == k_len {
            return;
        }
        let inner_lo = pos_first + usize::from(res_first.is_some());
        if inner_lo >= hi {
            out[first_end..].fill(None);
            return;
        }

        // Narrow upper bound with last key and propagate across trailing duplicates.
        let last_key = key_fn(k_len - 1);
        let mut last_start = k_len - 1;
        while last_start > first_end && key_fn(last_start - 1) == last_key {
            last_start -= 1;
        }
        let (pos_last, res_last) = self.lookup_one_in(inner_lo, hi, last_key);
        out[last_start..].fill(res_last);
        if first_end < last_start {
            self.lookup_sorted_exact_rec(first_end, last_start, key_fn, inner_lo, pos_last, out);
        }
    }

    /// Batch exact-key lookup for a slice of keys sorted in non-decreasing lexicographical order
    /// within `[lo, hi)` (D16.1 Item 2, `rs-native-opt`).
    // glue: slice wrapper over lookup_sorted_exact_by (D16.1 Item 2, rs-native-opt)
    pub fn lookup_sorted_exact(
        &self,
        sorted_keys: &[&[u8]],
        lo: usize,
        hi: usize,
        out: &mut [Option<usize>],
    ) {
        self.lookup_sorted_exact_by(sorted_keys.len(), &|i| sorted_keys[i], lo, hi, out);
    }

    /// Point lookup for `key` returning its entry index in O(log N) with zero heap allocations.
    // glue: zero-copy point lookup returning entry index (rs-native-opt, #658)
    #[inline]
    pub fn find_index(&self, key: &[u8]) -> Option<usize> {
        let idx = self.partition_point(key);
        if idx < self.ends.len() && self.key_at(idx) == key {
            Some(idx)
        } else {
            None
        }
    }

    /// Point lookup for `key` in O(log N) with zero heap allocations.
    // glue: zero-copy point lookup
    #[inline]
    pub fn get(&self, key: &[u8]) -> Option<&[u8]> {
        self.find_index(key).map(|idx| self.val_at(idx))
    }

    /// Iterates over all `(key, value)` pairs in ascending key order.
    // glue: full forward iterator
    pub fn iter(&self) -> ImmutableKvCacheIter<'_> {
        ImmutableKvCacheIter {
            cache: self,
            pos: 0,
            end: self.ends.len(),
        }
    }

    /// Iterates over `(key, value)` pairs with `start <= key < end` (an empty `end` means unbounded
    /// upper end, matching TiDB `kv.Retriever.Iter`).
    // glue: zero-copy forward range iterator
    pub fn iter_range(&self, start: &[u8], end: &[u8]) -> ImmutableKvCacheIter<'_> {
        let lo = if start.is_empty() {
            0
        } else {
            self.partition_point(start)
        };
        let hi = if end.is_empty() {
            self.ends.len()
        } else {
            self.partition_point(end)
        };
        let pos = lo.min(hi);
        ImmutableKvCacheIter {
            cache: self,
            pos,
            end: hi,
        }
    }

    /// Iterates over `(key, value)` pairs strictly below `upper_bound` in descending key order
    /// (an empty `upper_bound` starts at the largest key, matching `kv.Retriever.IterReverse`).
    // glue: zero-copy reverse range iterator
    pub fn iter_reverse(&self, upper_bound: &[u8]) -> ImmutableKvCacheRevIter<'_> {
        let end = if upper_bound.is_empty() {
            self.ends.len()
        } else {
            self.partition_point(upper_bound)
        };
        ImmutableKvCacheRevIter {
            cache: self,
            next_back: end,
        }
    }
}

/// Zero-copy forward iterator over an [`ImmutableKvCache`] range.
pub struct ImmutableKvCacheIter<'a> {
    cache: &'a ImmutableKvCache,
    pos: usize,
    end: usize,
}

impl<'a> Iterator for ImmutableKvCacheIter<'a> {
    type Item = (&'a [u8], &'a [u8]);

    // glue: Iterator::next over ImmutableKvCache
    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.pos < self.end {
            let idx = self.pos;
            self.pos += 1;
            Some((self.cache.key_at(idx), self.cache.val_at(idx)))
        } else {
            None
        }
    }

    // glue: Iterator::size_hint over ImmutableKvCache
    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let rem = self.end - self.pos;
        (rem, Some(rem))
    }
}

impl ExactSizeIterator for ImmutableKvCacheIter<'_> {}

/// Zero-copy reverse iterator over an [`ImmutableKvCache`] range.
pub struct ImmutableKvCacheRevIter<'a> {
    cache: &'a ImmutableKvCache,
    next_back: usize,
}

impl<'a> Iterator for ImmutableKvCacheRevIter<'a> {
    type Item = (&'a [u8], &'a [u8]);

    // glue: reverse Iterator::next over ImmutableKvCache
    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.next_back > 0 {
            self.next_back -= 1;
            let idx = self.next_back;
            Some((self.cache.key_at(idx), self.cache.val_at(idx)))
        } else {
            None
        }
    }

    // glue: reverse Iterator::size_hint over ImmutableKvCache
    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.next_back, Some(self.next_back))
    }
}

impl ExactSizeIterator for ImmutableKvCacheRevIter<'_> {}

/// Dependency-inverted control-plane table scanner (`specs/D06.4-table/cached-table-spec.md` §2.3).
///
/// Implemented in `tidb-store` over the dedicated control-plane `ctrl_kv` client so full-table
/// scans never touch `ExecPool` and yield cooperatively on `ControlRuntime`.
#[async_trait]
pub trait TableSnapshotLoader: Send + Sync {
    /// Streams `[t{table_id}, t{table_id + 1})` at a fresh snapshot `start_ts`, enforcing
    /// `max_bytes` and exiting promptly when `cancel` is triggered.
    async fn scan_table_kv(
        &self,
        table_id: i64,
        max_bytes: usize,
        cancel: &CancellationToken,
    ) -> Result<(ImmutableKvCache, u64), Error>;
}

/// Control-plane runtime dependencies injected into every cached table via `CachedTable::init`
/// (`specs/D06.4-table/cached-table-spec.md` §2.3).
pub struct TableCacheRuntime {
    pub meta_store: Arc<dyn TableCacheMetaStore>,
    pub loader: Arc<dyn TableSnapshotLoader>,
    pub ctrl_handle: tokio::runtime::Handle,
    pub shutdown: CancellationToken,
}

impl TableCacheRuntime {
    /// Constructs a new [`TableCacheRuntime`].
    // glue: constructor for TableCacheRuntime
    pub fn new(
        meta_store: Arc<dyn TableCacheMetaStore>,
        loader: Arc<dyn TableSnapshotLoader>,
        ctrl_handle: tokio::runtime::Handle,
        shutdown: CancellationToken,
    ) -> Self {
        Self {
            meta_store,
            loader,
            ctrl_handle,
            shutdown,
        }
    }

    /// Cancels all child cached-table background tasks (called on `Domain::close`).
    // glue: domain shutdown hook
    pub fn shutdown(&self) {
        self.shutdown.cancel();
    }
}

/// Async single-permit gate over `Box<dyn StateRemote>` (Go `tokenLimit chan StateRemote`,
/// `cache.go:49-67`).
///
/// Uses `Arc<tokio::sync::Mutex<_>>` with RAII [`OwnedMutexGuard`] so panic or cancellation
/// always returns the handle without leaking the token.
struct TokenLimit {
    inner: Arc<AsyncMutex<Box<dyn StateRemote>>>,
}

impl TokenLimit {
    // glue: initialize capacity-1 token gate
    fn new(handle: Box<dyn StateRemote>) -> Self {
        Self {
            inner: Arc::new(AsyncMutex::new(handle)),
        }
    }

    /// Acquires the `StateRemote` handle asynchronously (Go `tokenLimit.TakeStateRemoteHandle`).
    // go: tokenLimit.TakeStateRemoteHandle L2 (async tokio Mutex lock_owned instead of channel recv)
    #[allow(dead_code)]
    async fn take_state_remote_handle(&self) -> OwnedMutexGuard<Box<dyn StateRemote>> {
        Arc::clone(&self.inner).lock_owned().await
    }

    /// Non-blocking O(1) try-acquire of the `StateRemote` handle
    /// (Go `tokenLimit.TakeStateRemoteHandleNoWait`).
    // go: tokenLimit.TakeStateRemoteHandleNoWait L2 (try_lock_owned instead of non-blocking select)
    fn take_state_remote_handle_no_wait(&self) -> Option<OwnedMutexGuard<Box<dyn StateRemote>>> {
        Arc::clone(&self.inner).try_lock_owned().ok()
    }

    /// Releases the `StateRemote` handle back to the gate (Go `tokenLimit.PutStateRemoteHandle`).
    /// Even if not called explicitly, dropping the RAII guard releases the handle.
    // go: tokenLimit.PutStateRemoteHandle L2 (RAII OwnedMutexGuard drop prevents panic/cancel leaks)
    fn put_state_remote_handle(guard: OwnedMutexGuard<Box<dyn StateRemote>>) {
        drop(guard);
    }
}

/// Computes `oracle.GoTimeToTS(oracle.GetTimeFromTS(ts).Add(leaseDuration))` (`cache.go:76`).
// go: leaseFromTS L1
pub fn lease_from_ts(ts: u64, lease_duration: Duration) -> u64 {
    const PHYSICAL_SHIFT_BITS: u64 = 18;
    const MAX_PHYSICAL_MS: u64 = u64::MAX >> PHYSICAL_SHIFT_BITS;
    let physical_ms = ts >> PHYSICAL_SHIFT_BITS;
    let add_ms = lease_duration.as_millis().min(u128::from(MAX_PHYSICAL_MS)) as u64;
    physical_ms.saturating_add(add_ms).min(MAX_PHYSICAL_MS) << PHYSICAL_SHIFT_BITS
}

/// Snapshot slot stored inside `ArcSwapOption<CacheEntry>`.
///
/// `lease` is an `Arc<AtomicU64>` shared between the loading placeholder and the loaded snapshot
/// of the same `generation`, so concurrent `renew_lease` calls advance the lease in-place without
/// overwriting a newly loaded `snapshot` and without losing renewals across the load publish
/// (`specs/D06.4-table/cached-table-spec.md` §3.3).
struct CacheEntry {
    generation: u64,
    start: u64,
    lease: Arc<AtomicU64>,
    snapshot: Option<Arc<ImmutableKvCache>>,
}

struct CachedTableInner {
    table_id: i64,
    cache_data: ArcSwapOption<CacheEntry>,
    total_size: AtomicI64,
    next_gen: AtomicU64,
    token_limit: OnceLock<TokenLimit>,
    runtime: OnceLock<Arc<TableCacheRuntime>>,
    cancel: OnceLock<CancellationToken>,
}

impl CachedTableInner {
    // glue: construct uninitialized CachedTableInner
    fn new(table_id: i64) -> Self {
        Self {
            table_id,
            cache_data: ArcSwapOption::empty(),
            total_size: AtomicI64::new(0),
            next_gen: AtomicU64::new(0),
            token_limit: OnceLock::new(),
            runtime: OnceLock::new(),
            cancel: OnceLock::new(),
        }
    }

    // go: cachedTable.loadDataFromOriginalTable L2 (control-plane async TableSnapshotLoader stream)
    async fn load_data_from_original_table(
        loader: &Arc<dyn TableSnapshotLoader>,
        table_id: i64,
        cancel: &CancellationToken,
    ) -> Result<(ImmutableKvCache, u64), Error> {
        loader
            .scan_table_kv(table_id, MAX_CACHED_TABLE_LOAD_BYTES, cancel)
            .await
    }

    // go: cachedTable.updateLockForRead L2 (spawns async loader on ControlRuntime instead of ExecPool)
    async fn update_lock_for_read(
        weak: Weak<Self>,
        runtime: Arc<TableCacheRuntime>,
        cancel: CancellationToken,
        mut guard: OwnedMutexGuard<Box<dyn StateRemote>>,
        table_id: i64,
        ts: u64,
        lease_duration: Duration,
    ) {
        if cancel.is_cancelled() {
            TokenLimit::put_state_remote_handle(guard);
            return;
        }
        let lease = lease_from_ts(ts, lease_duration);
        let succ = match guard.lock_for_read(table_id, lease).await {
            Ok(s) => s,
            Err(err) => {
                tidb_base::log_warn!("lock cached table for read", "error" => &err);
                TokenLimit::put_state_remote_handle(guard);
                return;
            }
        };
        if !succ || cancel.is_cancelled() {
            TokenLimit::put_state_remote_handle(guard);
            return;
        }

        let Some(inner) = weak.upgrade() else {
            TokenLimit::put_state_remote_handle(guard);
            return;
        };
        let generation = inner.next_gen.fetch_add(1, Ordering::AcqRel) + 1;
        let lease_cell = Arc::new(AtomicU64::new(lease));
        inner.cache_data.store(Some(Arc::new(CacheEntry {
            generation,
            start: ts,
            lease: lease_cell,
            snapshot: None,
        })));
        drop(inner);

        // Release tokenLimit BEFORE loading data so renew_lease can run if loading takes > lease/2
        // (matching Go cache.go:196,216).
        TokenLimit::put_state_remote_handle(guard);

        let loader = Arc::clone(&runtime.loader);
        let load_cancel = cancel.clone();
        runtime.ctrl_handle.spawn(async move {
            if load_cancel.is_cancelled() {
                return;
            }
            let start = Instant::now();
            let res = Self::load_data_from_original_table(&loader, table_id, &load_cancel).await;
            tidb_metrics::observe_load_table_cache_duration(start.elapsed().as_secs_f64());
            let (cache, start_ts) = match res {
                Ok(v) => v,
                Err(err) => {
                    if !load_cancel.is_cancelled() {
                        tidb_base::log_info!("load data from table fail", "error" => &err);
                    }
                    return;
                }
            };
            if load_cancel.is_cancelled() {
                return;
            }
            let Some(inner) = weak.upgrade() else {
                return;
            };
            let raw_bytes = cache.raw_kv_bytes();
            let cache = Arc::new(cache);
            let cur = inner.cache_data.load_full();
            if let Some(cur) = cur
                && cur.generation == generation
            {
                // Share `cur.lease` (Arc<AtomicU64>) so any concurrent renew_lease on this
                // generation advances the exact same atomic lease cell.
                let next = Arc::new(CacheEntry {
                    generation,
                    start: start_ts,
                    lease: Arc::clone(&cur.lease),
                    snapshot: Some(cache),
                });
                let prev = inner.cache_data.compare_and_swap(&Some(cur), Some(next));
                if prev
                    .as_ref()
                    .is_some_and(|p| p.generation == generation && p.snapshot.is_none())
                {
                    inner.total_size.store(raw_bytes, Ordering::Release);
                }
            }
        });
    }

    // go: cachedTable.renewLease L2 (spawns on ControlRuntime; updates shared Arc<AtomicU64> lease in-place)
    async fn renew_lease(
        weak: Weak<Self>,
        cancel: CancellationToken,
        mut guard: OwnedMutexGuard<Box<dyn StateRemote>>,
        table_id: i64,
        ts: u64,
        captured: (u64, u64),
        lease_duration: Duration,
    ) {
        let (captured_gen, old_local_lease) = captured;
        if cancel.is_cancelled() {
            TokenLimit::put_state_remote_handle(guard);
            return;
        }
        let target_lease = lease_from_ts(ts, lease_duration);
        let new_lease = match guard
            .renew_read_lease(table_id, old_local_lease, target_lease)
            .await
        {
            Ok(v) => v,
            Err(err) => {
                if !is_txn_retryable_error(Some(&err)) {
                    tidb_base::log_warn!("Renew read lease error", "error" => &err);
                }
                TokenLimit::put_state_remote_handle(guard);
                return;
            }
        };
        TokenLimit::put_state_remote_handle(guard);

        if new_lease > 0
            && !cancel.is_cancelled()
            && let Some(inner) = weak.upgrade()
            && let Some(cur) = inner.cache_data.load_full()
            && cur.generation == captured_gen
        {
            // Advance lease in-place via shared Arc<AtomicU64>: never overwrites a concurrently
            // published snapshot and never touches a newer generation (spec §3.3 & §5).
            cur.lease.fetch_max(new_lease, Ordering::AcqRel);
        }
    }
}

/// Rust port of Go `cachedTable` (`pkg/table/tables/cache.go:41`).
///
/// Embeds [`TableCommon`] and manages a lock-free [`ImmutableKvCache`] slot with control-plane
/// lease renewal and RAII cancellation on drop.
pub struct CachedTableImpl {
    common: TableCommon,
    inner: Arc<CachedTableInner>,
}

/// Creates a new [`CachedTableImpl`] wrapping `tbl` (Go `newCachedTable`, `cache.go:120`).
// go: newCachedTable L1
pub fn new_cached_table(tbl: TableCommon) -> Result<TableRef, Error> {
    let tid = tbl.meta().id;
    Ok(Arc::new(CachedTableImpl {
        common: tbl,
        inner: Arc::new(CachedTableInner::new(tid)),
    }))
}

impl Drop for CachedTableImpl {
    // glue: RAII cancellation of all background load/renew tasks when CachedTableImpl drops
    fn drop(&mut self) {
        if let Some(cancel) = self.inner.cancel.get() {
            cancel.cancel();
        }
    }
}

impl CachedTableImpl {
    /// Returns the cancellation token installed by `init`, if initialized.
    // glue: child token combining table drop and domain shutdown
    fn effective_cancel(&self) -> Option<CancellationToken> {
        self.inner.cancel.get().cloned()
    }

    /// Returns the currently loaded `total_size` in bytes (tests / diagnostics).
    // glue: read atomic total_size
    pub fn total_size(&self) -> i64 {
        self.inner.total_size.load(Ordering::Acquire)
    }

    /// Returns the currently installed `(generation, start_ts, lease, has_snapshot)` (tests).
    // glue: inspect cache entry state for unit tests
    pub fn cache_state_for_test(&self) -> Option<(u64, u64, u64, bool)> {
        self.inner.cache_data.load_full().map(|e| {
            (
                e.generation,
                e.start,
                e.lease.load(Ordering::Acquire),
                e.snapshot.is_some(),
            )
        })
    }

    /// Initializes the cached table with a custom [`StateRemote`] handle (for deterministic unit
    /// tests such as ABA failpoint simulation without a SQL or TiKV store).
    // glue: test-only init with injected StateRemote
    pub fn init_with_state_remote(
        &self,
        handle: Box<dyn StateRemote>,
        runtime: Arc<TableCacheRuntime>,
    ) -> Result<(), Error> {
        let child = runtime.shutdown.child_token();
        if self.inner.runtime.set(runtime).is_err() {
            return Ok(());
        }
        let _ = self.inner.cancel.set(child);
        let _ = self.inner.token_limit.set(TokenLimit::new(handle));
        Ok(())
    }
}

impl CachedTable for CachedTableImpl {
    // go: cachedTable.Init L2 (injects TableCacheRuntime instead of sqlexec.SQLExecutor)
    fn init(&self, runtime: Arc<TableCacheRuntime>) -> Result<(), Error> {
        let handle = Box::new(new_state_remote(Arc::clone(&runtime.meta_store)));
        self.init_with_state_remote(handle, runtime)
    }

    // go: cachedTable.TryReadFromCache L1
    fn try_read_from_cache(
        &self,
        ts: u64,
        lease_duration: Duration,
    ) -> (Option<Arc<ImmutableKvCache>>, bool) {
        // rs-native-opt (#658): borrow `CacheEntry` via `ArcSwap::load()` guard instead of
        // `load_full()` to avoid atomic refcount inc/dec on the shared `CacheEntry` cache line
        // on every read hit.
        let guard = self.inner.cache_data.load();
        let Some(entry) = guard.as_deref() else {
            return (None, false);
        };
        let lease = entry.lease.load(Ordering::Acquire);
        if ts >= entry.start && ts < lease {
            const PHYSICAL_SHIFT_BITS: u64 = 18;
            let lease_ms = lease >> PHYSICAL_SHIFT_BITS;
            let now_ms = ts >> PHYSICAL_SHIFT_BITS;
            let distance = Duration::from_millis(lease_ms.saturating_sub(now_ms));

            if distance <= lease_duration / 2
                && let (Some(token), Some(rt), Some(cancel)) = (
                    self.inner.token_limit.get(),
                    self.inner.runtime.get(),
                    self.effective_cancel(),
                )
                && !cancel.is_cancelled()
                && let Some(guard) = token.take_state_remote_handle_no_wait()
            {
                let weak = Arc::downgrade(&self.inner);
                let tid = self.inner.table_id;
                let captured_gen = entry.generation;
                rt.ctrl_handle.spawn(CachedTableInner::renew_lease(
                    weak,
                    cancel,
                    guard,
                    tid,
                    ts,
                    (captured_gen, lease),
                    lease_duration,
                ));
            }
            let loading = entry.snapshot.is_none();
            return (entry.snapshot.as_ref().map(Arc::clone), loading);
        }
        (None, false)
    }

    // go: cachedTable.UpdateLockForRead L2 (spawns on ControlRuntime instead of ExecPool)
    fn update_lock_for_read(&self, ts: u64, lease_duration: Duration) {
        let (Some(token), Some(rt), Some(cancel)) = (
            self.inner.token_limit.get(),
            self.inner.runtime.get(),
            self.effective_cancel(),
        ) else {
            return;
        };
        if cancel.is_cancelled() {
            return;
        }
        if let Some(guard) = token.take_state_remote_handle_no_wait() {
            let weak = Arc::downgrade(&self.inner);
            let tid = self.inner.table_id;
            let rt_cloned = Arc::clone(rt);
            rt.ctrl_handle.spawn(CachedTableInner::update_lock_for_read(
                weak,
                rt_cloned,
                cancel,
                guard,
                tid,
                ts,
                lease_duration,
            ));
        }
    }

    // glue: diagnostic check whether Init succeeded
    fn is_initialized(&self) -> bool {
        self.inner.runtime.get().is_some() && self.inner.token_limit.get().is_some()
    }
}

impl Table for CachedTableImpl {
    // glue: embedded TableCommon.Cols
    fn cols(&self) -> &[ColumnRef] {
        self.common.cols()
    }
    // glue: embedded TableCommon.VisibleCols
    fn visible_cols(&self) -> &[ColumnRef] {
        self.common.visible_cols()
    }
    // glue: embedded TableCommon.HiddenCols
    fn hidden_cols(&self) -> &[ColumnRef] {
        self.common.hidden_cols()
    }
    // glue: embedded TableCommon.WritableCols
    fn writable_cols(&self) -> &[ColumnRef] {
        self.common.writable_cols()
    }
    // glue: embedded TableCommon.DeletableCols
    fn deletable_cols(&self) -> &[ColumnRef] {
        self.common.deletable_cols()
    }
    // glue: embedded TableCommon.FullHiddenColsAndVisibleCols
    fn full_hidden_cols_and_visible_cols(&self) -> &[ColumnRef] {
        self.common.full_hidden_cols_and_visible_cols()
    }
    // glue: embedded TableCommon.Indices
    fn indices(&self) -> &[IndexRef] {
        self.common.indices()
    }
    // glue: embedded TableCommon.DeletableIndices
    fn deletable_indices(&self) -> &[IndexRef] {
        self.common.deletable_indices()
    }
    // glue: embedded TableCommon.RecordPrefix
    fn record_prefix(&self) -> &Key {
        self.common.record_prefix()
    }
    // glue: embedded TableCommon.IndexPrefix
    fn index_prefix(&self) -> &Key {
        self.common.index_prefix()
    }
    // glue: embedded TableCommon.Allocators
    fn allocators(&self) -> Allocators {
        self.common.allocators()
    }
    // glue: embedded TableCommon.Meta
    fn meta(&self) -> &Arc<TableInfo> {
        self.common.meta()
    }
    // glue: embedded TableCommon.Type
    fn type_(&self) -> Type {
        self.common.type_()
    }
    // glue: embedded TableCommon.GetPartitionedTable (cached tables are never partitioned)
    fn get_partitioned_table(&self) -> Option<&dyn PartitionedTable> {
        None
    }
    // glue: type assertion t.(table.PhysicalTable) (M-IFACE)
    fn as_physical_table(&self) -> Option<&dyn PhysicalTable> {
        Some(self)
    }
    // glue: type assertion t.(table.CachedTable) (M-IFACE)
    fn as_cached_table(&self) -> Option<&dyn CachedTable> {
        Some(self)
    }
    // glue: A3 schema-cache size estimate (must stay invariant for SIEVE accounting; matches Go)
    fn mem_size(&self) -> u64 {
        self.common.mem_size()
    }
    // glue: type assertion (M-IFACE)
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl PhysicalTable for CachedTableImpl {
    // glue: embedded TableCommon.GetPhysicalID
    fn get_physical_id(&self) -> i64 {
        self.common.get_physical_id()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build_cache(keys: &[&[u8]]) -> ImmutableKvCache {
        let mut b = ImmutableKvCacheBuilder::new(MAX_CACHED_TABLE_LOAD_BYTES);
        for (i, k) in keys.iter().enumerate() {
            let v = format!("v{i}");
            b.push(k, v.as_bytes()).expect("push sorted key");
        }
        b.finish()
    }

    #[test]
    fn d161_lookup_sorted_exact_edge_cases() {
        // Empty cache.
        let empty = ImmutableKvCache::empty();
        let mut out = vec![Some(99); 2];
        empty.lookup_sorted_exact(&[b"a", b"b"], 0, 0, &mut out);
        assert_eq!(out, vec![None, None]);
        let mut empty_out: Vec<Option<usize>> = Vec::new();
        empty.lookup_sorted_exact(&[], 0, 0, &mut empty_out);

        // Single-entry cache.
        let one = build_cache(&[b"m"]);
        let mut out1 = vec![None; 4];
        one.lookup_sorted_exact(&[b"a", b"m", b"m", b"z"], 0, one.len(), &mut out1);
        assert_eq!(out1, vec![None, Some(0), Some(0), None]);

        // Multi-entry cache: boundaries, duplicates, all-hit, all-miss, sub-window, clamped bounds.
        let cache = build_cache(&[b"k01", b"k03", b"k05", b"k07", b"k09", b"k11"]);
        let mut out = vec![None; 6];
        cache.lookup_sorted_exact(
            &[b"k01", b"k03", b"k05", b"k07", b"k09", b"k11"],
            0,
            cache.len(),
            &mut out,
        );
        assert_eq!(
            out,
            vec![Some(0), Some(1), Some(2), Some(3), Some(4), Some(5)]
        );

        // All miss (before, between, after).
        let mut out_miss = vec![Some(0); 5];
        cache.lookup_sorted_exact(
            &[b"k00", b"k02", b"k04", b"k08", b"k99"],
            0,
            cache.len(),
            &mut out_miss,
        );
        assert_eq!(out_miss, vec![None; 5]);

        // All identical keys (hit and miss).
        let mut out_dup_hit = vec![None; 4];
        cache.lookup_sorted_exact(
            &[b"k05", b"k05", b"k05", b"k05"],
            0,
            cache.len(),
            &mut out_dup_hit,
        );
        assert_eq!(out_dup_hit, vec![Some(2); 4]);
        let mut out_dup_miss = vec![Some(1); 3];
        cache.lookup_sorted_exact(&[b"k06", b"k06", b"k06"], 0, cache.len(), &mut out_dup_miss);
        assert_eq!(out_dup_miss, vec![None; 3]);

        // Leading, middle, and trailing duplicates mixed with hits & misses.
        let mixed: [&[u8]; 10] = [
            b"k01", b"k01", b"k02", b"k05", b"k05", b"k05", b"k08", b"k11", b"k11", b"k12",
        ];
        let mut out_mixed = vec![None; mixed.len()];
        cache.lookup_sorted_exact(&mixed, 0, cache.len(), &mut out_mixed);
        assert_eq!(
            out_mixed,
            vec![
                Some(0),
                Some(0),
                None,
                Some(2),
                Some(2),
                Some(2),
                None,
                Some(5),
                Some(5),
                None,
            ]
        );

        // Restricted sub-window [1, 4) only sees k03, k05, k07.
        let mut out_win = vec![None; 5];
        cache.lookup_sorted_exact(
            &[b"k01", b"k03", b"k05", b"k07", b"k09"],
            1,
            4,
            &mut out_win,
        );
        assert_eq!(out_win, vec![None, Some(1), Some(2), Some(3), None]);

        // Clamped out-of-bounds [lo, hi) never panics.
        let mut out_clamped = vec![None; 2];
        cache.lookup_sorted_exact(&[b"k01", b"k11"], 0, 999, &mut out_clamped);
        assert_eq!(out_clamped, vec![Some(0), Some(5)]);
        cache.lookup_sorted_exact(&[b"k01", b"k11"], 99, 50, &mut out_clamped);
        assert_eq!(out_clamped, vec![None, None]);
    }

    #[test]
    fn d161_lookup_sorted_exact_fuzz_matches_get() {
        // Build a 4,096-entry cache with gaps (even keys 0, 2, 4, ..., 8190).
        let mut builder = ImmutableKvCacheBuilder::new(MAX_CACHED_TABLE_LOAD_BYTES);
        for i in 0u32..4096 {
            let k = (i * 2).to_be_bytes();
            let v = i.to_le_bytes();
            builder.push(&k, &v).unwrap();
        }
        let cache = builder.finish();

        // Deterministic xorshift64* PRNG across uniform, clustered, boundary, and duplicate batches.
        let mut rng: u64 = 0xD161_0003_CAFE_BABEu64;
        let mut next_u64 = || {
            rng ^= rng >> 12;
            rng ^= rng << 25;
            rng ^= rng >> 27;
            rng.wrapping_mul(0x2545_F491_4F6C_DD1D)
        };

        for round in 0..200 {
            let k_len = match round % 5 {
                0 => 1,
                1 => 2,
                2 => 50,
                3 => 128,
                _ => (next_u64() % 64) as usize,
            };
            let mut raw_keys: Vec<[u8; 4]> = Vec::with_capacity(k_len);
            let cluster_base = (next_u64() % 8000) as u32;
            for _ in 0..k_len {
                let v = match round % 4 {
                    // Uniform across entire domain including misses & out-of-bounds (>8190).
                    0 => (next_u64() % 8500) as u32,
                    // Tight cluster (sequential / adjacent keys).
                    1 => cluster_base + (next_u64() % 32) as u32,
                    // Heavy duplicates.
                    2 => ((next_u64() % 12) as u32) * 200,
                    // Exact hits + immediate neighbors.
                    _ => (next_u64() % 4096) as u32 * 2 + (next_u64() % 2) as u32,
                };
                raw_keys.push(v.to_be_bytes());
            }
            raw_keys.sort_unstable();
            let refs: Vec<&[u8]> = raw_keys.iter().map(|k| &k[..]).collect();
            let mut out = vec![Some(usize::MAX); k_len];
            cache.lookup_sorted_exact(&refs, 0, cache.len(), &mut out);

            for (i, &k) in refs.iter().enumerate() {
                let expected = cache.get(k);
                match (out[i], expected) {
                    (Some(idx), Some(val)) => {
                        let (got_k, got_v) = cache.entry_at(idx).expect("valid index");
                        assert_eq!(got_k, k, "round {round} idx {i}");
                        assert_eq!(got_v, val, "round {round} idx {i}");
                    }
                    (None, None) => {}
                    (got, exp) => {
                        panic!("round {round} idx {i} key={k:?}: got={got:?}, expected={exp:?}");
                    }
                }
            }
        }
    }
}
