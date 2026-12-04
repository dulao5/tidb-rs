//! `TrackedAlloc` (A1 3.3, mapping rule `M-MEM`): the allocator of every large buffer (chunk
//! columns, row containers, hash tables, aggregation state, sort buffers). It records the
//! **real** number of bytes allocated and freed in a tracker and forwards to the global
//! allocator (jemalloc in tidb-server); it does not manage memory itself.
//!
//! Hot path (A1 3.3 item 2): an allocation only adds to the handle's pending counter; every
//! 64 KiB (either way) the pending bytes are recorded in the tracker tree with
//! [`Tracker::record`], which adds along the parent chain and updates `MaxConsumed`, but runs
//! no action, takes no action lock and never fails. The actions run at the next
//! [`Tracker::checkpoint`] (item 3), placed where Go calls `Consume` with a positive delta.
//! The batching error is at most 64 KiB per live handle; [`TrackedAlloc::flush`] records the
//! rest (and dropping the last clone of a handle does).
//!
//! `record` takes each ancestor's parent lock in turn and may set a metric: code that
//! allocates through a `TrackedAlloc` must not hold a tracker lock (it would lock itself).
//!
//! The pending counter is per handle (shared by its clones), not per thread: one atomic add
//! per allocation. Parallel workers each take their own account of the operator's tracker with
//! [`TrackedAlloc::new_account`] (N6 step 0b), so they do not contend on one counter and one
//! reference count; the tracker then lags the real total by at most 64 KiB per live account,
//! and each worker flushes its own account before its checkpoints.

use std::alloc::Layout;
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::AtomicI64;
use std::sync::atomic::Ordering::Relaxed;

use allocator_api2::alloc::AllocError;
use allocator_api2::alloc::Allocator;
use allocator_api2::alloc::Global;

use crate::tracker::Tracker;

/// The batch after which a handle's pending bytes are recorded in the tracker tree.
pub const TRACKED_ALLOC_BATCH: i64 = 64 << 10;

struct Account {
    tracker: Arc<Tracker>,
    pending: AtomicI64,
}

impl Drop for Account {
    // glue: records the remaining pending bytes when the last handle goes away
    fn drop(&mut self) {
        let d = self.pending.swap(0, Relaxed);
        if d != 0 {
            self.tracker.record(d);
        }
    }
}

/// A handle that allocates through the global allocator and accounts the bytes in a tracker.
/// Cheap to clone; clones share the pending counter.
#[derive(Clone)]
pub struct TrackedAlloc {
    account: Arc<Account>,
}

impl std::fmt::Debug for TrackedAlloc {
    // glue: Debug
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TrackedAlloc")
            .field("tracker", &self.account.tracker)
            .field("pending", &self.pending())
            .finish()
    }
}

impl TrackedAlloc {
    /// A handle accounting in `tracker` (a leaf, normally an operator's tracker).
    // glue: A1 TrackedAlloc
    pub fn new(tracker: Arc<Tracker>) -> TrackedAlloc {
        TrackedAlloc {
            account: Arc::new(Account {
                tracker,
                pending: AtomicI64::new(0),
            }),
        }
    }

    /// A handle on a new account of the same tracker: its own pending counter and reference
    /// count, not shared with `self` or its clones. For a parallel worker, so that workers on
    /// different cores do not contend on one cache line (N6 step 0b). A block allocated through
    /// one account may be freed through another of the same tracker: both record into it, so
    /// the total stays exact.
    // glue: A1 TrackedAlloc (per-worker account, N6 step 0b)
    pub fn new_account(&self) -> TrackedAlloc {
        TrackedAlloc::new(Arc::clone(&self.account.tracker))
    }

    /// The tracker the bytes are accounted in.
    // glue: A1 TrackedAlloc
    pub fn tracker(&self) -> &Arc<Tracker> {
        &self.account.tracker
    }

    /// Bytes allocated (positive) or freed (negative) and not yet recorded in the tracker.
    // glue: A1 TrackedAlloc
    pub fn pending(&self) -> i64 {
        self.account.pending.load(Relaxed)
    }

    /// Records the pending bytes in the tracker tree now.
    // glue: A1 TrackedAlloc
    pub fn flush(&self) {
        let d = self.account.pending.swap(0, Relaxed);
        if d != 0 {
            self.account.tracker.record(d);
        }
    }

    // glue: A1 TrackedAlloc hot path (one atomic add; a tree walk every 64 KiB)
    #[inline]
    fn account(&self, delta: i64) {
        let p = self.account.pending.fetch_add(delta, Relaxed) + delta;
        if !(-TRACKED_ALLOC_BATCH..TRACKED_ALLOC_BATCH).contains(&p) {
            self.flush();
        }
    }
}

// SAFETY: every method forwards to `Global` with the same arguments, so the allocator
// contract (valid, correctly sized and aligned blocks; `deallocate` / `grow` / `shrink` only
// of blocks from this allocator, i.e. from `Global`) is `Global`'s. The accounting only reads
// `layout.size()`. Clones share the account, and every handle allocates from the same
// `Global`, so a block may be freed through any handle (a clone, or another account).
#[allow(unsafe_code)]
unsafe impl Allocator for TrackedAlloc {
    // glue: A1 TrackedAlloc (forwards to the global allocator, accounts the size)
    #[inline]
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let p = Global.allocate(layout)?;
        self.account(layout.size() as i64);
        Ok(p)
    }

    // glue: A1 TrackedAlloc (forwards to the global allocator, accounts the size)
    #[inline]
    fn allocate_zeroed(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let p = Global.allocate_zeroed(layout)?;
        self.account(layout.size() as i64);
        Ok(p)
    }

    // glue: A1 TrackedAlloc (forwards to the global allocator, accounts the size)
    #[inline]
    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        // SAFETY: the caller's contract for `deallocate` is the same as `Global`'s.
        unsafe { Global.deallocate(ptr, layout) };
        self.account(-(layout.size() as i64));
    }

    // glue: A1 TrackedAlloc (forwards to the global allocator, accounts the size change)
    #[inline]
    unsafe fn grow(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        // SAFETY: the caller's contract for `grow` is the same as `Global`'s.
        let p = unsafe { Global.grow(ptr, old_layout, new_layout) }?;
        self.account(new_layout.size() as i64 - old_layout.size() as i64);
        Ok(p)
    }

    // glue: A1 TrackedAlloc (forwards to the global allocator, accounts the size change)
    #[inline]
    unsafe fn grow_zeroed(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        // SAFETY: the caller's contract for `grow_zeroed` is the same as `Global`'s.
        let p = unsafe { Global.grow_zeroed(ptr, old_layout, new_layout) }?;
        self.account(new_layout.size() as i64 - old_layout.size() as i64);
        Ok(p)
    }

    // glue: A1 TrackedAlloc (forwards to the global allocator, accounts the size change)
    #[inline]
    unsafe fn shrink(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        // SAFETY: the caller's contract for `shrink` is the same as `Global`'s.
        let p = unsafe { Global.shrink(ptr, old_layout, new_layout) }?;
        self.account(new_layout.size() as i64 - old_layout.size() as i64);
        Ok(p)
    }
}

#[cfg(test)]
mod tests {
    use allocator_api2::vec::Vec;

    use super::*;
    use crate::tracker::new_tracker;

    #[test]
    fn real_bytes_and_zero_after_drop() {
        let root = new_tracker(1, -1);
        let leaf = new_tracker(2, -1);
        leaf.attach_to(&root).unwrap();
        let a = TrackedAlloc::new(leaf.clone());
        {
            let mut v: Vec<u8, TrackedAlloc> = Vec::with_capacity_in(1 << 20, a.clone());
            v.extend(std::iter::repeat_n(7u8, 1 << 20));
            // 1 MiB > the batch: recorded at once.
            assert_eq!(leaf.bytes_consumed() + a.pending(), 1 << 20);
            assert_eq!(root.bytes_consumed(), leaf.bytes_consumed());
            v.reserve(1 << 20); // grow
            assert!(leaf.bytes_consumed() + a.pending() >= 2 << 20);
        }
        a.flush();
        assert_eq!(leaf.bytes_consumed(), 0);
        assert_eq!(root.bytes_consumed(), 0);
        assert!(root.max_consumed() >= 2 << 20);
    }

    #[test]
    fn small_allocations_are_batched() {
        let t = new_tracker(1, -1);
        let a = TrackedAlloc::new(t.clone());
        let v: Vec<u8, TrackedAlloc> = Vec::with_capacity_in(100, a.clone());
        assert_eq!(t.bytes_consumed(), 0);
        assert_eq!(a.pending(), 100);
        drop(v);
        assert_eq!(a.pending(), 0);
        let w: Vec<u8, TrackedAlloc> = Vec::with_capacity_in(100, a.clone());
        drop(a);
        // The vector holds a clone: the account lives until it is dropped.
        drop(w);
        assert_eq!(t.bytes_consumed(), 0);
    }

    /// N6 step 0b: a worker's own account shares the tracker, not the pending counter; a block
    /// freed through another account still nets to zero; each account's rest is recorded by its
    /// flush or its last drop.
    #[test]
    fn new_account_shares_tracker_not_pending() {
        let t = new_tracker(1, -1);
        let a = TrackedAlloc::new(t.clone());
        let b = a.new_account();
        assert!(Arc::ptr_eq(a.tracker(), b.tracker()));

        let v: Vec<u8, TrackedAlloc> = Vec::with_capacity_in(100, b.clone());
        assert_eq!((a.pending(), b.pending()), (0, 100));
        b.flush();
        assert_eq!(t.bytes_consumed(), 100);

        // Allocated through `b`, freed through `a` (a partial worker's map merged and dropped
        // by a final worker that holds another account).
        let layout = Layout::array::<u8>(300).unwrap();
        let p = b.allocate(layout).unwrap();
        // SAFETY: `p` comes from `b`, which allocates from `Global` like `a`, with `layout`.
        #[allow(unsafe_code)]
        unsafe {
            a.deallocate(p.cast(), layout)
        };
        assert_eq!((a.pending(), b.pending()), (-300, 300));
        a.flush();
        b.flush();
        assert_eq!(t.bytes_consumed(), 100);

        // The last handle of `b`'s account (inside `v`) records its rest when dropped.
        drop(b);
        drop(v);
        assert_eq!(t.bytes_consumed(), 0);
        drop(a);
        assert_eq!(t.bytes_consumed(), 0);
    }

    /// N6 step 0b: with one account per worker, the tracker lags the real total by less than
    /// `TRACKED_ALLOC_BATCH` per account, and by nothing once every account is flushed.
    #[test]
    fn per_account_lag_is_bounded() {
        let t = new_tracker(1, -1);
        let root = TrackedAlloc::new(t.clone());
        let workers: std::vec::Vec<TrackedAlloc> = (0..10).map(|_| root.new_account()).collect();
        let mut held = std::vec::Vec::new();
        let mut real = 0i64;
        for (i, w) in workers.iter().enumerate() {
            // 3 x 30 KiB: one batch boundary crossed, ~26 KiB left pending.
            for _ in 0..3 {
                held.push(Vec::<u8, TrackedAlloc>::with_capacity_in(
                    30 << 10,
                    w.clone(),
                ));
                real += 30 << 10;
            }
            let lag = real - t.bytes_consumed();
            assert!(
                lag < (i as i64 + 1) * TRACKED_ALLOC_BATCH,
                "lag {lag} after {i}"
            );
        }
        for w in &workers {
            w.flush();
        }
        assert_eq!(t.bytes_consumed(), real);
        drop(held);
        for w in &workers {
            w.flush();
        }
        assert_eq!(t.bytes_consumed(), 0);
    }

    #[test]
    fn hard_limit_acts_at_checkpoint_only() {
        let t = new_tracker(1, 1000);
        let hit = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let log = crate::action::LogOnExceed::new(9);
        let h = hit.clone();
        log.set_log_hook(Some(Arc::new(move |_| {
            h.fetch_add(1, Relaxed);
        })));
        t.set_action_on_exceed(Some(log));
        let a = TrackedAlloc::new(t.clone());
        let v: Vec<u8, TrackedAlloc> = Vec::with_capacity_in(1 << 17, a.clone());
        assert!(t.bytes_consumed() >= 1 << 17);
        assert_eq!(hit.load(Relaxed), 0, "no action in the allocation path");
        t.checkpoint().unwrap();
        assert_eq!(hit.load(Relaxed), 1);
        drop(v);
    }
}
