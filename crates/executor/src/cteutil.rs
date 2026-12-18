//! go-file: pkg/util/cteutil/storage.go
//!
//! Temporary storage for materialized and recursive CTE intermediate results (`D09.5`).
//!
//! Mapping:
//! - Go's `StorageRC` (`Storage` interface + `syncutil.Mutex`) is [`StorageRC`] with an inner
//!   `parking_lot::Mutex<StorageInner>` (M-LOCK). All storage operations are synchronous and
//!   never held across `.await`; cross-`.await` producer serialization lives in `CTEExec`'s
//!   `tokio::sync::Mutex<CteProducer>`.
//! - [`StorageGuard`] is an RAII drop guard around an `open_and_ref()` lease: explicit
//!   `close()` returns any close error (matching Go `DerefAndClose`), and `Drop` releases the
//!   reference automatically on cancellation or mid-iteration drop so `RowContainer`s and
//!   memory trackers never leak.
//! - Disk spilling (`ActionSpill` / `SpillDiskAction`) belongs to `VS-Spill` (`RowContainer` is
//!   in-memory; over-quota statements fail with `ErrMemoryExceedForQuery` 8175).

use std::sync::Arc;

use parking_lot::Mutex;
use tidb_base::Error;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::list::RowPtr;
use tidb_chunk::row::Row;
use tidb_chunk::row_container::{RowContainer, new_row_container};
use tidb_memory::tracker::Tracker;
use tidb_parser::types::FieldType;

struct StorageInner {
    err: Option<Error>,
    rc: Option<RowContainer>,
    tp: Vec<FieldType>,
    ref_cnt: isize,
    chk_size: usize,
    iter: isize,
    done: bool,
}

impl StorageInner {
    // go: StorageRC.valid L1
    fn valid(&self) -> bool {
        self.ref_cnt > 0 && self.rc.is_some()
    }
}

/// `StorageRC` implements CTE intermediate storage backed by [`RowContainer`].
pub struct StorageRC {
    inner: Mutex<StorageInner>,
}

/// `NewStorageRowContainer` creates a new [`StorageRC`].
// go: NewStorageRowContainer L1
pub fn new_storage_row_container(tp: Vec<FieldType>, chk_size: usize) -> Arc<StorageRC> {
    Arc::new(StorageRC {
        inner: Mutex::new(StorageInner {
            err: None,
            rc: None,
            tp,
            ref_cnt: 0,
            chk_size,
            iter: 0,
            done: false,
        }),
    })
}

impl StorageRC {
    /// `OpenAndRef` opens underlying storage on first call, or increments its reference count.
    // go: StorageRC.OpenAndRef L1 [M-LOCK]
    pub fn open_and_ref(&self) -> Result<(), Error> {
        let mut s = self.inner.lock();
        if !s.valid() {
            s.rc = Some(new_row_container(s.tp.clone(), s.chk_size));
            s.ref_cnt = 1;
            s.iter = 0;
        } else {
            s.ref_cnt += 1;
        }
        Ok(())
    }

    /// `DerefAndClose` decrements the reference count and closes underlying storage when it hits 0.
    // go: StorageRC.DerefAndClose L1 [M-LOCK]
    pub fn deref_and_close(&self) -> Result<(), Error> {
        let mut s = self.inner.lock();
        if !s.valid() {
            return Err(Error::plain("Storage not opend yet"));
        }
        s.ref_cnt -= 1;
        if s.ref_cnt < 0 {
            return Err(Error::plain("Storage ref count is less than zero"));
        } else if s.ref_cnt == 0 {
            s.ref_cnt = -1;
            s.done = false;
            s.err = None;
            s.iter = 0;
            if let Some(mut rc) = s.rc.take() {
                rc.close()?;
            }
        }
        Ok(())
    }

    /// `SwapData` swaps underlying `RowContainer` data and schema/chunk size with `other`
    /// without touching metadata (`ref_cnt`, `done`, `err`, `iter`).
    // go: StorageRC.SwapData L1 [M-LOCK]
    pub fn swap_data(&self, other: &StorageRC) -> Result<(), Error> {
        let self_ptr = self as *const StorageRC as usize;
        let other_ptr = other as *const StorageRC as usize;
        if self_ptr == other_ptr {
            return Ok(());
        }
        // Deterministic lock order by address to prevent ABBA deadlock.
        let (mut a, mut b) = if self_ptr < other_ptr {
            (self.inner.lock(), other.inner.lock())
        } else {
            let b = other.inner.lock();
            let a = self.inner.lock();
            (a, b)
        };
        std::mem::swap(&mut a.tp, &mut b.tp);
        std::mem::swap(&mut a.chk_size, &mut b.chk_size);
        std::mem::swap(&mut a.rc, &mut b.rc);
        Ok(())
    }

    /// `Reopen` closes and recreates the underlying `RowContainer` and resets iteration state.
    // go: StorageRC.Reopen L1 [M-LOCK]
    pub fn reopen(&self) -> Result<(), Error> {
        let mut s = self.inner.lock();
        if let Some(mut rc) = s.rc.take() {
            rc.close()?;
        }
        s.iter = 0;
        s.done = false;
        s.err = None;
        s.rc = Some(new_row_container(s.tp.clone(), s.chk_size));
        Ok(())
    }

    /// `Add` appends a non-empty chunk into the underlying storage.
    // go: StorageRC.Add L1 [M-LOCK]
    pub fn add(&self, chk: Chunk) -> Result<(), Error> {
        let mut s = self.inner.lock();
        if !s.valid() {
            return Err(Error::plain("Storage is not valid"));
        }
        if chk.num_rows() == 0 {
            return Ok(());
        }
        s.rc.as_mut()
            .expect("valid StorageRC has RowContainer")
            .add(chk)
    }

    /// `GetChunk` returning an owned copy of chunk `chk_idx` with selection applied
    /// (`res.CopyConstructSel()`), matching Go readers (`CTEExec`, `CTETableReaderExec`).
    // go: StorageRC.GetChunk L2 (returns owned CopyConstructSel under lock, M-LOCK)
    pub fn get_chunk_copy_sel(&self, chk_idx: usize) -> Result<Chunk, Error> {
        let s = self.inner.lock();
        if !s.valid() {
            return Err(Error::plain("Storage is not valid"));
        }
        let chk =
            s.rc.as_ref()
                .expect("valid StorageRC has RowContainer")
                .get_chunk(chk_idx)?;
        Ok(chk.copy_construct_sel())
    }

    /// Returns an owned full copy (`CopyConstruct`) of chunk `chk_idx`.
    // glue: owned CopyConstruct of StorageRC.GetChunk for distinct deduplication
    pub fn get_chunk_copy(&self, chk_idx: usize) -> Result<Chunk, Error> {
        let s = self.inner.lock();
        if !s.valid() {
            return Err(Error::plain("Storage is not valid"));
        }
        let chk =
            s.rc.as_ref()
                .expect("valid StorageRC has RowContainer")
                .get_chunk(chk_idx)?;
        Ok(chk.copy_construct())
    }

    /// `GetRow` scoped under the storage lock so callers can inspect `Row<'_>` zero-copy.
    // go: StorageRC.GetRow L2 (closure-scoped borrow under lock, M-LOCK)
    pub fn with_row<R>(
        &self,
        ptr: RowPtr,
        f: impl FnOnce(Row<'_>) -> Result<R, Error>,
    ) -> Result<R, Error> {
        let s = self.inner.lock();
        if !s.valid() {
            return Err(Error::plain("Storage is not valid"));
        }
        let row =
            s.rc.as_ref()
                .expect("valid StorageRC has RowContainer")
                .get_row(ptr)?;
        f(row.row())
    }

    /// `NumChunks` returns the number of chunks in underlying storage.
    // go: StorageRC.NumChunks L1 [M-LOCK]
    pub fn num_chunks(&self) -> usize {
        let s = self.inner.lock();
        s.rc.as_ref().map_or(0, RowContainer::num_chunks)
    }

    /// `NumRows` returns the number of rows in underlying storage.
    // go: StorageRC.NumRows L1 [M-LOCK]
    pub fn num_rows(&self) -> usize {
        let s = self.inner.lock();
        s.rc.as_ref().map_or(0, RowContainer::num_row)
    }

    /// `Done` returns whether the storage has been completely populated.
    // go: StorageRC.Done L1 [M-LOCK]
    pub fn done(&self) -> bool {
        self.inner.lock().done
    }

    /// `SetDone` marks the storage as completely populated.
    // go: StorageRC.SetDone L1 [M-LOCK]
    pub fn set_done(&self) {
        self.inner.lock().done = true;
    }

    /// `Error` returns any recorded producer error.
    // go: StorageRC.Error L1 [M-LOCK]
    pub fn error(&self) -> Option<Error> {
        self.inner.lock().err.clone()
    }

    /// `SetError` records a producer error so subsequent consumers observe it directly.
    // go: StorageRC.SetError L1 [M-LOCK]
    pub fn set_error(&self, err: Error) {
        self.inner.lock().err = Some(err);
    }

    /// `SetIter` sets the current recursion iteration number.
    // go: StorageRC.SetIter L1 [M-LOCK]
    pub fn set_iter(&self, iter: isize) {
        self.inner.lock().iter = iter;
    }

    /// `GetIter` returns the current recursion iteration number.
    // go: StorageRC.GetIter L1 [M-LOCK]
    pub fn get_iter(&self) -> isize {
        self.inner.lock().iter
    }

    /// `GetMemTracker` returns the underlying `RowContainer` memory tracker.
    // go: StorageRC.GetMemTracker L1 [M-LOCK]
    pub fn get_mem_tracker(&self) -> Option<Arc<Tracker>> {
        let s = self.inner.lock();
        s.rc.as_ref().map(|rc| Arc::clone(rc.get_mem_tracker()))
    }

    /// `GetDiskTracker` returns the underlying `RowContainer` disk tracker.
    // go: StorageRC.GetDiskTracker L1 [M-LOCK]
    pub fn get_disk_tracker(&self) -> Option<Arc<Tracker>> {
        let s = self.inner.lock();
        s.rc.as_ref().map(|rc| Arc::clone(rc.get_disk_tracker()))
    }

    /// `GetMemBytes` returns memory bytes consumed by the underlying `RowContainer`.
    // go: StorageRC.GetMemBytes L1 [M-LOCK]
    pub fn get_mem_bytes(&self) -> i64 {
        let s = self.inner.lock();
        s.rc.as_ref()
            .map_or(0, |rc| rc.get_mem_tracker().bytes_consumed())
    }

    /// `GetDiskBytes` returns disk bytes consumed by the underlying `RowContainer`.
    // go: StorageRC.GetDiskBytes L1 [M-LOCK]
    pub fn get_disk_bytes(&self) -> i64 {
        let s = self.inner.lock();
        s.rc.as_ref()
            .map_or(0, |rc| rc.get_disk_tracker().bytes_consumed())
    }

    /// Returns whether this storage currently has an open `RowContainer` (`ref_cnt > 0`).
    // glue: observability helper for drop-guard / cancellation tests
    pub fn is_open(&self) -> bool {
        self.inner.lock().valid()
    }

    /// Returns the current reference count (`-1` after closing to 0).
    // glue: observability helper for drop-guard / cancellation tests
    pub fn ref_count(&self) -> isize {
        self.inner.lock().ref_cnt
    }
}

/// RAII drop guard owning one `open_and_ref` reference to a [`StorageRC`].
///
/// Explicit [`StorageGuard::close`] releases the reference and surfaces any close error;
/// dropping the guard without calling `close` releases the reference automatically so
/// cancellation or mid-iteration executor drops never leak `RowContainer` memory.
// glue: RAII drop guard for cteutil.Storage OpenAndRef / DerefAndClose
pub struct StorageGuard {
    storage: Arc<StorageRC>,
    active: bool,
}

impl StorageGuard {
    /// Opens/references `storage` and returns a guard that releases it on `close` or `Drop`.
    pub fn open(storage: Arc<StorageRC>) -> Result<Self, Error> {
        storage.open_and_ref()?;
        Ok(Self {
            storage,
            active: true,
        })
    }

    /// Returns the guarded [`StorageRC`].
    pub fn storage(&self) -> &Arc<StorageRC> {
        &self.storage
    }

    /// Explicitly releases the reference and returns any error from `deref_and_close`.
    pub fn close(&mut self) -> Result<(), Error> {
        if self.active {
            self.active = false;
            self.storage.deref_and_close()
        } else {
            Ok(())
        }
    }
}

impl Drop for StorageGuard {
    fn drop(&mut self) {
        if self.active {
            self.active = false;
            let _ = self.storage.deref_and_close();
        }
    }
}

/// Shared RAII lease owning the `res_tbl` and `iter_in_tbl` [`StorageGuard`]s for one CTE.
///
/// Owned strongly by [`crate::cte::CteProducer`] (and temporarily by `ExecutorBuilder` during
/// build) and referenced weakly from `StatementContext` for `reset_cte_storage_map`. Thus:
/// - Normal finish (`recordSet::finish` / `handle_no_delay`) calls [`CteStorageLease::close`]
///   explicitly and surfaces/logs any close error matching Go `resetCTEStorageMap`.
/// - Dropping the executor mid-iteration (without `close()` or `recordSet::finish()`) drops
///   the last `Arc<CteStorageLease>` and immediately closes both storages via `StorageGuard::drop`.
// glue: RAII shared lease bridging CteProducer ownership and resetCTEStorageMap
pub struct CteStorageLease {
    res_tbl_ref: Arc<StorageRC>,
    iter_in_tbl_ref: Arc<StorageRC>,
    res_guard: Mutex<Option<StorageGuard>>,
    iter_in_guard: Mutex<Option<StorageGuard>>,
}

impl CteStorageLease {
    /// Creates and opens both `res_tbl` and `iter_in_tbl` with RAII guards.
    pub fn open(tps: Vec<FieldType>, chk_size: usize) -> Result<Arc<Self>, Error> {
        let res_tbl = new_storage_row_container(tps.clone(), chk_size);
        let res_guard = StorageGuard::open(Arc::clone(&res_tbl))?;
        let iter_in_tbl = new_storage_row_container(tps, chk_size);
        let iter_in_guard = StorageGuard::open(Arc::clone(&iter_in_tbl))?;
        Ok(Arc::new(Self {
            res_tbl_ref: res_tbl,
            iter_in_tbl_ref: iter_in_tbl,
            res_guard: Mutex::new(Some(res_guard)),
            iter_in_guard: Mutex::new(Some(iter_in_guard)),
        }))
    }

    pub fn res_tbl(&self) -> &Arc<StorageRC> {
        &self.res_tbl_ref
    }

    pub fn iter_in_tbl(&self) -> &Arc<StorageRC> {
        &self.iter_in_tbl_ref
    }

    /// Explicitly closes both `res_tbl` and `iter_in_tbl` guards (idempotent).
    pub fn close(&self) -> Result<(), Error> {
        let err1 = self
            .res_guard
            .lock()
            .take()
            .map_or(Ok(()), |mut g| g.close());
        let err2 = self
            .iter_in_guard
            .lock()
            .take()
            .map_or(Ok(()), |mut g| g.close());
        err1?;
        err2
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_base::mysql::TypeLonglong;
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_types::field_type::new_field_type;

    fn int_chunk(vals: &[i64]) -> Chunk {
        let mut chk = new_chunk_with_capacity(&[new_field_type(TypeLonglong)], vals.len().max(1));
        for &v in vals {
            chk.append_int64(0, v);
        }
        chk
    }

    #[test]
    fn storage_ref_count_swap_reopen_and_drop_guard() {
        let tp = vec![new_field_type(TypeLonglong)];
        let s1 = new_storage_row_container(tp.clone(), 4);
        assert!(!s1.is_open());
        assert!(s1.deref_and_close().is_err());

        {
            let g1 = StorageGuard::open(Arc::clone(&s1)).unwrap();
            assert!(s1.is_open());
            assert_eq!(s1.ref_count(), 1);
            {
                let _g2 = StorageGuard::open(Arc::clone(&s1)).unwrap();
                assert_eq!(s1.ref_count(), 2);
                s1.add(int_chunk(&[10, 20])).unwrap();
                assert_eq!(s1.num_rows(), 2);
                assert_eq!(s1.num_chunks(), 1);
            }
            // g2 dropped -> ref count 1, still open.
            assert!(s1.is_open());
            assert_eq!(s1.ref_count(), 1);

            // SwapData swaps rows into s2 without touching ref_cnt.
            let s2 = new_storage_row_container(tp, 4);
            let mut g_s2 = StorageGuard::open(Arc::clone(&s2)).unwrap();
            s2.add(int_chunk(&[99])).unwrap();
            s1.swap_data(&s2).unwrap();
            assert_eq!(s1.num_rows(), 1);
            assert_eq!(s2.num_rows(), 2);
            let c = s2.get_chunk_copy_sel(0).unwrap();
            assert_eq!(c.get_row(0).get_int64(0), 10);
            assert_eq!(c.get_row(1).get_int64(0), 20);

            // Reopen resets data & flags.
            s1.set_done();
            s1.set_iter(3);
            s1.reopen().unwrap();
            assert!(!s1.done());
            assert_eq!(s1.get_iter(), 0);
            assert_eq!(s1.num_rows(), 0);

            g_s2.close().unwrap();
            assert!(!s2.is_open());
            // Explicit close followed by drop is idempotent.
            drop(g_s2);
            // Dropping g1 without explicit close automatically closes s1.
            drop(g1);
        }
        assert!(!s1.is_open());
        assert_eq!(s1.ref_count(), -1);
    }
}
