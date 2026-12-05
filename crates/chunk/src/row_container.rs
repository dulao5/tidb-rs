//! go-file: pkg/util/chunk/row_container.go
//!
//! `RowContainer`, the in-memory part (D01.10, ported with hash join v1, D12.6; spec
//! `specs/D12.6-hash-join/spec.md` §2.3). The spill to disk (`SpillToDisk`, `ActionSpill`,
//! `SpillDiskAction`, `SortedRowContainer`) belongs to the later slice `VS-Spill`: the
//! container never spills, so its disk record is an uninhabited type and every spilled
//! branch of Go is statically unreachable (`match *d {}`).
//!
//! Mapping:
//! - Go shares `records` between a container and its shallow copies through a pointer; here
//!   it is an `Arc`. The writer methods (`Add`, `AllocChunk`, `Reset`) need the records
//!   exclusively (`Arc::get_mut`): the hash join adds every chunk before it makes the copies
//!   (spec §3.3); a write after a copy exists returns an internal error instead of Go's
//!   shared write.
//! - `mutexForRowContainer`'s `sync.RWMutex`es are `parking_lot::RwLock<()>` (M-LOCK); they
//!   guard nothing but the order of operations, as in Go (the data is in `records`). `Lock`
//!   returns the write guards of every reader lock and `Unlock` drops them (L2).
//! - Go's `cpu.CacheLinePad` padding is `#[repr(align(64))]`.

use std::sync::Arc;

use parking_lot::lock_api::ArcRwLockWriteGuard;
use parking_lot::{Mutex, RawRwLock, RwLock, RwLockReadGuard};
use tidb_base::Error;
use tidb_memory::Tracker;
use tidb_memory::tracker::{LabelForRowContainer, new_tracker};
use tidb_parser::types::FieldType;

use crate::chunk::Chunk;
use crate::list::{List, RowPtr, new_list};
use crate::row::Row;

/// The spilled records (`*DataInDiskByRows`).
// glue: the type DataInDiskByRows is not ported, blocked-by:D01.10 (the row container never spills before the spill slice VS-Spill; uninhabited, so every spilled branch is unreachable)
#[derive(Debug)]
pub enum DataInDiskByRows {}

#[derive(Debug)]
struct RowContainerRecord {
    /// `nil` after `Close`.
    in_memory: Option<List>,
    in_disk: Option<DataInDiskByRows>,
    /// spillError stores the error when spilling.
    spill_error: Option<Error>,
}

/// The write guards `mutexForRowContainer.Lock` returns; `Unlock` drops them.
pub struct RowContainerWriteGuards(
    #[allow(dead_code)] // held until Unlock, not read
    Vec<ArcRwLockWriteGuard<RawRwLock, ()>>,
);

#[repr(align(64))]
#[derive(Debug)]
struct MutexForRowContainer {
    /// RWMutex guarantees spill and get operator for rowContainer is mutually exclusive.
    /// `rLock` and `wLocks` is introduced to reduce the contention when multiple
    /// goroutine touch the same rowContainer concurrently. If there are multiple
    /// goroutines touch the same rowContainer concurrently, it's recommended to
    /// use RowContainer.ShallowCopyWithNewMutex to build a new RowContainer for
    /// each goroutine. Thus each goroutine holds its own rLock but share the same
    /// underlying data, which can reduce the contention on m.rLock remarkably and
    /// get better performance.
    r_lock: Arc<RwLock<()>>,
    w_locks: Mutex<Vec<Arc<RwLock<()>>>>,
    records: Arc<RowContainerRecord>,
}

impl MutexForRowContainer {
    /// Lock locks rw for writing.
    // go: mutexForRowContainer.Lock L2 (returns the write guards, M-LOCK)
    fn lock(&self) -> RowContainerWriteGuards {
        let locks = self.w_locks.lock().clone();
        RowContainerWriteGuards(locks.iter().map(RwLock::write_arc).collect())
    }

    /// Unlock unlocks rw for writing.
    // go: mutexForRowContainer.Unlock L2 (drops the guards Lock returned, M-LOCK)
    fn unlock(&self, guards: RowContainerWriteGuards) {
        drop(guards);
    }

    /// RLock locks rw for reading.
    // go: mutexForRowContainer.RLock L2 (returns the read guard, M-LOCK)
    fn r_lock(&self) -> RwLockReadGuard<'_, ()> {
        self.r_lock.read()
    }

    /// RUnlock undoes a single RLock call.
    // go: mutexForRowContainer.RUnlock L2 (drops the guard RLock returned, M-LOCK)
    fn r_unlock(&self, guard: RwLockReadGuard<'_, ()>) {
        drop(guard);
    }
}

/// RowContainer provides a place for many rows, so many that we might want to spill them into disk.
#[derive(Debug)]
pub struct RowContainer {
    m: MutexForRowContainer,

    mem_tracker: Arc<Tracker>,
    disk_tracker: Arc<Tracker>,
    // actionSpill *SpillDiskAction: not ported (VS-Spill, see the module doc).
}

/// NewRowContainer creates a new RowContainer in memory.
// go: NewRowContainer L1
pub fn new_row_container(field_type: Vec<FieldType>, chunk_size: usize) -> RowContainer {
    let li = new_list(field_type, chunk_size, chunk_size);
    let r_lock = Arc::new(RwLock::new(()));
    let rc = RowContainer {
        m: MutexForRowContainer {
            w_locks: Mutex::new(vec![Arc::clone(&r_lock)]),
            r_lock,
            records: Arc::new(RowContainerRecord {
                in_memory: Some(li),
                in_disk: None,
                spill_error: None,
            }),
        },
        mem_tracker: new_tracker(LabelForRowContainer, -1),
        disk_tracker: new_tracker(LabelForRowContainer, -1),
    };
    // A fresh tracker has no parent: attaching it cannot fail.
    let _ = in_memory(&rc.m.records)
        .get_mem_tracker()
        .attach_to(rc.get_mem_tracker());
    rc
}

/// `c.m.records.inMemory` (Go dereferences the nil list after `Close` and panics).
// glue: the in-memory list of the records
fn in_memory(records: &RowContainerRecord) -> &List {
    records
        .in_memory
        .as_ref()
        .expect("RowContainer used after Close (Go: nil List)")
}

/// The records for writing: the container must not have shallow copies (module doc).
// glue: exclusive access to the shared records (module doc)
fn records_mut(records: &mut Arc<RowContainerRecord>) -> Result<&mut RowContainerRecord, Error> {
    Arc::get_mut(records).ok_or_else(|| {
        Error::plain("internal error: a RowContainer written after ShallowCopyWithNewMutex")
    })
}

impl RowContainer {
    /// ShallowCopyWithNewMutex shallow clones a RowContainer.
    /// The new RowContainer shares the same underlying data with the old one but
    /// holds an individual rLock.
    // go: RowContainer.ShallowCopyWithNewMutex L1
    pub fn shallow_copy_with_new_mutex(&self) -> RowContainer {
        let new_rc = RowContainer {
            m: MutexForRowContainer {
                r_lock: Arc::new(RwLock::new(())),
                w_locks: Mutex::new(Vec::new()),
                records: Arc::clone(&self.m.records),
            },
            mem_tracker: Arc::clone(&self.mem_tracker),
            disk_tracker: Arc::clone(&self.disk_tracker),
        };
        self.m.w_locks.lock().push(Arc::clone(&new_rc.m.r_lock));
        new_rc
    }

    /// Reset resets RowContainer.
    // go: RowContainer.Reset L2 (the write locks are skipped when the records are not shared: with `&mut self` and no shallow copy alive, no read guard exists and no one can contend)
    pub fn reset(&mut self) -> Result<(), Error> {
        if let Some(records) = Arc::get_mut(&mut self.m.records) {
            if let Some(d) = &records.in_disk {
                match *d {}
            }
            return records
                .in_memory
                .as_mut()
                .expect("RowContainer used after Close (Go: nil List)")
                .reset();
        }
        let guards = self.m.lock();
        let r = (|| {
            if let Some(d) = &self.m.records.in_disk {
                match *d {}
            }
            let records = records_mut(&mut self.m.records)?;
            records
                .in_memory
                .as_mut()
                .expect("RowContainer used after Close (Go: nil List)")
                .reset()
        })();
        self.m.unlock(guards);
        r
    }

    /// alreadySpilled indicates that records have spilled out into disk.
    // go: RowContainer.alreadySpilled L1
    fn already_spilled(&self) -> bool {
        self.m.records.in_disk.is_some()
    }

    /// NumRow returns the number of rows in the container
    // go: RowContainer.NumRow L1
    pub fn num_row(&self) -> usize {
        let g = self.m.r_lock();
        if let Some(d) = &self.m.records.in_disk {
            match *d {}
        }
        let n = in_memory(&self.m.records).len();
        self.m.r_unlock(g);
        n
    }

    /// NumRowsOfChunk returns the number of rows of a chunk in the DataInDiskByRows.
    // go: RowContainer.NumRowsOfChunk L1
    pub fn num_rows_of_chunk(&self, chk_id: usize) -> usize {
        let g = self.m.r_lock();
        if let Some(d) = &self.m.records.in_disk {
            match *d {}
        }
        let n = in_memory(&self.m.records).num_rows_of_chunk(chk_id);
        self.m.r_unlock(g);
        n
    }

    /// NumChunks returns the number of chunks in the container.
    // go: RowContainer.NumChunks L1
    pub fn num_chunks(&self) -> usize {
        let g = self.m.r_lock();
        if let Some(d) = &self.m.records.in_disk {
            match *d {}
        }
        let n = in_memory(&self.m.records).num_chunks();
        self.m.r_unlock(g);
        n
    }

    /// Add appends a chunk into the RowContainer.
    // go: RowContainer.Add L1
    pub fn add(&mut self, chk: Chunk) -> Result<(), Error> {
        let g = self.m.r_lock.read_arc();
        let r = (|| {
            if self.already_spilled() {
                if let Some(err) = &self.m.records.spill_error {
                    return Err(err.clone());
                }
                if let Some(d) = &self.m.records.in_disk {
                    match *d {}
                }
            }
            records_mut(&mut self.m.records)?
                .in_memory
                .as_mut()
                .expect("RowContainer used after Close (Go: nil List)")
                .add(chk)
        })();
        drop(g);
        r
    }

    /// AllocChunk allocates a new chunk from RowContainer.
    // go: RowContainer.AllocChunk L1
    pub fn alloc_chunk(&mut self) -> Result<Chunk, Error> {
        records_mut(&mut self.m.records)?
            .in_memory
            .as_mut()
            .expect("RowContainer used after Close (Go: nil List)")
            .alloc_chunk()
    }

    /// GetChunk returns chkIdx th chunk of in memory records.
    // go: RowContainer.GetChunk L1
    pub fn get_chunk(&self, chk_idx: usize) -> Result<&Chunk, Error> {
        let g = self.m.r_lock();
        if !self.already_spilled() {
            let chk = in_memory(&self.m.records).get_chunk(chk_idx);
            self.m.r_unlock(g);
            return Ok(chk);
        }
        if let Some(err) = &self.m.records.spill_error {
            return Err(err.clone());
        }
        match self.m.records.in_disk.as_ref() {
            Some(d) => match *d {},
            None => unreachable!("already spilled"),
        }
    }

    /// GetRow returns the row the ptr pointed to.
    // go: RowContainer.GetRow L1
    pub fn get_row(&self, ptr: RowPtr) -> Result<Row<'_>, Error> {
        let (row, _) = self.get_row_and_append_to_chunk_if_in_disk(ptr, None)?;
        Ok(row)
    }

    /// GetRowAndAppendToChunkIfInDisk gets a Row from the RowContainer by RowPtr. If the container has spilled, the row will
    /// be appended to the chunk. It'll return `nil` chunk if the container hasn't spilled, or it returns an error.
    // go: RowContainer.GetRowAndAppendToChunkIfInDisk L1
    pub fn get_row_and_append_to_chunk_if_in_disk(
        &self,
        ptr: RowPtr,
        _chk: Option<Chunk>,
    ) -> Result<(Row<'_>, Option<Chunk>), Error> {
        let g = self.m.r_lock();
        if self.already_spilled() {
            if let Some(err) = &self.m.records.spill_error {
                return Err(err.clone());
            }
            if let Some(d) = &self.m.records.in_disk {
                match *d {}
            }
        }
        let row = in_memory(&self.m.records).get_row(ptr);
        self.m.r_unlock(g);
        Ok((row, None))
    }

    /// GetMemTracker returns the memory tracker in records, panics if the RowContainer has already spilled.
    // go: RowContainer.GetMemTracker L1
    pub fn get_mem_tracker(&self) -> &Arc<Tracker> {
        &self.mem_tracker
    }

    /// GetDiskTracker returns the underlying disk usage tracker in recordsInDisk.
    // go: RowContainer.GetDiskTracker L1
    pub fn get_disk_tracker(&self) -> &Arc<Tracker> {
        &self.disk_tracker
    }

    /// Close close the RowContainer
    ///
    /// With shallow copies alive the records are shared: the trackers are detached as in Go
    /// and the list is freed by its last holder (module doc).
    // go: RowContainer.Close L2 (the list is cleared only when no shallow copy shares it)
    pub fn close(&mut self) -> Result<(), Error> {
        let g = self.m.r_lock.read_arc();
        // c.actionSpill is always nil: the spill action is not ported (VS-Spill).
        let r = (|| {
            self.mem_tracker.detach()?;
            self.disk_tracker.detach()?;
            if let Some(d) = &self.m.records.in_disk {
                match *d {}
            }
            if let Some(records) = Arc::get_mut(&mut self.m.records)
                && let Some(mut li) = records.in_memory.take()
            {
                li.clear()?;
            }
            Ok(())
        })();
        drop(g);
        r
    }
}

#[cfg(test)]
mod tests {
    use tidb_base::mysql::TypeLonglong;
    use tidb_memory::tracker::new_tracker;
    use tidb_parser::types::FieldType;

    use super::*;
    use crate::chunk::new_chunk_with_capacity;

    fn int_chunk(vals: &[i64]) -> Chunk {
        let tps = [FieldType::new(TypeLonglong)];
        let mut chk = new_chunk_with_capacity(&tps, vals.len());
        for &v in vals {
            chk.append_int64(0, v);
        }
        chk
    }

    /// `TestNewRowContainer` / `TestSel` shape (`row_container_test.go`), in memory: add,
    /// count, read back; the list's bytes go to the container's tracker.
    #[test]
    fn add_and_read_back() {
        let mut rc = new_row_container(vec![FieldType::new(TypeLonglong)], 2);
        let parent = new_tracker(-1, -1);
        rc.get_mem_tracker().attach_to(&parent).unwrap();
        rc.add(int_chunk(&[1, 2])).unwrap();
        rc.add(int_chunk(&[3])).unwrap();
        assert_eq!(rc.num_chunks(), 2);
        assert_eq!(rc.num_row(), 3);
        assert_eq!(rc.num_rows_of_chunk(0), 2);
        assert_eq!(rc.get_chunk(1).unwrap().get_row(0).get_int64(0), 3);
        let row = rc
            .get_row(RowPtr {
                chk_idx: 0,
                row_idx: 1,
            })
            .unwrap();
        assert_eq!(row.get_int64(0), 2);
        assert!(parent.bytes_consumed() > 0);
        assert!(rc.alloc_chunk().unwrap().num_rows() == 0);

        // A shallow copy reads the same rows; a write while it is alive is refused.
        let cp = rc.shallow_copy_with_new_mutex();
        assert_eq!(cp.num_row(), 3);
        assert_eq!(rc.m.w_locks.lock().len(), 2);
        let g = rc.m.lock();
        assert_eq!(g.0.len(), 2);
        rc.m.unlock(g);
        assert!(rc.add(int_chunk(&[4])).is_err());
        drop(cp);

        rc.reset().unwrap();
        assert_eq!(rc.num_row(), 0);
        rc.close().unwrap();
        assert_eq!(parent.bytes_consumed(), 0);
        assert!(rc.m.records.in_memory.is_none());
    }

    /// `Close` with a live shallow copy detaches the trackers and leaves the rows to the copy.
    #[test]
    fn close_with_a_live_copy() {
        let mut rc = new_row_container(vec![FieldType::new(TypeLonglong)], 4);
        let parent = new_tracker(-1, -1);
        rc.get_mem_tracker().attach_to(&parent).unwrap();
        rc.add(int_chunk(&[7])).unwrap();
        let cp = rc.shallow_copy_with_new_mutex();
        rc.close().unwrap();
        assert_eq!(parent.bytes_consumed(), 0);
        assert_eq!(cp.get_chunk(0).unwrap().get_row(0).get_int64(0), 7);
    }
}
