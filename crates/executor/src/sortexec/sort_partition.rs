//! go-file: pkg/executor/sortexec/sort_partition.go
//!
//! `sortPartition`: one partition of the unparallel sort (`D12.5` + `D01.10` SP5a).
//!
//! - Go keeps `[]chunk.Row` pointing into the chunks it was given; here the partition keeps
//!   `Arc<Vec<Arc<Chunk>>>` and `Arc<Vec<RowPtr>>` (mapping rule M-ROW).
//! - Follows the D01.10 §3.4(2) two-phase spill model:
//!   - **Write phase** (`PartitionPhase::Write`): `SortPartitionSpillDiskAction` only sets
//!     `needSpill` under a nanosecond `state_mu` (no blocking, no thread spawn). The owner
//!     (`SortExec::store_chunk`) checks `is_spill_needed()` at the async safepoint and offloads
//!     `spill_to_disk()` onto `BlockingPool::spawn_blocking(BlockingKind::Spill, ...)`.
//!   - **ReadOnly phase** (`PartitionPhase::ReadOnly`): after the final in-memory partition is
//!     sorted (`mark_read_only`), `SortPartitionSpillDiskAction` snapshots `(generation, chunks,
//!     saved_rows, start_idx)` under a nanosecond `RwLock::read` and offloads disk spill via
//!     `BlockingPool::try_spawn_blocking` (bounded inline fallback if all 256 slots are busy or no
//!     pool exists), committing only when `generation == snap_gen` and skipping any rows consumed
//!     while the background write ran (`pending_disk_skip`).

use std::sync::{Arc, Weak};

use parking_lot::{Mutex, RwLock};
use tidb_base::Error;
use tidb_base::gostd::sort::sort;
use tidb_chunk::chunk::{self, Chunk};
use tidb_chunk::chunk_in_disk::new_data_in_disk_by_chunks;
use tidb_chunk::compare::CompareFunc;
use tidb_chunk::list::RowPtr;
use tidb_chunk::row::{Row, RowHandle, RowSize};
use tidb_memory::action::ActionOnExceed;
use tidb_memory::tracker::{LabelForSortPartition, Tracker, new_tracker};
use tidb_parser::types::FieldType;
use tidb_runtime::blocking::BlockingPool;
use tokio::sync::Notify;

use super::sort_spill::SortPartitionSpillDiskAction;
use super::sort_util::{
    DataCursor, DataInDiskByChunks, err_spill_empty_chunk, inSpilling, needSpill, new_data_cursor,
    notSpilled, reload_cursor, set_spill_chunk_size, signalCheckpointForSort, spill_chunk_size,
    spillTriggered,
};
use crate::exec::{ExecCtx, spawn_spill_blocking};
use crate::final_detach::FinalDetach;

/// Lifecycle phase of a [`SortPartition`] (`D01.10 §3.4(2)`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PartitionPhase {
    Write,
    ReadOnly,
    Closed,
}

/// Short-lived spill state guarded by `SortPartitionCore::state_mu` (never held across I/O).
pub(crate) struct PartitionSpillState {
    pub(crate) spill_status: i32,
    pub(crate) active_spill_gen: Option<u64>,
}

/// Mutable partition storage guarded by `SortPartitionCore::storage` (never held across I/O or
/// `mem_tracker.consume()`).
pub(crate) struct SortPartitionStorage {
    pub(crate) generation: u64,
    pub(crate) phase: PartitionPhase,
    pub(crate) chunks: Arc<Vec<Arc<Chunk>>>,
    pub(crate) saved_rows: Arc<Vec<RowPtr>>,
    /// Position of the next row of `saved_rows` to return (`None` until sorted).
    pub(crate) slice_iter: Option<usize>,
    pub(crate) is_sorted: bool,
    /// Rows consumed from memory between a ReadOnly spill snapshot (`start_idx`) and its commit;
    /// skipped once on disk read so no row is emitted twice.
    pub(crate) pending_disk_skip: usize,
    pub(crate) in_disk: Option<Arc<DataInDiskByChunks>>,
    pub(crate) spill_error: Option<Error>,
    pub(crate) closed: bool,
    pub(crate) blocking_handle: Option<(BlockingPool, tokio::runtime::Handle)>,
    /// Weak handle to the executor's `FinalDetach`, upgraded into an `Arc` only when a background
    /// `try_spawn_blocking` task launches so idle partitions don't inflate `Arc::strong_count`
    /// while in-flight blocking writes keep trackers attached (`N3 §3.5`).
    pub(crate) final_detach: Option<Weak<FinalDetach>>,
}

/// Shared core of a [`SortPartition`], referenced by both the partition handle(s) and its
/// [`SortPartitionSpillDiskAction`].
pub(crate) struct SortPartitionCore {
    pub(crate) state_mu: Mutex<PartitionSpillState>,
    pub(crate) spill_done: Arc<Notify>,
    pub(crate) storage: RwLock<SortPartitionStorage>,
    pub(crate) field_types: Vec<Arc<FieldType>>,
    pub(crate) mem_tracker: Arc<Tracker>,
    pub(crate) disk_tracker: Arc<Tracker>,
    pub(crate) spill_limit: i64,
    pub(crate) by_items_desc: Arc<[bool]>,
    pub(crate) key_columns: Arc<[usize]>,
    pub(crate) key_cmp_funcs: Arc<[CompareFunc]>,
    pub(crate) file_name_prefix_for_test: String,
}

impl Drop for SortPartitionCore {
    // glue: RAII cleanup if dropped without explicit close()
    fn drop(&mut self) {
        let in_disk = {
            let mut st = self.storage.write();
            st.generation = st.generation.wrapping_add(1);
            st.phase = PartitionPhase::Closed;
            st.closed = true;
            st.chunks = Arc::new(Vec::new());
            st.saved_rows = Arc::new(Vec::new());
            st.slice_iter = None;
            st.blocking_handle = None;
            st.final_detach = None;
            st.in_disk.take()
        };
        if let Some(d) = in_disk {
            d.close();
            let _ = d.get_disk_tracker().detach();
        }
        let _ = self.mem_tracker.replace_bytes_used(0);
    }
}

impl SortPartitionCore {
    // go: sortPartition.hasEnoughDataToSpill L1
    pub(crate) fn has_enough_data_to_spill(&self) -> bool {
        // Guarantee that each partition size is not too small, to avoid opening too many files.
        self.mem_tracker.bytes_consumed() > self.spill_limit
    }

    // go: sortPartition.isSpillTriggeredNoLock L1
    pub(crate) fn is_spill_triggered_no_lock(state: &PartitionSpillState) -> bool {
        state.spill_status == spillTriggered
    }

    // go: sortPartition.getIsSpillingNoLock L1
    pub(crate) fn get_is_spilling_no_lock(state: &PartitionSpillState) -> bool {
        state.spill_status == inSpilling
    }

    // go: sortPartition.isSpillTriggered L1
    pub(crate) fn is_spill_triggered(&self) -> bool {
        Self::is_spill_triggered_no_lock(&self.state_mu.lock())
    }

    // go: sortPartition.setSpillTriggered L1
    pub(crate) fn set_spill_triggered(&self) {
        self.state_mu.lock().spill_status = spillTriggered;
    }

    // go: sortPartition.setIsSpilling L1
    pub(crate) fn set_is_spilling(&self) {
        self.state_mu.lock().spill_status = inSpilling;
    }

    /// Serializes `rows[start_idx..]` into a new `DataInDiskByChunks` attached to `disk_tracker`
    /// without holding any lock on `storage` or `state_mu`. Checks `generation == snap_gen`
    /// between chunks so a concurrent `close()` / `Drop` aborts early.
    // glue: lock-free chunk serialization shared by write-phase and read-only background spill
    pub(crate) fn write_rows_to_disk(
        &self,
        snap_gen: u64,
        chunks: &[Arc<Chunk>],
        rows: &[RowPtr],
        start_idx: usize,
    ) -> Result<Option<DataInDiskByChunks>, Error> {
        if rows.is_empty() {
            return Err(err_spill_empty_chunk());
        }
        let in_disk =
            new_data_in_disk_by_chunks(&self.field_types, self.file_name_prefix_for_test.clone());
        in_disk.get_disk_tracker().attach_to(&self.disk_tracker)?;

        let mut tmp_chk = chunk::new_chunk_with_capacity(&self.field_types, spill_chunk_size());
        let cleanup = |d: &DataInDiskByChunks| {
            d.close();
            let _ = d.get_disk_tracker().detach();
        };
        for &ptr in rows.iter().skip(start_idx) {
            let row = chunks[ptr.chk_idx as usize].get_row(ptr.row_idx as usize);
            tmp_chk.append_row(row);
            if tmp_chk.is_full() {
                if self.storage.read().generation != snap_gen {
                    cleanup(&in_disk);
                    return Ok(None);
                }
                if let Err(err) = in_disk.add(&tmp_chk) {
                    cleanup(&in_disk);
                    return Err(err);
                }
                tmp_chk.reset();
                if let Err(err) = self.mem_tracker.handle_kill_signal() {
                    cleanup(&in_disk);
                    return Err(err);
                }
            }
        }
        if tmp_chk.num_rows() > 0 {
            if self.storage.read().generation != snap_gen {
                cleanup(&in_disk);
                return Ok(None);
            }
            if let Err(err) = in_disk.add(&tmp_chk) {
                cleanup(&in_disk);
                return Err(err);
            }
        }
        Ok(Some(in_disk))
    }

    // go: sortPartition.lessRow L2 (every compare func is set: initCompareFuncs fails on a nil one)
    pub(crate) fn less_row(&self, row_i: Row<'_>, row_j: Row<'_>) -> bool {
        for (i, &col_idx) in self.key_columns.iter().enumerate() {
            let cmp_func = &self.key_cmp_funcs[i];
            let mut cmp = cmp_func(row_i, col_idx, row_j, col_idx);
            if self.by_items_desc[i] {
                cmp = cmp.wrapping_neg();
            }
            if cmp < 0 {
                return true;
            } else if cmp > 0 {
                return false;
            }
        }
        false
    }

    // go: sortPartition.keyColumnsLess L2 (rows instead of slice indexes; the kill error is returned; failpoint SignalCheckpointForSort not ported: no failpoints [M-PANIC])
    pub(crate) fn key_columns_less(
        &self,
        chunks: &[Arc<Chunk>],
        times_of_row_compare: &mut u64,
        i: RowPtr,
        j: RowPtr,
    ) -> Result<bool, Error> {
        if *times_of_row_compare >= signalCheckpointForSort {
            // Trigger Consume for checking the NeedKill signal
            self.mem_tracker.handle_kill_signal()?;
            *times_of_row_compare = 0;
        }
        *times_of_row_compare += 1;
        let row_i = chunks[i.chk_idx as usize].get_row(i.row_idx as usize);
        let row_j = chunks[j.chk_idx as usize].get_row(j.row_idx as usize);
        Ok(self.less_row(row_i, row_j))
    }

    // go: sortPartition.sortNoLock L2 (the kill error short-circuits the sort instead of a panic; failpoint errorDuringSortRowContainer not ported: no failpoints [M-PANIC])
    pub(crate) fn sort_no_lock(&self, times_of_row_compare: &mut u64) -> Result<(), Error> {
        let (chunks, mut rows) = {
            let mut st = self.storage.write();
            if st.is_sorted {
                return Ok(());
            }
            let chunks = Arc::clone(&st.chunks);
            let rows = std::mem::take(Arc::make_mut(&mut st.saved_rows));
            (chunks, rows)
        };

        let mut ret: Option<Error> = None;
        sort(&mut rows, |&i, &j| {
            if ret.is_some() {
                return false;
            }
            match self.key_columns_less(&chunks, times_of_row_compare, i, j) {
                Ok(less) => less,
                Err(err) => {
                    ret = Some(err);
                    false
                }
            }
        });

        let mut st = self.storage.write();
        st.saved_rows = Arc::new(rows);
        if let Some(err) = ret {
            return Err(err);
        }
        st.is_sorted = true;
        st.slice_iter = Some(0);
        Ok(())
    }

    // go: sortPartition.spillToDiskImpl L2 (lock-free disk write + generation check + ReplaceBytesUsed(0) outside locks)
    pub(crate) fn spill_to_disk_impl(&self) -> Result<(), Error> {
        let (snap_gen, chunks, rows, start_idx) = {
            let st = self.storage.read();
            if st.closed {
                return Ok(());
            }
            (
                st.generation,
                Arc::clone(&st.chunks),
                Arc::clone(&st.saved_rows),
                st.slice_iter.unwrap_or(0),
            )
        };

        let Some(in_disk) = self.write_rows_to_disk(snap_gen, &chunks, &rows, start_idx)? else {
            return Ok(());
        };

        let (dropped_chunks, dropped_rows, discard_disk) = {
            let mut st = self.storage.write();
            if st.closed || st.generation != snap_gen {
                (None, None, Some(in_disk))
            } else {
                let cur_idx = st.slice_iter.unwrap_or(start_idx);
                st.pending_disk_skip = cur_idx.saturating_sub(start_idx);
                st.in_disk = Some(Arc::new(in_disk));
                let old_chunks = std::mem::replace(&mut st.chunks, Arc::new(Vec::new()));
                let old_rows = std::mem::replace(&mut st.saved_rows, Arc::new(Vec::new()));
                st.slice_iter = None;
                (Some(old_chunks), Some(old_rows), None)
            }
        };

        if let Some(d) = discard_disk {
            d.close();
            let _ = d.get_disk_tracker().detach();
            return Ok(());
        }
        let _ = self.mem_tracker.replace_bytes_used(0);
        drop(dropped_chunks);
        drop(dropped_rows);
        Ok(())
    }

    // go: sortPartition.spillToDisk L2 (RAII state transition to spillTriggered + Notify broadcast; no blocking Condvar)
    pub(crate) fn spill_to_disk(&self, times_of_row_compare: &mut u64) -> Result<(), Error> {
        if self.is_spill_triggered() {
            return Ok(());
        }
        self.sort_no_lock(times_of_row_compare)?;

        self.set_is_spilling();
        struct TriggerGuard<'a>(&'a SortPartitionCore);
        impl Drop for TriggerGuard<'_> {
            // glue: Go defer setSpillTriggered + cond.Broadcast
            fn drop(&mut self) {
                self.0.set_spill_triggered();
                self.0.spill_done.notify_waiters();
            }
        }
        let _guard = TriggerGuard(self);

        self.spill_to_disk_impl()
    }
}

/// sortPartition: one partition of the unparallel sort.
pub struct SortPartition {
    core: Arc<SortPartitionCore>,
    /// cursor iterates the spilled chunks.
    cursor: DataCursor,
    spill_action: Option<Arc<SortPartitionSpillDiskAction>>,
    times_of_row_compare: u64,
    /// Set while `self.cursor` or `pending_disk_skip` is moved out across an async offload
    /// `.await`; if the future is dropped before completion, subsequent reads fail with an
    /// interrupted error instead of replaying from chunk 0.
    interrupted: bool,
}

/// Creates a new SortPartition in memory.
// go: newSortPartition L2 (two-phase RwLock + Notify instead of Go sync.Cond + syncLock)
pub fn new_sort_partition(
    field_types: Vec<Arc<FieldType>>,
    by_items_desc: Arc<[bool]>,
    key_columns: Arc<[usize]>,
    key_cmp_funcs: Arc<[CompareFunc]>,
    spill_limit: i64,
    file_name_prefix_for_test: String,
) -> SortPartition {
    let core = Arc::new(SortPartitionCore {
        state_mu: Mutex::new(PartitionSpillState {
            spill_status: notSpilled,
            active_spill_gen: None,
        }),
        spill_done: Arc::new(Notify::new()),
        storage: RwLock::new(SortPartitionStorage {
            generation: 0,
            phase: PartitionPhase::Write,
            chunks: Arc::new(Vec::new()),
            saved_rows: Arc::new(Vec::new()),
            slice_iter: None,
            is_sorted: false,
            pending_disk_skip: 0,
            in_disk: None,
            spill_error: None,
            closed: false,
            blocking_handle: None,
            final_detach: None,
        }),
        field_types,
        mem_tracker: new_tracker(LabelForSortPartition, -1),
        disk_tracker: new_tracker(LabelForSortPartition, -1),
        spill_limit,
        by_items_desc,
        key_columns,
        key_cmp_funcs,
        file_name_prefix_for_test,
    });
    SortPartition {
        core,
        cursor: new_data_cursor(),
        spill_action: None,
        times_of_row_compare: 0,
        interrupted: false,
    }
}

impl SortPartition {
    /// Creates a reader handle sharing the same underlying partition state (`SortPartitionCore`)
    /// with its own fresh [`DataCursor`], so `SortPartitionSource` and `SortExec` can share live
    /// partitions for `externalSorting`, `Close`, and test accessors.
    // glue: shared partition handle for SortPartitionSource (Go shares *sortPartition pointers)
    pub fn shallow_clone(&self) -> SortPartition {
        SortPartition {
            core: Arc::clone(&self.core),
            cursor: new_data_cursor(),
            spill_action: self.spill_action.clone(),
            times_of_row_compare: 0,
            interrupted: false,
        }
    }

    // go: sortPartition.close L2 (increments generation, marks Closed, clears handles, closes in_disk and zeroes mem_tracker outside locks)
    pub fn close(&mut self) -> Result<(), Error> {
        if let Some(action) = &self.spill_action {
            action.set_finished();
        }
        let in_disk = {
            let mut st = self.core.storage.write();
            st.generation = st.generation.wrapping_add(1);
            st.phase = PartitionPhase::Closed;
            st.closed = true;
            st.chunks = Arc::new(Vec::new());
            st.saved_rows = Arc::new(Vec::new());
            st.slice_iter = None;
            st.blocking_handle = None;
            st.final_detach = None;
            st.in_disk.take()
        };
        if let Some(d) = in_disk {
            d.close();
            let _ = d.get_disk_tracker().detach();
        }
        self.core.mem_tracker.replace_bytes_used(0)
    }

    /// Marks the registered spill action finished without closing the partition (used when a
    /// write-phase partition has already spilled to disk and freed its memory).
    // glue: D01.10 §3.4(2) retire action of already-spilled partition
    pub fn finish_spill_action(&self) {
        if let Some(action) = &self.spill_action {
            action.set_finished();
        }
    }

    /// Transitions a sorted, still-in-memory partition into `ReadOnly` so `ActionOnExceed` may
    /// offload it to disk via `BlockingPool::try_spawn_blocking` if a downstream/parent operator
    /// later exceeds the memory quota (`D01.10 §3.4(2)`).
    // glue: D01.10 §3.4(2) Write -> ReadOnly phase transition
    pub(crate) fn mark_read_only(
        &self,
        blocking_handle: Option<(BlockingPool, tokio::runtime::Handle)>,
        final_detach: Option<Weak<FinalDetach>>,
    ) {
        let mut st = self.core.storage.write();
        if st.phase == PartitionPhase::Write && !st.closed {
            st.phase = PartitionPhase::ReadOnly;
            st.blocking_handle = blocking_handle;
            st.final_detach = final_detach;
        }
    }

    /// Returns true if the write-phase OOM action flagged this partition for spilling.
    // glue: D01.10 §3.4(2) write-phase owner safepoint check
    pub fn is_spill_needed(&self) -> bool {
        self.core.state_mu.lock().spill_status == needSpill
    }

    /// Return false if the spill is triggered in this partition.
    ///
    /// Releases `storage.write()` before calling `mem_tracker.consume()` so a synchronous OOM
    /// action callback on the same thread cannot self-deadlock on `storage`.
    // go: sortPartition.add L2 (releases storage lock before mem_tracker.consume; returns tracker error [M-ROW, M-MEM])
    pub fn add(&mut self, chk: &Arc<Chunk>) -> Result<bool, Error> {
        let row_num = chk.num_rows();
        let consumed_bytes_num = RowSize
            .wrapping_mul(row_num as i64)
            .wrapping_add(chk.memory_usage());

        if self.is_spill_triggered() {
            return Ok(false);
        }

        {
            let mut st = self.core.storage.write();
            if st.in_disk.is_some() || st.closed {
                return Ok(false);
            }
            let chunks = Arc::make_mut(&mut st.chunks);
            let chk_idx = chunks.len() as u32;
            chunks.push(Arc::clone(chk));
            let saved_rows = Arc::make_mut(&mut st.saved_rows);
            for i in 0..row_num {
                saved_rows.push(RowPtr {
                    chk_idx,
                    row_idx: i as u32,
                });
            }
        }

        self.core.mem_tracker.consume(consumed_bytes_num)?;
        Ok(true)
    }

    // go: sortPartition.sort L1
    pub fn sort(&mut self) -> Result<(), Error> {
        self.core.sort_no_lock(&mut self.times_of_row_compare)
    }

    // glue: delegates to SortPartitionCore::sort_no_lock (for unit tests)
    pub fn sort_no_lock(&mut self) -> Result<(), Error> {
        self.core.sort_no_lock(&mut self.times_of_row_compare)
    }

    /// Offloads `spill_to_disk()` onto `BlockingPool::spawn_blocking(BlockingKind::Spill, ...)`,
    /// holding a share of `final_detach` so trackers stay attached until the blocking task ends.
    // glue: N3 §3.6 Q3 blocking spill offload for write-phase SortPartition
    pub(crate) async fn spill_to_disk_async(
        &mut self,
        ctx: &ExecCtx,
        final_detach: Option<Arc<FinalDetach>>,
    ) -> Result<(), Error> {
        let core = Arc::clone(&self.core);
        let mut cmp_count = self.times_of_row_compare;
        let (res, cmp_after) = spawn_spill_blocking(ctx, move || {
            let _detach = final_detach;
            let r = core.spill_to_disk(&mut cmp_count);
            (r, cmp_count)
        })
        .await?;
        self.times_of_row_compare = cmp_after;
        if let Err(err) = res {
            self.set_error(Some(err.clone()));
            return Err(err);
        }
        Ok(())
    }

    /// Synchronously spills this partition to disk (used by tests and internal helpers).
    // glue: wrapper around SortPartitionCore::spill_to_disk
    pub fn spill_to_disk(&mut self) -> Result<(), Error> {
        self.core.spill_to_disk(&mut self.times_of_row_compare)
    }

    /// Advances `self.cursor` one row from `in_disk`, reloading the next chunk when needed.
    // glue: cursor step for spilled SortPartition
    fn next_row_from_disk(
        cursor: &mut DataCursor,
        in_disk: &DataInDiskByChunks,
    ) -> Result<Option<RowHandle>, Error> {
        if cursor.next().is_empty() {
            let success = reload_cursor(cursor, Some(in_disk))?;
            if !success {
                return Ok(None);
            }
            if cursor.begin().is_empty() {
                return Err(tidb_base::errors::new("Get an empty row"));
            }
        }
        Ok(cursor.last())
    }

    /// Preloads the next spilled chunk (and drains any `pending_disk_skip` rows after a
    /// background ReadOnly spill commit) onto `self.cursor` via `BlockingPool`, keeping async
    /// `one_partition_sorting` non-blocking on Tokio worker threads.
    // glue: N3 §3.6 Q3 async disk reload + pending skip offload before get_next_sorted_row
    pub async fn reload_cursor_if_needed_async(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        if self.interrupted {
            return Err(tidb_base::errors::new(
                "SortPartition read after interrupted disk reload",
            ));
        }
        let (in_disk, skip) = {
            let mut st = self.core.storage.write();
            if let Some(err) = &st.spill_error {
                return Err(err.clone());
            }
            let skip = if st.in_disk.is_some() {
                std::mem::take(&mut st.pending_disk_skip)
            } else {
                0
            };
            (st.in_disk.clone(), skip)
        };
        let Some(in_disk) = in_disk else {
            return Ok(());
        };
        if skip > 0 {
            let mut cursor = std::mem::replace(&mut self.cursor, new_data_cursor());
            self.interrupted = true;
            let (cursor, res) = spawn_spill_blocking(ctx, move || {
                for _ in 0..skip {
                    match Self::next_row_from_disk(&mut cursor, &in_disk) {
                        Ok(Some(_)) => {}
                        Ok(None) => break,
                        Err(err) => return (cursor, Err(err)),
                    }
                }
                if cursor.needs_reload() {
                    let next_chk_id = cursor.get_chk_id() + 1;
                    if next_chk_id < in_disk.num_chunks() as isize {
                        match in_disk.get_chunk(next_chk_id as usize) {
                            Ok(chk) => cursor.set_chunk(chk, next_chk_id),
                            Err(err) => return (cursor, Err(err)),
                        }
                    }
                }
                (cursor, Ok(()))
            })
            .await?;
            self.cursor = cursor;
            self.interrupted = false;
            return res;
        }
        if !self.cursor.needs_reload() {
            return Ok(());
        }
        let next_chk_id = self.cursor.get_chk_id() + 1;
        let spilled_chk_num = in_disk.num_chunks() as isize;
        if next_chk_id >= spilled_chk_num {
            return Ok(());
        }
        let chk =
            spawn_spill_blocking(ctx, move || in_disk.get_chunk(next_chk_id as usize)).await??;
        self.cursor.set_chunk(chk, next_chk_id);
        Ok(())
    }

    /// Async single-row read for `SortExec::one_partition_sorting`: guarantees zero synchronous
    /// disk reads on Tokio worker threads even if a ReadOnly background spill commits
    /// `pending_disk_skip` between two rows.
    // glue: N3 §3.6 Q3 atomic in-memory read or offloaded disk skip/reload (fixes post-reload commit race)
    pub async fn next_sorted_row_async(
        &mut self,
        ctx: &ExecCtx,
    ) -> Result<Option<RowHandle>, Error> {
        if self.interrupted {
            return Err(tidb_base::errors::new(
                "SortPartition read after interrupted disk reload",
            ));
        }

        enum Step {
            Row(Option<RowHandle>),
            OffloadDisk {
                in_disk: Arc<DataInDiskByChunks>,
                skip: usize,
            },
        }

        let step = {
            let mut st = self.core.storage.write();
            if let Some(err) = &st.spill_error {
                return Err(err.clone());
            }
            if let Some(in_disk) = st.in_disk.as_ref().map(Arc::clone) {
                let skip = std::mem::take(&mut st.pending_disk_skip);
                if skip == 0 && !self.cursor.needs_reload() {
                    if self.cursor.next().is_empty() {
                        Step::OffloadDisk { in_disk, skip: 0 }
                    } else {
                        Step::Row(self.cursor.last())
                    }
                } else {
                    Step::OffloadDisk { in_disk, skip }
                }
            } else {
                let l = st.saved_rows.len();
                let it = st
                    .slice_iter
                    .expect("invalid memory address or nil pointer dereference");
                if it >= l {
                    st.slice_iter = Some(l + 1);
                    Step::Row(None)
                } else {
                    let ptr = st.saved_rows[it];
                    st.slice_iter = Some(it + 1);
                    let chk = &st.chunks[ptr.chk_idx as usize];
                    let phys_idx = chk.get_row(ptr.row_idx as usize).idx();
                    Step::Row(Some(RowHandle::new(Arc::clone(chk), phys_idx)))
                }
            }
        };

        match step {
            Step::Row(r) => Ok(r),
            Step::OffloadDisk { in_disk, skip } => {
                let mut cursor = std::mem::replace(&mut self.cursor, new_data_cursor());
                self.interrupted = true;
                let (cursor, res) = spawn_spill_blocking(ctx, move || {
                    for _ in 0..skip {
                        match Self::next_row_from_disk(&mut cursor, &in_disk) {
                            Ok(Some(_)) => {}
                            Ok(None) => return (cursor, Ok(None)),
                            Err(err) => return (cursor, Err(err)),
                        }
                    }
                    let next = Self::next_row_from_disk(&mut cursor, &in_disk);
                    (cursor, next)
                })
                .await?;
                self.cursor = cursor;
                self.interrupted = false;
                res
            }
        }
    }

    /// Batch-appends sorted rows into `req` until `req.is_full()` or the partition is exhausted.
    ///
    /// When the partition is still in memory (`in_disk.is_none()`), acquires `storage.write()`
    /// once per output chunk and copies directly from `&st.chunks[ptr.chk_idx]` without per-row
    /// `RwLock` acquisitions or `Arc<Chunk>` clones (`rs-native-opt`, #658). Falls back to
    /// [`Self::next_sorted_row_async`] when spilled to disk so Tokio workers never block on I/O.
    // glue: batch fast path of SortExec.onePartitionSorting (Rule 14: keeps storage state in SortPartition)
    pub async fn append_sorted_rows_async(
        &mut self,
        ctx: &ExecCtx,
        req: &mut Chunk,
    ) -> Result<(), Error> {
        if self.interrupted {
            return Err(tidb_base::errors::new(
                "SortPartition read after interrupted disk reload",
            ));
        }
        let fell_back_to_disk = {
            let mut st = self.core.storage.write();
            if let Some(err) = &st.spill_error {
                return Err(err.clone());
            }
            if st.in_disk.is_some() {
                true
            } else {
                let l = st.saved_rows.len();
                let mut it = st
                    .slice_iter
                    .expect("invalid memory address or nil pointer dereference");
                while !req.is_full() {
                    if it >= l {
                        it = l + 1;
                        break;
                    }
                    let ptr = st.saved_rows[it];
                    let chk = &st.chunks[ptr.chk_idx as usize];
                    req.append_row(chk.get_row(ptr.row_idx as usize));
                    it += 1;
                }
                st.slice_iter = Some(it);
                false
            }
        };
        if fell_back_to_disk {
            while !req.is_full() {
                let Some(row) = self.next_sorted_row_async(ctx).await? else {
                    return Ok(());
                };
                req.append_row(row.row());
            }
        }
        Ok(())
    }

    /// The next sorted row; `None` (Go's empty row) once all rows have been returned.
    ///
    /// Checks `spill_error` before reading (`D01.10 §3.4(2)`), never holds `storage` across disk
    /// I/O, resolves physical row indices when a chunk has a selection vector, and honours
    /// `pending_disk_skip` if a background ReadOnly spill committed mid-scan.
    // go: sortPartition.getNextSortedRow L2 (checks spill_error first; drops RwLock before disk I/O; resolves sel physical index; skips pending_disk_skip on ReadOnly spill transition [M-ROW])
    pub fn get_next_sorted_row(&mut self) -> Result<Option<RowHandle>, Error> {
        if self.interrupted {
            return Err(tidb_base::errors::new(
                "SortPartition read after interrupted disk reload",
            ));
        }
        let disk_read = {
            let mut st = self.core.storage.write();
            if let Some(err) = &st.spill_error {
                return Err(err.clone());
            }
            if let Some(in_disk) = st.in_disk.as_ref().map(Arc::clone) {
                let skip = std::mem::take(&mut st.pending_disk_skip);
                Some((in_disk, skip))
            } else {
                let l = st.saved_rows.len();
                let it = st
                    .slice_iter
                    .expect("invalid memory address or nil pointer dereference");
                if it >= l {
                    st.slice_iter = Some(l + 1);
                    return Ok(None);
                }
                let ptr = st.saved_rows[it];
                st.slice_iter = Some(it + 1);
                let chk = &st.chunks[ptr.chk_idx as usize];
                let phys_idx = chk.get_row(ptr.row_idx as usize).idx();
                return Ok(Some(RowHandle::new(Arc::clone(chk), phys_idx)));
            }
        };

        if let Some((in_disk, skip)) = disk_read {
            for _ in 0..skip {
                if Self::next_row_from_disk(&mut self.cursor, &in_disk)?.is_none() {
                    return Ok(None);
                }
            }
            return Self::next_row_from_disk(&mut self.cursor, &in_disk);
        }
        Ok(None)
    }

    // go: sortPartition.actionSpill L1
    pub fn action_spill(&mut self) -> Arc<SortPartitionSpillDiskAction> {
        Arc::clone(
            self.spill_action
                .get_or_insert_with(|| SortPartitionSpillDiskAction::new(Arc::clone(&self.core))),
        )
    }

    // go: sortPartition.getMemTracker L1
    pub fn get_mem_tracker(&self) -> &Arc<Tracker> {
        &self.core.mem_tracker
    }

    // go: sortPartition.getDiskTracker L1
    pub fn get_disk_tracker(&self) -> &Arc<Tracker> {
        &self.core.disk_tracker
    }

    // glue: wrapper around SortPartitionCore::less_row
    pub fn less_row(&self, row_i: Row<'_>, row_j: Row<'_>) -> bool {
        self.core.less_row(row_i, row_j)
    }

    // glue: wrapper around SortPartitionCore::is_spill_triggered
    pub fn is_spill_triggered(&self) -> bool {
        self.core.is_spill_triggered()
    }

    // go: sortPartition.setError L1
    pub fn set_error(&mut self, err: Option<Error>) {
        self.core.storage.write().spill_error = err;
    }

    // go: sortPartition.checkError L1
    pub fn check_error(&self) -> Result<(), Error> {
        match &self.core.storage.read().spill_error {
            Some(err) => Err(err.clone()),
            None => Ok(()),
        }
    }

    // go: sortPartition.numRowInDiskForTest L1
    pub fn num_row_in_disk_for_test(&self) -> i64 {
        match &self.core.storage.read().in_disk {
            Some(in_disk) => in_disk.num_rows(),
            None => 0,
        }
    }

    /// `numRowInMemoryForTest`.
    // go: sortPartition.numRowInMemoryForTest L2 (the slice iterator is a position in savedRows)
    pub fn num_row_in_memory_for_test(&self) -> i64 {
        self.core.storage.read().saved_rows.len() as i64
    }

    /// Waits for any in-flight background ReadOnly spill task to finish (`Close` / tests).
    // glue: deterministic await helper for ReadOnly background spill cleanup (D01.10 §3.4(2))
    pub async fn wait_for_background_spill(&self) {
        loop {
            let notified = self.core.spill_done.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let active = {
                let st = self.core.state_mu.lock();
                st.active_spill_gen.is_some() || SortPartitionCore::get_is_spilling_no_lock(&st)
            };
            if !active {
                return;
            }
            notified.await;
        }
    }

    /// Whether a background ReadOnly spill is currently in flight (`inSpilling`).
    // glue: test observer for deterministic close-race assertions
    #[cfg(test)]
    pub(crate) fn is_spilling_for_test(&self) -> bool {
        let st = self.core.state_mu.lock();
        st.active_spill_gen.is_some() || SortPartitionCore::get_is_spilling_no_lock(&st)
    }

    /// Replaces the ReadOnly blocking pool handle (for tests using a 1-slot `BlockingPool`).
    // glue: test hook for deterministic full-slot BlockingPool tests
    #[cfg(test)]
    pub(crate) fn set_blocking_handle_for_test(
        &self,
        pool: BlockingPool,
        handle: tokio::runtime::Handle,
    ) {
        self.core.storage.write().blocking_handle = Some((pool, handle));
    }

    /// The field types of the partition's rows (Go's `fieldTypes`).
    // glue: accessor
    pub fn field_types(&self) -> &[Arc<FieldType>] {
        &self.core.field_types
    }

    /// Whether `close` has been called.
    // glue: accessor
    pub fn is_closed(&self) -> bool {
        self.core.storage.read().closed
    }

    /// The spill limit (Go's `spillLimit`).
    // glue: accessor
    pub fn spill_limit(&self) -> i64 {
        self.core.spill_limit
    }

    /// The file name prefix of the spill files in tests.
    // glue: accessor
    pub fn file_name_prefix_for_test(&self) -> &str {
        &self.core.file_name_prefix_for_test
    }
}

/// SetSmallSpillChunkSizeForTest set spill chunk size for test.
// go: SetSmallSpillChunkSizeForTest L1
pub fn set_small_spill_chunk_size_for_test() {
    set_spill_chunk_size(16);
}
