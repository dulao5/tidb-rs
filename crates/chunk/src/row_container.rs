//! go-file: pkg/util/chunk/row_container.go
//!
//! `RowContainer`, `SortedRowContainer`, `SpillDiskAction`, and `SortAndSpillDiskAction`
//! (block D01.10, Part 4 / `SP4`; spec `specs/D01.10-spill/spec.md` §3.4(2) & §4 Part 4).
//!
//! Two-phase + generation architecture (`P0-decisions.md` `D11`, `N3-A1` §3.2):
//! - **Shared storage**: `RowContainer` holds `Arc<RowContainerShared>`, whose
//!   `RwLock<RowContainerStorage>` carries a monotonic `generation: u64`, `phase`
//!   (`Write` / `ReadOnly` / `Closed`), `in_memory: Option<Arc<List>>`,
//!   `in_disk: Option<Arc<DataInDiskByRows>>`, `spill_error: Option<Error>`, and optional
//!   `(BlockingPool, tokio::runtime::Handle)`. Shallow copies (`ShallowCopyWithNewMutex`) share
//!   the same `Arc<RowContainerShared>`.
//! - **Lock discipline**: `storage` is a nanosecond lock (never held across disk I/O, `.await`,
//!   or `ActionOnExceed` dispatch). `BaseSpillDiskAction::state_mu` is also a nanosecond lock
//!   never held across `storage` or I/O. Lock hierarchy: `ptr_m -> storage -> state_mu`.
//! - **Write phase (`ContainerPhase::Write`)**: `ActionOnExceed::action` reads the lock-free
//!   `phase_atomic` and only transitions `NoSpill -> NeedSpill` under `state_mu` (never
//!   blocking, never spawning threads, and never falling back on stale pre-spill bytes while
//!   `NeedSpill` or `InSpilling`). The exclusive owner drains spills at async safepoints via
//!   `spill_if_needed(pool).await` / `add_async(chk, pool).await` using
//!   `BlockingPool::spawn_blocking(BlockingKind::Spill, ...)`.
//! - **ReadOnly phase (`ContainerPhase::ReadOnly`)**: entered via `mark_read_only(pool_and_handle)`.
//!   `in_memory` is frozen as immutable `Arc<List>`. Readers hold nanosecond `RwLock::read`,
//!   check `spill_error` first, clone `Arc<List>` or `Arc<DataInDiskByRows>`, and release the
//!   lock before any I/O. When an external/parent memory tracker triggers `ActionOnExceed::action`,
//!   it snapshots `(snap_gen, Arc<List>)` under short `RwLock::read`, transitions
//!   `NoSpill/NeedSpill -> InSpilling` under short `state_mu`, and offloads disk writes via
//!   `BlockingPool::try_spawn_blocking` (queuing asynchronously via `handle.spawn(pool.spawn_blocking(...))`
//!   when all 256 `Spill` permits are busy, and using bounded inline fallback only when
//!   `mark_read_only(None)` was used). On commit, `storage.write()` verifies
//!   `generation == snap_gen && phase == ReadOnly && in_disk.is_none() && Arc::ptr_eq(...)`;
//!   any mismatch (concurrent `reset` / `mark_write` / `close` / `Drop`) discards the newly
//!   written temp file outside all locks without touching new-generation state.
//! - **Generation advancement**: `reset()`, `mark_write()`, `close()`, and primary `Drop` all
//!   increment `generation += 1` under `storage.write()`, ensuring stale background spills or
//!   errors from generation `N` can never corrupt generation `N + 1`.
//! - **Owned row/chunk handles**: `get_chunk` returns `Arc<Chunk>`, `get_row` returns
//!   [`RowHandle`], and `get_row_and_append_to_chunk_if_in_disk` returns [`ContainerRow`], so a
//!   concurrent ReadOnly spill can safely drop `in_memory` after a reader releases `RwLock::read`.

// Go identifiers for exported error / constant names (M-GONAME).
#![allow(non_upper_case_globals)]

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Weak};

use parking_lot::{Condvar, Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};
use tidb_base::{Error, errors};
use tidb_memory::Tracker;
use tidb_memory::action::{ActionOnExceed, ActionRef, BaseOOMAction, DefSpillPriority};
use tidb_memory::tracker::{LabelForRowContainer, QueryForceDisk, new_tracker};
use tidb_parser::types::FieldType;
use tidb_runtime::{BlockingKind, BlockingPool};
use tokio::runtime::Handle;
use tokio::sync::Notify;

use crate::chunk::{Chunk, new_chunk_with_capacity};
use crate::compare::CompareFunc;
use crate::list::{List, RowPtr, new_list};
use crate::row::{Row, RowHandle};
use crate::row_in_disk::{
    DataInDiskByRows, new_data_in_disk_by_rows, new_data_in_disk_by_rows_in_dir,
};

/// ErrCannotAddBecauseSorted indicates that the SortedRowContainer is sorted and prohibits inserting data.
pub const ErrCannotAddBecauseSortedMsg: &str = "can not add because sorted";

/// Creates the canonical `ErrCannotAddBecauseSorted` error.
// glue: Go package var ErrCannotAddBecauseSorted
pub fn err_cannot_add_because_sorted() -> Error {
    errors::new(ErrCannotAddBecauseSortedMsg)
}

/// SignalCheckpointForSort indicates the number of row comparisons between kill-signal checks.
pub const SignalCheckpointForSort: usize = 10240;

/// Lifecycle phase of a [`RowContainer`] (spec §3.4(2)).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ContainerPhase {
    /// Exclusive owner is writing; OOM action only sets `NeedSpill` non-blockingly.
    Write = 0,
    /// Frozen immutable snapshot; concurrent readers + non-blocking background offload via `BlockingPool`.
    ReadOnly = 1,
    /// Closed / dropped; no further reads, writes, or spills are permitted.
    Closed = 2,
}

impl ContainerPhase {
    // glue: atomic u8 decoding for lock-free Write-phase check in ActionOnExceed
    fn from_u8(v: u8) -> Self {
        match v {
            0 => Self::Write,
            1 => Self::ReadOnly,
            _ => Self::Closed,
        }
    }
}

/// Unified spill action state machine (spec §3.4(3)).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum SpillStatus {
    /// Go `notSpilled`: container is in memory and no spill has been requested.
    NoSpill = 0,
    /// Write-phase spill requested by `ActionOnExceed`; waiting for owner safepoint.
    NeedSpill = 1,
    /// Go `spilling`: async or background spill I/O is in progress.
    InSpilling = 2,
    /// Go `spilledYet`: spill completed (or recorded `spill_error`) for the current generation.
    SpillTriggered = 3,
    /// Container closed/dropped; action is permanently inactive.
    Finished = 4,
}

/// Result of [`RowContainer::get_row_and_append_to_chunk_if_in_disk`].
#[derive(Debug)]
pub enum ContainerRow {
    /// Container is still in memory; row is owned via [`RowHandle`] and caller's unused `chk`
    /// buffer is returned untouched.
    InMemory {
        /// Owned row handle borrowing from the in-memory chunk.
        row: RowHandle,
        /// Caller's untouched chunk buffer (`None` if none was passed).
        chk: Option<Chunk>,
    },
    /// Container has spilled to disk; row was appended at `row_idx` of uniquely owned `chk`.
    InDisk {
        /// Row index within `chk`.
        row_idx: usize,
        /// Uniquely owned chunk buffer containing the deserialized row.
        chk: Chunk,
    },
}

impl ContainerRow {
    /// Borrows the row from either the in-memory handle or the disk-appended chunk.
    // glue: uniform Row accessor across in-memory and in-disk results
    pub fn row(&self) -> Row<'_> {
        match self {
            Self::InMemory { row, .. } => row.row(),
            Self::InDisk { row_idx, chk } => chk.get_row(*row_idx),
        }
    }

    /// Converts into an owned [`RowHandle`] (wrapping `chk` in `Arc` if from disk).
    // glue: owned RowHandle conversion
    pub fn into_row_handle(self) -> RowHandle {
        match self {
            Self::InMemory { row, .. } => row,
            Self::InDisk { row_idx, chk } => {
                let phys_idx = chk.get_row(row_idx).idx();
                RowHandle::new(Arc::new(chk), phys_idx)
            }
        }
    }
}

struct RowContainerStorage {
    generation: u64,
    phase: ContainerPhase,
    field_types: Vec<FieldType>,
    chunk_size: usize,
    /// `None` after spill commit or `Close`.
    in_memory: Option<Arc<List>>,
    /// `Some` after spill commit.
    in_disk: Option<Arc<DataInDiskByRows>>,
    /// `spillError` stores the error when spilling.
    spill_error: Option<Error>,
    /// Blocking pool + Tokio handle captured on `mark_read_only` for background spill offload.
    blocking_pool: Option<(BlockingPool, Handle)>,
    /// Optional isolated temp-dir / encryption overrides for parallel unit tests.
    temp_dir_override: Option<PathBuf>,
    encrypt_override: Option<bool>,
}

impl std::fmt::Debug for RowContainerStorage {
    // glue: manual Debug (BlockingPool / Handle)
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RowContainerStorage")
            .field("generation", &self.generation)
            .field("phase", &self.phase)
            .field("has_in_memory", &self.in_memory.is_some())
            .field("has_in_disk", &self.in_disk.is_some())
            .field("has_spill_error", &self.spill_error.is_some())
            .field("has_blocking_pool", &self.blocking_pool.is_some())
            .finish()
    }
}

#[repr(align(64))]
#[derive(Debug)]
struct RowContainerShared {
    storage: RwLock<RowContainerStorage>,
    /// Atomic mirrors of `storage.generation` and `storage.phase` (always written under
    /// `storage.write()`), enabling lock-free checks inside `ActionOnExceed` and background loops.
    gen_atomic: AtomicU64,
    phase_atomic: AtomicU8,
    mem_tracker: Arc<Tracker>,
    disk_tracker: Arc<Tracker>,
    action_spill: Mutex<Option<Arc<SpillDiskAction>>>,
}

impl RowContainerShared {
    /// Lock locks rw for writing.
    // go: mutexForRowContainer.Lock L2 (single RwLock protecting RowContainerStorage, M-LOCK)
    fn lock(&self) -> RwLockWriteGuard<'_, RowContainerStorage> {
        self.storage.write()
    }

    /// Unlock unlocks rw for writing.
    // go: mutexForRowContainer.Unlock L2 (drops the write guard Lock returned, M-LOCK)
    fn unlock(&self, guard: RwLockWriteGuard<'_, RowContainerStorage>) {
        drop(guard);
    }

    /// RLock locks rw for reading.
    // go: mutexForRowContainer.RLock L2 (nanosecond read guard on RowContainerStorage, M-LOCK)
    fn r_lock(&self) -> RwLockReadGuard<'_, RowContainerStorage> {
        self.storage.read()
    }

    /// RUnlock undoes a single RLock call.
    // go: mutexForRowContainer.RUnlock L2 (drops the read guard RLock returned, M-LOCK)
    fn r_unlock(&self, guard: RwLockReadGuard<'_, RowContainerStorage>) {
        drop(guard);
    }

    // glue: advance generation and phase under write lock
    fn advance_generation(&self, st: &mut RowContainerStorage, new_phase: ContainerPhase) -> u64 {
        st.generation = st.generation.wrapping_add(1);
        st.phase = new_phase;
        self.gen_atomic.store(st.generation, Ordering::Release);
        self.phase_atomic.store(new_phase as u8, Ordering::Release);
        st.generation
    }

    // glue: construct a DataInDiskByRows honoring test overrides when set
    fn create_data_in_disk(
        field_types: &[FieldType],
        temp_dir_override: Option<&Path>,
        encrypt_override: Option<bool>,
    ) -> DataInDiskByRows {
        match (temp_dir_override, encrypt_override) {
            (Some(dir), Some(encrypt)) => {
                new_data_in_disk_by_rows_in_dir(field_types, dir, encrypt)
            }
            _ => new_data_in_disk_by_rows(field_types),
        }
    }

    // glue: shared zero-lock spill execution used by Write-phase, ReadOnly offload, and sync SpillToDisk
    #[allow(clippy::too_many_arguments)]
    fn execute_spill_snapshot(
        self: &Arc<Self>,
        snap_gen: u64,
        snap_list: Arc<List>,
        require_read_only: bool,
        pre_spill_error: Option<Error>,
        temp_dir_override: Option<PathBuf>,
        encrypt_override: Option<bool>,
        mut guard: Option<InFlightGuard>,
    ) -> Result<(), Error> {
        // Early abort if generation already moved.
        if self.gen_atomic.load(Ordering::Acquire) != snap_gen {
            return Ok(());
        }

        QueryForceDisk.fetch_add(1, Ordering::SeqCst);

        if let Some(err) = pre_spill_error {
            self.record_spill_error(snap_gen, err.clone());
            if let Some(g) = guard.as_mut() {
                g.mark_completed();
            }
            return Err(err);
        }

        let in_disk = Self::create_data_in_disk(
            snap_list.field_types(),
            temp_dir_override.as_deref(),
            encrypt_override,
        );

        let n = snap_list.num_chunks();
        for i in 0..n {
            if self.gen_atomic.load(Ordering::Acquire) != snap_gen {
                // Generation moved (reset/mark_write/close/Drop): abort and drop temp files outside locks.
                let _ = in_disk.close();
                drop(in_disk);
                return Ok(());
            }
            let chk = snap_list.get_chunk(i);
            if let Err(err) = in_disk.add(chk) {
                let _ = in_disk.close();
                drop(in_disk);
                self.record_spill_error(snap_gen, err.clone());
                if let Some(g) = guard.as_mut() {
                    g.mark_completed();
                }
                return Err(err);
            }
            if let Err(err) = snap_list.get_mem_tracker().handle_kill_signal() {
                let _ = in_disk.close();
                drop(in_disk);
                self.record_spill_error(snap_gen, err.clone());
                if let Some(g) = guard.as_mut() {
                    g.mark_completed();
                }
                return Err(err);
            }
        }

        // Short write lock: strictly validate generation, phase, in_disk, and Arc::ptr_eq before
        // attaching `in_disk`'s disk tracker to `self.disk_tracker` (eliminates any concurrent
        // `disk_tracker.consume()` race with `Drop` / `FinalDetach` when the container closes).
        enum CommitOutcome {
            Committed(Option<Arc<List>>),
            Discarded(DataInDiskByRows),
            DiskQuotaErr(DataInDiskByRows, Error),
        }
        let outcome = {
            let mut st = self.lock();
            let phase_ok = !require_read_only || st.phase == ContainerPhase::ReadOnly;
            let matches = st.generation == snap_gen
                && phase_ok
                && st.phase != ContainerPhase::Closed
                && st.in_disk.is_none()
                && st
                    .in_memory
                    .as_ref()
                    .is_some_and(|cur| Arc::ptr_eq(cur, &snap_list));
            if matches {
                if let Err(err) = in_disk.get_disk_tracker().attach_to(&self.disk_tracker) {
                    st.spill_error = Some(err.clone());
                    self.unlock(st);
                    CommitOutcome::DiskQuotaErr(in_disk, err)
                } else {
                    st.in_disk = Some(Arc::new(in_disk));
                    let old_list = st.in_memory.take();
                    // Detach old_list's mem_tracker BEFORE releasing `storage.write()` so a
                    // concurrent `close_internal()` cannot detach `self.mem_tracker` while
                    // `old_list.detach()` walks the parent chain (negative consume never fires actions).
                    if let Some(list) = &old_list {
                        let _ = list.get_mem_tracker().detach();
                    }
                    self.unlock(st);
                    CommitOutcome::Committed(old_list)
                }
            } else {
                self.unlock(st);
                CommitOutcome::Discarded(in_disk)
            }
        };

        match outcome {
            CommitOutcome::Committed(old_list) => {
                // Drop chunk buffers outside ALL locks.
                drop(old_list);
                drop(snap_list);
                if let Some(g) = guard.as_mut() {
                    g.mark_completed();
                }
                Ok(())
            }
            CommitOutcome::Discarded(discarded_disk) => {
                // Generation changed while spilling: discard new file outside all locks without
                // touching new-generation storage, disk_tracker, or mem_tracker.
                let _ = discarded_disk.close();
                drop(discarded_disk);
                Ok(())
            }
            CommitOutcome::DiskQuotaErr(failed_disk, err) => {
                let _ = failed_disk.close();
                let _ = failed_disk.get_disk_tracker().detach();
                drop(failed_disk);
                if let Some(g) = guard.as_mut() {
                    g.mark_completed();
                }
                Err(err)
            }
        }
    }

    // glue: generation-checked spill_error commit (spec §3.4(2))
    fn record_spill_error(&self, snap_gen: u64, err: Error) {
        let mut st = self.lock();
        if st.generation == snap_gen && st.phase != ContainerPhase::Closed {
            st.spill_error = Some(err);
        }
        self.unlock(st);
    }

    // glue: phase transition for Close under storage.write() (callable while holding ptr_m.write())
    #[allow(clippy::type_complexity)]
    fn close_phase_only(
        &self,
    ) -> (
        Option<Arc<List>>,
        Option<Arc<DataInDiskByRows>>,
        Option<Arc<BaseSpillDiskAction>>,
        bool,
    ) {
        let mut st = self.lock();
        if st.phase == ContainerPhase::Closed {
            self.unlock(st);
            return (None, None, None, false);
        }
        self.advance_generation(&mut st, ContainerPhase::Closed);
        st.blocking_pool = None;
        st.spill_error = None;
        let old_list = st.in_memory.take();
        let old_disk = st.in_disk.take();
        if let Some(list) = &old_list {
            let _ = list.get_mem_tracker().detach();
        }
        let action_base = self.action_spill.lock().as_ref().map(|ac| {
            ac.base.mark_finished();
            Arc::clone(&ac.base)
        });
        self.unlock(st);
        (old_list, old_disk, action_base, true)
    }

    // glue: outside-all-locks cleanup after close_phase_only (defers tracker detach if in_flight > 0)
    fn finish_close_outside_locks(
        &self,
        old_list: Option<Arc<List>>,
        old_disk: Option<Arc<DataInDiskByRows>>,
        action_base: Option<Arc<BaseSpillDiskAction>>,
        extra_trackers: Vec<Arc<Tracker>>,
    ) -> Result<(), Error> {
        let mut first_err: Option<Error> = None;
        if let Some(disk) = old_disk {
            if let Err(e) = disk.close() {
                first_err.get_or_insert(e);
            }
            if let Err(e) = disk.get_disk_tracker().detach() {
                first_err.get_or_insert(e);
            }
            drop(disk);
        }
        drop(old_list);

        let mut trackers = Vec::with_capacity(2 + extra_trackers.len());
        trackers.push(Arc::clone(&self.disk_tracker));
        trackers.push(Arc::clone(&self.mem_tracker));
        trackers.extend(extra_trackers);

        if let Some(base) = action_base {
            if let Err(e) = base.detach_or_defer_trackers(trackers) {
                first_err.get_or_insert(e);
            }
        } else {
            for t in trackers {
                if let Err(e) = t.detach() {
                    first_err.get_or_insert(e);
                }
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    // glue: close implementation shared by RowContainer::close and primary Drop
    fn close_internal(&self) -> Result<(), Error> {
        let (old_list, old_disk, action_base, transitioned) = self.close_phase_only();
        if !transitioned {
            return Ok(());
        }
        self.finish_close_outside_locks(old_list, old_disk, action_base, Vec::new())
    }

    // glue: shared Write-generation reset under storage.write() (callable while holding ptr_m.write())
    #[allow(clippy::type_complexity)]
    fn reset_phase_only(
        &self,
        err_prefix: &str,
    ) -> Result<(Option<Arc<List>>, Option<Arc<DataInDiskByRows>>), Error> {
        let mut st = self.lock();
        if st.phase == ContainerPhase::Closed {
            self.unlock(st);
            return Err(errors::new(format!("{err_prefix} used after Close")));
        }
        self.advance_generation(&mut st, ContainerPhase::Write);
        st.blocking_pool = None;
        st.spill_error = None;
        let old_disk = st.in_disk.take();

        let mut old_shared_list = None;
        let reset_res = if old_disk.is_some() || st.in_memory.is_none() {
            old_shared_list = st.in_memory.take();
            if let Some(list) = &old_shared_list {
                let _ = list.get_mem_tracker().detach();
            }
            let fresh = new_list(st.field_types.clone(), st.chunk_size, st.chunk_size);
            let _ = fresh.get_mem_tracker().attach_to(&self.mem_tracker);
            st.in_memory = Some(Arc::new(fresh));
            Ok(())
        } else if let Some(arc_list) = st.in_memory.as_mut() {
            if let Some(list) = Arc::get_mut(arc_list) {
                list.reset()
            } else {
                // A stale ReadOnly background spill or reader still holds the previous Arc<List>.
                // Detach it under storage.write() and swap in a fresh List.
                old_shared_list = st.in_memory.take();
                if let Some(list) = &old_shared_list {
                    let _ = list.get_mem_tracker().detach();
                }
                let fresh = new_list(st.field_types.clone(), st.chunk_size, st.chunk_size);
                let _ = fresh.get_mem_tracker().attach_to(&self.mem_tracker);
                st.in_memory = Some(Arc::new(fresh));
                Ok(())
            }
        } else {
            Ok(())
        };

        if let Some(ac) = self.action_spill.lock().as_ref() {
            ac.base.reset();
        }
        self.unlock(st);
        reset_res?;
        Ok((old_shared_list, old_disk))
    }

    // glue: outside-all-locks cleanup after reset_phase_only
    fn finish_reset_outside_locks(
        old_list: Option<Arc<List>>,
        old_disk: Option<Arc<DataInDiskByRows>>,
    ) -> Result<(), Error> {
        let mut first_err: Option<Error> = None;
        if let Some(disk) = old_disk {
            if let Err(e) = disk.close() {
                first_err.get_or_insert(e);
            }
            if let Err(e) = disk.get_disk_tracker().detach() {
                first_err.get_or_insert(e);
            }
            drop(disk);
        }
        drop(old_list);
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    // glue: shared Add implementation that NEVER holds storage.write() across mem_tracker.consume()
    fn add_chunk(&self, chk: Chunk, err_prefix: &str) -> Result<(), Error> {
        let (gen_before, list_tracker, delta) = {
            let st = self.r_lock();
            if st.phase == ContainerPhase::Closed {
                self.r_unlock(st);
                return Err(errors::new(format!("{err_prefix} used after Close")));
            }
            if st.phase == ContainerPhase::ReadOnly {
                self.r_unlock(st);
                return Err(errors::new(format!(
                    "internal error: {err_prefix}::add called in ReadOnly phase"
                )));
            }
            if let Some(err) = &st.spill_error {
                let err = err.clone();
                self.r_unlock(st);
                return Err(err);
            }
            if let Some(disk) = &st.in_disk {
                let disk = Arc::clone(disk);
                self.r_unlock(st);
                return disk.add(&chk);
            }
            let Some(list_arc) = st.in_memory.as_ref() else {
                self.r_unlock(st);
                return Err(errors::new(format!("{err_prefix} used after Close")));
            };
            let delta = list_arc.pending_consume_bytes(chk.memory_usage());
            let tracker = Arc::clone(list_arc.get_mem_tracker());
            let gen_before = st.generation;
            self.r_unlock(st);
            (gen_before, tracker, delta)
        };

        if chk.num_rows() == 0 {
            panic!("chunk appended to List should have at least 1 row");
        }

        // Consume memory OUTSIDE all container locks so ActionOnExceed never nests inside storage.
        list_tracker.consume(delta)?;

        let maybe_disk_or_err = {
            let mut st = self.lock();
            if st.phase == ContainerPhase::Closed {
                self.unlock(st);
                Err(errors::new(format!("{err_prefix} used after Close")))
            } else if st.phase == ContainerPhase::ReadOnly {
                self.unlock(st);
                Err(errors::new(format!(
                    "internal error: {err_prefix}::add called in ReadOnly phase"
                )))
            } else if let Some(err) = &st.spill_error {
                let err = err.clone();
                self.unlock(st);
                Err(err)
            } else if let Some(disk) = &st.in_disk {
                let disk = Arc::clone(disk);
                self.unlock(st);
                Ok(Some(disk))
            } else if st.generation != gen_before {
                self.unlock(st);
                Err(errors::new(format!(
                    "internal error: {err_prefix} generation changed during add"
                )))
            } else if let Some(list_arc) = st.in_memory.as_mut() {
                if !Arc::ptr_eq(list_arc.get_mem_tracker(), &list_tracker) {
                    self.unlock(st);
                    Err(errors::new(format!(
                        "internal error: {err_prefix} list swapped during add"
                    )))
                } else if let Some(list) = Arc::get_mut(list_arc) {
                    list.add_preconsumed(chk);
                    self.unlock(st);
                    return Ok(());
                } else {
                    self.unlock(st);
                    Err(errors::new(format!(
                        "internal error: {err_prefix} written while snapshot is shared"
                    )))
                }
            } else {
                self.unlock(st);
                Err(errors::new(format!("{err_prefix} used after Close")))
            }
        };

        // Roll back pre-consumed bytes outside all locks before returning error or writing to disk.
        let _ = list_tracker.consume(-delta);
        match maybe_disk_or_err? {
            Some(disk) => disk.add(&chk),
            None => Ok(()),
        }
    }

    // glue: in-memory snapshot accessor for MergeJoin until SP8a migrates to try_get_chunk_in_memory
    fn snapshot_in_memory(&self) -> Option<Arc<List>> {
        let st = self.r_lock();
        let res = if st.spill_error.is_none() && st.in_disk.is_none() {
            st.in_memory.as_ref().map(Arc::clone)
        } else {
            None
        };
        self.r_unlock(st);
        res
    }

    /// Zero-TOCTOU in-memory snapshot: checks `spill_error` first, returns `Ok(None)` when
    /// already spilled, `Ok(Some(Arc<List>))` when in memory, or `Err` on `spill_error` / closed.
    // glue: per-batch in-memory snapshot accessor (spec §3.4(2))
    fn try_snapshot_in_memory(&self) -> Result<Option<Arc<List>>, Error> {
        let st = self.r_lock();
        if let Some(err) = &st.spill_error {
            let err = err.clone();
            self.r_unlock(st);
            return Err(err);
        }
        if st.in_disk.is_some() {
            self.r_unlock(st);
            return Ok(None);
        }
        let Some(list) = &st.in_memory else {
            self.r_unlock(st);
            return Err(errors::new("RowContainer used after Close"));
        };
        let list = Arc::clone(list);
        self.r_unlock(st);
        Ok(Some(list))
    }

    /// Captures `(phase, generation, in_disk, in_memory, blocking_pool, temp_dir, encrypt)` under
    /// nanosecond read lock.
    #[allow(clippy::type_complexity)]
    // glue: ReadOnly action snapshot helper
    fn read_spill_snapshot(
        &self,
    ) -> (
        ContainerPhase,
        u64,
        bool,
        Option<Arc<List>>,
        Option<(BlockingPool, Handle)>,
        Option<PathBuf>,
        Option<bool>,
    ) {
        let st = self.r_lock();
        let res = (
            st.phase,
            st.generation,
            st.in_disk.is_some(),
            st.in_memory.as_ref().map(Arc::clone),
            st.blocking_pool.clone(),
            st.temp_dir_override.clone(),
            st.encrypt_override,
        );
        self.r_unlock(st);
        res
    }
}

/// RowContainer provides a place for many rows, so many that we might want to spill them into disk.
#[derive(Debug)]
pub struct RowContainer {
    shared: Arc<RowContainerShared>,
    is_shallow_copy: bool,
}

impl Drop for RowContainer {
    // glue: RAII Drop closes primary container, increments generation, and cleans temp files (spec §3.4(2))
    fn drop(&mut self) {
        if !self.is_shallow_copy {
            let _ = self.shared.close_internal();
        }
    }
}

/// NewRowContainer creates a new RowContainer in memory.
// go: NewRowContainer L1
pub fn new_row_container(field_type: Vec<FieldType>, chunk_size: usize) -> RowContainer {
    let li = new_list(field_type.clone(), chunk_size, chunk_size);
    let mem_tracker = new_tracker(LabelForRowContainer, -1);
    let disk_tracker = new_tracker(LabelForRowContainer, -1);
    let _ = li.get_mem_tracker().attach_to(&mem_tracker);
    RowContainer {
        shared: Arc::new(RowContainerShared {
            storage: RwLock::new(RowContainerStorage {
                generation: 0,
                phase: ContainerPhase::Write,
                field_types: field_type,
                chunk_size,
                in_memory: Some(Arc::new(li)),
                in_disk: None,
                spill_error: None,
                blocking_pool: None,
                temp_dir_override: None,
                encrypt_override: None,
            }),
            gen_atomic: AtomicU64::new(0),
            phase_atomic: AtomicU8::new(ContainerPhase::Write as u8),
            mem_tracker,
            disk_tracker,
            action_spill: Mutex::new(None),
        }),
        is_shallow_copy: false,
    }
}

/// Creates a [`RowContainer`] targeting an explicit temp directory and encryption mode without
/// mutating global config (for parallel unit/stress tests).
// glue: isolated constructor for parallel tests
pub fn new_row_container_in_dir(
    field_type: Vec<FieldType>,
    chunk_size: usize,
    dir: &Path,
    encrypt: bool,
) -> RowContainer {
    let rc = new_row_container(field_type, chunk_size);
    let mut st = rc.shared.lock();
    st.temp_dir_override = Some(dir.to_path_buf());
    st.encrypt_override = Some(encrypt);
    rc.shared.unlock(st);
    rc
}

impl RowContainer {
    /// ShallowCopyWithNewMutex shallow clones a RowContainer.
    /// The new RowContainer shares the same underlying data with the old one.
    // go: RowContainer.ShallowCopyWithNewMutex L2 (shares Arc<RowContainerShared> with nanosecond RwLock)
    pub fn shallow_copy_with_new_mutex(&self) -> RowContainer {
        RowContainer {
            shared: Arc::clone(&self.shared),
            is_shallow_copy: true,
        }
    }

    /// Returns the current lifecycle phase of the container.
    // glue: phase observer for tests and operators
    pub fn phase(&self) -> ContainerPhase {
        ContainerPhase::from_u8(self.shared.phase_atomic.load(Ordering::Acquire))
    }

    /// Returns the current monotonic generation counter.
    // glue: generation observer for tests
    pub fn generation(&self) -> u64 {
        self.shared.gen_atomic.load(Ordering::Acquire)
    }

    /// Transitions the container from `Write` to `ReadOnly`, freezing `in_memory` and capturing
    /// the optional `(BlockingPool, Handle)` for non-blocking background spill offload.
    ///
    /// Does **not** call `set_finished()` on the spill action: an external/parent memory tracker
    /// can still spill this container during the read-only phase (spec §3.4(2)).
    // glue: two-phase Write -> ReadOnly transition (spec §3.4(2))
    pub fn mark_read_only(&self, blocking_pool: Option<(BlockingPool, Handle)>) {
        let mut st = self.shared.lock();
        if st.phase == ContainerPhase::Closed {
            self.shared.unlock(st);
            return;
        }
        st.phase = ContainerPhase::ReadOnly;
        st.blocking_pool = blocking_pool;
        self.shared
            .phase_atomic
            .store(ContainerPhase::ReadOnly as u8, Ordering::Release);
        self.shared.unlock(st);
    }

    /// Transitions the container back to `Write` phase, advancing `generation += 1` so any
    /// in-flight `ReadOnly` background spill from the previous generation is safely discarded,
    /// and resetting the container to an empty `Write` generation.
    // glue: two-phase ReadOnly -> Write transition with generation bump (spec §3.4(2))
    pub fn mark_write(&mut self) -> Result<(), Error> {
        let (old_list, old_disk) = self.shared.reset_phase_only("RowContainer")?;
        RowContainerShared::finish_reset_outside_locks(old_list, old_disk)
    }

    /// Returns whether a write-phase spill has been requested by `SpillDiskAction`.
    // glue: Write-phase safepoint poll (spec §3.4(2))
    pub fn need_spill(&self) -> bool {
        self.shared
            .action_spill
            .lock()
            .as_ref()
            .is_some_and(|ac| ac.base.get_status() == SpillStatus::NeedSpill)
    }

    /// Returns a cloned `Arc<List>` when the container is still in memory and has no spill error.
    // glue: in-memory snapshot accessor for MergeJoin until SP8a migrates to try_get_chunk_in_memory
    pub fn snapshot_in_memory(&self) -> Option<Arc<List>> {
        self.shared.snapshot_in_memory()
    }

    /// Zero-TOCTOU in-memory snapshot for hot batch readers (e.g. `HashJoinV1` probe chunks,
    /// `MergeJoin`, `Iterator4RowContainer`).
    ///
    /// Checks `spill_error` first (matching Go `row_container.go:180,258,280,298`). Returns
    /// `Ok(Some(Arc<List>))` when the container is in memory so the caller can borrow `Row<'_>`
    /// directly from `list.get_row(ptr)` with zero per-row locking or allocation, `Ok(None)` when
    /// already spilled to disk (caller takes the disk path), or `Err` on `spill_error` / closed.
    ///
    /// Per-batch scope: holding the returned `Arc<List>` across a concurrent `ReadOnly` spill keeps
    /// that `List` alive until the snapshot is dropped at the end of the batch (spec §3.4(2)).
    // glue: per-batch in-memory snapshot accessor (spec §3.4(2))
    pub fn try_snapshot_in_memory(&self) -> Result<Option<Arc<List>>, Error> {
        self.shared.try_snapshot_in_memory()
    }

    /// SpillToDisk spills data to disk synchronously.
    // go: RowContainer.SpillToDisk L1
    pub fn spill_to_disk(&self) {
        let _ = self.spill_to_disk_with_hook::<fn(u64, &Arc<List>) -> Result<(), Error>>(None);
    }

    // go: RowContainer.hasEnoughDataToSpill L2 (checks rc_shared.mem_tracker.bytes_consumed() > 0 so an empty Write-phase container forwards to fallback instead of swallowing OOM [D01.10 SP4])
    fn has_enough_data_to_spill(rc_shared: &RowContainerShared, _t: &Arc<Tracker>) -> bool {
        rc_shared.mem_tracker.bytes_consumed() > 0
    }

    // go: RowContainer.spillToDisk L2 (zero-lock disk I/O with generation-validated commit and InSpilling guard)
    fn spill_to_disk_with_hook<F>(&self, pre_spill: Option<F>) -> Result<(), Error>
    where
        F: FnOnce(u64, &Arc<List>) -> Result<(), Error>,
    {
        let action_base = self
            .shared
            .action_spill
            .lock()
            .as_ref()
            .map(|ac| Arc::clone(&ac.base));

        let (snap_gen, snap_list, temp_dir_override, encrypt_override) = {
            let st = self.shared.r_lock();
            if st.phase == ContainerPhase::Closed || st.in_disk.is_some() {
                self.shared.r_unlock(st);
                return Ok(());
            }
            if let Some(err) = &st.spill_error {
                let err = err.clone();
                self.shared.r_unlock(st);
                return Err(err);
            }
            let Some(list) = st.in_memory.as_ref().map(Arc::clone) else {
                self.shared.r_unlock(st);
                return Ok(());
            };
            let res = (
                st.generation,
                list,
                st.temp_dir_override.clone(),
                st.encrypt_override,
            );
            self.shared.r_unlock(st);
            res
        };

        let guard = if let Some(base) = &action_base {
            let mut s = base.state_mu.lock();
            if matches!(
                s.status,
                SpillStatus::Finished | SpillStatus::SpillTriggered | SpillStatus::InSpilling
            ) {
                return Ok(());
            }
            if self.shared.gen_atomic.load(Ordering::Acquire) != snap_gen {
                return Ok(());
            }
            s.status = SpillStatus::InSpilling;
            s.active_gen = Some(snap_gen);
            s.in_flight += 1;
            Some(InFlightGuard::new(Arc::clone(base), snap_gen))
        } else {
            None
        };

        let pre_err = pre_spill.and_then(|hook| hook(snap_gen, &snap_list).err());
        self.shared.execute_spill_snapshot(
            snap_gen,
            snap_list,
            false,
            pre_err,
            temp_dir_override,
            encrypt_override,
            guard,
        )
    }

    // glue: shared pre-spawn snapshot + NeedSpill -> InSpilling + InFlightGuard acquisition for async spill_if_needed
    #[allow(clippy::type_complexity)]
    fn prepare_async_spill(
        &self,
    ) -> Result<
        Option<(
            u64,
            Arc<List>,
            Option<PathBuf>,
            Option<bool>,
            Option<InFlightGuard>,
        )>,
        Error,
    > {
        if !self.need_spill() {
            return Ok(None);
        }
        let action_base = self
            .shared
            .action_spill
            .lock()
            .as_ref()
            .map(|ac| Arc::clone(&ac.base));

        let (snap_gen, snap_list, temp_dir_override, encrypt_override) = {
            let st = self.shared.r_lock();
            if st.phase == ContainerPhase::Closed || st.in_disk.is_some() {
                self.shared.r_unlock(st);
                return Ok(None);
            }
            if let Some(err) = &st.spill_error {
                let err = err.clone();
                self.shared.r_unlock(st);
                return Err(err);
            }
            let Some(list) = st.in_memory.as_ref().map(Arc::clone) else {
                self.shared.r_unlock(st);
                return Ok(None);
            };
            let res = (
                st.generation,
                list,
                st.temp_dir_override.clone(),
                st.encrypt_override,
            );
            self.shared.r_unlock(st);
            res
        };

        let guard = if let Some(base) = &action_base {
            let mut s = base.state_mu.lock();
            if s.status != SpillStatus::NeedSpill {
                return Ok(None);
            }
            if self.shared.gen_atomic.load(Ordering::Acquire) != snap_gen {
                return Ok(None);
            }
            s.status = SpillStatus::InSpilling;
            s.active_gen = Some(snap_gen);
            s.in_flight += 1;
            Some(InFlightGuard::new(Arc::clone(base), snap_gen))
        } else {
            None
        };

        Ok(Some((
            snap_gen,
            snap_list,
            temp_dir_override,
            encrypt_override,
            guard,
        )))
    }

    /// Write-phase async safepoint: if `need_spill()` is set, offloads spilling `in_memory` to
    /// `BlockingPool::spawn_blocking(BlockingKind::Spill, ...)` (or `tokio::task::spawn_blocking`
    /// when `pool` is `None`).
    // glue: Write-phase async spill safepoint (spec §3.4(2))
    pub async fn spill_if_needed(&mut self, pool: Option<&BlockingPool>) -> Result<(), Error> {
        let Some((snap_gen, snap_list, temp_dir_override, encrypt_override, guard)) =
            self.prepare_async_spill()?
        else {
            return Ok(());
        };

        let shared = Arc::clone(&self.shared);
        let job = move || {
            shared.execute_spill_snapshot(
                snap_gen,
                snap_list,
                false,
                None,
                temp_dir_override,
                encrypt_override,
                guard,
            )
        };

        let join_res = match pool {
            Some(p) => p.spawn_blocking(BlockingKind::Spill, job).await,
            None => tokio::task::spawn_blocking(job).await,
        };
        join_res.map_err(|e| errors::new(format!("row container spill task failed: {e}")))?
    }

    /// Async write-phase append: appends `chk` (offloading disk writes to `BlockingPool` if already
    /// spilled) and drains any triggered write-phase spill at the safepoint.
    // glue: Write-phase async Add + spill safepoint (spec §3.4(2))
    pub async fn add_async(
        &mut self,
        chk: Chunk,
        pool: Option<&BlockingPool>,
    ) -> Result<(), Error> {
        let maybe_disk = {
            let st = self.shared.r_lock();
            if st.phase == ContainerPhase::Closed {
                self.shared.r_unlock(st);
                return Err(errors::new("RowContainer used after Close"));
            }
            if let Some(err) = &st.spill_error {
                let err = err.clone();
                self.shared.r_unlock(st);
                return Err(err);
            }
            let disk = st.in_disk.as_ref().map(Arc::clone);
            self.shared.r_unlock(st);
            disk
        };

        if let Some(disk) = maybe_disk {
            let job = move || disk.add(&chk);
            let join_res = match pool {
                Some(p) => p.spawn_blocking(BlockingKind::Spill, job).await,
                None => tokio::task::spawn_blocking(job).await,
            };
            return join_res
                .map_err(|e| errors::new(format!("row container disk add task failed: {e}")))?;
        }

        self.add(chk)?;
        self.spill_if_needed(pool).await
    }

    /// Reset resets RowContainer, advancing `generation += 1`, switching back to `Write` phase,
    /// closing any spilled disk files outside the lock, and resetting the spill action.
    // go: RowContainer.Reset L2 (advances generation += 1 under RwLock::write; closes old disk and detaches shared snapshot outside lock)
    pub fn reset(&mut self) -> Result<(), Error> {
        let (old_list, old_disk) = self.shared.reset_phase_only("RowContainer")?;
        RowContainerShared::finish_reset_outside_locks(old_list, old_disk)
    }

    /// alreadySpilled indicates that records have spilled out into disk.
    // go: RowContainer.alreadySpilled L1
    fn already_spilled(st: &RowContainerStorage) -> bool {
        st.in_disk.is_some()
    }

    /// AlreadySpilledSafeForTest indicates that records have spilled out into disk. It's thread-safe.
    /// The function is only used for test.
    // go: RowContainer.AlreadySpilledSafeForTest L1
    pub fn already_spilled_safe_for_test(&self) -> bool {
        let st = self.shared.r_lock();
        let spilled = Self::already_spilled(&st);
        self.shared.r_unlock(st);
        spilled
    }

    /// NumRow returns the number of rows in the container.
    // go: RowContainer.NumRow L1
    pub fn num_row(&self) -> usize {
        let st = self.shared.r_lock();
        let n = if let Some(disk) = &st.in_disk {
            disk.len()
        } else if let Some(list) = &st.in_memory {
            list.len()
        } else {
            0
        };
        self.shared.r_unlock(st);
        n
    }

    /// NumRowsOfChunk returns the number of rows of a chunk in the container.
    // go: RowContainer.NumRowsOfChunk L1
    pub fn num_rows_of_chunk(&self, chk_id: usize) -> usize {
        let st = self.shared.r_lock();
        let n = if let Some(disk) = &st.in_disk {
            disk.num_rows_of_chunk(chk_id)
        } else if let Some(list) = &st.in_memory {
            list.num_rows_of_chunk(chk_id)
        } else {
            0
        };
        self.shared.r_unlock(st);
        n
    }

    /// NumChunks returns the number of chunks in the container.
    // go: RowContainer.NumChunks L1
    pub fn num_chunks(&self) -> usize {
        let st = self.shared.r_lock();
        let n = if let Some(disk) = &st.in_disk {
            disk.num_chunks()
        } else if let Some(list) = &st.in_memory {
            list.num_chunks()
        } else {
            0
        };
        self.shared.r_unlock(st);
        n
    }

    /// Add appends a chunk into the RowContainer.
    // go: RowContainer.Add L2 (releases storage lock before mem_tracker.consume and disk I/O; checks spill_error before in_disk)
    pub fn add(&mut self, chk: Chunk) -> Result<(), Error> {
        self.shared.add_chunk(chk, "RowContainer")
    }

    /// AllocChunk allocates a new chunk from RowContainer.
    // go: RowContainer.AllocChunk L2 (falls back to fresh Chunk when spilled or in_memory is shared)
    pub fn alloc_chunk(&mut self) -> Result<Chunk, Error> {
        let mut st = self.shared.lock();
        if st.phase == ContainerPhase::Closed {
            self.shared.unlock(st);
            return Err(errors::new("RowContainer used after Close"));
        }
        let res = if let Some(list_arc) = st.in_memory.as_mut()
            && let Some(list) = Arc::get_mut(list_arc)
        {
            list.alloc_chunk()
        } else {
            Ok(crate::chunk::new(
                &st.field_types,
                st.chunk_size,
                st.chunk_size,
            ))
        };
        self.shared.unlock(st);
        res
    }

    /// GetChunk returns `chk_idx`-th chunk as an owned `Arc<Chunk>`.
    // go: RowContainer.GetChunk L2 (returns owned Arc<Chunk> after dropping nanosecond RwLock::read [M-ROW]; checks spill_error before in_disk)
    pub fn get_chunk(&self, chk_idx: usize) -> Result<Arc<Chunk>, Error> {
        enum Source {
            Mem(Arc<List>),
            Disk(Arc<DataInDiskByRows>),
        }
        let src = {
            let st = self.shared.r_lock();
            if let Some(err) = &st.spill_error {
                let err = err.clone();
                self.shared.r_unlock(st);
                return Err(err);
            }
            let src = if let Some(disk) = &st.in_disk {
                Source::Disk(Arc::clone(disk))
            } else if let Some(list) = &st.in_memory {
                Source::Mem(Arc::clone(list))
            } else {
                self.shared.r_unlock(st);
                return Err(errors::new("RowContainer used after Close"));
            };
            self.shared.r_unlock(st);
            src
        };

        match src {
            Source::Mem(list) => {
                if chk_idx >= list.num_chunks() {
                    return Err(errors::new(format!(
                        "chunk index {chk_idx} out of range (num_chunks={})",
                        list.num_chunks()
                    )));
                }
                Ok(Arc::new(list.get_chunk(chk_idx).clone()))
            }
            Source::Disk(disk) => disk.get_chunk(chk_idx).map(Arc::new),
        }
    }

    /// Zero-TOCTOU in-memory fast path for [`Self::get_chunk`]: returns `Ok(Some(chk))` if the
    /// container is still in memory, `Ok(None)` if spilled to disk (so async callers can offload
    /// `get_chunk` onto `BlockingPool` without blocking a `NoSteal` Tokio worker), or `Err` on
    /// `spill_error` / closed / out-of-range.
    // glue: D01.10 SP4 zero-TOCTOU NoSteal fast path for GetChunk
    pub fn try_get_chunk_in_memory(&self, chk_idx: usize) -> Result<Option<Arc<Chunk>>, Error> {
        let list = {
            let st = self.shared.r_lock();
            if let Some(err) = &st.spill_error {
                let err = err.clone();
                self.shared.r_unlock(st);
                return Err(err);
            }
            if st.in_disk.is_some() {
                self.shared.r_unlock(st);
                return Ok(None);
            }
            let Some(list) = &st.in_memory else {
                self.shared.r_unlock(st);
                return Err(errors::new("RowContainer used after Close"));
            };
            let list = Arc::clone(list);
            self.shared.r_unlock(st);
            list
        };
        if chk_idx >= list.num_chunks() {
            return Err(errors::new(format!(
                "chunk index {chk_idx} out of range (num_chunks={})",
                list.num_chunks()
            )));
        }
        Ok(Some(Arc::new(list.get_chunk(chk_idx).clone())))
    }

    /// Zero-TOCTOU in-memory fast path for [`Self::get_row`]: returns `Ok(Some(row))` if in memory,
    /// `Ok(None)` if spilled to disk (so async callers can offload `get_row` onto `BlockingPool`),
    /// or `Err` on `spill_error` / closed.
    // glue: D01.10 SP4 zero-TOCTOU NoSteal fast path for GetRow
    pub fn try_get_row_in_memory(&self, ptr: RowPtr) -> Result<Option<RowHandle>, Error> {
        let list = {
            let st = self.shared.r_lock();
            if let Some(err) = &st.spill_error {
                let err = err.clone();
                self.shared.r_unlock(st);
                return Err(err);
            }
            if st.in_disk.is_some() {
                self.shared.r_unlock(st);
                return Ok(None);
            }
            let Some(list) = &st.in_memory else {
                self.shared.r_unlock(st);
                return Err(errors::new("RowContainer used after Close"));
            };
            let list = Arc::clone(list);
            self.shared.r_unlock(st);
            list
        };
        let ci = ptr.chk_idx as usize;
        let ri = ptr.row_idx as usize;
        if ci >= list.num_chunks() {
            return Err(errors::new(format!(
                "chunk index {ci} out of range (num_chunks={})",
                list.num_chunks()
            )));
        }
        let src_chk = list.get_chunk(ci);
        if ri >= src_chk.num_rows() {
            return Err(errors::new(format!(
                "row index {ri} out of range for chunk {ci} (num_rows={})",
                src_chk.num_rows()
            )));
        }
        let phys_idx = src_chk.get_row(ri).idx();
        Ok(Some(RowHandle::new(Arc::new(src_chk.clone()), phys_idx)))
    }

    /// GetRow returns the row the ptr pointed to as an owned [`RowHandle`].
    // go: RowContainer.GetRow L2 (returns owned RowHandle [M-ROW])
    pub fn get_row(&self, ptr: RowPtr) -> Result<RowHandle, Error> {
        let cr = self.get_row_and_append_to_chunk_if_in_disk(ptr, None)?;
        Ok(cr.into_row_handle())
    }

    /// GetRowAndAppendToChunkIfInDisk gets a row by `RowPtr`. If the container has spilled, the
    /// row is appended to `chk` (allocating a new 1024-row chunk if `chk` is `None` or full);
    /// otherwise returns [`ContainerRow::InMemory`] without touching `chk`.
    // go: RowContainer.GetRowAndAppendToChunkIfInDisk L2 (returns ContainerRow; checks spill_error before in_disk; releases RwLock::read before disk I/O)
    pub fn get_row_and_append_to_chunk_if_in_disk(
        &self,
        ptr: RowPtr,
        chk: Option<Chunk>,
    ) -> Result<ContainerRow, Error> {
        enum Source {
            Mem(Arc<List>),
            Disk(Arc<DataInDiskByRows>),
        }
        let src = {
            let st = self.shared.r_lock();
            if let Some(err) = &st.spill_error {
                let err = err.clone();
                self.shared.r_unlock(st);
                return Err(err);
            }
            let src = if let Some(disk) = &st.in_disk {
                Source::Disk(Arc::clone(disk))
            } else if let Some(list) = &st.in_memory {
                Source::Mem(Arc::clone(list))
            } else {
                self.shared.r_unlock(st);
                return Err(errors::new("RowContainer used after Close"));
            };
            self.shared.r_unlock(st);
            src
        };

        match src {
            Source::Mem(list) => {
                let ci = ptr.chk_idx as usize;
                let ri = ptr.row_idx as usize;
                if ci >= list.num_chunks() {
                    return Err(errors::new(format!(
                        "chunk index {ci} out of range (num_chunks={})",
                        list.num_chunks()
                    )));
                }
                let src_chk = list.get_chunk(ci);
                if ri >= src_chk.num_rows() {
                    return Err(errors::new(format!(
                        "row index {ri} out of range for chunk {ci} (num_rows={})",
                        src_chk.num_rows()
                    )));
                }
                let phys_idx = src_chk.get_row(ri).idx();
                Ok(ContainerRow::InMemory {
                    row: RowHandle::new(Arc::new(src_chk.clone()), phys_idx),
                    chk,
                })
            }
            Source::Disk(disk) => {
                let (row_idx, out_chk) = disk.get_row_and_append_to_chunk(ptr, chk)?;
                Ok(ContainerRow::InDisk {
                    row_idx,
                    chk: out_chk,
                })
            }
        }
    }

    /// GetRowAndAlwaysAppendToChunk gets a row by `RowPtr` and always appends it into `chk`
    /// (allocating a 1024-row chunk when `chk` is `None` or full), regardless of whether the
    /// container has spilled. Returns `(row_idx, chk)`.
    // go: RowContainer.GetRowAndAlwaysAppendToChunk L2 (returns (row_idx, Chunk) to preserve unique Chunk ownership [M-ROW])
    pub fn get_row_and_always_append_to_chunk(
        &self,
        ptr: RowPtr,
        chk: Option<Chunk>,
    ) -> Result<(usize, Chunk), Error> {
        let field_types = {
            let st = self.shared.r_lock();
            let fts = st.field_types.clone();
            self.shared.r_unlock(st);
            fts
        };
        match self.get_row_and_append_to_chunk_if_in_disk(ptr, chk)? {
            ContainerRow::InDisk { row_idx, chk } => Ok((row_idx, chk)),
            ContainerRow::InMemory { row, chk } => {
                let mut out_chk = match chk {
                    Some(c) if !c.is_full() => c,
                    _ => new_chunk_with_capacity(&field_types, 1024),
                };
                out_chk.append_row(row.row());
                let idx = out_chk.num_rows() - 1;
                Ok((idx, out_chk))
            }
        }
    }

    /// GetMemTracker returns the memory tracker of this RowContainer.
    // go: RowContainer.GetMemTracker L1
    pub fn get_mem_tracker(&self) -> &Arc<Tracker> {
        &self.shared.mem_tracker
    }

    /// GetDiskTracker returns the underlying disk usage tracker of this RowContainer.
    // go: RowContainer.GetDiskTracker L1
    pub fn get_disk_tracker(&self) -> &Arc<Tracker> {
        &self.shared.disk_tracker
    }

    /// Close closes the RowContainer, advances `generation += 1`, marks `action_spill` finished,
    /// detaches trackers, and frees memory/disk files outside all locks.
    // go: RowContainer.Close L2 (advances generation += 1, sets phase=Closed, cleans up outside locks)
    pub fn close(&mut self) -> Result<(), Error> {
        self.shared.close_internal()
    }

    /// Closes the container and awaits completion of any in-flight background `try_spawn_blocking`
    /// spill task so temp files and `disk_tracker` are deterministically zero before returning.
    // glue: deterministic async cleanup for ReadOnly background spills (spec §3.4(2))
    pub async fn close_async(&mut self) -> Result<(), Error> {
        let action_base = self
            .shared
            .action_spill
            .lock()
            .as_ref()
            .map(|ac| Arc::clone(&ac.base));
        let res = self.close();
        if let Some(base) = action_base {
            base.wait_for_in_flight_async().await;
        }
        res
    }

    /// ActionSpill returns a SpillDiskAction for spilling over to disk.
    // go: RowContainer.ActionSpill L1
    pub fn action_spill(&self) -> Arc<SpillDiskAction> {
        let mut slot = self.shared.action_spill.lock();
        if let Some(existing) = slot.as_ref() {
            return Arc::clone(existing);
        }
        let ac = Arc::new(SpillDiskAction {
            container: Arc::downgrade(&self.shared),
            base: Arc::new(BaseSpillDiskAction::new(false)),
        });
        *slot = Some(Arc::clone(&ac));
        ac
    }

    /// ActionSpillForTest returns a SpillDiskAction for spilling over to disk for tests.
    // go: RowContainer.ActionSpillForTest L1
    pub fn action_spill_for_test(&self) -> Arc<SpillDiskAction> {
        let ac = Arc::new(SpillDiskAction {
            container: Arc::downgrade(&self.shared),
            base: Arc::new(BaseSpillDiskAction::new(true)),
        });
        *self.shared.action_spill.lock() = Some(Arc::clone(&ac));
        ac
    }

    /// Returns the captured `(BlockingPool, Handle)` if currently in `ReadOnly` phase with a pool.
    // glue: accessor for RowContainerReader async prefetch
    pub(crate) fn blocking_pool_and_handle(&self) -> Option<(BlockingPool, Handle)> {
        let st = self.shared.r_lock();
        let res = st.blocking_pool.clone();
        self.shared.r_unlock(st);
        res
    }
}

type PreSpillHook = Arc<dyn Fn(u64, &Arc<List>) -> Result<(), Error> + Send + Sync>;

#[derive(Debug)]
struct ActionState {
    status: SpillStatus,
    active_gen: Option<u64>,
    in_flight: usize,
    /// Trackers whose `detach()` was deferred during `Close`/`Drop` because a background
    /// spill task was still in flight; drained by the last [`InFlightGuard::drop`] before wakeup.
    deferred_detach: Vec<Arc<Tracker>>,
}

/// RAII guard that ensures an `InSpilling` job always decrements `in_flight`, advances status
/// only if `active_gen` still matches `snap_gen`, detaches any deferred trackers once
/// `in_flight == 0`, and notifies both sync and async waiters — even if the job unwinds on panic
/// or is dropped before execution on runtime shutdown.
struct InFlightGuard {
    base: Arc<BaseSpillDiskAction>,
    snap_gen: u64,
    completed: bool,
}

impl InFlightGuard {
    // glue: constructor for InFlightGuard
    fn new(base: Arc<BaseSpillDiskAction>, snap_gen: u64) -> Self {
        Self {
            base,
            snap_gen,
            completed: false,
        }
    }

    // glue: mark spill finished so Drop sets SpillTriggered instead of reverting to NoSpill
    fn mark_completed(&mut self) {
        self.completed = true;
    }
}

impl Drop for InFlightGuard {
    // glue: drop- and panic-safe in_flight decrement + deferred tracker detach + state reset + wakeup
    fn drop(&mut self) {
        let (all_done, to_detach) = {
            let mut s = self.base.state_mu.lock();
            s.in_flight = s.in_flight.saturating_sub(1);
            if s.active_gen == Some(self.snap_gen) {
                s.active_gen = None;
                if s.status == SpillStatus::InSpilling {
                    s.status = if self.completed {
                        SpillStatus::SpillTriggered
                    } else {
                        SpillStatus::NoSpill
                    };
                }
            }
            let all_done = s.in_flight == 0;
            let to_detach = if all_done && !s.deferred_detach.is_empty() {
                std::mem::take(&mut s.deferred_detach)
            } else {
                Vec::new()
            };
            (all_done, to_detach)
        };
        // Detach deferred trackers AFTER all in-flight jobs finished touching them and BEFORE
        // waking `close_async` / `wait_for_test` waiters.
        for tracker in to_detach {
            let _ = tracker.detach();
        }
        if all_done {
            self.base.done_cv.notify_all();
            self.base.done_notify.notify_waiters();
        }
    }
}

/// Shared base state for [`SpillDiskAction`] and [`SortAndSpillDiskAction`].
pub struct BaseSpillDiskAction {
    base: BaseOOMAction,
    state_mu: Mutex<ActionState>,
    done_cv: Condvar,
    done_notify: Notify,
    #[allow(dead_code)]
    for_test: AtomicBool,
}

impl std::fmt::Debug for BaseSpillDiskAction {
    // glue: manual Debug since BaseOOMAction does not derive Debug
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BaseSpillDiskAction")
            .field("state", &*self.state_mu.lock())
            .field("finished", &self.base.is_finished())
            .finish()
    }
}

impl BaseSpillDiskAction {
    // glue: constructor for BaseSpillDiskAction
    fn new(for_test: bool) -> Self {
        Self {
            base: BaseOOMAction::default(),
            state_mu: Mutex::new(ActionState {
                status: SpillStatus::NoSpill,
                active_gen: None,
                in_flight: 0,
                deferred_detach: Vec::new(),
            }),
            done_cv: Condvar::new(),
            done_notify: Notify::new(),
            for_test: AtomicBool::new(for_test),
        }
    }

    // glue: detach trackers immediately when idle, or defer to last InFlightGuard::drop to avoid racing Tracker::walk/remove
    fn detach_or_defer_trackers(&self, trackers: Vec<Arc<Tracker>>) -> Result<(), Error> {
        {
            let mut s = self.state_mu.lock();
            if s.in_flight > 0 {
                s.deferred_detach.extend(trackers);
                return Ok(());
            }
        }
        let mut first_err: Option<Error> = None;
        for tracker in trackers {
            if let Err(e) = tracker.detach() {
                first_err.get_or_insert(e);
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    // go: baseSpillDiskAction.setStatus L1
    fn set_status_locked(s: &mut ActionState, status: SpillStatus) {
        s.status = status;
    }

    // go: baseSpillDiskAction.getStatus L1
    pub(crate) fn get_status(&self) -> SpillStatus {
        self.state_mu.lock().status
    }

    // glue: mark action finished on Close/Drop
    fn mark_finished(&self) {
        {
            let mut s = self.state_mu.lock();
            Self::set_status_locked(&mut s, SpillStatus::Finished);
            s.active_gen = None;
        }
        self.base.set_finished();
        self.done_cv.notify_all();
        self.done_notify.notify_waiters();
    }

    /// Reset resets the status for SpillDiskAction.
    // go: baseSpillDiskAction.Reset L1
    pub fn reset(&self) {
        let mut s = self.state_mu.lock();
        if s.status != SpillStatus::Finished {
            Self::set_status_locked(&mut s, SpillStatus::NoSpill);
            s.active_gen = None;
        }
    }

    /// GetPriority gets the priority of the Action.
    // go: baseSpillDiskAction.GetPriority L1
    pub fn get_priority(&self) -> i64 {
        DefSpillPriority
    }

    /// WaitForTest waits until all in-flight background spill tasks have exited.
    // go: baseSpillDiskAction.WaitForTest L2 (waits on Condvar until in_flight == 0)
    #[expect(
        clippy::disallowed_methods,
        reason = "sync WaitForTest helper; async callers use wait_for_in_flight_async"
    )]
    pub fn wait_for_test(&self) {
        let mut s = self.state_mu.lock();
        while s.in_flight > 0 {
            self.done_cv.wait(&mut s);
        }
    }

    /// Async waiter until all in-flight background spill tasks have exited (no lost wakeups).
    // glue: async WaitForTest / close_async companion
    pub async fn wait_for_in_flight_async(&self) {
        loop {
            let notified = self.done_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.state_mu.lock().in_flight == 0 {
                return;
            }
            notified.await;
        }
    }

    // glue: helper for fallback invocation
    fn trigger_fallback(&self, t: &Arc<Tracker>) -> Result<(), Error> {
        if let Some(fb) = self.base.get_fallback() {
            return fb.action(t);
        }
        Ok(())
    }

    /// Unified non-blocking `action` state machine for `RowContainer` and `SortedRowContainer`
    /// (spec §3.4(2) & (3)).
    // go: baseSpillDiskAction.action L2 (Write phase sets NeedSpill non-blockingly [D11]; ReadOnly phase offloads via BlockingPool::try_spawn_blocking with bounded inline fallback; InSpilling never blocks or falls back on stale bytes)
    fn action(
        self: &Arc<Self>,
        t: &Arc<Tracker>,
        rc_shared: &Arc<RowContainerShared>,
        has_enough_data: impl Fn(&Arc<Tracker>) -> bool,
        pre_spill_hook: Option<PreSpillHook>,
    ) -> Result<(), Error> {
        if self.base.is_finished() {
            return Ok(());
        }

        // Fast lock-free phase check avoids touching `storage` during Write-phase `add()`.
        let phase = ContainerPhase::from_u8(rc_shared.phase_atomic.load(Ordering::Acquire));
        match phase {
            ContainerPhase::Closed => return Ok(()),
            ContainerPhase::Write => {
                let mut s = self.state_mu.lock();
                // Re-check phase_atomic after acquiring state_mu so a concurrent Write -> ReadOnly
                // transition falls through immediately instead of stalling until the next exceed.
                let cur_phase =
                    ContainerPhase::from_u8(rc_shared.phase_atomic.load(Ordering::Acquire));
                match cur_phase {
                    ContainerPhase::Closed => return Ok(()),
                    ContainerPhase::ReadOnly => {
                        drop(s);
                    }
                    ContainerPhase::Write => match s.status {
                        SpillStatus::Finished
                        | SpillStatus::NeedSpill
                        | SpillStatus::InSpilling => {
                            // Never overwrite NeedSpill/InSpilling and never fall back on stale pre-spill bytes.
                            return Ok(());
                        }
                        SpillStatus::SpillTriggered => {
                            drop(s);
                            if t.check_exceed() {
                                return self.trigger_fallback(t);
                            }
                            return Ok(());
                        }
                        SpillStatus::NoSpill => {
                            if has_enough_data(t) {
                                s.status = SpillStatus::NeedSpill;
                                return Ok(());
                            }
                            drop(s);
                            if t.check_exceed() {
                                return self.trigger_fallback(t);
                            }
                            return Ok(());
                        }
                    },
                }
            }
            ContainerPhase::ReadOnly => {}
        }

        // ReadOnly phase: step 1 — nanosecond status fast-path under state_mu (no storage lock).
        {
            let s = self.state_mu.lock();
            match s.status {
                SpillStatus::Finished | SpillStatus::InSpilling => return Ok(()),
                SpillStatus::SpillTriggered => {
                    drop(s);
                    if t.check_exceed() {
                        return self.trigger_fallback(t);
                    }
                    return Ok(());
                }
                SpillStatus::NoSpill | SpillStatus::NeedSpill => {}
            }
        }

        if !has_enough_data(t) {
            if t.check_exceed() {
                return self.trigger_fallback(t);
            }
            return Ok(());
        }

        // Step 2 — nanosecond RwLock::read snapshot (released immediately).
        let (snap_phase, snap_gen, has_in_disk, snap_list, blocking_pool, temp_dir, encrypt) =
            rc_shared.read_spill_snapshot();
        if snap_phase == ContainerPhase::Closed {
            return Ok(());
        }
        if snap_phase != ContainerPhase::ReadOnly {
            // Raced with mark_write/reset back to Write phase: let Write path handle it.
            return Ok(());
        }
        let Some(snap_list) = snap_list.filter(|l| !has_in_disk && l.num_chunks() > 0) else {
            if t.check_exceed() {
                return self.trigger_fallback(t);
            }
            return Ok(());
        };

        // Step 3 — transition NoSpill/NeedSpill -> InSpilling under short state_mu, and create
        // `InFlightGuard` *before* spawning so runtime shutdown dropping `job` still resets state.
        let guard = {
            let mut s = self.state_mu.lock();
            match s.status {
                SpillStatus::Finished | SpillStatus::InSpilling => return Ok(()),
                SpillStatus::SpillTriggered => {
                    drop(s);
                    if t.check_exceed() {
                        return self.trigger_fallback(t);
                    }
                    return Ok(());
                }
                SpillStatus::NoSpill | SpillStatus::NeedSpill => {
                    if rc_shared.gen_atomic.load(Ordering::Acquire) != snap_gen {
                        return Ok(());
                    }
                    s.status = SpillStatus::InSpilling;
                    s.active_gen = Some(snap_gen);
                    s.in_flight += 1;
                    InFlightGuard::new(Arc::clone(self), snap_gen)
                }
            }
        };

        // Step 4 — construct zero-lock spill closure (moving `guard` inside) and offload.
        let shared_for_job = Arc::clone(rc_shared);
        let job = move || {
            let pre_err = pre_spill_hook.and_then(|hook| hook(snap_gen, &snap_list).err());
            let _ = shared_for_job.execute_spill_snapshot(
                snap_gen,
                snap_list,
                true,
                pre_err,
                temp_dir,
                encrypt,
                Some(guard),
            );
        };

        if let Some((pool, handle)) = blocking_pool {
            match pool.try_spawn_blocking(&handle, BlockingKind::Spill, job) {
                Ok(_join_handle) => {
                    // Non-blocking offload succeeded: return immediately without waiting or fallback.
                    return Ok(());
                }
                Err(queued_job) => {
                    // All 256 BlockingKind::Spill permits busy: queue on `handle` to await a
                    // blocking slot asynchronously rather than blocking `Tracker::try_action`
                    // (which holds `action_mu_for_hard_limit`) or stalling a Tokio worker thread.
                    handle.spawn(async move {
                        let _ = pool.spawn_blocking(BlockingKind::Spill, queued_job).await;
                    });
                    return Ok(());
                }
            }
        } else {
            // `mark_read_only(None)` (sync/no-pool unit test): bounded inline fallback.
            job();
        }

        // Step 5 — inline fallback completed: re-evaluate post-spill consumption before fallback.
        if !t.check_exceed() {
            return Ok(());
        }
        self.trigger_fallback(t)
    }
}

/// SpillDiskAction implements `memory::ActionOnExceed` for [`RowContainer`].
#[derive(Debug)]
pub struct SpillDiskAction {
    container: Weak<RowContainerShared>,
    base: Arc<BaseSpillDiskAction>,
}

impl SpillDiskAction {
    /// Resets action status to `NoSpill`.
    // glue: forward to BaseSpillDiskAction::reset
    pub fn reset(&self) {
        self.base.reset();
    }

    /// Waits until all in-flight background spill tasks have exited.
    // glue: forward to BaseSpillDiskAction::wait_for_test
    pub fn wait_for_test(&self) {
        self.base.wait_for_test();
    }

    /// Async waiter until all in-flight background spill tasks have exited.
    // glue: forward to BaseSpillDiskAction::wait_for_in_flight_async
    pub async fn wait_for_in_flight_async(&self) {
        self.base.wait_for_in_flight_async().await;
    }

    /// Returns the current [`SpillStatus`].
    // glue: status observer for tests
    pub fn status(&self) -> SpillStatus {
        self.base.get_status()
    }
}

impl ActionOnExceed for SpillDiskAction {
    /// Action triggers write-phase `NeedSpill` or read-only non-blocking background spill.
    // go: SpillDiskAction.Action L1
    fn action(&self, t: &Arc<Tracker>) -> Result<(), Error> {
        let Some(shared) = self.container.upgrade() else {
            return Ok(());
        };
        self.base.action(
            t,
            &shared,
            |tracker| RowContainer::has_enough_data_to_spill(&shared, tracker),
            None,
        )
    }

    // glue: BaseOOMAction::set_fallback delegation
    fn set_fallback(&self, a: Option<ActionRef>) {
        self.base.base.set_fallback(a);
    }

    // glue: BaseOOMAction::get_fallback delegation
    fn get_fallback(&self) -> Option<ActionRef> {
        self.base.base.get_fallback()
    }

    // glue: BaseOOMAction::get_priority delegation
    fn get_priority(&self) -> i64 {
        self.base.get_priority()
    }

    // glue: BaseOOMAction::is_finished delegation
    fn is_finished(&self) -> bool {
        self.base.base.is_finished()
    }

    // glue: BaseOOMAction::set_finished delegation
    fn set_finished(&self) {
        self.base.mark_finished();
    }
}

#[derive(Debug, Default)]
struct SortedRowPtrs {
    /// `Some` once sorted; `Add` returns `ErrCannotAddBecauseSorted` while `Some`.
    row_ptrs: Option<Vec<RowPtr>>,
    /// Exact bytes currently consumed on `SortedRowContainer::mem_tracker` for `row_ptrs`.
    tracked_ptr_bytes: i64,
}

struct SortedRowContainerShared {
    rc: RowContainer,
    ptr_m: RwLock<SortedRowPtrs>,
    by_items_desc: Vec<bool>,
    key_columns: Vec<usize>,
    key_cmp_funcs: Vec<Option<CompareFunc>>,
    mem_tracker: Arc<Tracker>,
    action_spill: Mutex<Option<Arc<SortAndSpillDiskAction>>>,
}

impl std::fmt::Debug for SortedRowContainerShared {
    // glue: manual Debug since CompareFunc is Box<dyn Fn>
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SortedRowContainerShared")
            .field("rc", &self.rc)
            .field("by_items_desc", &self.by_items_desc)
            .field("key_columns", &self.key_columns)
            .field("num_cmp_funcs", &self.key_cmp_funcs.len())
            .finish()
    }
}

impl SortedRowContainerShared {
    // go: SortedRowContainer.lessRow L1
    fn less_row(&self, row_i: Row<'_>, row_j: Row<'_>) -> bool {
        for (i, &col_idx) in self.key_columns.iter().enumerate() {
            if let Some(cmp_func) = &self.key_cmp_funcs[i] {
                let mut cmp = cmp_func(row_i, col_idx, row_j, col_idx);
                if self.by_items_desc[i] {
                    cmp = -cmp;
                }
                if cmp < 0 {
                    return true;
                } else if cmp > 0 {
                    return false;
                }
            }
        }
        false
    }

    // go: SortedRowContainer.keyColumnsLess L2 (returns Result<bool, Error> on kill signal instead of Go panic/recover [M-PANIC])
    fn key_columns_less(
        &self,
        list: &List,
        a: RowPtr,
        b: RowPtr,
        times_of_row_compare: &mut usize,
    ) -> Result<bool, Error> {
        if *times_of_row_compare >= SignalCheckpointForSort {
            self.mem_tracker.handle_kill_signal()?;
            *times_of_row_compare = 0;
        }
        *times_of_row_compare += 1;
        let row_i = list.get_row(a);
        let row_j = list.get_row(b);
        Ok(self.less_row(row_i, row_j))
    }

    // glue: fallible stable merge sort that aborts immediately on SqlKiller without violating Rust slice::sort_by total-order checks
    fn fallible_merge_sort(
        &self,
        list: &List,
        src: &mut [RowPtr],
        buf: &mut [RowPtr],
        times_of_row_compare: &mut usize,
    ) -> Result<(), Error> {
        let len = src.len();
        if len <= 1 {
            return Ok(());
        }
        let mid = len / 2;
        self.fallible_merge_sort(list, &mut src[..mid], &mut buf[..mid], times_of_row_compare)?;
        self.fallible_merge_sort(list, &mut src[mid..], &mut buf[mid..], times_of_row_compare)?;
        let (left, right) = src.split_at(mid);
        let (mut i, mut j, mut k) = (0, 0, 0);
        while i < left.len() && j < right.len() {
            // Stable merge: pick `right[j]` only if `right[j] < left[i]`.
            if self.key_columns_less(list, right[j], left[i], times_of_row_compare)? {
                buf[k] = right[j];
                j += 1;
            } else {
                buf[k] = left[i];
                i += 1;
            }
            k += 1;
        }
        if i < left.len() {
            buf[k..k + (left.len() - i)].copy_from_slice(&left[i..]);
        } else if j < right.len() {
            buf[k..k + (right.len() - j)].copy_from_slice(&right[j..]);
        }
        src.copy_from_slice(&buf[..len]);
        Ok(())
    }

    // glue: generation-validated sort that never reads a newer generation's list or commits stale row_ptrs
    fn sort_for_generation(&self, snap_gen: u64, snap_list: &Arc<List>) -> Result<(), Error> {
        if self.rc.shared.gen_atomic.load(Ordering::Acquire) != snap_gen {
            return Ok(());
        }
        let mut ptr_guard = self.ptr_m.write();
        if self.rc.shared.gen_atomic.load(Ordering::Acquire) != snap_gen {
            return Ok(());
        }
        if ptr_guard.row_ptrs.is_some() {
            return Ok(());
        }

        let mut row_ptrs = Vec::with_capacity(snap_list.len());
        for chk_idx in 0..snap_list.num_chunks() {
            let row_chk = snap_list.get_chunk(chk_idx);
            for row_idx in 0..row_chk.num_rows() {
                row_ptrs.push(RowPtr {
                    chk_idx: chk_idx as u32,
                    row_idx: row_idx as u32,
                });
            }
        }

        let mut times_of_row_compare = 0usize;
        let mut scratch = vec![RowPtr::default(); row_ptrs.len()];
        self.fallible_merge_sort(
            snap_list,
            &mut row_ptrs,
            &mut scratch,
            &mut times_of_row_compare,
        )?;

        // Commit row_ptrs only while holding storage.read() (ptr_m -> storage hierarchy) and
        // confirming generation, phase, and Arc::ptr_eq still match `snap_gen` / `snap_list`.
        let st = self.rc.shared.r_lock();
        let matches = st.generation == snap_gen
            && st.phase != ContainerPhase::Closed
            && st
                .in_memory
                .as_ref()
                .is_some_and(|cur| Arc::ptr_eq(cur, snap_list));
        if matches {
            ptr_guard.row_ptrs = Some(row_ptrs);
        }
        self.rc.shared.r_unlock(st);
        Ok(())
    }

    // glue: inner implementation of SortedRowContainer::sort
    fn sort(&self) -> Result<(), Error> {
        if self.ptr_m.read().row_ptrs.is_some() {
            return Ok(());
        }
        let (snap_gen, snap_list) = {
            let st = self.rc.shared.r_lock();
            if let Some(err) = &st.spill_error {
                let err = err.clone();
                self.rc.shared.r_unlock(st);
                return Err(err);
            }
            let snap_gen = st.generation;
            let list = st.in_memory.as_ref().map(Arc::clone);
            self.rc.shared.r_unlock(st);
            let list = list.ok_or_else(|| {
                errors::new("SortedRowContainer used after Close or already spilled")
            })?;
            (snap_gen, list)
        };
        self.sort_for_generation(snap_gen, &snap_list)
    }

    // go: SortedRowContainer.hasEnoughDataToSpill L1
    fn has_enough_data_to_spill(&self, t: &Arc<Tracker>) -> bool {
        // Guarantee that each partition size is at least 10% of the threshold, to avoid opening too many files.
        self.mem_tracker.bytes_consumed() > t.get_bytes_limit() / 10
    }

    // glue: inner implementation of SortedRowContainer::spill_to_disk
    fn spill_to_disk(&self) {
        let _ = self
            .rc
            .spill_to_disk_with_hook(Some(|snap_gen, snap_list: &Arc<List>| {
                self.sort_for_generation(snap_gen, snap_list)
            }));
    }

    // glue: shared close implementation for SortedRowContainer::close and Drop
    fn close_internal(&self) -> Result<(), Error> {
        let (tracked, old_list, old_disk, action_base, transitioned) = {
            // Hold ptr_m.write() across close_phase_only (ptr_m -> storage hierarchy) so a
            // concurrent sort_for_generation can never commit row_ptrs after Close.
            let mut ptr_guard = self.ptr_m.write();
            ptr_guard.row_ptrs = None;
            let tracked = ptr_guard.tracked_ptr_bytes;
            ptr_guard.tracked_ptr_bytes = 0;
            let (old_list, old_disk, action_base, transitioned) = self.rc.shared.close_phase_only();
            (tracked, old_list, old_disk, action_base, transitioned)
        };
        let mut first_err: Option<Error> = None;
        if tracked != 0
            && let Err(e) = self.mem_tracker.consume(-tracked)
        {
            first_err.get_or_insert(e);
        }
        if transitioned
            && let Err(e) = self.rc.shared.finish_close_outside_locks(
                old_list,
                old_disk,
                action_base,
                vec![Arc::clone(&self.mem_tracker)],
            )
        {
            first_err.get_or_insert(e);
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}

/// SortedRowContainer provides a place for many rows, so many that we might want to sort and spill
/// them into disk.
#[derive(Debug)]
pub struct SortedRowContainer {
    shared: Arc<SortedRowContainerShared>,
}

impl Drop for SortedRowContainer {
    // glue: RAII Drop releases rowPtrs tracking, closes inner RowContainer, and detaches trackers
    fn drop(&mut self) {
        let _ = self.shared.close_internal();
    }
}

/// NewSortedRowContainer creates a new SortedRowContainer in memory.
// go: NewSortedRowContainer L1
pub fn new_sorted_row_container(
    field_type: Vec<FieldType>,
    chunk_size: usize,
    by_items_desc: Vec<bool>,
    key_columns: Vec<usize>,
    key_cmp_funcs: Vec<Option<CompareFunc>>,
) -> SortedRowContainer {
    let rc = new_row_container(field_type, chunk_size);
    let mem_tracker = new_tracker(LabelForRowContainer, -1);
    let _ = rc.get_mem_tracker().attach_to(&mem_tracker);
    SortedRowContainer {
        shared: Arc::new(SortedRowContainerShared {
            rc,
            ptr_m: RwLock::new(SortedRowPtrs::default()),
            by_items_desc,
            key_columns,
            key_cmp_funcs,
            mem_tracker,
            action_spill: Mutex::new(None),
        }),
    }
}

/// Creates a [`SortedRowContainer`] targeting an explicit temp directory and encryption mode
/// without mutating global config (for parallel unit/stress tests).
// glue: isolated constructor for parallel tests
pub fn new_sorted_row_container_in_dir(
    field_type: Vec<FieldType>,
    chunk_size: usize,
    by_items_desc: Vec<bool>,
    key_columns: Vec<usize>,
    key_cmp_funcs: Vec<Option<CompareFunc>>,
    dir: &Path,
    encrypt: bool,
) -> SortedRowContainer {
    let rc = new_row_container_in_dir(field_type, chunk_size, dir, encrypt);
    let mem_tracker = new_tracker(LabelForRowContainer, -1);
    let _ = rc.get_mem_tracker().attach_to(&mem_tracker);
    SortedRowContainer {
        shared: Arc::new(SortedRowContainerShared {
            rc,
            ptr_m: RwLock::new(SortedRowPtrs::default()),
            by_items_desc,
            key_columns,
            key_cmp_funcs,
            mem_tracker,
            action_spill: Mutex::new(None),
        }),
    }
}

impl SortedRowContainer {
    /// Borrow the underlying [`RowContainer`].
    // glue: Go embedded *RowContainer accessor
    pub fn row_container(&self) -> &RowContainer {
        &self.shared.rc
    }

    /// Returns the number of rows in the container.
    // glue: Go embedded RowContainer.NumRow
    pub fn num_row(&self) -> usize {
        self.shared.rc.num_row()
    }

    /// Returns the number of chunks in the container.
    // glue: Go embedded RowContainer.NumChunks
    pub fn num_chunks(&self) -> usize {
        self.shared.rc.num_chunks()
    }

    /// Returns the number of rows in `chk_id`.
    // glue: Go embedded RowContainer.NumRowsOfChunk
    pub fn num_rows_of_chunk(&self, chk_id: usize) -> usize {
        self.shared.rc.num_rows_of_chunk(chk_id)
    }

    /// Returns whether records have spilled out to disk (thread-safe).
    // glue: Go embedded RowContainer.AlreadySpilledSafeForTest
    pub fn already_spilled_safe_for_test(&self) -> bool {
        self.shared.rc.already_spilled_safe_for_test()
    }

    /// Returns the underlying disk tracker.
    // glue: Go embedded RowContainer.GetDiskTracker
    pub fn get_disk_tracker(&self) -> &Arc<Tracker> {
        self.shared.rc.get_disk_tracker()
    }

    /// Returns whether a write-phase spill has been requested.
    // glue: Write-phase safepoint poll
    pub fn need_spill(&self) -> bool {
        self.shared.rc.need_spill()
    }

    /// Transitions to `ReadOnly` phase with optional `(BlockingPool, Handle)`.
    // glue: two-phase Write -> ReadOnly transition
    pub fn mark_read_only(&self, blocking_pool: Option<(BlockingPool, Handle)>) {
        self.shared.rc.mark_read_only(blocking_pool);
    }

    /// Sort inits pointers and sorts the records.
    // go: SortedRowContainer.Sort L1
    pub fn sort(&self) -> Result<(), Error> {
        self.shared.sort()
    }

    /// SpillToDisk sorts and spills data to disk synchronously.
    // go: SortedRowContainer.SpillToDisk L1
    pub fn spill_to_disk(&self) {
        self.shared.spill_to_disk();
    }

    /// Write-phase async safepoint: if `need_spill()` is set, snapshots and acquires
    /// `InSpilling` + `InFlightGuard` before spawning sort-and-spill on `BlockingPool`.
    // glue: Write-phase async sort-and-spill safepoint (spec §3.4(2))
    pub async fn spill_if_needed(&mut self, pool: Option<&BlockingPool>) -> Result<(), Error> {
        let Some((snap_gen, snap_list, temp_dir_override, encrypt_override, guard)) =
            self.shared.rc.prepare_async_spill()?
        else {
            return Ok(());
        };
        let shared = Arc::clone(&self.shared);
        let job = move || {
            let sort_err = shared.sort_for_generation(snap_gen, &snap_list).err();
            shared.rc.shared.execute_spill_snapshot(
                snap_gen,
                snap_list,
                false,
                sort_err,
                temp_dir_override,
                encrypt_override,
                guard,
            )
        };
        let join_res = match pool {
            Some(p) => p.spawn_blocking(BlockingKind::Spill, job).await,
            None => tokio::task::spawn_blocking(job).await,
        };
        join_res.map_err(|e| errors::new(format!("sorted row container spill task failed: {e}")))?
    }

    /// Async write-phase append + sort-and-spill safepoint.
    // glue: Write-phase async Add + spill safepoint
    pub async fn add_async(
        &mut self,
        chk: Chunk,
        pool: Option<&BlockingPool>,
    ) -> Result<(), Error> {
        self.add(chk)?;
        self.spill_if_needed(pool).await
    }

    /// Add appends a chunk into the SortedRowContainer.
    // go: SortedRowContainer.Add L1
    pub fn add(&mut self, chk: Chunk) -> Result<(), Error> {
        match ContainerPhase::from_u8(self.shared.rc.shared.phase_atomic.load(Ordering::Acquire)) {
            ContainerPhase::Closed => {
                return Err(errors::new("SortedRowContainer used after Close"));
            }
            ContainerPhase::ReadOnly => {
                return Err(errors::new(
                    "internal error: SortedRowContainer::add called in ReadOnly phase",
                ));
            }
            ContainerPhase::Write => {}
        }
        {
            let ptr_guard = self.shared.ptr_m.read();
            if ptr_guard.row_ptrs.is_some() {
                return Err(err_cannot_add_because_sorted());
            }
        }
        let ptr_bytes = (chk.num_rows() * 8) as i64;
        // Consume the memory usage of rowPtrs in advance (without holding ptr_m or storage).
        self.shared.mem_tracker.consume(ptr_bytes)?;
        {
            let mut ptr_guard = self.shared.ptr_m.write();
            if ptr_guard.row_ptrs.is_some() {
                drop(ptr_guard);
                let _ = self.shared.mem_tracker.consume(-ptr_bytes);
                return Err(err_cannot_add_because_sorted());
            }
            ptr_guard.tracked_ptr_bytes += ptr_bytes;
        }
        let res = self.shared.rc.shared.add_chunk(chk, "SortedRowContainer");
        if res.is_err() {
            let mut ptr_guard = self.shared.ptr_m.write();
            ptr_guard.tracked_ptr_bytes -= ptr_bytes;
            drop(ptr_guard);
            let _ = self.shared.mem_tracker.consume(-ptr_bytes);
        }
        res
    }

    /// Resets the SortedRowContainer (atomically clearing sorted `rowPtrs` and advancing inner
    /// `RowContainer` generation so any in-flight `SortAndSpillDiskAction` is safely discarded).
    // glue: Go embedded RowContainer.Reset + rowPtrs cleanup
    pub fn reset(&mut self) -> Result<(), Error> {
        let (tracked, reset_res) = {
            // Hold ptr_m.write() across reset_phase_only (ptr_m -> storage hierarchy) so a
            // concurrent sort_for_generation can never commit stale row_ptrs onto Gen N+1.
            let mut ptr_guard = self.shared.ptr_m.write();
            ptr_guard.row_ptrs = None;
            let tracked = ptr_guard.tracked_ptr_bytes;
            ptr_guard.tracked_ptr_bytes = 0;
            let reset_res = self.shared.rc.shared.reset_phase_only("SortedRowContainer");
            (tracked, reset_res)
        };
        if tracked != 0 {
            let _ = self.shared.mem_tracker.consume(-tracked);
        }
        let (old_list, old_disk) = reset_res?;
        RowContainerShared::finish_reset_outside_locks(old_list, old_disk)
    }

    /// GetSortedRow returns the row that `idx` points to in sorted order.
    // go: SortedRowContainer.GetSortedRow L2 (returns owned RowHandle [M-ROW])
    pub fn get_sorted_row(&self, idx: usize) -> Result<RowHandle, Error> {
        let ptr = {
            let ptr_guard = self.shared.ptr_m.read();
            let Some(ptrs) = ptr_guard.row_ptrs.as_ref() else {
                let st = self.shared.rc.shared.r_lock();
                if let Some(err) = &st.spill_error {
                    let err = err.clone();
                    self.shared.rc.shared.r_unlock(st);
                    return Err(err);
                }
                self.shared.rc.shared.r_unlock(st);
                return Err(errors::new("SortedRowContainer is not sorted"));
            };
            *ptrs.get(idx).ok_or_else(|| {
                errors::new(format!(
                    "sorted row index {idx} out of range (len={})",
                    ptrs.len()
                ))
            })?
        };
        self.shared.rc.get_row(ptr)
    }

    /// GetSortedRowAndAlwaysAppendToChunk returns the row that `idx` points to and appends it to `chk`.
    // go: SortedRowContainer.GetSortedRowAndAlwaysAppendToChunk L2 (returns (row_idx, Chunk) [M-ROW])
    pub fn get_sorted_row_and_always_append_to_chunk(
        &self,
        idx: usize,
        chk: Option<Chunk>,
    ) -> Result<(usize, Chunk), Error> {
        let ptr = {
            let ptr_guard = self.shared.ptr_m.read();
            let Some(ptrs) = ptr_guard.row_ptrs.as_ref() else {
                let st = self.shared.rc.shared.r_lock();
                if let Some(err) = &st.spill_error {
                    let err = err.clone();
                    self.shared.rc.shared.r_unlock(st);
                    return Err(err);
                }
                self.shared.rc.shared.r_unlock(st);
                return Err(errors::new("SortedRowContainer is not sorted"));
            };
            *ptrs.get(idx).ok_or_else(|| {
                errors::new(format!(
                    "sorted row index {idx} out of range (len={})",
                    ptrs.len()
                ))
            })?
        };
        self.shared.rc.get_row_and_always_append_to_chunk(ptr, chk)
    }

    /// ActionSpill returns a SortAndSpillDiskAction for sorting and spilling over to disk.
    // go: SortedRowContainer.ActionSpill L1
    pub fn action_spill(&self) -> Arc<SortAndSpillDiskAction> {
        let mut slot = self.shared.action_spill.lock();
        if let Some(existing) = slot.as_ref() {
            return Arc::clone(existing);
        }
        let base = Arc::clone(&self.shared.rc.action_spill().base);
        let ac = Arc::new(SortAndSpillDiskAction {
            container: Arc::downgrade(&self.shared),
            base,
        });
        *slot = Some(Arc::clone(&ac));
        ac
    }

    /// ActionSpillForTest returns a SortAndSpillDiskAction for sorting and spilling for tests.
    // go: SortedRowContainer.ActionSpillForTest L1
    pub fn action_spill_for_test(&self) -> Arc<SortAndSpillDiskAction> {
        let base = Arc::clone(&self.shared.rc.action_spill_for_test().base);
        let ac = Arc::new(SortAndSpillDiskAction {
            container: Arc::downgrade(&self.shared),
            base,
        });
        *self.shared.action_spill.lock() = Some(Arc::clone(&ac));
        ac
    }

    /// GetMemTracker returns the memory tracker for the SortedRowContainer.
    // go: SortedRowContainer.GetMemTracker L1
    pub fn get_mem_tracker(&self) -> &Arc<Tracker> {
        &self.shared.mem_tracker
    }

    /// Close closes the SortedRowContainer.
    // go: SortedRowContainer.Close L1
    pub fn close(&mut self) -> Result<(), Error> {
        self.shared.close_internal()
    }

    /// Closes the container and awaits completion of any in-flight background spill task.
    // glue: deterministic async cleanup for ReadOnly background spills
    pub async fn close_async(&mut self) -> Result<(), Error> {
        let action_base = self
            .shared
            .rc
            .shared
            .action_spill
            .lock()
            .as_ref()
            .map(|ac| Arc::clone(&ac.base));
        let res = self.close();
        if let Some(base) = action_base {
            base.wait_for_in_flight_async().await;
        }
        res
    }
}

/// SortAndSpillDiskAction implements `memory::ActionOnExceed` for [`SortedRowContainer`].
#[derive(Debug)]
pub struct SortAndSpillDiskAction {
    container: Weak<SortedRowContainerShared>,
    base: Arc<BaseSpillDiskAction>,
}

impl SortAndSpillDiskAction {
    /// WaitForTest waits until all in-flight background spill tasks have exited.
    // go: SortAndSpillDiskAction.WaitForTest L1
    pub fn wait_for_test(&self) {
        self.base.wait_for_test();
    }

    /// Async waiter until all in-flight background spill tasks have exited.
    // glue: async WaitForTest companion
    pub async fn wait_for_in_flight_async(&self) {
        self.base.wait_for_in_flight_async().await;
    }

    /// Resets action status to `NoSpill`.
    // glue: forward to BaseSpillDiskAction::reset
    pub fn reset(&self) {
        self.base.reset();
    }

    /// Returns the current [`SpillStatus`].
    // glue: status observer for tests
    pub fn status(&self) -> SpillStatus {
        self.base.get_status()
    }
}

impl ActionOnExceed for SortAndSpillDiskAction {
    /// Action triggers write-phase `NeedSpill` or read-only sort-and-spill offload.
    // go: SortAndSpillDiskAction.Action L1
    fn action(&self, t: &Arc<Tracker>) -> Result<(), Error> {
        let Some(shared) = self.container.upgrade() else {
            return Ok(());
        };
        let shared_for_check = Arc::clone(&shared);
        let shared_for_sort = Arc::clone(&shared);
        let pre_spill_hook: PreSpillHook = Arc::new(move |snap_gen, snap_list| {
            shared_for_sort.sort_for_generation(snap_gen, snap_list)
        });
        self.base.action(
            t,
            &shared.rc.shared,
            move |tracker| shared_for_check.has_enough_data_to_spill(tracker),
            Some(pre_spill_hook),
        )
    }

    // glue: BaseOOMAction::set_fallback delegation
    fn set_fallback(&self, a: Option<ActionRef>) {
        self.base.base.set_fallback(a);
    }

    // glue: BaseOOMAction::get_fallback delegation
    fn get_fallback(&self) -> Option<ActionRef> {
        self.base.base.get_fallback()
    }

    // glue: BaseOOMAction::get_priority delegation
    fn get_priority(&self) -> i64 {
        self.base.get_priority()
    }

    // glue: BaseOOMAction::is_finished delegation
    fn is_finished(&self) -> bool {
        self.base.base.is_finished()
    }

    // glue: BaseOOMAction::set_finished delegation
    fn set_finished(&self) {
        self.base.mark_finished();
    }
}

const _: () = {
    // glue: compile-time Send + Sync check for concurrent readers and blocking offload
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<RowContainer>();
    assert_send_sync::<SortedRowContainer>();
    assert_send_sync::<SpillDiskAction>();
    assert_send_sync::<SortAndSpillDiskAction>();
};

#[cfg(test)]
#[path = "row_container_tests.rs"]
mod sp4_tests;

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
        assert_eq!(row.row().get_int64(0), 2);
        assert!(parent.bytes_consumed() > 0);
        assert_eq!(rc.alloc_chunk().unwrap().num_rows(), 0);

        let cp = rc.shallow_copy_with_new_mutex();
        assert_eq!(cp.num_row(), 3);
        drop(cp);

        rc.reset().unwrap();
        assert_eq!(rc.num_row(), 0);
        rc.close().unwrap();
        assert_eq!(parent.bytes_consumed(), 0);
        assert_eq!(rc.phase(), ContainerPhase::Closed);
    }
}
