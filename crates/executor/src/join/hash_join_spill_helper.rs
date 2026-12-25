//! go-file: pkg/executor/join/hash_join_spill_helper.go
//!
//! Build-side spill helper and state machine for Hash Join v2 (`HashJoinSpillHelper`, block
//! D12.6 Slice S4; S5 adds probe-side `spill_probe_chk`, `prepare_for_restoring`, and restore
//! stack consumption; spec `specs/D12.6-hash-join/v2-spec.md` §4.7–§4.8 & §6 S4).
//!
//! Invariants:
//! - Partition selection matches Go `hash_join_spill_helper.go:235-291` two-phase strategy:
//!   reads `self.mem_tracker.bytes_consumed()` against `0.5 * self.bytes_limit`, first summing
//!   already-spilled partitions and only stable-sorting unspilled partitions descending if needed.
//! - Pre-allocates both `build_rows_in_disk[w][p]` and `probe_rows_in_disk[w][p]` for **all**
//!   `w in 0..concurrency` whenever partition `p` is selected for spilling (even if worker `w` has
//!   0 segments in `p`), matching Go `hash_join_spill_helper.go:410-429`.
//! - Writes 3-column build spill chunks `[0: UINT64 hash_value, 1: TypeBit valid_join_key,
//!   2: TypeBit row_data]` on `ExecCtx::blocking_pool()` (`BlockingKind::Spill`), dropping spilled
//!   segments immediately after write so A1 `TrackedAlloc` releases exact bytes with zero double
//!   subtraction (§4.7).
//! - Non-blocking `mark_closed(final_detach)` for `Drop` without `Close` mirrors `agg_spill.rs`
//!   so `NoSteal` threads never block and `FinalDetach` waits until all spill files close.

// Go identifiers for package constants (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};

use parking_lot::{Mutex, MutexGuard};
use tidb_base::{Error, mysql};
use tidb_chunk::chunk::{Chunk, new_chunk_with_capacity};
use tidb_chunk::chunk_in_disk::{
    DataInDiskByChunks, new_data_in_disk_by_chunks, new_data_in_disk_by_chunks_in_dir,
};
use tidb_memory::sqlkiller::SqlKiller;
use tidb_memory::tracker::Tracker;
use tidb_parser::types::FieldType;
use tidb_types::field_type::new_field_type;
use tokio::sync::Notify;

use super::base_join_probe::check_sql_killer;
use super::hash_join_spill::{SpillStatus, spillChunkSize, spillInfo};
use super::hash_join_v2_core::get_probe_spill_chunk_field_types;
use super::join_row_table::{MAX_ROW_TABLE_SEGMENT_SIZE, RowTable, RowTableSegment};
use crate::exec::{ExecCtx, spawn_spill_blocking};
use crate::final_detach::FinalDetach;
use crate::sortexec::sort_util::FinishCh;

/// Error message returned when multi-round restore exceeds `max_spill_round` (used in S5).
pub const exceedMaxSpillRoundErrInfo: &str = "Exceed max spill round";

/// Target post-spill memory fraction (`0.5 * bytes_limit`, Go `memFactorAfterSpill`).
pub const memFactorAfterSpill: f64 = 0.5;

/// Worker-private row-table slot shared between a Phase-1 split worker and spill sync points.
pub type WorkerRowTablesSlot = Arc<Mutex<Vec<Option<RowTable>>>>;

type DiskContainerGrid = Vec<Vec<Option<Arc<DataInDiskByChunks>>>>;
type WorkerDiskPairs = Vec<(usize, Arc<DataInDiskByChunks>)>;
type WorkerSpillJob = (
    usize,
    Vec<(Arc<DataInDiskByChunks>, Vec<RowTableSegment>)>,
    Chunk,
    Vec<u8>,
);

/// Partition data queued on the restore stack for a subsequent restore round (consumed in S5).
#[derive(Debug)]
pub struct RestorePartition {
    pub build_side_chunks: Vec<Arc<DataInDiskByChunks>>,
    pub probe_side_chunks: Vec<Arc<DataInDiskByChunks>>,
    pub round: usize,
}

/// LIFO stack of spilled partitions awaiting restore rounds (Go `restoreStack`).
#[derive(Debug, Default)]
pub struct RestoreStack {
    elems: Vec<RestorePartition>,
}

impl RestoreStack {
    /// Pops the top partition from the stack, if any.
    // go: restoreStack.pop L1
    pub fn pop(&mut self) -> Option<RestorePartition> {
        self.elems.pop()
    }

    /// Pushes a spilled partition onto the stack (used in S5 `prepareForRestoring`).
    // go: restoreStack.push L1
    #[allow(dead_code)]
    pub fn push(&mut self, elem: RestorePartition) {
        self.elems.push(elem);
    }
}

/// Lock-protected state of [`HashJoinSpillHelper`] (never held across `.await`).
pub struct SpillHelperState {
    pub spill_status: SpillStatus,
    pub closed: bool,
}

struct SpillDiskState {
    initialized: bool,
    build_rows_in_disk: Vec<Vec<Option<Arc<DataInDiskByChunks>>>>,
    probe_rows_in_disk: Vec<Vec<Option<Arc<DataInDiskByChunks>>>>,
    tmp_spill_build_side_chunks: Vec<Option<Chunk>>,
    valid_join_keys_buffer: Vec<Vec<u8>>,
    spilled_partitions: Vec<bool>,
    spill_triggered: bool,
    stack: RestoreStack,
    // Test inspection flags matching Go `hash_join_spill_helper.go:79-83`.
    spill_triggered_for_test: bool,
    spill_triggered_in_building_stage_for_test: bool,
    spill_triggered_before_building_hash_table_for_test: bool,
    all_partitions_spilled_for_test: bool,
    spill_round_for_test: usize,
    skip_probe_in_restore_for_test: bool,
}

/// Coordinates Hash Join v2 build-side (S4) and probe-side/restore (S5) spilling.
pub struct HashJoinSpillHelper {
    state: Mutex<SpillHelperState>,
    /// Async wakeup broadcast replacing Go's `sync.Cond` (`D01.10 §3.4(1)`).
    spill_done: Arc<Notify>,

    concurrency: usize,
    partition_number: usize,

    build_spill_chk_field_types: Vec<FieldType>,
    probe_spill_field_types: Vec<FieldType>,
    file_name_prefix_for_test: String,
    /// Optional isolated temp-dir override for parallel unit tests (`None` in production).
    temp_dir_override: Option<PathBuf>,

    mem_tracker: Arc<Tracker>,
    disk_tracker: Arc<Tracker>,

    pub(crate) bytes_consumed: AtomicI64,
    pub(crate) bytes_limit: AtomicI64,
    can_spill_flag: AtomicBool,

    disk: Mutex<SpillDiskState>,
}

/// Creates a new [`HashJoinSpillHelper`] for `concurrency` workers and `partition_num` partitions.
// go: newHashJoinSpillHelper L2 (tokio::sync::Notify replaces sync.Cond; decouples executor back-pointer via trackers and counts)
pub fn new_hash_join_spill_helper(
    concurrency: usize,
    partition_num: usize,
    probe_field_types: &[FieldType],
    mem_tracker: Arc<Tracker>,
    disk_tracker: Arc<Tracker>,
    file_name_prefix_for_test: String,
) -> Arc<HashJoinSpillHelper> {
    let mut hash_value_field = new_field_type(mysql::TypeLonglong);
    hash_value_field.add_flag(mysql::UnsignedFlag);
    let build_spill_chk_field_types = vec![
        hash_value_field,               // col 0: hash value (UINT64)
        new_field_type(mysql::TypeBit), // col 1: valid join key (1 byte)
        new_field_type(mysql::TypeBit), // col 2: row data
    ];
    let probe_spill_field_types = get_probe_spill_chunk_field_types(probe_field_types);

    Arc::new(HashJoinSpillHelper {
        state: Mutex::new(SpillHelperState {
            spill_status: SpillStatus::NotSpilled,
            closed: false,
        }),
        spill_done: Arc::new(Notify::new()),
        concurrency,
        partition_number: partition_num,
        build_spill_chk_field_types,
        probe_spill_field_types,
        file_name_prefix_for_test,
        temp_dir_override: None,
        mem_tracker,
        disk_tracker,
        bytes_consumed: AtomicI64::new(0),
        bytes_limit: AtomicI64::new(0),
        can_spill_flag: AtomicBool::new(false),
        disk: Mutex::new(SpillDiskState {
            initialized: false,
            build_rows_in_disk: Vec::new(),
            probe_rows_in_disk: Vec::new(),
            tmp_spill_build_side_chunks: Vec::new(),
            valid_join_keys_buffer: vec![Vec::new(); concurrency],
            spilled_partitions: vec![false; partition_num],
            spill_triggered: false,
            stack: RestoreStack::default(),
            spill_triggered_for_test: false,
            spill_triggered_in_building_stage_for_test: false,
            spill_triggered_before_building_hash_table_for_test: false,
            all_partitions_spilled_for_test: false,
            spill_round_for_test: 0,
            skip_probe_in_restore_for_test: false,
        }),
    })
}

/// Drops an active `InSpilling` status back to `NotSpilled` and broadcasts `spill_done` on exit,
/// matching Go's `defer h.cond.Broadcast(); defer h.setNotSpilled()`.
struct InSpillingGuard<'a> {
    helper: &'a HashJoinSpillHelper,
}

impl Drop for InSpillingGuard<'_> {
    // glue: Go defer h.cond.Broadcast(); defer h.setNotSpilled() (M-DEFER)
    fn drop(&mut self) {
        self.helper.set_not_spilled();
        self.helper.spill_done.notify_waiters();
    }
}

impl HashJoinSpillHelper {
    /// Creates an isolated [`HashJoinSpillHelper`] writing spill files into `dir` for parallel tests.
    // glue: test-only helper isolating temp directory
    #[cfg(test)]
    pub(crate) fn new_for_test_in_dir(
        concurrency: usize,
        partition_num: usize,
        probe_field_types: &[FieldType],
        mem_tracker: Arc<Tracker>,
        disk_tracker: Arc<Tracker>,
        file_name_prefix_for_test: String,
        dir: PathBuf,
    ) -> Arc<Self> {
        let mut helper = Arc::try_unwrap(new_hash_join_spill_helper(
            concurrency,
            partition_num,
            probe_field_types,
            mem_tracker,
            disk_tracker,
            file_name_prefix_for_test,
        ))
        .unwrap_or_else(|_| panic!("fresh Arc"));
        helper.temp_dir_override = Some(dir);
        Arc::new(helper)
    }

    #[inline]
    pub(crate) fn lock_state(&self) -> MutexGuard<'_, SpillHelperState> {
        self.state.lock()
    }

    #[inline]
    pub(crate) fn mem_tracker(&self) -> &Arc<Tracker> {
        &self.mem_tracker
    }

    #[inline]
    pub fn build_spill_chk_field_types(&self) -> &[FieldType] {
        &self.build_spill_chk_field_types
    }

    #[inline]
    pub fn probe_spill_field_types(&self) -> &[FieldType] {
        &self.probe_spill_field_types
    }

    /// Closes all active build/probe disk containers and any queued restore-stack partitions,
    /// zeroing and detaching their disk trackers while preserving peak disk usage.
    // go: hashJoinSpillHelper.close L2 (marks closed, detaches disk trackers preserving max, wakes waiters)
    pub fn close(&self) {
        {
            let mut st = self.state.lock();
            st.closed = true;
            st.spill_status = SpillStatus::NotSpilled;
        }
        let (build_disks, probe_disks, stack_parts) = self.take_all_disk_containers();
        close_disk_containers(build_disks, probe_disks, stack_parts);
        self.spill_done.notify_waiters();
    }

    /// Non-blocking teardown for `HashJoinV2Exec::drop` (`N3 §3.5`): marks the helper and all
    /// spill files closed without taking blocking file locks on the dropping thread, then offloads
    /// physical `close`/unlink onto `spawn_blocking` while holding `final_detach`.
    // glue: N3 §3.5 non-blocking Drop teardown matching agg_spill.rs
    pub(crate) fn mark_closed(&self, final_detach: Option<Arc<FinalDetach>>) {
        {
            let mut st = self.state.lock();
            st.closed = true;
            st.spill_status = SpillStatus::NotSpilled;
        }
        let (build_disks, probe_disks, stack_parts) = self.take_all_disk_containers();
        for row in &build_disks {
            for io in row.iter().flatten() {
                io.mark_closed();
            }
        }
        for row in &probe_disks {
            for io in row.iter().flatten() {
                io.mark_closed();
            }
        }
        for part in &stack_parts {
            for io in &part.build_side_chunks {
                io.mark_closed();
            }
            for io in &part.probe_side_chunks {
                io.mark_closed();
            }
        }
        self.spill_done.notify_waiters();

        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn_blocking(move || {
                let _detach = final_detach;
                close_disk_containers(build_disks, probe_disks, stack_parts);
            });
        } else {
            close_disk_containers(build_disks, probe_disks, stack_parts);
        }
    }

    fn take_all_disk_containers(
        &self,
    ) -> (DiskContainerGrid, DiskContainerGrid, Vec<RestorePartition>) {
        let mut d = self.disk.lock();
        let build_disks = std::mem::take(&mut d.build_rows_in_disk);
        let probe_disks = std::mem::take(&mut d.probe_rows_in_disk);
        let mut stack_parts = Vec::new();
        while let Some(part) = d.stack.pop() {
            stack_parts.push(part);
        }
        d.initialized = false;
        (build_disks, probe_disks, stack_parts)
    }

    /// Returns whether every partition in the current round has been spilled.
    // go: hashJoinSpillHelper.areAllPartitionsSpilled L1
    pub fn are_all_partitions_spilled(&self) -> bool {
        let d = self.disk.lock();
        d.spilled_partitions.iter().all(|&spilled| spilled)
    }

    /// Sets whether Hash Join v2 is currently allowed to trigger a spill (`false` post-merge).
    // go: hashJoinSpillHelper.setCanSpillFlag L1
    pub fn set_can_spill_flag(&self, can_spill: bool) {
        self.can_spill_flag.store(can_spill, Ordering::SeqCst);
    }

    /// Returns whether Hash Join v2 can currently spill.
    // go: hashJoinSpillHelper.canSpill L1
    #[inline]
    pub fn can_spill(&self) -> bool {
        self.can_spill_flag.load(Ordering::SeqCst)
    }

    /// Returns indices of partitions marked spilled in the current round.
    // go: hashJoinSpillHelper.getSpilledPartitions L1
    pub fn get_spilled_partitions(&self) -> Vec<usize> {
        let d = self.disk.lock();
        d.spilled_partitions
            .iter()
            .enumerate()
            .filter_map(|(i, &s)| s.then_some(i))
            .collect()
    }

    /// Returns indices of partitions not marked spilled in the current round.
    // go: hashJoinSpillHelper.getUnspilledPartitions L1
    pub fn get_unspilled_partitions(&self) -> Vec<usize> {
        let d = self.disk.lock();
        d.spilled_partitions
            .iter()
            .enumerate()
            .filter_map(|(i, &s)| (!s).then_some(i))
            .collect()
    }

    /// Returns a cloned snapshot of `spilled_partitions` for lock-free reads by probe workers.
    // glue: S2/S4 read-only spilled_partitions snapshot
    pub fn spilled_partitions_snapshot(&self) -> Vec<bool> {
        self.disk.lock().spilled_partitions.clone()
    }

    /// Marks `part_ids` as spilled and records `spill_triggered = true`.
    // go: hashJoinSpillHelper.setPartitionSpilled L1
    pub fn set_partition_spilled(&self, part_ids: &[usize]) {
        let mut d = self.disk.lock();
        for &part_id in part_ids {
            d.spilled_partitions[part_id] = true;
        }
        d.spill_triggered = true;
    }

    /// Transitions spill status to `NotSpilled`.
    // go: hashJoinSpillHelper.setNotSpilled L1
    pub fn set_not_spilled(&self) {
        self.state.lock().spill_status = SpillStatus::NotSpilled;
    }

    /// Transitions spill status to `InSpilling`.
    // go: hashJoinSpillHelper.setInSpilling L1
    pub fn set_in_spilling(&self) {
        self.state.lock().spill_status = SpillStatus::InSpilling;
    }

    /// Sets `NeedSpill` while holding `state` lock.
    // go: hashJoinSpillHelper.setNeedSpillNoLock L1
    #[inline]
    pub fn set_need_spill_no_lock(state: &mut SpillHelperState) {
        state.spill_status = SpillStatus::NeedSpill;
    }

    /// Returns whether `state` is `NotSpilled` while holding `state` lock.
    // go: hashJoinSpillHelper.isNotSpilledNoLock L1
    #[inline]
    pub fn is_not_spilled_no_lock(state: &SpillHelperState) -> bool {
        state.spill_status == SpillStatus::NotSpilled
    }

    /// Returns whether `state` is `InSpilling` while holding `state` lock.
    // go: hashJoinSpillHelper.isInSpillingNoLock L1
    #[inline]
    pub fn is_in_spilling_no_lock(state: &SpillHelperState) -> bool {
        state.spill_status == SpillStatus::InSpilling
    }

    /// Returns whether a spill has been requested (`NeedSpill`).
    // go: hashJoinSpillHelper.isSpillNeeded L1
    pub fn is_spill_needed(&self) -> bool {
        self.state.lock().spill_status == SpillStatus::NeedSpill
    }

    /// Returns whether at least one spill occurred in the current round.
    // go: hashJoinSpillHelper.isSpillTriggered L1
    pub fn is_spill_triggered(&self) -> bool {
        self.disk.lock().spill_triggered
    }

    /// Returns whether `part_id` is marked spilled in the current round.
    // go: hashJoinSpillHelper.isPartitionSpilled L1
    pub fn is_partition_spilled(&self, part_id: usize) -> bool {
        self.disk.lock().spilled_partitions[part_id]
    }

    /// Parks an async worker while `spill_status == InSpilling`, waking on `spill_done` or
    /// `close_ch.closed()` (non-blocking replacement for Go's `sync.Cond.Wait()`, `D01.10 §3.4(1)`).
    // glue: non-blocking async InSpilling backpressure waiter (pins & enables Notified before locking state to prevent lost wakeup)
    pub async fn wait_for_spill_done(&self, close_ch: &mut FinishCh) {
        loop {
            let notified = self.spill_done.notified();
            tokio::pin!(notified);
            // Register waiter BEFORE inspecting `state` so a concurrent `InSpillingGuard::drop`,
            // `close()`, or `mark_closed()` cannot fire `notify_waiters()` between unlock and poll.
            notified.as_mut().enable();
            {
                let st = self.state.lock();
                if st.closed || st.spill_status != SpillStatus::InSpilling {
                    return;
                }
            }
            tokio::select! {
                biased;
                _ = close_ch.closed() => return,
                _ = &mut notified => {}
            }
        }
    }

    /// Two-phase partition selection matching Go `hashJoinSpillHelper.choosePartitionsToSpill`:
    /// 1. Sums `partitions_memory_usage[p]` for already-spilled partitions; if releasing those
    ///    brings `self.mem_tracker.bytes_consumed()` to `<= bytes_limit * 0.5`, returns them.
    /// 2. Otherwise stable-sorts unspilled partitions descending by memory usage and appends them
    ///    until `bytes_consumed_after_released <= bytes_limit * 0.5`.
    // go: hashJoinSpillHelper.choosePartitionsToSpill L2 (per-partition memory counts finalized segments only matching Go join_row_table.go:227; A1 TrackedAlloc charges open segment buffers into mem_tracker.bytes_consumed() and S1 independent atomic used bitmaps are included in finalized segment totals, which may affect near-tie rankings)
    pub fn choose_partitions_to_spill(
        &self,
        partition_mem_usage: &[i64],
        hash_table_mem_usage: Option<&[i64]>,
    ) -> (Vec<usize>, i64) {
        let mut partitions_memory_usage = vec![0i64; self.partition_number];
        for (i, slot) in partitions_memory_usage.iter_mut().enumerate() {
            *slot = partition_mem_usage.get(i).copied().unwrap_or(0);
            if let Some(ht_mem) = hash_table_mem_usage {
                *slot += ht_mem.get(i).copied().unwrap_or(0);
            }
        }

        let mut spilled_partitions = self.get_spilled_partitions();
        let mut released_memory_usage = 0i64;
        for &part_id in &spilled_partitions {
            released_memory_usage += partitions_memory_usage[part_id];
        }

        // Latest memory consumption from the executor tracker (matching Go line 253).
        let bytes_consumed = self.mem_tracker.bytes_consumed();
        let bytes_limit = self.bytes_limit.load(Ordering::SeqCst);
        let mut bytes_consumed_after_released = bytes_consumed - released_memory_usage;
        let target = (bytes_limit as f64) * memFactorAfterSpill;

        if (bytes_consumed_after_released as f64) <= target {
            return (spilled_partitions, released_memory_usage);
        }

        let unspilled_partitions = self.get_unspilled_partitions();
        let mut unspilled_with_mem: Vec<(usize, i64)> = unspilled_partitions
            .into_iter()
            .map(|part_id| (part_id, partitions_memory_usage[part_id]))
            .collect();

        // Stable descending sort by memory usage (Go `sort.SliceStable`).
        unspilled_with_mem.sort_by_key(|&(_, mem)| std::cmp::Reverse(mem));

        for (part_id, mem_usage) in unspilled_with_mem {
            spilled_partitions.push(part_id);
            released_memory_usage += mem_usage;
            bytes_consumed_after_released -= mem_usage;
            if (bytes_consumed_after_released as f64) <= target {
                return (spilled_partitions, released_memory_usage);
            }
        }

        (spilled_partitions, released_memory_usage)
    }

    /// Materializes a 1-byte-per-row valid-join-key bitmap from `seg.valid_join_key_pos`.
    // go: hashJoinSpillHelper.generateSpilledValidJoinKey L1
    pub fn generate_spilled_valid_join_key(seg: &RowTableSegment, valid_join_keys: &mut Vec<u8>) {
        let row_len = seg.row_start_offset.len();
        valid_join_keys.clear();
        valid_join_keys.resize(row_len, 0u8);
        for &pos in &seg.valid_join_key_pos {
            valid_join_keys[pos] = 1u8;
        }
    }

    /// Initializes per-worker disk-slot tables and reusable build-spill chunks on first spill.
    // go: hashJoinSpillHelper.init L2 (restoredChkBuf lives on BuildWorkerV2/ProbeWorkerV2 in S5)
    pub fn init(&self) {
        let mut d = self.disk.lock();
        if !d.initialized {
            Self::init_tmp_spill_build_side_chunks(
                &mut d.tmp_spill_build_side_chunks,
                self.concurrency,
                &self.build_spill_chk_field_types,
            );
            d.build_rows_in_disk = vec![vec![None; self.partition_number]; self.concurrency];
            d.probe_rows_in_disk = vec![vec![None; self.partition_number]; self.concurrency];
            d.initialized = true;
        }
    }

    /// Allocates per-worker reusable 3-column build spill chunks of capacity `spillChunkSize`.
    // go: hashJoinSpillHelper.initTmpSpillBuildSideChunks L1
    fn init_tmp_spill_build_side_chunks(
        tmp_chunks: &mut Vec<Option<Chunk>>,
        concurrency: usize,
        field_types: &[FieldType],
    ) {
        while tmp_chunks.len() < concurrency {
            tmp_chunks.push(Some(new_chunk_with_capacity(field_types, spillChunkSize)));
        }
    }

    /// Ensures `build_rows_in_disk[worker_id][part_id]` and `probe_rows_in_disk[worker_id][part_id]`
    /// are allocated and attached to `self.disk_tracker`, then writes `segments` into the build
    /// disk container.
    ///
    /// Pre-allocates both containers even when `segments` is empty so any probe worker hashing
    /// into `part_id` can safely call `spill_probe_chk` (Go `hash_join_spill_helper.go:305-322`).
    // go: hashJoinSpillHelper.spillBuildSegmentToDisk L2 (pre-allocates Arc<DataInDiskByChunks> for build and probe; returns disk container for BlockingPool write)
    fn ensure_disk_containers_for_worker(
        &self,
        worker_id: usize,
        part_ids: &[usize],
    ) -> Result<Vec<(usize, Arc<DataInDiskByChunks>)>, Error> {
        let mut d = self.disk.lock();
        if !d.initialized {
            Self::init_tmp_spill_build_side_chunks(
                &mut d.tmp_spill_build_side_chunks,
                self.concurrency,
                &self.build_spill_chk_field_types,
            );
            d.build_rows_in_disk = vec![vec![None; self.partition_number]; self.concurrency];
            d.probe_rows_in_disk = vec![vec![None; self.partition_number]; self.concurrency];
            d.initialized = true;
        }
        let mut out = Vec::with_capacity(part_ids.len());
        for &part_id in part_ids {
            if d.build_rows_in_disk[worker_id][part_id].is_none() {
                let build_disk =
                    Arc::new(self.new_disk_container(&self.build_spill_chk_field_types));
                build_disk
                    .get_disk_tracker()
                    .attach_to(&self.disk_tracker)?;

                let probe_disk = Arc::new(self.new_disk_container(&self.probe_spill_field_types));
                if let Err(err) = probe_disk.get_disk_tracker().attach_to(&self.disk_tracker) {
                    build_disk.close();
                    let _ = Tracker::zero_and_detach_keeping_max(build_disk.get_disk_tracker());
                    return Err(err);
                }

                d.build_rows_in_disk[worker_id][part_id] = Some(Arc::clone(&build_disk));
                d.probe_rows_in_disk[worker_id][part_id] = Some(probe_disk);
            }
            let build_disk = Arc::clone(
                d.build_rows_in_disk[worker_id][part_id]
                    .as_ref()
                    .expect("initialized above"),
            );
            out.push((part_id, build_disk));
        }
        Ok(out)
    }

    fn new_disk_container(&self, field_types: &[FieldType]) -> DataInDiskByChunks {
        match &self.temp_dir_override {
            Some(dir) => new_data_in_disk_by_chunks_in_dir(
                field_types,
                self.file_name_prefix_for_test.clone(),
                dir,
                false,
            ),
            None => new_data_in_disk_by_chunks(field_types, self.file_name_prefix_for_test.clone()),
        }
    }

    /// Serializes `segments` into 3-column build spill chunks (`[hash_u64, valid_bit, row_bytes]`)
    /// and writes them to `disk` (Go `spillSegmentsToDiskImpl`).
    // go: hashJoinSpillHelper.spillSegmentsToDiskImpl L2 (operates on owned per-worker scratch chunk/buf; triggerIntest not ported)
    pub fn spill_segments_to_disk_impl(
        disk: &DataInDiskByChunks,
        segments: &[RowTableSegment],
        tmp_chk: &mut Chunk,
        valid_join_keys_buf: &mut Vec<u8>,
    ) -> Result<(), Error> {
        if valid_join_keys_buf.capacity() == 0 {
            valid_join_keys_buf.reserve(MAX_ROW_TABLE_SEGMENT_SIZE);
        }
        valid_join_keys_buf.clear();
        tmp_chk.reset();

        for seg in segments {
            Self::generate_spilled_valid_join_key(seg, valid_join_keys_buf);
            let row_num = seg.get_row_num();
            for i in 0..row_num {
                let row = seg.get_row_bytes(i);
                if tmp_chk.is_full() {
                    disk.add(tmp_chk)?;
                    tmp_chk.reset();
                }
                tmp_chk.append_uint64(0, seg.hash_values[i]);
                tmp_chk.append_bytes(1, &valid_join_keys_buf[i..i + 1]);
                tmp_chk.append_bytes(2, row);
            }
        }

        if tmp_chk.num_rows() > 0 {
            disk.add(tmp_chk)?;
            tmp_chk.reset();
        }
        Ok(())
    }

    /// Pre-allocates build & probe disk containers for ALL `0..self.concurrency` workers BEFORE
    /// mutating `spilled_partitions` or extracting segments, then marks spilled state and logs
    /// `spillInfo`.
    fn prepare_spill_round(
        &self,
        partitions_need_spill: &[usize],
    ) -> Result<Vec<WorkerDiskPairs>, Error> {
        let mut all_disk_pairs = Vec::with_capacity(self.concurrency);
        for worker_id in 0..self.concurrency {
            all_disk_pairs
                .push(self.ensure_disk_containers_for_worker(worker_id, partitions_need_spill)?);
        }
        self.set_partition_spilled(partitions_need_spill);
        {
            let mut d = self.disk.lock();
            if partitions_need_spill.len() == self.partition_number {
                d.all_partitions_spilled_for_test = true;
            }
            d.spill_triggered_for_test = true;
        }
        let consumed = self.bytes_consumed.load(Ordering::SeqCst);
        let quota = self.bytes_limit.load(Ordering::SeqCst);
        tidb_base::log_info!(
            spillInfo,
            "consumed" => consumed,
            "quota" => quota,
        );
        Ok(all_disk_pairs)
    }

    fn take_worker_scratch(&self, worker_id: usize) -> (Chunk, Vec<u8>) {
        let mut d = self.disk.lock();
        let chk = d.tmp_spill_build_side_chunks[worker_id]
            .take()
            .unwrap_or_else(|| {
                new_chunk_with_capacity(&self.build_spill_chk_field_types, spillChunkSize)
            });
        let buf = std::mem::take(&mut d.valid_join_keys_buffer[worker_id]);
        (chk, buf)
    }

    fn take_segments_from_tables(
        tables: &mut [Option<RowTable>],
        disk_pairs: Vec<(usize, Arc<DataInDiskByChunks>)>,
    ) -> Vec<(Arc<DataInDiskByChunks>, Vec<RowTableSegment>)> {
        let mut part_work = Vec::with_capacity(disk_pairs.len());
        for (part_id, build_disk) in disk_pairs {
            let mut segs = Vec::new();
            if let Some(Some(rt)) = tables.get_mut(part_id) {
                if let Some(last) = rt.segments.last_mut()
                    && !last.finalized
                {
                    last.finalized = true;
                    last.flush_alloc();
                }
                segs = std::mem::take(&mut rt.segments);
            }
            part_work.push((build_disk, segs));
        }
        part_work
    }

    /// Spills `partitions_need_spill` from per-worker `worker_slots` onto `BlockingPool`
    /// (`BlockingKind::Spill`), freeing each worker's spilled segments as soon as their disk
    /// writes finish so A1 `TrackedAlloc` releases exact bytes with zero double-subtraction.
    // go: hashJoinSpillHelper.spillRowTableImpl L2 (offloads disk I/O to BlockingPool; A1 TrackedAlloc releases exact bytes on segment drop without manual Consume(-totalReleased); triggerIntest not ported)
    pub(crate) async fn spill_row_table_impl_from_slots(
        self: &Arc<Self>,
        ctx: &ExecCtx,
        worker_slots: &[WorkerRowTablesSlot],
        partitions_need_spill: &[usize],
        final_detach: Option<Arc<FinalDetach>>,
    ) -> Result<(), Error> {
        if partitions_need_spill.is_empty() {
            return Ok(());
        }
        let all_disk_pairs = self.prepare_spill_round(partitions_need_spill)?;
        let mut worker_jobs: Vec<WorkerSpillJob> = Vec::with_capacity(self.concurrency);
        for (worker_id, (slot, disk_pairs)) in worker_slots.iter().zip(all_disk_pairs).enumerate() {
            let part_work = {
                let mut tables = slot.lock();
                Self::take_segments_from_tables(&mut tables, disk_pairs)
            };
            let (tmp_chk, valid_buf) = self.take_worker_scratch(worker_id);
            worker_jobs.push((worker_id, part_work, tmp_chk, valid_buf));
        }
        self.run_blocking_spill_jobs(ctx, worker_jobs, final_detach)
            .await
    }

    /// Variant of [`Self::spill_row_table_impl_from_slots`] operating directly on owned
    /// `ht_ctx.row_tables` at the Phase-1 -> Phase-2 `try_to_spill` boundary.
    // glue: Phase-2 pre-bucket-allocation spill path sharing spill_row_table_impl logic
    pub(crate) async fn spill_row_table_impl_from_tables(
        self: &Arc<Self>,
        ctx: &ExecCtx,
        row_tables: &mut [Vec<Option<RowTable>>],
        partitions_need_spill: &[usize],
        final_detach: Option<Arc<FinalDetach>>,
    ) -> Result<(), Error> {
        if partitions_need_spill.is_empty() {
            return Ok(());
        }
        let all_disk_pairs = self.prepare_spill_round(partitions_need_spill)?;
        let mut worker_jobs: Vec<WorkerSpillJob> = Vec::with_capacity(self.concurrency);
        for (worker_id, (tables, disk_pairs)) in
            row_tables.iter_mut().zip(all_disk_pairs).enumerate()
        {
            let part_work = Self::take_segments_from_tables(tables, disk_pairs);
            let (tmp_chk, valid_buf) = self.take_worker_scratch(worker_id);
            worker_jobs.push((worker_id, part_work, tmp_chk, valid_buf));
        }
        self.run_blocking_spill_jobs(ctx, worker_jobs, final_detach)
            .await
    }

    async fn run_blocking_spill_jobs(
        self: &Arc<Self>,
        ctx: &ExecCtx,
        worker_jobs: Vec<WorkerSpillJob>,
        final_detach: Option<Arc<FinalDetach>>,
    ) -> Result<(), Error> {
        let mut futs = Vec::with_capacity(worker_jobs.len());
        for (worker_id, part_work, mut tmp_chk, mut valid_buf) in worker_jobs {
            let detach_guard = final_detach.clone();
            let ctx2 = ctx.clone();
            futs.push(async move {
                spawn_spill_blocking(&ctx2, move || {
                    let _detach = detach_guard;
                    let mut first_err: Option<Error> = None;
                    for (build_disk, segs) in part_work {
                        if first_err.is_none()
                            && !segs.is_empty()
                            && let Err(err) = Self::spill_segments_to_disk_impl(
                                &build_disk,
                                &segs,
                                &mut tmp_chk,
                                &mut valid_buf,
                            )
                        {
                            first_err = Some(err);
                        }
                        // Drop segments immediately and flush each worker's TrackedAlloc account
                        // (mirroring RowTable::clear_segments) so all freed buffers including
                        // `used` bitmaps reflect in `mem_tracker` immediately (§4.7).
                        let allocs: Vec<tidb_memory::TrackedAlloc> = segs
                            .iter()
                            .map(|s| s.raw_data.allocator().clone())
                            .collect();
                        drop(segs);
                        for alloc in allocs {
                            alloc.flush();
                        }
                    }
                    (worker_id, tmp_chk, valid_buf, first_err)
                })
                .await
            });
        }

        let results = futures::future::join_all(futs).await;
        let mut first_err: Option<Error> = None;
        for res in results {
            match res {
                Ok((worker_id, tmp_chk, valid_buf, err_opt)) => {
                    let mut d = self.disk.lock();
                    if worker_id < d.tmp_spill_build_side_chunks.len() {
                        d.tmp_spill_build_side_chunks[worker_id] = Some(tmp_chk);
                    }
                    if worker_id < d.valid_join_keys_buffer.len() {
                        d.valid_join_keys_buffer[worker_id] = valid_buf;
                    }
                    if first_err.is_none() {
                        first_err = err_opt;
                    }
                }
                Err(err) => {
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
            }
        }
        match first_err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    /// Computes finalized-segment memory usage per partition across `worker_slots` (matching Go
    /// `getPartitionMemoryUsage` -> `rowTable.getTotalUsedBytesInSegments`), flushing open segments
    /// first so `mem_tracker.bytes_consumed()` reflects current A1 allocations.
    // glue: finalized-only partition memory snapshot from Phase-1 worker slots
    pub fn compute_partition_mem_from_slots(
        &self,
        worker_slots: &[WorkerRowTablesSlot],
    ) -> Vec<i64> {
        let mut usage = vec![0i64; self.partition_number];
        for slot in worker_slots {
            let mut tables = slot.lock();
            for (part_id, rt_opt) in tables.iter_mut().enumerate() {
                if let Some(rt) = rt_opt {
                    if let Some(last) = rt.segments.last_mut() {
                        last.flush_alloc();
                    }
                    usage[part_id] += rt.get_total_used_bytes_in_segments();
                }
            }
        }
        usage
    }

    /// Computes finalized-segment memory usage per partition across owned `ht_ctx.row_tables`
    /// (matching Go `getPartitionMemoryUsage` -> `rowTable.getTotalUsedBytesInSegments`).
    // glue: finalized-only partition memory snapshot from Phase-2 HashTableContext row_tables
    pub fn compute_partition_mem_from_tables(
        &self,
        row_tables: &mut [Vec<Option<RowTable>>],
    ) -> Vec<i64> {
        let mut usage = vec![0i64; self.partition_number];
        for tables in row_tables.iter_mut() {
            for (part_id, rt_opt) in tables.iter_mut().enumerate() {
                if let Some(rt) = rt_opt {
                    if let Some(last) = rt.segments.last_mut() {
                        last.flush_alloc();
                    }
                    usage[part_id] += rt.get_total_used_bytes_in_segments();
                }
            }
        }
        usage
    }

    /// Spills any remaining buffered segments in already-spilled partitions at the end of build
    /// fetching (Go `hashJoinSpillHelper.spillRemainingRows`).
    // go: hashJoinSpillHelper.spillRemainingRows L2 (uses InSpillingGuard for Notify broadcast; async BlockingPool disk I/O)
    pub(crate) async fn spill_remaining_rows(
        self: &Arc<Self>,
        ctx: &ExecCtx,
        worker_slots: &[WorkerRowTablesSlot],
        killer: &SqlKiller,
        final_detach: Option<Arc<FinalDetach>>,
    ) -> Result<(), Error> {
        self.set_in_spilling();
        let _guard = InSpillingGuard { helper: self };

        check_sql_killer(killer)?;
        self.init();
        let spilled_partitions = self.get_spilled_partitions();
        let _ = self.compute_partition_mem_from_slots(worker_slots);
        self.bytes_consumed
            .store(self.mem_tracker.bytes_consumed(), Ordering::SeqCst);
        self.spill_row_table_impl_from_slots(ctx, worker_slots, &spilled_partitions, final_detach)
            .await
    }

    /// Selects partitions and spills them from Phase-1 `worker_slots` (Go `spillRowTable`).
    // go: hashJoinSpillHelper.spillRowTable L2 (uses InSpillingGuard for Notify broadcast; async BlockingPool disk I/O)
    pub(crate) async fn spill_row_table_from_slots(
        self: &Arc<Self>,
        ctx: &ExecCtx,
        worker_slots: &[WorkerRowTablesSlot],
        killer: &SqlKiller,
        final_detach: Option<Arc<FinalDetach>>,
    ) -> Result<(), Error> {
        self.set_in_spilling();
        let _guard = InSpillingGuard { helper: self };

        check_sql_killer(killer)?;
        self.init();
        let part_mem = self.compute_partition_mem_from_slots(worker_slots);
        let (partitions_need_spill, _released) = self.choose_partitions_to_spill(&part_mem, None);
        self.spill_row_table_impl_from_slots(
            ctx,
            worker_slots,
            &partitions_need_spill,
            final_detach,
        )
        .await
    }

    /// Selects partitions (including estimated bucket-array memory) and spills them from owned
    /// `ht_ctx.row_tables` inside `try_to_spill` (Go `spillRowTable(hashTableMemUsage)`).
    // go-part: hashJoinSpillHelper.spillRowTable L2 (Phase-2 try_to_spill path with hashTableMemUsage)
    pub(crate) async fn spill_row_table_from_tables(
        self: &Arc<Self>,
        ctx: &ExecCtx,
        row_tables: &mut [Vec<Option<RowTable>>],
        hash_table_mem_usage: &[i64],
        killer: &SqlKiller,
        final_detach: Option<Arc<FinalDetach>>,
    ) -> Result<(), Error> {
        self.set_in_spilling();
        let _guard = InSpillingGuard { helper: self };

        check_sql_killer(killer)?;
        self.init();
        let part_mem = self.compute_partition_mem_from_tables(row_tables);
        let (partitions_need_spill, _released) =
            self.choose_partitions_to_spill(&part_mem, Some(hash_table_mem_usage));
        self.spill_row_table_impl_from_tables(ctx, row_tables, &partitions_need_spill, final_detach)
            .await
    }

    /// Resets per-round spill tracking and returns any remaining unmoved disk containers so async
    /// callers can close them off-thread on `BlockingPool` (`NoSteal` safe).
    // glue: non-blocking core of reset() returning leftover containers for BlockingPool close
    fn reset_take_leftovers(&self) -> (DiskContainerGrid, DiskContainerGrid) {
        let mut d = self.disk.lock();
        let mut lb = Vec::new();
        for row in &mut d.build_rows_in_disk {
            let mut r = Vec::new();
            for slot in row.iter_mut() {
                if let Some(io) = slot.take() {
                    r.push(Some(io));
                }
            }
            if !r.is_empty() {
                lb.push(r);
            }
        }
        let mut lp = Vec::new();
        for row in &mut d.probe_rows_in_disk {
            let mut r = Vec::new();
            for slot in row.iter_mut() {
                if let Some(io) = slot.take() {
                    r.push(Some(io));
                }
            }
            if !r.is_empty() {
                lp.push(r);
            }
        }
        d.spilled_partitions.fill(false);
        d.spill_triggered = false;
        (lb, lp)
    }

    /// Resets per-round spill tracking before entering a restore round (Go `hashJoinSpillHelper.reset`).
    /// Any remaining disk containers not already moved into `RestoreStack` are closed and their
    /// child disk trackers detached while preserving peak disk usage.
    // go: hashJoinSpillHelper.reset L1
    pub fn reset(&self) {
        let (leftover_build, leftover_probe) = self.reset_take_leftovers();
        if !leftover_build.is_empty() || !leftover_probe.is_empty() {
            close_disk_containers(leftover_build, leftover_probe, Vec::new());
        }
    }

    /// Appends one staged probe-side spill chunk to `probe_rows_in_disk[worker_id][part_id]`
    /// (Go `hashJoinSpillHelper.spillProbeChk`).
    // go: hashJoinSpillHelper.spillProbeChk L1
    pub fn spill_probe_chk(
        &self,
        worker_id: usize,
        part_id: usize,
        chk: &Chunk,
    ) -> Result<(), Error> {
        let disk = {
            let d = self.disk.lock();
            d.probe_rows_in_disk
                .get(worker_id)
                .and_then(|row| row.get(part_id))
                .and_then(|slot| slot.as_ref())
                .cloned()
        };
        let Some(io) = disk else {
            return Err(Error::plain(format!(
                "internal error: probe spill container missing for worker {worker_id} partition {part_id}"
            )));
        };
        io.add(chk)
    }

    /// Offloads [`Self::spill_probe_chk`] onto `BlockingPool` (`BlockingKind::Spill`), returning
    /// the reset chunk for buffer reuse so Tokio workers never block on disk I/O (`NoSteal` safe).
    // glue: async BlockingPool wrapper around spill_probe_chk
    pub(crate) async fn spill_probe_chk_async(
        self: &Arc<Self>,
        ctx: &ExecCtx,
        worker_id: usize,
        part_id: usize,
        mut chk: Chunk,
        final_detach: Option<Arc<FinalDetach>>,
    ) -> Result<Chunk, Error> {
        let helper = Arc::clone(self);
        spawn_spill_blocking(ctx, move || {
            let _detach = final_detach;
            helper.spill_probe_chk(worker_id, part_id, &chk)?;
            chk.reset();
            Ok(chk)
        })
        .await?
    }

    /// Pushes all partitions spilled in `last_round` onto the LIFO restore stack and resets
    /// per-round tracking, returning any leftover/unpaired disk containers for closing.
    // glue: non-blocking core of prepare_for_restoring
    fn prepare_for_restoring_take_leftovers(
        &self,
        last_round: usize,
        max_spill_round: usize,
    ) -> Result<(DiskContainerGrid, DiskContainerGrid), Error> {
        let mut unpaired_build: Vec<Option<Arc<DataInDiskByChunks>>> = Vec::new();
        let mut unpaired_probe: Vec<Option<Arc<DataInDiskByChunks>>> = Vec::new();
        {
            let mut d = self.disk.lock();
            d.spill_round_for_test = d.spill_round_for_test.max(last_round);
            // Match Go pkg/executor/join/hash_join_spill_helper.go:510-516: check
            // `last_round + 1 > max_spill_round` unconditionally before checking whether
            // `build_rows_in_disk` was populated in this round.
            if last_round + 1 > max_spill_round {
                return Err(tidb_base::errors::new_no_stack_error(
                    exceedMaxSpillRoundErrInfo,
                ));
            }
            if d.build_rows_in_disk.is_empty() {
                return Ok((Vec::new(), Vec::new()));
            }

            let part_num = self.partition_number;
            let concurrency = self.concurrency;
            for part_id in 0..part_num {
                if !d.spilled_partitions[part_id] {
                    continue;
                }
                let mut build_in_disks = Vec::with_capacity(concurrency);
                let mut probe_in_disks = Vec::with_capacity(concurrency);
                for worker_id in 0..concurrency {
                    let b_opt = d
                        .build_rows_in_disk
                        .get_mut(worker_id)
                        .and_then(|row| row.get_mut(part_id))
                        .and_then(Option::take);
                    let p_opt = d
                        .probe_rows_in_disk
                        .get_mut(worker_id)
                        .and_then(|row| row.get_mut(part_id))
                        .and_then(Option::take);
                    match (b_opt, p_opt) {
                        (Some(b), Some(p)) => {
                            build_in_disks.push(b);
                            probe_in_disks.push(p);
                        }
                        (Some(b), None) => unpaired_build.push(Some(b)),
                        (None, Some(p)) => unpaired_probe.push(Some(p)),
                        (None, None) => {}
                    }
                }
                if build_in_disks.is_empty() {
                    continue;
                }
                d.stack.push(RestorePartition {
                    build_side_chunks: build_in_disks,
                    probe_side_chunks: probe_in_disks,
                    round: last_round + 1,
                });
            }
        }
        // Reset per-round flags so a restore round can trigger a fresh re-spill cleanly.
        let (mut lb, mut lp) = self.reset_take_leftovers();
        if !unpaired_build.is_empty() {
            lb.push(unpaired_build);
        }
        if !unpaired_probe.is_empty() {
            lp.push(unpaired_probe);
        }
        Ok((lb, lp))
    }

    /// Pushes all partitions spilled in `last_round` onto the LIFO restore stack and resets
    /// per-round tracking for the next restore round (Go `hashJoinSpillHelper.prepareForRestoring`).
    // go: hashJoinSpillHelper.prepareForRestoring L2 (triggerIntest not ported)
    pub fn prepare_for_restoring(
        &self,
        last_round: usize,
        max_spill_round: usize,
    ) -> Result<(), Error> {
        let (lb, lp) = self.prepare_for_restoring_take_leftovers(last_round, max_spill_round)?;
        if !lb.is_empty() || !lp.is_empty() {
            close_disk_containers(lb, lp, Vec::new());
        }
        Ok(())
    }

    /// Async `NoSteal`-safe wrapper around [`Self::prepare_for_restoring`] that offloads any
    /// leftover container cleanup to `BlockingPool` (`BlockingKind::Spill`).
    // glue: async BlockingPool leftover cleanup wrapper for start_build_and_probe
    pub(crate) async fn prepare_for_restoring_async(
        self: &Arc<Self>,
        ctx: &ExecCtx,
        last_round: usize,
        max_spill_round: usize,
        final_detach: Option<Arc<FinalDetach>>,
    ) -> Result<(), Error> {
        let (lb, lp) = self.prepare_for_restoring_take_leftovers(last_round, max_spill_round)?;
        if (!lb.is_empty() || !lp.is_empty())
            && let Err(err) = spawn_spill_blocking(ctx, move || {
                let _detach = final_detach;
                close_disk_containers(lb, lp, Vec::new());
            })
            .await
        {
            tidb_base::log_warn!(
                "failed to close leftover hash join spill disk containers",
                "error" => &err
            );
        }
        Ok(())
    }

    /// Pops the next spilled partition to restore from the LIFO stack, if any.
    // glue: thread-safe pop from RestoreStack
    pub fn pop_restore_partition(&self) -> Option<RestorePartition> {
        self.disk.lock().stack.pop()
    }

    /// Records that probing was skipped during a restore round because all partitions re-spilled.
    pub fn mark_skip_probe_in_restore_for_test(&self) {
        self.disk.lock().skip_probe_in_restore_for_test = true;
    }

    /// Test helper: returns whether a re-spill (restore round > 1) occurred.
    #[cfg(test)]
    pub fn is_respill_triggered_for_test(&self) -> bool {
        self.disk.lock().spill_round_for_test > 1
    }

    /// Test helper: returns whether probe was skipped during a restore round due to all partitions spilling.
    #[cfg(test)]
    pub fn is_probe_skipped_in_restore_for_test(&self) -> bool {
        self.disk.lock().skip_probe_in_restore_for_test
    }

    /// Test helper: finishes a manually entered `InSpilling` state via `InSpillingGuard`
    /// semantics (`set_not_spilled()` + `spill_done.notify_waiters()`).
    #[cfg(test)]
    pub fn finish_spilling_for_test(&self) {
        self.set_not_spilled();
        self.spill_done.notify_waiters();
    }

    /// Records that a spill happened during the build stage (test-observability hook).
    pub fn mark_spill_triggered_in_building_stage_for_test(&self) {
        self.disk.lock().spill_triggered_in_building_stage_for_test = true;
    }

    /// Records that a spill happened in `try_to_spill` before building hash tables (test hook).
    pub fn mark_spill_triggered_before_building_hash_table_for_test(&self) {
        self.disk
            .lock()
            .spill_triggered_before_building_hash_table_for_test = true;
    }

    /// Test helper: returns whether any spill occurred.
    #[cfg(test)]
    pub fn is_spill_triggered_for_test(&self) -> bool {
        self.disk.lock().spill_triggered_for_test
    }

    /// Test helper: returns whether a spill occurred during the Phase-1 building stage.
    #[cfg(test)]
    pub fn is_spill_triggered_in_building_stage_for_test(&self) -> bool {
        self.disk.lock().spill_triggered_in_building_stage_for_test
    }

    /// Test helper: returns whether a spill occurred in `try_to_spill` before building buckets.
    #[cfg(test)]
    pub fn is_spill_triggered_before_building_hash_table_for_test(&self) -> bool {
        self.disk
            .lock()
            .spill_triggered_before_building_hash_table_for_test
    }

    /// Test helper: returns whether all partitions were spilled.
    #[cfg(test)]
    pub fn are_all_partitions_spilled_for_test(&self) -> bool {
        self.disk.lock().all_partitions_spilled_for_test
    }

    /// Test helper: returns cloned build & probe disk container handles for `(worker_id, part_id)`.
    #[cfg(test)]
    pub fn disk_containers_for_test(
        &self,
        worker_id: usize,
        part_id: usize,
    ) -> (
        Option<Arc<DataInDiskByChunks>>,
        Option<Arc<DataInDiskByChunks>>,
    ) {
        let d = self.disk.lock();
        let b = d
            .build_rows_in_disk
            .get(worker_id)
            .and_then(|r| r.get(part_id))
            .and_then(|o| o.as_ref())
            .cloned();
        let p = d
            .probe_rows_in_disk
            .get(worker_id)
            .and_then(|r| r.get(part_id))
            .and_then(|o| o.as_ref())
            .cloned();
        (b, p)
    }
}

/// Closes a flat list of restored build/probe disk containers and detaches their disk trackers
/// while preserving peak disk usage (`HashJoinV2Exec::release_disk`).
// glue: shared helper for releasing active restored partition containers
pub(crate) fn close_restored_disk_containers(
    build_disks: Vec<Arc<DataInDiskByChunks>>,
    probe_disks: Vec<Arc<DataInDiskByChunks>>,
) {
    for io in build_disks.into_iter().chain(probe_disks) {
        io.close();
        let _ = Tracker::zero_and_detach_keeping_max(io.get_disk_tracker());
    }
}

/// Non-blocking teardown for active restored disk containers on early `Drop` (`NoSteal` safe).
// glue: N3 §3.5 non-blocking Drop teardown for restored partition containers
pub(crate) fn mark_closed_restored_disk_containers(
    build_disks: Vec<Arc<DataInDiskByChunks>>,
    probe_disks: Vec<Arc<DataInDiskByChunks>>,
    final_detach: Option<Arc<FinalDetach>>,
) {
    if build_disks.is_empty() && probe_disks.is_empty() {
        return;
    }
    for io in build_disks.iter().chain(probe_disks.iter()) {
        io.mark_closed();
    }
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        handle.spawn_blocking(move || {
            let _detach = final_detach;
            close_restored_disk_containers(build_disks, probe_disks);
        });
    } else {
        close_restored_disk_containers(build_disks, probe_disks);
    }
}

fn close_disk_containers(
    build_disks: Vec<Vec<Option<Arc<DataInDiskByChunks>>>>,
    probe_disks: Vec<Vec<Option<Arc<DataInDiskByChunks>>>>,
    stack_parts: Vec<RestorePartition>,
) {
    for row in build_disks {
        for io in row.into_iter().flatten() {
            io.close();
            let _ = Tracker::zero_and_detach_keeping_max(io.get_disk_tracker());
        }
    }
    for row in probe_disks {
        for io in row.into_iter().flatten() {
            io.close();
            let _ = Tracker::zero_and_detach_keeping_max(io.get_disk_tracker());
        }
    }
    for part in stack_parts {
        for io in part.build_side_chunks {
            io.close();
            let _ = Tracker::zero_and_detach_keeping_max(io.get_disk_tracker());
        }
        for io in part.probe_side_chunks {
            io.close();
            let _ = Tracker::zero_and_detach_keeping_max(io.get_disk_tracker());
        }
    }
}
