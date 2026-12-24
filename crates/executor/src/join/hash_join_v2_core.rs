//! go-file: pkg/executor/join/hash_join_v2.go
//!
//! Synchronous Core types and functions of Go's `pkg/executor/join/hash_join_v2.go` (hash join v2,
//! block D12.6; spec `specs/D12.6-hash-join/v2-spec.md`):
//! - Part 0: [`is_hash_join_v2_supported`].
//! - S1: [`HashTableContext`], [`BuildTask`], [`gen_hash_join_partition_number`],
//!   [`get_partition_mask_offset`], [`generate_partition_index`], [`check_balance`],
//!   [`create_build_task_list`].
//! - S2: [`HashJoinCtxV2Core`] (pure-Core shared configuration for probe workers).
//! - S3: [`HashJoinRuntimeStatsV2`], [`set_max_value`], worker-table segment helpers for
//!   concurrent Phase-1 build workers.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use tidb_base::Error;
use tidb_execdetails::execdetails::{RuntimeStats, TpHashJoinRuntimeStats, format_duration};
use tidb_expression::ExprRef;
use tidb_memory::TrackedAlloc;
use tidb_memory::tracker::{LabelForHashTableInHashJoinV2, Tracker, new_tracker};
use tidb_planner::logicalop::logical_join::JoinType;

use super::hash_join_base::HashJoinRuntimeStats;

use super::hash_table_v2::{
    HashTableV2, get_hash_table_length, get_hash_table_memory_usage, new_sub_table,
};
use super::join_row_table::{MAX_ROW_TABLE_SEGMENT_SIZE, RowTable, RowTableSegment, new_row_table};
use super::join_table_meta::JoinTableMeta;
use super::row_table_builder::RowTableBuilder;
use super::tagged_ptr::{RowRef, TagPtrHelper};

/// IsHashJoinV2Supported return true if hash join v2 is supported in current env
///
/// Go checks `!heapObjectsCanMove() && sizeOfUintptr >= sizeOfUnsafePointer`: v2 hides row
/// addresses in `uintptr`, which is only safe while the garbage collector never moves heap
/// objects. Rust has no moving collector, and the Rust port addresses rows by index instead
/// of by pointer (spec §4.3), so both conditions hold by construction.
// go: IsHashJoinV2Supported L2 (Rust has no moving GC and stores row references as indexes, so Go's runtime check is constant true)
// go: pkg/executor/join/join_row_table.go heapObjectsCanMove L2 (Go's runtime linkname; Rust has no moving GC, folded into the constant above)
pub fn is_hash_join_v2_supported() -> bool {
    true
}

/// Immutable shared Core configuration for Hash Join v2 build and probe workers (Rule 14).
///
/// Holds no channels, threads, or runtime handles; S3's worker shell owns concurrency plumbing
/// and shares `Arc<HashJoinCtxV2Core>` read-only across workers.
#[derive(Debug)]
pub struct HashJoinCtxV2Core {
    pub hash_table_meta: JoinTableMeta,
    pub join_type: JoinType,
    pub right_as_build_side: bool,
    pub concurrency: usize,
    pub partition_number: usize,
    pub partition_mask_offset: u32,
    pub max_chunk_size: usize,
    pub enable_vectorized_expression: bool,
    pub build_filter: Vec<ExprRef>,
    pub probe_filter: Vec<ExprRef>,
    pub other_condition: Vec<ExprRef>,
    pub l_used: Vec<usize>,
    pub r_used: Vec<usize>,
    pub l_used_in_other_condition: Vec<usize>,
    pub r_used_in_other_condition: Vec<usize>,
}

impl HashJoinCtxV2Core {
    /// Returns true if the join has non-equi `other_condition` predicates.
    // go: pkg/executor/join/base_join_probe.go HashJoinCtxV2.hasOtherCondition L1
    #[inline]
    pub fn has_other_condition(&self) -> bool {
        !self.other_condition.is_empty()
    }
}

/// A unit of bucket-building work over `segments[seg_start_idx..seg_end_idx]` of `partition_idx`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BuildTask {
    pub partition_idx: usize,
    pub seg_start_idx: usize,
    pub seg_end_idx: usize,
}

/// Partitioned row tables, hash table, tag helper, and A1 memory tracker for Hash Join v2.
pub struct HashTableContext {
    /// Per-worker, per-partition row tables populated during the split-partition build phase.
    pub row_tables: Vec<Vec<Option<RowTable>>>,
    /// Merged partitioned hash table (populated by [`Self::merge_row_tables_to_hash_table`]).
    pub hash_table: HashTableV2,
    /// Tag mask helper (fixed 24-bit tag in Rust `RowRef`, L2).
    pub tag_helper: TagPtrHelper,
    /// Sub-tracker labeled `LabelForHashTableInHashJoinV2`.
    pub memory_tracker: Arc<Tracker>,
    /// Base `TrackedAlloc` bound to `memory_tracker`; workers call [`Self::worker_alloc`] to
    /// obtain independent per-worker accounts (`TrackedAlloc::new_account()`, spec §4.5.2).
    pub base_alloc: TrackedAlloc,
}

impl HashTableContext {
    /// Initializes a [`HashTableContext`] for `concurrency` build workers and `partition_number`
    /// partitions, matching Go `HashJoinCtxV2.initHashTableContext`.
    // go: HashJoinCtxV2.initHashTableContext L2 (uses A1 TrackedAlloc bound to LabelForHashTableInHashJoinV2)
    pub fn new(concurrency: usize, partition_number: usize) -> Self {
        Self::new_with_held(concurrency, partition_number, None)
    }

    /// Initializes a [`HashTableContext`] whose `TrackedAlloc` holds `held` (e.g. a `FinalDetach`
    /// share) until every allocated buffer has been freed and accounted (N3 §3.5).
    // glue: FinalDetach-holding constructor for HashJoinV2Exec
    pub fn new_with_held(
        concurrency: usize,
        partition_number: usize,
        held: Option<Arc<dyn Send + Sync>>,
    ) -> Self {
        let memory_tracker = new_tracker(LabelForHashTableInHashJoinV2, -1);
        let base_alloc = match held {
            Some(h) => TrackedAlloc::new_holding(Arc::clone(&memory_tracker), h),
            None => TrackedAlloc::new(Arc::clone(&memory_tracker)),
        };
        let mut row_tables = Vec::with_capacity(concurrency);
        for _ in 0..concurrency {
            let mut parts = Vec::with_capacity(partition_number);
            parts.resize_with(partition_number, || None);
            row_tables.push(parts);
        }
        Self {
            row_tables,
            hash_table: HashTableV2::new(partition_number),
            tag_helper: TagPtrHelper::new_default(),
            memory_tracker,
            base_alloc,
        }
    }

    /// Creates a worker-private [`TrackedAlloc`] account (`TrackedAlloc::new_account()`) so
    /// concurrent workers do not bounce on one shared `Arc<Account>` cache line (spec §4.5.2).
    // glue: per-worker TrackedAlloc account (spec §4.5.2)
    #[inline]
    pub fn worker_alloc(&self) -> TrackedAlloc {
        self.base_alloc.new_account()
    }

    /// Number of partitions in this context.
    // glue: accessor for HashTableV2.partition_number
    #[inline]
    pub fn partition_number(&self) -> usize {
        self.hash_table.partition_number
    }

    /// Resets row tables, hash table, tag helper, and detaches `memory_tracker`.
    // go: hashTableContext.reset L1
    pub fn reset(&mut self) {
        self.clear_all_segments_in_row_table();
        self.clear_hash_table();
        self.row_tables.clear();
        self.hash_table = HashTableV2::new(0);
        self.tag_helper = TagPtrHelper::default();
        self.base_alloc.flush();
        let _ = self.memory_tracker.detach();
    }

    /// Clears all row-table segments and hash-table buckets between restore rounds while keeping
    /// `memory_tracker` attached and partition slots ready for the next round
    /// (Go `HashJoinCtxV2.resetHashTableContextForRestore`).
    // go: HashJoinCtxV2.resetHashTableContextForRestore L2 (A1 TrackedAlloc releases exact bytes on drop/flush without manual Consume(-mem))
    pub fn reset_for_restore(&mut self) {
        self.clear_all_segments_in_row_table();
        self.clear_hash_table();
        self.tag_helper = TagPtrHelper::default();
        self.base_alloc.flush();
    }

    /// Sum of memory usage across all partitions of `hash_table`.
    // go: hashTableContext.getAllMemoryUsageInHashTable L1
    pub fn get_all_memory_usage_in_hash_table(&self) -> i64 {
        (0..self.hash_table.tables.len())
            .map(|i| self.hash_table.get_partition_memory_usage(i))
            .sum()
    }

    /// Clears all partitions in `hash_table`.
    // go: hashTableContext.clearHashTable L1
    pub fn clear_hash_table(&mut self) {
        for i in 0..self.hash_table.tables.len() {
            self.hash_table.clear_partition_segments(i);
        }
    }

    /// Sum of finalized segment bytes across all workers for `part_id`.
    // go: hashTableContext.getPartitionMemoryUsage L1
    pub fn get_partition_memory_usage(&self, part_id: usize) -> i64 {
        let mut total = 0i64;
        for tables in &self.row_tables {
            if let Some(Some(rt)) = tables.get(part_id) {
                total += rt.get_total_used_bytes_in_segments();
            }
        }
        total
    }

    /// Returns finalized/open segments for `(worker_id, partition_id)`, if any.
    // go: hashTableContext.getSegmentsInRowTable L1
    pub fn get_segments_in_row_table(
        &self,
        worker_id: usize,
        partition_id: usize,
    ) -> Option<&[RowTableSegment]> {
        self.row_tables
            .get(worker_id)
            .and_then(|w| w.get(partition_id))
            .and_then(|opt| opt.as_ref())
            .map(RowTable::get_segments)
    }

    /// Sum of finalized segment bytes across all workers and all partitions.
    // go: hashTableContext.getAllSegmentsMemoryUsageInRowTable L1
    pub fn get_all_segments_memory_usage_in_row_table(&self) -> i64 {
        let mut total = 0i64;
        for tables in &self.row_tables {
            for rt in tables.iter().flatten() {
                total += rt.get_total_memory_usage();
            }
        }
        total
    }

    /// Clears all segments in every worker's row tables.
    // go: hashTableContext.clearAllSegmentsInRowTable L1
    pub fn clear_all_segments_in_row_table(&mut self) {
        for tables in &mut self.row_tables {
            for rt in tables.iter_mut().flatten() {
                rt.clear_segments();
            }
        }
        self.base_alloc.flush();
    }

    /// Clears segments for `(worker_id, partition_id)`.
    // go: hashTableContext.clearSegmentsInRowTable L1
    pub fn clear_segments_in_row_table(&mut self, worker_id: usize, partition_id: usize) {
        if let Some(Some(rt)) = self
            .row_tables
            .get_mut(worker_id)
            .and_then(|w| w.get_mut(partition_id))
        {
            rt.clear_segments();
        }
    }

    /// Executes a single [`BuildTask`] against the target partition's [`SubTable`].
    // go: hashTableContext.build L1
    pub fn build(&mut self, task: BuildTask) {
        let st = self.hash_table.tables[task.partition_idx]
            .as_mut()
            .expect("subTable must exist before build");
        st.build(task.seg_start_idx, task.seg_end_idx, &self.tag_helper);
    }

    /// Looks up `hash_value` in `partition_index`.
    // go: hashTableContext.lookup L1
    #[inline]
    pub fn lookup(&self, partition_index: usize, hash_value: u64) -> RowRef {
        self.hash_table.tables[partition_index]
            .as_ref()
            .expect("subTable must exist before lookup")
            .lookup(hash_value, &self.tag_helper)
    }

    /// Returns a mutable reference to the active segment for `(worker_id, partition_id)`,
    /// creating a new segment if none exists or the last one is finalized.
    // go: hashTableContext.getCurrentRowSegment L2 (passes worker-local TrackedAlloc and optional fixed-stride byte hint, rs-native-opt)
    pub fn get_current_row_segment(
        &mut self,
        worker_id: usize,
        partition_id: usize,
        allow_create: bool,
        first_seg_size_hint: usize,
        raw_stride: Option<usize>,
        worker_alloc: &TrackedAlloc,
    ) -> &mut RowTableSegment {
        get_current_row_segment_in(
            &mut self.row_tables[worker_id],
            partition_id,
            allow_create,
            first_seg_size_hint,
            raw_stride,
            worker_alloc,
        )
    }

    /// Seals the current segment for `(worker_id, partition_id)`, initializes its `used` bitmap
    /// when required, and flushes worker-local A1 accounting into `memory_tracker`.
    // go: hashTableContext.finalizeCurrentSeg L2 (A1 TrackedAlloc flush replaces manual Consume; initializes independent used bitmap; failpoint not ported)
    pub fn finalize_current_seg(
        &mut self,
        worker_id: usize,
        partition_id: usize,
        builder: &mut RowTableBuilder,
        need_used_flag: bool,
    ) {
        let _ = finalize_current_seg_in(
            &mut self.row_tables[worker_id],
            partition_id,
            builder,
            need_used_flag,
        );
    }

    /// Estimates bucket-array memory usage across all partitions.
    // go: hashTableContext.calculateHashTableMemoryUsage L1
    pub fn calculate_hash_table_memory_usage(&self, row_tables: &[RowTable]) -> (i64, Vec<i64>) {
        let mut total_memory_usage = 0i64;
        let mut partitions_memory_usage = Vec::with_capacity(row_tables.len());
        for table in row_tables {
            let hash_table_length = get_hash_table_length(table);
            let memory_usage = get_hash_table_memory_usage(hash_table_length);
            partitions_memory_usage.push(memory_usage);
            total_memory_usage += memory_usage;
        }
        (total_memory_usage, partitions_memory_usage)
    }

    /// Merges per-worker row tables into one [`RowTable`] per partition, clears any partition
    /// marked true in `spilled_partitions` (read-only seam for S1–S3 before S4 spill lands),
    /// allocates a [`SubTable`] for **every** partition `0..P` (including 32-slot minimal tables
    /// for empty and spilled partitions, matching Go `mergeRowTablesToHashTable`), and initializes
    /// `tag_helper`.
    ///
    /// Returns the total merged segment count before clearing spilled partitions (matching Go's
    /// `totalSegmentCnt`).
    // go: hashTableContext.mergeRowTablesToHashTable L2 (takes read-only spilled_partitions seam in S1-S3; S4 adds try_to_spill hook; allocates SubTable for all P partitions via A1 TrackedAlloc)
    pub fn merge_row_tables_to_hash_table(
        &mut self,
        partition_number: usize,
        spilled_partitions: &[bool],
    ) -> Result<usize, Error> {
        let mut row_tables: Vec<RowTable> =
            (0..partition_number).map(|_| new_row_table()).collect();
        let mut total_segment_cnt = 0usize;

        for worker_tables in &mut self.row_tables {
            for (part_idx, rt_opt) in worker_tables.iter_mut().enumerate() {
                if let Some(rt) = rt_opt.as_mut() {
                    total_segment_cnt += rt.segments.len();
                    row_tables[part_idx].merge(rt);
                }
            }
        }

        // Clear any partition already spilled (empty/spilled partitions still get a 32-slot
        // SubTable below, matching Go mergeRowTablesToHashTable).
        for (part_id, &spilled) in spilled_partitions.iter().enumerate() {
            if spilled && part_id < row_tables.len() {
                row_tables[part_id].clear_segments();
            }
        }

        // Pre-consume estimated bucket memory to trigger OOM actions before allocating, then
        // immediately reverse before A1 TrackedAlloc accounts the real allocations (non-spill
        // path; S4 inserts spill callback in between without double-subtracting est[spilled],
        // spec §4.7).
        let (est_total, _) = self.calculate_hash_table_memory_usage(&row_tables);
        let pre_res = self.memory_tracker.consume(est_total);
        let _ = self.memory_tracker.consume(-est_total);
        if let Err(err) = pre_res {
            for rt in &mut row_tables {
                rt.clear_segments();
            }
            return Err(err);
        }

        let mut tagged_bits = super::tagged_ptr::MAX_TAGGED_BITS;
        for (i, rt) in row_tables.into_iter().enumerate() {
            for seg in &rt.segments {
                tagged_bits = tagged_bits.min(seg.tagged_bits);
            }
            self.hash_table.tables[i] = Some(new_sub_table(rt, self.base_alloc.clone()));
        }

        if let Err(err) = self.memory_tracker.checkpoint() {
            self.clear_hash_table();
            self.clear_all_segments_in_row_table();
            return Err(err);
        }

        self.tag_helper = TagPtrHelper::default();
        self.tag_helper.init(tagged_bits);
        self.clear_all_segments_in_row_table();
        Ok(total_segment_cnt)
    }

    /// Pre-consumes estimated bucket-array memory to trigger spill before allocating hash tables,
    /// spills selected partitions from `self.row_tables` if needed, and reverses the pre-consume
    /// once so A1 `TrackedAlloc` accounts real bucket allocations with zero double-subtraction
    /// (Go `hashTableContext.tryToSpill`, spec §4.7).
    // go: hashTableContext.tryToSpill L2 (A1 TrackedAlloc accounts real SubTables for all P partitions; reverses pre-consume once to prevent double subtraction; async BlockingPool disk I/O)
    pub(crate) async fn try_to_spill(
        &mut self,
        ctx: &crate::exec::ExecCtx,
        partition_number: usize,
        spill_helper: &Arc<super::hash_join_spill_helper::HashJoinSpillHelper>,
        killer: &tidb_memory::sqlkiller::SqlKiller,
        final_detach: Option<Arc<crate::final_detach::FinalDetach>>,
    ) -> Result<(), Error> {
        let mut total_memory_usage = 0i64;
        let mut hash_table_memory_usage = vec![0i64; partition_number];
        for (part_id, mem_slot) in hash_table_memory_usage.iter_mut().enumerate() {
            let mut valid_keys = 0usize;
            for worker_tables in &self.row_tables {
                if let Some(Some(rt)) = worker_tables.get(part_id) {
                    for seg in &rt.segments {
                        valid_keys += seg.valid_join_key_pos.len();
                    }
                }
            }
            let ht_len = super::hash_table_v2::get_hash_table_length_for_valid_keys(valid_keys);
            let mem = get_hash_table_memory_usage(ht_len);
            *mem_slot = mem;
            total_memory_usage += mem;
        }

        // Pre-consume estimated bucket memory to trigger OOM/spill action before allocation.
        if let Err(err) = self.memory_tracker.consume(total_memory_usage) {
            let _ = self.memory_tracker.consume(-total_memory_usage);
            self.clear_all_segments_in_row_table();
            return Err(err);
        }

        let spill_res = if spill_helper.is_spill_needed() {
            spill_helper.mark_spill_triggered_before_building_hash_table_for_test();
            spill_helper
                .spill_row_table_from_tables(
                    ctx,
                    &mut self.row_tables,
                    &hash_table_memory_usage,
                    killer,
                    final_detach,
                )
                .await
        } else {
            Ok(())
        };

        // Always reverse the pre-consume exactly once (§4.7); spilled segments were already
        // released by TrackedAlloc on drop, and all P SubTables will be tracked via TrackedAlloc.
        let _ = self.memory_tracker.consume(-total_memory_usage);
        if let Err(err) = spill_res {
            self.clear_all_segments_in_row_table();
            return Err(err);
        }
        Ok(())
    }

    /// Spill-aware merge of per-worker row tables into `SubTable`s for all `P` partitions
    /// (called by `HashJoinV2Exec` in S4–S5). Runs [`Self::try_to_spill`], disables further
    /// spilling (`set_can_spill_flag(false)`), merges unspilled segments, allocates `SubTable`s
    /// for every partition `0..P` (32-slot minimal tables for empty/spilled partitions), and
    /// checkpoints `memory_tracker` (escalating post-merge OOM to 8175).
    // go-part: hashTableContext.mergeRowTablesToHashTable L2 (S4 spill-enabled path with try_to_spill and post-merge setCanSpillFlag(false))
    pub(crate) async fn merge_row_tables_to_hash_table_with_spill(
        &mut self,
        ctx: &crate::exec::ExecCtx,
        partition_number: usize,
        spill_helper: Option<&Arc<super::hash_join_spill_helper::HashJoinSpillHelper>>,
        killer: &tidb_memory::sqlkiller::SqlKiller,
        final_detach: Option<Arc<crate::final_detach::FinalDetach>>,
    ) -> Result<usize, Error> {
        if let Some(helper) = spill_helper {
            self.try_to_spill(ctx, partition_number, helper, killer, final_detach)
                .await?;
            helper.set_can_spill_flag(false);
        }

        let spilled_snapshot = spill_helper
            .map(|h| h.spilled_partitions_snapshot())
            .unwrap_or_default();

        let mut row_tables: Vec<RowTable> =
            (0..partition_number).map(|_| new_row_table()).collect();
        let mut total_segment_cnt = 0usize;

        for worker_tables in &mut self.row_tables {
            for (part_idx, rt_opt) in worker_tables.iter_mut().enumerate() {
                if let Some(rt) = rt_opt.as_mut() {
                    if spilled_snapshot.get(part_idx).copied().unwrap_or(false) {
                        rt.clear_segments();
                    } else {
                        total_segment_cnt += rt.segments.len();
                        row_tables[part_idx].merge(rt);
                    }
                }
            }
        }

        let mut tagged_bits = super::tagged_ptr::MAX_TAGGED_BITS;
        for (i, rt) in row_tables.into_iter().enumerate() {
            for seg in &rt.segments {
                tagged_bits = tagged_bits.min(seg.tagged_bits);
            }
            self.hash_table.tables[i] = Some(new_sub_table(rt, self.base_alloc.clone()));
        }

        if let Err(err) = self.memory_tracker.checkpoint() {
            self.clear_hash_table();
            self.clear_all_segments_in_row_table();
            return Err(err);
        }

        self.tag_helper = TagPtrHelper::default();
        self.tag_helper.init(tagged_bits);
        self.clear_all_segments_in_row_table();
        Ok(total_segment_cnt)
    }
}

/// Returns the field types for a probe-side spill chunk (`[0: UINT64 hash, 1: TypeBit serialized
/// key, 2..: probe_field_types]`, Go `getProbeSpillChunkFieldTypes`).
// go: getProbeSpillChunkFieldTypes L1
pub fn get_probe_spill_chunk_field_types(
    probe_field_types: &[tidb_parser::types::FieldType],
) -> Vec<tidb_parser::types::FieldType> {
    let mut ret = Vec::with_capacity(probe_field_types.len() + 2);
    let mut hash_value_field =
        tidb_types::field_type::new_field_type(tidb_base::mysql::TypeLonglong);
    hash_value_field.add_flag(tidb_base::mysql::UnsignedFlag);
    ret.push(hash_value_field);
    ret.push(tidb_types::field_type::new_field_type(
        tidb_base::mysql::TypeBit,
    ));
    ret.extend(probe_field_types.iter().cloned());
    ret
}

/// Computes the power-of-two partition count (`1..=16`) for `partition_hint` (concurrency).
// go: genHashJoinPartitionNumber L1
#[inline]
pub fn gen_hash_join_partition_number(partition_hint: usize) -> usize {
    let mut partition_number = 1usize;
    while partition_number < partition_hint && partition_number < 16 {
        partition_number <<= 1;
    }
    partition_number
}

/// Computes the right-shift offset `64 - log2(partition_number)` so the top MSB bits of a 64-bit
/// hash select the partition index.
// go: getPartitionMaskOffset L1
#[inline]
pub fn get_partition_mask_offset(partition_number: usize) -> u32 {
    let msb_pos = (partition_number as u64).trailing_zeros();
    64 - msb_pos
}

/// Computes `(partition_number, partition_mask_offset)` from `concurrency` (Go
/// `HashJoinCtxV2.SetupPartitionInfo`).
// go: HashJoinCtxV2.SetupPartitionInfo L1
#[inline]
pub fn setup_partition_info(concurrency: usize) -> (usize, u32) {
    let partition_number = gen_hash_join_partition_number(concurrency);
    let partition_mask_offset = get_partition_mask_offset(partition_number);
    (partition_number, partition_mask_offset)
}

/// Maps `hash_value` to its partition index (`hash_value >> partition_mask_offset`).
// go: generatePartitionIndex L1
#[inline]
pub const fn generate_partition_index(hash_value: u64, partition_mask_offset: u32) -> usize {
    if partition_mask_offset >= 64 {
        0
    } else {
        (hash_value >> partition_mask_offset) as usize
    }
}

/// Re-hashes `old_hash_value` with FNV-1 64-bit over its native-endian 8-byte representation so
/// spilled partitions re-distribute across `P` partitions in restore rounds (Go `rehash`).
// go: rehash L2 (uses old_hash_value.to_ne_bytes() instead of unsafe.Pointer cast)
#[inline]
pub fn rehash(old_hash_value: u64) -> u64 {
    use std::hash::Hasher as _;
    let mut h = tidb_base::gostd::fnv::new64();
    h.write(&old_hash_value.to_ne_bytes());
    h.sum64()
}

/// Checks whether segment counts across partitions are balanced enough for 1 task per partition.
// go: HashJoinV2Exec.checkBalance L1
pub fn check_balance(
    concurrency: usize,
    partition_number: usize,
    total_segment_cnt: usize,
    hash_table: &HashTableV2,
) -> bool {
    if partition_number == 0 || concurrency != partition_number {
        return false;
    }
    let avg_seg_cnt = (total_segment_cnt / partition_number) as isize;
    let balance_threshold = ((avg_seg_cnt as f64) * 0.8) as isize;
    for st_opt in &hash_table.tables {
        let segs = st_opt
            .as_ref()
            .map_or(0isize, |st| st.row_data.segments.len() as isize);
        if ((segs - avg_seg_cnt) as f64).abs() > (balance_threshold as f64) {
            return false;
        }
    }
    true
}

/// Pure-Core build-task planner matching Go `HashJoinV2Exec.createTasks` (`hash_join_v2.go:1179`).
// go-part: HashJoinV2Exec.createTasks
pub fn create_build_task_list(
    concurrency: usize,
    partition_number: usize,
    total_segment_cnt: usize,
    hash_table: &HashTableV2,
) -> Vec<BuildTask> {
    let is_balanced = check_balance(concurrency, partition_number, total_segment_cnt, hash_table);
    let seg_step = (total_segment_cnt / concurrency.max(1)).max(1);
    let num_tables = hash_table.tables.len();

    if is_balanced {
        let mut tasks = Vec::with_capacity(num_tables);
        for (part_idx, st_opt) in hash_table.tables.iter().enumerate() {
            let seg_len = st_opt.as_ref().map_or(0, |st| st.row_data.segments.len());
            tasks.push(BuildTask {
                partition_idx: part_idx,
                seg_start_idx: 0,
                seg_end_idx: seg_len,
            });
        }
        return tasks;
    }

    let mut partition_start_index = vec![0usize; num_tables];
    let partition_segment_length: Vec<usize> = hash_table
        .tables
        .iter()
        .map(|st_opt| st_opt.as_ref().map_or(0, |st| st.row_data.segments.len()))
        .collect();
    let mut tasks = Vec::new();
    loop {
        let mut has_new_task = false;
        for part_idx in 0..num_tables {
            if partition_start_index[part_idx] < partition_segment_length[part_idx] {
                let start_index = partition_start_index[part_idx];
                let end_index = (start_index + seg_step).min(partition_segment_length[part_idx]);
                tasks.push(BuildTask {
                    partition_idx: part_idx,
                    seg_start_idx: start_index,
                    seg_end_idx: end_index,
                });
                partition_start_index[part_idx] = end_index;
                has_new_task = true;
            }
        }
        if !has_new_task {
            break;
        }
    }
    tasks
}

/// Returns a mutable reference to the active segment for `partition_id` inside one worker's
/// private partition table slice (`worker_tables`), creating a new segment when needed.
// glue: worker-local segment accessor enabling lock-free concurrent Phase-1 build workers
pub fn get_current_row_segment_in<'a>(
    worker_tables: &'a mut [Option<RowTable>],
    partition_id: usize,
    allow_create: bool,
    first_seg_size_hint: usize,
    raw_stride: Option<usize>,
    worker_alloc: &TrackedAlloc,
) -> &'a mut RowTableSegment {
    let slot = &mut worker_tables[partition_id];
    if slot.is_none() {
        *slot = Some(new_row_table());
    }
    let rt = slot.as_mut().unwrap();
    let seg_num = rt.segments.len();
    if seg_num == 0 || rt.segments[seg_num - 1].finalized {
        if !allow_create {
            panic!("logical error, should not reach here");
        }
        let row_size_hint = if seg_num == 0 {
            first_seg_size_hint
        } else {
            MAX_ROW_TABLE_SEGMENT_SIZE
        };
        let capped_rows = row_size_hint.min(MAX_ROW_TABLE_SEGMENT_SIZE);
        let raw_byte_hint = raw_stride.map_or(0, |s| {
            s.saturating_mul(capped_rows)
                .min(super::join_row_table::MAX_ROW_TABLE_SEGMENT_BYTE_SIZE)
        });
        let seg = RowTableSegment::new(capped_rows, raw_byte_hint, worker_alloc.clone());
        rt.segments.push(seg);
    }
    rt.segments.last_mut().unwrap()
}

/// Seals the current segment for `partition_id` inside `worker_tables`, flushes A1 accounting,
/// and runs `Tracker::checkpoint()` so hard-limit OOM actions (8175 / S4 spill) fire promptly.
// glue: worker-local segment finalizer with A1 flush + checkpoint
pub fn finalize_current_seg_in(
    worker_tables: &mut [Option<RowTable>],
    partition_id: usize,
    builder: &mut RowTableBuilder,
    need_used_flag: bool,
) -> Result<(), Error> {
    let rt = worker_tables[partition_id]
        .as_mut()
        .expect("logical error, should not reach here");
    let seg = rt
        .segments
        .last_mut()
        .expect("logical error, should not reach here");
    if seg.finalized {
        panic!("logical error, should not reach here");
    }
    builder.row_number_in_current_row_table_seg[partition_id] = 0;
    seg.init_tagged_bits();
    seg.init_used_bitmap(need_used_flag);
    seg.finalized = true;
    seg.flush_alloc();
    seg.raw_data.allocator().tracker().checkpoint()
}

/// Atomically updates `addr` to `max(*addr, current_value)`.
// go: setMaxValue L1
#[inline]
pub fn set_max_value(addr: &AtomicI64, current_value: i64) {
    let mut value = addr.load(Ordering::SeqCst);
    while current_value > value {
        match addr.compare_exchange(value, current_value, Ordering::SeqCst, Ordering::SeqCst) {
            Ok(_) => return,
            Err(actual) => value = actual,
        }
    }
}

/// Runtime statistics for Hash Join v2 (`EXPLAIN ANALYZE` execution info), matching Go's
/// `hashJoinRuntimeStatsV2` (`hash_join_v2.go:1462-1557`).
#[derive(Debug, Default)]
pub struct HashJoinRuntimeStatsV2 {
    pub base: HashJoinRuntimeStats,
    pub probe_collision: AtomicI64,
    pub partition_data: AtomicI64,
    pub max_partition_data: AtomicI64,
    pub build_hash_table: AtomicI64,
    pub max_build_hash_table: AtomicI64,
}

impl HashJoinRuntimeStatsV2 {
    /// Creates a fresh stats object for `concurrency` workers.
    // glue: constructor for HashJoinV2Exec::open
    pub fn new(concurrency: usize) -> Self {
        Self {
            base: HashJoinRuntimeStats {
                concurrent: concurrency,
                ..HashJoinRuntimeStats::default()
            },
            probe_collision: AtomicI64::new(0),
            partition_data: AtomicI64::new(0),
            max_partition_data: AtomicI64::new(0),
            build_hash_table: AtomicI64::new(0),
            max_build_hash_table: AtomicI64::new(0),
        }
    }

    /// Takes an owned snapshot of all atomic counters.
    // glue: Go struct copy of hashJoinRuntimeStatsV2
    pub fn snapshot(&self) -> HashJoinRuntimeStatsV2 {
        let mut base = self.base.snapshot();
        let collisions = self.probe_collision.load(Ordering::SeqCst);
        base.hash_stat.probe_collision = collisions;
        HashJoinRuntimeStatsV2 {
            base,
            probe_collision: AtomicI64::new(collisions),
            partition_data: AtomicI64::new(self.partition_data.load(Ordering::SeqCst)),
            max_partition_data: AtomicI64::new(self.max_partition_data.load(Ordering::SeqCst)),
            build_hash_table: AtomicI64::new(self.build_hash_table.load(Ordering::SeqCst)),
            max_build_hash_table: AtomicI64::new(self.max_build_hash_table.load(Ordering::SeqCst)),
        }
    }

    /// Atomically merges `other`'s counters into `self`, reading all fields of `other` before
    /// updating `self` so self-merge (`ptr::eq(self, other)`, matching Go's pointer-based
    /// `RegisterStats` on re-`Open` + `Close`) is race-free and exact.
    // glue: atomic merge supporting Go pointer self-merge on re-Open
    pub fn merge_atomic(&self, other: &HashJoinRuntimeStatsV2) {
        let fetch_and_build = other.base.fetch_and_build_hash_table.load(Ordering::SeqCst);
        let build_ht = other.build_hash_table.load(Ordering::SeqCst);
        let max_build = other.max_build_hash_table.load(Ordering::SeqCst);
        let part_data = other.partition_data.load(Ordering::SeqCst);
        let max_part = other.max_partition_data.load(Ordering::SeqCst);
        let probe_coll = other.probe_collision.load(Ordering::SeqCst);
        let fetch_and_probe = other.base.fetch_and_probe.load(Ordering::SeqCst);
        let probe = other.base.probe.load(Ordering::SeqCst);
        let max_probe = other.base.max_fetch_and_probe.load(Ordering::SeqCst);

        self.base
            .fetch_and_build_hash_table
            .fetch_add(fetch_and_build, Ordering::SeqCst);
        self.build_hash_table.fetch_add(build_ht, Ordering::SeqCst);
        set_max_value(&self.max_build_hash_table, max_build);
        self.partition_data.fetch_add(part_data, Ordering::SeqCst);
        set_max_value(&self.max_partition_data, max_part);
        self.probe_collision.fetch_add(probe_coll, Ordering::SeqCst);
        self.base
            .fetch_and_probe
            .fetch_add(fetch_and_probe, Ordering::SeqCst);
        self.base.probe.fetch_add(probe, Ordering::SeqCst);
        set_max_value(&self.base.max_fetch_and_probe, max_probe);
    }
}

/// Thin `RuntimeStats` handle wrapping a shared `Arc<HashJoinRuntimeStatsV2>`, matching Go's
/// pointer registration (`RegisterStats(e.ID(), e.stats)` at `hash_join_v2.go:702`).
#[derive(Clone, Debug)]
pub struct SharedHashJoinRuntimeStatsV2(pub Arc<HashJoinRuntimeStatsV2>);

impl RuntimeStats for SharedHashJoinRuntimeStatsV2 {
    // glue: delegates to HashJoinRuntimeStatsV2::tp
    fn tp(&self) -> i64 {
        self.0.tp()
    }

    // glue: delegates to HashJoinRuntimeStatsV2::string
    fn string(&self) -> String {
        self.0.string()
    }

    // glue: delegates to HashJoinRuntimeStatsV2::clone_stats (returns owned snapshot)
    fn clone_stats(&self) -> Box<dyn RuntimeStats> {
        self.0.clone_stats()
    }

    // glue: delegates to HashJoinRuntimeStatsV2::merge_atomic (safe for self-merge)
    fn merge(&mut self, rs: &dyn RuntimeStats) {
        if let Some(other) = rs.as_any().downcast_ref::<SharedHashJoinRuntimeStatsV2>() {
            self.0.merge_atomic(&other.0);
        } else if let Some(other) = rs.as_any().downcast_ref::<HashJoinRuntimeStatsV2>() {
            self.0.merge_atomic(other);
        }
    }

    // glue: type assertion support
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl RuntimeStats for HashJoinRuntimeStatsV2 {
    // go: hashJoinRuntimeStatsV2.Tp L1
    fn tp(&self) -> i64 {
        TpHashJoinRuntimeStats
    }

    // go: hashJoinRuntimeStatsV2.String L1
    fn string(&self) -> String {
        let mut buf = String::with_capacity(128);
        let fetch_and_build = self.base.fetch_and_build_hash_table.load(Ordering::SeqCst);
        if fetch_and_build > 0 {
            let max_build = self.max_build_hash_table.load(Ordering::SeqCst);
            let max_part = self.max_partition_data.load(Ordering::SeqCst);
            let build_ht = self.build_hash_table.load(Ordering::SeqCst);
            buf.push_str("build_hash_table:{total:");
            buf.push_str(&format_duration(fetch_and_build));
            buf.push_str(", fetch:");
            buf.push_str(&format_duration(fetch_and_build - max_build - max_part));
            buf.push_str(", build:");
            buf.push_str(&format_duration(build_ht));
            buf.push('}');
        }
        let probe = self.base.probe.load(Ordering::SeqCst);
        if probe > 0 {
            let fetch_and_probe = self.base.fetch_and_probe.load(Ordering::SeqCst);
            let collisions = self.probe_collision.load(Ordering::SeqCst);
            buf.push_str(", probe:{concurrency:");
            buf.push_str(&self.base.concurrent.to_string());
            buf.push_str(", total:");
            buf.push_str(&format_duration(fetch_and_probe));
            buf.push_str(", max:");
            buf.push_str(&format_duration(
                self.base.max_fetch_and_probe.load(Ordering::SeqCst),
            ));
            buf.push_str(", probe:");
            buf.push_str(&format_duration(probe));
            buf.push_str(", fetch and wait:");
            buf.push_str(&format_duration(fetch_and_probe - probe));
            if collisions > 0 {
                buf.push_str(", probe_collision:");
                buf.push_str(&collisions.to_string());
            }
            buf.push('}');
        }
        buf
    }

    // go: hashJoinRuntimeStatsV2.Clone L1
    fn clone_stats(&self) -> Box<dyn RuntimeStats> {
        Box::new(self.snapshot())
    }

    // go: hashJoinRuntimeStatsV2.Merge L1
    fn merge(&mut self, rs: &dyn RuntimeStats) {
        let tmp = if let Some(owned) = rs.as_any().downcast_ref::<HashJoinRuntimeStatsV2>() {
            owned
        } else if let Some(shared) = rs.as_any().downcast_ref::<SharedHashJoinRuntimeStatsV2>() {
            &shared.0
        } else {
            return;
        };
        let tmp_build_elapse = tmp.base.hash_stat.build_table_elapse;
        let tmp_coll = tmp.probe_collision.load(Ordering::SeqCst);
        self.merge_atomic(tmp);
        self.base.hash_stat.build_table_elapse += tmp_build_elapse;
        self.base.hash_stat.probe_collision += tmp_coll;
    }

    // glue: type assertion support
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go's 64-bit platforms always return true (`heapObjectsCanMove` is false for the Go
    /// 1.2x collector and `uintptr` is as wide as `unsafe.Pointer`); so does Rust.
    #[test]
    fn hash_join_v2_is_supported() {
        assert!(is_hash_join_v2_supported());
    }
}
