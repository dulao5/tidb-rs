//! go-file: pkg/executor/join/hash_table_v2.go
//!
//! Partitioned hash table (`SubTable`, `HashTableV2`, `RowIter`) for Hash Join v2 (block D12.6,
//! spec `specs/D12.6-hash-join/v2-spec.md` §4.3 & §4.5).
//!
//! Zero `unsafe`: bucket slots store `AtomicU64` encoding [`RowRef`]; parallel multi-task build
//! updates buckets via CAS (or plain `Relaxed` when a single task owns the whole partition) while
//! mutating disjoint `&mut [RowTableSegment]` slices for each row's `next` header.

use std::sync::atomic::{AtomicU64, Ordering};

use allocator_api2::vec::Vec as AllocVec;
use tidb_memory::TrackedAlloc;

use super::join_row_table::{RowTable, RowTableSegment, set_next_row_address};
use super::tagged_ptr::{RowRef, SEG_IDX_MASK, TAGGED_POINTER_LEN, TagPtrHelper};

/// Minimum bucket count for every partition's [`SubTable`] (including empty / spilled partitions).
pub const MINIMAL_HASH_TABLE_LEN: usize = 32;

/// One partition's row table and open-chained bucket array.
#[derive(Debug)]
pub struct SubTable {
    pub row_data: RowTable,
    /// Bucket heads encoded as [`RowRef`] inside `AtomicU64` (tracked via A1 `TrackedAlloc`).
    pub hash_table: AllocVec<AtomicU64, TrackedAlloc>,
    pub pos_mask: u64,
    pub is_row_table_empty: bool,
    pub is_hash_table_empty: bool,
}

/// Returns the smallest power of two strictly greater than `value` (`>= 2`), matching Go
/// `nextPowerOfTwo` (`hash_table_v2.go:55-65`).
// go: nextPowerOfTwo L1
pub fn next_power_of_two(value: u64) -> u64 {
    let mut ret: u64 = 2;
    let mut round: u32 = 1;
    while ret <= value && round <= 64 {
        ret = ret.wrapping_shl(1);
        round += 1;
    }
    if round > 64 {
        panic!("input value is too large");
    }
    ret
}

/// Computes the bucket array length for `table`: `max(nextPowerOfTwo(validKeyCount), 32)`.
// go: getHashTableLength L1
#[inline]
pub fn get_hash_table_length(table: &RowTable) -> u64 {
    get_hash_table_length_for_valid_keys(table.valid_key_count() as usize)
}

/// Computes bucket array length directly from an aggregated valid-key count across worker tables.
// glue: S4 pre-merge hash-table length calculation for try_to_spill
#[inline]
pub fn get_hash_table_length_for_valid_keys(valid_keys: usize) -> u64 {
    next_power_of_two(valid_keys as u64).max(MINIMAL_HASH_TABLE_LEN as u64)
}

/// Computes the byte footprint of a bucket array of `hash_table_length` slots.
// go: getHashTableMemoryUsage L1
#[inline]
pub fn get_hash_table_memory_usage(hash_table_length: u64) -> i64 {
    (hash_table_length as i64) * TAGGED_POINTER_LEN
}

/// Constructs a [`SubTable`] for `table`, allocating its bucket array via `alloc` (A1).
///
/// Matches Go `newSubTable`: even empty or spilled partitions receive a 32-slot bucket array.
// go: newSubTable L2 (allocates bucket array via A1 TrackedAlloc)
pub fn new_sub_table(table: RowTable, alloc: TrackedAlloc) -> SubTable {
    let is_row_table_empty = table.row_count() == 0;
    let is_hash_table_empty = table.valid_key_count() == 0;
    let hash_table_length = get_hash_table_length(&table) as usize;
    let mut hash_table = AllocVec::with_capacity_in(hash_table_length, alloc);
    hash_table.resize_with(hash_table_length, || AtomicU64::new(0));
    hash_table.allocator().flush();
    SubTable {
        row_data: table,
        hash_table,
        pos_mask: (hash_table_length as u64) - 1,
        is_row_table_empty,
        is_hash_table_empty,
    }
}

impl SubTable {
    /// Total memory footprint of this partition's row segments and bucket array.
    // go: subTable.getTotalMemoryUsage L1
    pub fn get_total_memory_usage(&self) -> i64 {
        self.row_data.get_total_memory_usage()
            + get_hash_table_memory_usage(self.hash_table.len() as u64)
    }

    /// Looks up the bucket head for `hash_value`, returning [`RowRef::NIL`] early if the head's
    /// tag bits do not cover `hash_value`'s tag bits.
    // go: subTable.lookup L2 (reads AtomicU64 bucket via Relaxed after build-phase publication)
    #[inline]
    pub fn lookup(&self, hash_value: u64, tag_helper: &TagPtrHelper) -> RowRef {
        let raw = self.hash_table[(hash_value & self.pos_mask) as usize].load(Ordering::Relaxed);
        let hash_tag_value = tag_helper.get_tagged_value(hash_value);
        if (raw & hash_tag_value) != hash_tag_value {
            return RowRef::NIL;
        }
        RowRef(raw)
    }

    /// Non-atomic bucket insertion used when one build task exclusively owns the entire partition.
    // go: subTable.updateHashValue L2 (Relaxed AtomicU64 load/store + safe RowRef next header)
    #[inline]
    pub fn update_hash_value_in(
        buckets: &[AtomicU64],
        pos_mask: u64,
        hash_value: u64,
        row_ref: RowRef,
        row_next_header: &mut [u8],
        tag_helper: &TagPtrHelper,
    ) {
        let pos = (hash_value & pos_mask) as usize;
        let prev = RowRef(buckets[pos].load(Ordering::Relaxed));
        let tag_value = tag_helper.get_tagged_value(hash_value | prev.as_u64());
        let tagged_ref = tag_helper.to_tagged_ptr(tag_value, row_ref);
        buckets[pos].store(tagged_ref.as_u64(), Ordering::Relaxed);
        set_next_row_address(row_next_header, prev);
    }

    /// Atomic CAS bucket insertion used when multiple build tasks share one partition.
    // go: subTable.atomicUpdateHashValue L2 (AtomicU64 CAS loop + safe RowRef next header)
    #[inline]
    pub fn atomic_update_hash_value_in(
        buckets: &[AtomicU64],
        pos_mask: u64,
        hash_value: u64,
        row_ref: RowRef,
        row_next_header: &mut [u8],
        tag_helper: &TagPtrHelper,
    ) {
        let pos = (hash_value & pos_mask) as usize;
        let slot = &buckets[pos];
        let mut prev_raw = slot.load(Ordering::Relaxed);
        loop {
            let tag_value = tag_helper.get_tagged_value(hash_value | prev_raw);
            let tagged_ref = tag_helper.to_tagged_ptr(tag_value, row_ref);
            match slot.compare_exchange_weak(
                prev_raw,
                tagged_ref.as_u64(),
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    set_next_row_address(row_next_header, RowRef(prev_raw));
                    break;
                }
                Err(actual) => prev_raw = actual,
            }
        }
    }

    /// Builds buckets for a disjoint slice of segments `segs` whose first segment has partition
    /// index `start_seg_idx`.
    ///
    /// Safe for concurrent invocation across disjoint segment slices of the same partition
    /// (`is_single_task == false`), or single-threaded without CAS (`is_single_task == true`).
    // go-part: subTable.build
    pub fn build_segment_slice(
        start_seg_idx: usize,
        segs: &mut [RowTableSegment],
        buckets: &[AtomicU64],
        pos_mask: u64,
        is_single_task: bool,
        tag_helper: &TagPtrHelper,
    ) {
        assert!(
            ((start_seg_idx + segs.len()) as u64) <= SEG_IDX_MASK,
            "segment index exceeds 30-bit RowRef limit"
        );
        if is_single_task {
            for (offset, seg) in segs.iter_mut().enumerate() {
                let seg_idx = start_seg_idx + offset;
                let valid_len = seg.valid_join_key_pos.len();
                for k in 0..valid_len {
                    let row_idx = seg.valid_join_key_pos[k];
                    let hash_value = seg.hash_values[row_idx];
                    let row_ref = RowRef::from_location(seg_idx, row_idx);
                    let next_hdr = seg.get_row_next_header_mut(row_idx);
                    Self::update_hash_value_in(
                        buckets, pos_mask, hash_value, row_ref, next_hdr, tag_helper,
                    );
                }
            }
        } else {
            for (offset, seg) in segs.iter_mut().enumerate() {
                let seg_idx = start_seg_idx + offset;
                let valid_len = seg.valid_join_key_pos.len();
                for k in 0..valid_len {
                    let row_idx = seg.valid_join_key_pos[k];
                    let hash_value = seg.hash_values[row_idx];
                    let row_ref = RowRef::from_location(seg_idx, row_idx);
                    let next_hdr = seg.get_row_next_header_mut(row_idx);
                    Self::atomic_update_hash_value_in(
                        buckets, pos_mask, hash_value, row_ref, next_hdr, tag_helper,
                    );
                }
            }
        }
    }

    /// Inserts all valid-key rows in `segments[start_segment_index..end_segment_index]` into
    /// `self.hash_table`.
    // go: subTable.build L1
    pub fn build(
        &mut self,
        start_segment_index: usize,
        end_segment_index: usize,
        tag_helper: &TagPtrHelper,
    ) {
        let is_single_task =
            start_segment_index == 0 && end_segment_index == self.row_data.segments.len();
        Self::build_segment_slice(
            start_segment_index,
            &mut self.row_data.segments[start_segment_index..end_segment_index],
            &self.hash_table,
            self.pos_mask,
            is_single_task,
            tag_helper,
        );
    }

    /// Resolves a non-nil [`RowRef`] inside this partition to its row byte slice.
    // glue: safe RowRef lookup within a partition
    #[inline]
    pub fn get_row_slice_by_ref(&self, row_ref: RowRef, stride: Option<usize>) -> Option<&[u8]> {
        let (seg_idx, row_idx) = row_ref.location()?;
        Some(self.row_data.segments[seg_idx].get_row_slice_with_stride(row_idx, stride))
    }

    /// Resolves a non-nil [`RowRef`] inside this partition to `(&RowTableSegment, row_idx)`.
    // glue: safe segment + row_idx lookup for used-flag marking
    #[inline]
    pub fn get_seg_and_row_by_ref(&self, row_ref: RowRef) -> Option<(&RowTableSegment, usize)> {
        let (seg_idx, row_idx) = row_ref.location()?;
        Some((&self.row_data.segments[seg_idx], row_idx))
    }
}

/// Partitioned hash table holding one [`SubTable`] per partition.
#[derive(Debug)]
pub struct HashTableV2 {
    pub tables: Vec<Option<SubTable>>,
    pub partition_number: usize,
}

impl HashTableV2 {
    /// Creates an unpopulated [`HashTableV2`] with `partition_number` empty slots.
    // glue: constructor matching Go &hashTableV2{tables: make([]*subTable, P), partitionNumber: P}
    pub fn new(partition_number: usize) -> Self {
        let mut tables = Vec::with_capacity(partition_number);
        tables.resize_with(partition_number, || None);
        Self {
            tables,
            partition_number,
        }
    }

    /// Memory usage of partition `part_id`, or `0` if not yet initialized.
    // go: hashTableV2.getPartitionMemoryUsage L1
    pub fn get_partition_memory_usage(&self, part_id: usize) -> i64 {
        self.tables[part_id]
            .as_ref()
            .map_or(0, SubTable::get_total_memory_usage)
    }

    /// Clears row segments and bucket array of partition `part_id` (immediate memory release,
    /// `rs-native-opt`).
    // go: hashTableV2.clearPartitionSegments L1
    pub fn clear_partition_segments(&mut self, part_id: usize) {
        if let Some(st) = &mut self.tables[part_id] {
            st.row_data.clear_segments();
            st.hash_table.clear();
            st.hash_table.shrink_to_fit();
            st.hash_table.allocator().flush();
        }
    }

    /// Maps a global row ordinal `pos` in `[0, total_row_count()]` to a [`RowPos`].
    // go: hashTableV2.createRowPos L1
    pub fn create_row_pos(&self, mut pos: u64) -> RowPos {
        let total = self.total_row_count();
        if pos > total {
            panic!("invalid call to createRowPos, the input pos should be in [0, totalRowCount]");
        }
        if pos == total {
            return RowPos {
                sub_table_index: self.tables.len(),
                row_segment_index: 0,
                row_index: 0,
            };
        }
        let mut sub_table_index = 0usize;
        loop {
            let st = self.tables[sub_table_index]
                .as_ref()
                .expect("subTable must be initialized before createRowPos");
            let cnt = st.row_data.row_count();
            if pos < cnt {
                break;
            }
            pos -= cnt;
            sub_table_index += 1;
        }
        let st = self.tables[sub_table_index].as_ref().unwrap();
        let mut row_segment_index = 0usize;
        loop {
            let cnt = st.row_data.segments[row_segment_index].row_count() as u64;
            if pos < cnt {
                break;
            }
            pos -= cnt;
            row_segment_index += 1;
        }
        RowPos {
            sub_table_index,
            row_segment_index,
            row_index: pos,
        }
    }

    /// Creates a [`RowIter`] spanning global row ordinals `[start, end)`.
    // go: hashTableV2.createRowIter L1
    pub fn create_row_iter(&self, mut start: u64, end: u64) -> RowIter<'_> {
        if start > end {
            start = end;
        }
        RowIter {
            table: self,
            current_pos: self.create_row_pos(start),
            end_pos: self.create_row_pos(end),
        }
    }

    /// Creates a lifetime-free [`RowIterCursor`] spanning global row ordinals `[start, end)` so
    /// probe workers (`OuterJoinProbe`) can remain `'static + Send` while borrowing `&HashTableV2`
    /// only during `scan_row_table`.
    // glue: lifetime-free cursor form of HashTableV2::create_row_iter for OuterJoinProbe
    pub fn create_row_iter_cursor(&self, mut start: u64, end: u64) -> RowIterCursor {
        if start > end {
            start = end;
        }
        RowIterCursor {
            current_pos: self.create_row_pos(start),
            end_pos: self.create_row_pos(end),
        }
    }

    /// Returns true if every partition's hash table has zero valid keys.
    // go: hashTableV2.isHashTableEmpty L1
    pub fn is_hash_table_empty(&self) -> bool {
        self.tables
            .iter()
            .all(|st| st.as_ref().is_none_or(|t| t.is_hash_table_empty))
    }

    /// Total row count across all partitions.
    // go: hashTableV2.totalRowCount L1
    pub fn total_row_count(&self) -> u64 {
        self.tables
            .iter()
            .map(|st| st.as_ref().map_or(0, |t| t.row_data.row_count()))
            .sum()
    }
}

/// Builds a [`HashTableV2`] directly from per-partition [`RowTable`]s for unit tests.
// go: newJoinHashTableForTest L1
#[cfg(test)]
pub(crate) fn new_join_hash_table_for_test(
    row_tables: Vec<RowTable>,
    alloc: &TrackedAlloc,
) -> HashTableV2 {
    let partition_number = row_tables.len();
    let tables = row_tables
        .into_iter()
        .map(|rt| Some(new_sub_table(rt, alloc.clone())))
        .collect();
    HashTableV2 {
        tables,
        partition_number,
    }
}

/// Cursor position inside a [`HashTableV2`] for unmatched-row scanning.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RowPos {
    pub sub_table_index: usize,
    pub row_segment_index: usize,
    pub row_index: u64,
}

/// Lifetime-free cursor over a half-open range `[start, end)` of rows in a [`HashTableV2`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RowIterCursor {
    pub current_pos: RowPos,
    pub end_pos: RowPos,
}

impl RowIterCursor {
    /// Returns true when the cursor has reached or passed `end_pos`.
    // glue: mirrors RowIter::is_end for lifetime-free cursor
    #[inline]
    pub const fn is_end(&self) -> bool {
        if self.current_pos.sub_table_index != self.end_pos.sub_table_index {
            return self.current_pos.sub_table_index > self.end_pos.sub_table_index;
        }
        if self.current_pos.row_segment_index != self.end_pos.row_segment_index {
            return self.current_pos.row_segment_index > self.end_pos.row_segment_index;
        }
        self.current_pos.row_index >= self.end_pos.row_index
    }

    /// Returns `(sub_table_index, seg_idx, row_idx)` for the current row.
    // glue: current row identity for OuterJoinProbe::scan_row_table
    #[inline]
    pub const fn current_location(&self) -> (usize, usize, usize) {
        (
            self.current_pos.sub_table_index,
            self.current_pos.row_segment_index,
            self.current_pos.row_index as usize,
        )
    }

    /// Returns `(sub_table_index, &RowTableSegment, row_idx)` for the current row.
    // glue: segment lookup for independent used-bitmap check in OuterJoinProbe::scan_row_table
    #[inline]
    pub fn current_seg_and_row<'a>(
        &self,
        table: &'a HashTableV2,
    ) -> (usize, &'a RowTableSegment, usize) {
        let st = table.tables[self.current_pos.sub_table_index]
            .as_ref()
            .expect("RowIterCursor points to uninitialized subTable");
        (
            self.current_pos.sub_table_index,
            &st.row_data.segments[self.current_pos.row_segment_index],
            self.current_pos.row_index as usize,
        )
    }

    /// Advances the cursor by one row.
    // glue: mirrors RowIter::next_row for lifetime-free cursor
    #[inline]
    pub fn next_row(&mut self, table: &HashTableV2) {
        self.current_pos.row_index += 1;
        let seg_rows = table.tables[self.current_pos.sub_table_index]
            .as_ref()
            .unwrap()
            .row_data
            .segments[self.current_pos.row_segment_index]
            .row_count() as u64;
        if self.current_pos.row_index == seg_rows {
            self.current_pos.row_segment_index += 1;
            self.current_pos.row_index = 0;
            while self.current_pos.row_segment_index
                == table.tables[self.current_pos.sub_table_index]
                    .as_ref()
                    .unwrap()
                    .row_data
                    .segments
                    .len()
            {
                self.current_pos.sub_table_index += 1;
                self.current_pos.row_segment_index = 0;
                if self.current_pos.sub_table_index == table.partition_number {
                    break;
                }
            }
        }
    }
}

/// Iterator over a half-open range `[start, end)` of rows in a [`HashTableV2`].
pub struct RowIter<'a> {
    table: &'a HashTableV2,
    current_pos: RowPos,
    end_pos: RowPos,
}

impl<'a> RowIter<'a> {
    /// Returns the current row's byte slice (plus `(sub_table_index, seg_idx, row_idx)` via
    /// [`Self::current_location`]).
    // go: rowIter.getValue L2 (returns safe row slice instead of unsafe.Pointer)
    #[inline]
    pub fn get_value(&self) -> &'a [u8] {
        let st = self.table.tables[self.current_pos.sub_table_index]
            .as_ref()
            .expect("RowIter points to uninitialized subTable");
        st.row_data.segments[self.current_pos.row_segment_index]
            .get_row_slice(self.current_pos.row_index as usize)
    }

    /// Returns `(sub_table_index, &RowTableSegment, row_idx)` for reading the independent `used`
    /// bitmap without re-indexing.
    // glue: safe segment access for outer-build unmatched-row scan (spec §4.3)
    #[inline]
    pub fn current_seg_and_row(&self) -> (usize, &'a RowTableSegment, usize) {
        let st = self.table.tables[self.current_pos.sub_table_index]
            .as_ref()
            .expect("RowIter points to uninitialized subTable");
        (
            self.current_pos.sub_table_index,
            &st.row_data.segments[self.current_pos.row_segment_index],
            self.current_pos.row_index as usize,
        )
    }

    /// Returns the exact `(sub_table_index, seg_idx, row_idx)` tuple for uniqueness tests.
    // glue: safe row identity replacing pointer identity in TestRowIter
    #[inline]
    pub fn current_location(&self) -> (usize, usize, usize) {
        (
            self.current_pos.sub_table_index,
            self.current_pos.row_segment_index,
            self.current_pos.row_index as usize,
        )
    }

    /// Advances the iterator by one row.
    // go: rowIter.next L1
    #[inline]
    pub fn next_row(&mut self) {
        self.current_pos.row_index += 1;
        let seg_rows = self.table.tables[self.current_pos.sub_table_index]
            .as_ref()
            .unwrap()
            .row_data
            .segments[self.current_pos.row_segment_index]
            .row_count() as u64;
        if self.current_pos.row_index == seg_rows {
            self.current_pos.row_segment_index += 1;
            self.current_pos.row_index = 0;
            while self.current_pos.row_segment_index
                == self.table.tables[self.current_pos.sub_table_index]
                    .as_ref()
                    .unwrap()
                    .row_data
                    .segments
                    .len()
            {
                self.current_pos.sub_table_index += 1;
                self.current_pos.row_segment_index = 0;
                if self.current_pos.sub_table_index == self.table.partition_number {
                    break;
                }
            }
        }
    }

    /// Returns true when the iterator has reached or passed `end_pos`.
    // go: rowIter.isEnd L1
    #[inline]
    pub fn is_end(&self) -> bool {
        !(self.current_pos.sub_table_index < self.end_pos.sub_table_index
            || self.current_pos.row_segment_index < self.end_pos.row_segment_index
            || self.current_pos.row_index < self.end_pos.row_index)
    }
}
