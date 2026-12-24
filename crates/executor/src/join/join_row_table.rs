//! go-file: pkg/executor/join/join_row_table.go
//!
//! Row-table segments and per-partition row tables for Hash Join v2 (block D12.6,
//! spec `specs/D12.6-hash-join/v2-spec.md` §4.3).
//!
//! Go's `init` and `initializeBitMasks` build endianness-dependent `uint32` masks to atomically
//! mutate bit 0 of `null_map` inside `rawData`. Rust stores `used` in a separate per-segment
//! `Box<[AtomicU64]>` bitmap, leaving row bytes strictly read-only during probe (L2).
//!
//! Go's `heapObjectsCanMove` (`go:linkname`) is folded into `is_hash_join_v2_supported()` in
//! `hash_join_v2_core.rs`.

// go: init L2 (not needed: Rust moves the used flag out of null_map into a per-segment AtomicU64 bitmap, spec §4.3)
// go: initializeBitMasks L2 (not needed: Rust moves the used flag out of null_map into a per-segment AtomicU64 bitmap, spec §4.3)

use std::sync::atomic::{AtomicU64, Ordering};

use allocator_api2::vec::Vec as AllocVec;
use tidb_memory::TrackedAlloc;

use super::tagged_ptr::{MAX_TAGGED_BITS, RowRef, TagPtrHelper};

/// Byte width of the `next_row_ptr` header (`RowRef(u64)`, 8 bytes).
pub const SIZE_OF_NEXT_PTR: usize = 8;

/// Byte width of variable-length field / key length prefix (`u64`, 8 bytes).
pub const SIZE_OF_LENGTH_FIELD: usize = 8;

/// Zero 8-byte placeholder used for initial `next_row_ptr` and 8-byte alignment padding.
pub const FAKE_ADDR_PLACE_HOLDER: [u8; 8] = [0u8; 8];

/// Default maximum row count per [`RowTableSegment`] (Go `maxRowTableSegmentSize = 1024`).
///
/// Must stay `<= 1024` so the intra-segment row index fits in the 10-bit field of [`RowRef`].
pub const MAX_ROW_TABLE_SEGMENT_SIZE: usize = 1024;

/// Maximum byte size of `raw_data` per [`RowTableSegment`] before sealing (64 MiB).
pub const MAX_ROW_TABLE_SEGMENT_BYTE_SIZE: usize = 64 * 1024 * 1024;

/// One sealed or in-progress segment of build-side rows for a single partition.
///
/// All variable-size buffers allocate through `TrackedAlloc` (A1) so actual memory usage is
/// tracked automatically in `LabelForHashTableInHashJoinV2`.
#[derive(Debug)]
pub struct RowTableSegment {
    /// Concatenated 8-byte-aligned row records: `[next: 8B LE RowRef][null_map][key][row_data][pad]`.
    pub raw_data: AllocVec<u8, TrackedAlloc>,
    /// 64-bit FNV-1 hash value for every stored row (or fake partition index for invalid-key rows).
    pub hash_values: AllocVec<u64, TrackedAlloc>,
    /// Byte offset of each row within `raw_data`.
    pub row_start_offset: AllocVec<u64, TrackedAlloc>,
    /// Row indexes within this segment that have a valid join key (inserted into hash table).
    pub valid_join_key_pos: AllocVec<usize, TrackedAlloc>,
    /// Independent atomic `used` bitmap allocated at finalization when `need_used_flag` is true
    /// (1 bit per row, at most 16 `AtomicU64` words = 128 bytes per segment, tracked via A1).
    pub used: Option<AllocVec<AtomicU64, TrackedAlloc>>,
    /// Once true, no further rows are appended to this segment.
    pub finalized: bool,
    /// Effective tag bit width (always `MAX_TAGGED_BITS = 24` in Rust `RowRef`, L2).
    pub tagged_bits: u8,
}

impl RowTableSegment {
    /// Creates a new [`RowTableSegment`] backed by `alloc`.
    ///
    /// When `raw_byte_hint > 0` (precomputed for fixed-stride rows, `rs-native-opt`), `raw_data`
    /// reserves its buffer once up front instead of doubling repeatedly.
    // go: newRowTableSegment L2 (uses A1 TrackedAlloc; optional fixed-stride pre-reservation, rs-native-opt)
    pub fn new(row_size_hint: usize, raw_byte_hint: usize, alloc: TrackedAlloc) -> Self {
        Self {
            raw_data: AllocVec::with_capacity_in(raw_byte_hint, alloc.clone()),
            hash_values: AllocVec::with_capacity_in(row_size_hint, alloc.clone()),
            row_start_offset: AllocVec::with_capacity_in(row_size_hint, alloc.clone()),
            valid_join_key_pos: AllocVec::with_capacity_in(row_size_hint, alloc),
            used: None,
            finalized: false,
            tagged_bits: MAX_TAGGED_BITS,
        }
    }

    /// Approximate capacity-based byte footprint of this segment.
    ///
    /// Unlike Go (which stores the `used` bit inside `rawData`'s `nullMap`), Rust stores `used`
    /// in a separate per-segment `AllocVec<AtomicU64, TrackedAlloc>` (`<= 128` bytes per 1024-row
    /// segment). Counting `used.capacity() * size_of::<AtomicU64>()` matches the actual
    /// `TrackedAlloc` bytes reclaimed when S4 spills a partition via `clear_segments()`.
    // go: rowTableSegment.totalUsedBytes L2 (includes independent per-segment AtomicU64 used bitmap capacity, matching actual TrackedAlloc bytes freed on spill)
    pub fn total_used_bytes(&self) -> i64 {
        let mut ret = self.raw_data.capacity() as i64;
        ret += (self.hash_values.capacity() * std::mem::size_of::<u64>()) as i64;
        ret += (self.row_start_offset.capacity() * std::mem::size_of::<u64>()) as i64;
        ret += (self.valid_join_key_pos.capacity() * std::mem::size_of::<usize>()) as i64;
        if let Some(ref used) = self.used {
            ret += (used.capacity() * std::mem::size_of::<AtomicU64>()) as i64;
        }
        ret
    }

    /// Flushes this segment's worker-local `TrackedAlloc` pending bytes into its tracker.
    // glue: A1 TrackedAlloc flush before tracker reads
    #[inline]
    pub fn flush_alloc(&self) {
        self.raw_data.allocator().flush();
    }

    /// Initializes the segment's tag bit width (always `MAX_TAGGED_BITS = 24` for `RowRef`, L2).
    // go: rowTableSegment.initTaggedBits L2 (fixed 24-bit RowRef tag replacing heap-address leading-zero probe, spec §4.3)
    #[inline]
    pub fn init_tagged_bits(&mut self) {
        self.tagged_bits = MAX_TAGGED_BITS;
    }

    /// Allocates a fresh zeroed `used` atomic bitmap sized to `self.row_count()` when needed.
    // glue: allocates independent per-segment used bitmap at finalization / restore (spec §4.3 & §4.7)
    pub fn init_used_bitmap(&mut self, need_used_flag: bool) {
        if need_used_flag {
            let words = self.row_start_offset.len().div_ceil(64);
            let alloc = self.raw_data.allocator().clone();
            let mut v = AllocVec::with_capacity_in(words, alloc);
            v.resize_with(words, || AtomicU64::new(0));
            self.used = Some(v);
        } else {
            self.used = None;
        }
    }

    /// Marks `row_idx` as matched using a read-before-write check (`rs-native-opt`) so duplicate
    /// probes on already-matched rows avoid cross-core RFO cache-line ping-pong.
    // glue: contention-free atomic used-flag write (rs-native-opt, spec §4.5.2)
    #[inline]
    pub fn set_used_flag(&self, row_idx: usize) {
        if let Some(ref used) = self.used {
            let word = &used[row_idx >> 6];
            let mask = 1u64 << (row_idx & 63);
            if (word.load(Ordering::Relaxed) & mask) == 0 {
                word.fetch_or(mask, Ordering::Relaxed);
            }
        }
    }

    /// Returns whether `row_idx` was marked matched during probe.
    // glue: independent atomic used-flag read (spec §4.3)
    #[inline]
    pub fn is_row_used(&self, row_idx: usize) -> bool {
        match &self.used {
            Some(used) => {
                let word = used[row_idx >> 6].load(Ordering::Relaxed);
                (word & (1u64 << (row_idx & 63))) != 0
            }
            None => false,
        }
    }

    /// Returns the slice starting at row `index` through the end of `raw_data` (equivalent to Go's
    /// `getRowPointer(index)`).
    // go: rowTableSegment.getRowPointer L2 (returns safe byte slice from row start instead of unsafe.Pointer, spec §4.3)
    #[inline]
    pub fn get_row_slice(&self, index: usize) -> &[u8] {
        let start = self.row_start_offset[index] as usize;
        &self.raw_data[start..]
    }

    /// Direct-stride variant of [`Self::get_row_slice`] when `stride = meta.row_stride()` is known.
    // glue: fixed-stride fast path skipping row_start_offset load (spec §4.3)
    #[inline]
    pub fn get_row_slice_with_stride(&self, index: usize, stride: Option<usize>) -> &[u8] {
        let start = match stride {
            Some(s) => index * s,
            None => self.row_start_offset[index] as usize,
        };
        &self.raw_data[start..]
    }

    /// Returns the mutable slice for row `index`'s 8-byte `next` header.
    // glue: mutable next-header slice for safe hash table build
    #[inline]
    pub fn get_row_next_header_mut(&mut self, index: usize) -> &mut [u8] {
        let start = self.row_start_offset[index] as usize;
        &mut self.raw_data[start..start + SIZE_OF_NEXT_PTR]
    }

    /// Returns the number of rows stored in this segment (`rowStartOffset.len()`).
    // go: rowTableSegment.rowCount L1
    #[inline]
    pub fn row_count(&self) -> usize {
        self.row_start_offset.len()
    }

    /// Returns the number of rows with valid join keys in this segment.
    // go: rowTableSegment.validKeyCount L1
    #[inline]
    pub fn valid_key_count(&self) -> u64 {
        self.valid_join_key_pos.len() as u64
    }

    /// Returns the number of rows via `hash_values.len()` (matches Go `getRowNum`).
    // go: rowTableSegment.getRowNum L1
    #[inline]
    pub fn get_row_num(&self) -> usize {
        self.hash_values.len()
    }

    /// Returns the exact byte slice belonging to row `idx` (including alignment padding).
    // go: rowTableSegment.getRowBytes L1
    #[inline]
    pub fn get_row_bytes(&self, idx: usize) -> &[u8] {
        let row_num = self.get_row_num();
        let start = self.row_start_offset[idx] as usize;
        if idx + 1 == row_num {
            &self.raw_data[start..]
        } else {
            let end = self.row_start_offset[idx + 1] as usize;
            &self.raw_data[start..end]
        }
    }
}

/// Writes `next_row_address` into the first 8 bytes of a row record (little-endian).
// go: setNextRowAddress L2 (little-endian slice write replacing unsafe.Pointer store)
#[inline]
pub fn set_next_row_address(row_next_header: &mut [u8], next_row_address: RowRef) {
    row_next_header[..SIZE_OF_NEXT_PTR].copy_from_slice(&next_row_address.as_u64().to_le_bytes());
}

/// Reads the `next` [`RowRef`] from `row_bytes`, returning [`RowRef::NIL`] early if the stored tag
/// bits do not cover `hash_value`'s tag bits.
// go: getNextRowAddress L2 (little-endian slice read replacing unsafe.Pointer load)
#[inline]
pub fn get_next_row_address(
    row_bytes: &[u8],
    tag_helper: &TagPtrHelper,
    hash_value: u64,
) -> RowRef {
    let raw = u64::from_le_bytes(
        row_bytes[..SIZE_OF_NEXT_PTR]
            .try_into()
            .expect("row bytes too short for next header"),
    );
    let hash_tag_value = tag_helper.get_tagged_value(hash_value);
    if (raw & hash_tag_value) != hash_tag_value {
        return RowRef::NIL;
    }
    RowRef(raw)
}

/// Collection of [`RowTableSegment`]s for a single partition (or worker-partition).
#[derive(Debug, Default)]
pub struct RowTable {
    pub segments: Vec<RowTableSegment>,
}

/// Creates an empty [`RowTable`].
// go: newRowTable L1
pub fn new_row_table() -> RowTable {
    RowTable {
        segments: Vec::new(),
    }
}

impl RowTable {
    /// Total bytes across all finalized segments.
    // go: rowTable.getTotalMemoryUsage L1
    pub fn get_total_memory_usage(&self) -> i64 {
        self.segments
            .iter()
            .filter(|s| s.finalized)
            .map(RowTableSegment::total_used_bytes)
            .sum()
    }

    /// Returns the slice of segments.
    // go: rowTable.getSegments L1
    #[inline]
    pub fn get_segments(&self) -> &[RowTableSegment] {
        &self.segments
    }

    /// Drops all segments immediately, freeing tracked memory and flushing each segment's
    /// worker-local `TrackedAlloc` account into `memory_tracker` (`rs-native-opt`).
    // go: rowTable.clearSegments L1
    pub fn clear_segments(&mut self) {
        if self.segments.is_empty() {
            return;
        }
        let allocs: Vec<TrackedAlloc> = self
            .segments
            .iter()
            .map(|s| s.raw_data.allocator().clone())
            .collect();
        self.segments.clear();
        for alloc in allocs {
            alloc.flush();
        }
    }

    /// Looks up a row slice by flat row index across all segments (used in tests).
    // go: rowTable.getRowPointer L2 (returns Option<&[u8]> instead of unsafe.Pointer)
    pub fn get_row_slice(&self, mut row_index: usize) -> Option<&[u8]> {
        for seg in &self.segments {
            let n = seg.row_count();
            if row_index < n {
                return Some(seg.get_row_slice(row_index));
            }
            row_index -= n;
        }
        None
    }

    /// Resolves the `row_index`-th valid-key row into its flat row index across all segments, or
    /// `-1` if out of bounds (used in tests).
    // go: rowTable.getValidJoinKeyPos L1
    pub fn get_valid_join_key_pos(&self, mut row_index: usize) -> isize {
        let mut start_offset = 0usize;
        for seg in &self.segments {
            let valid_len = seg.valid_join_key_pos.len();
            if row_index < valid_len {
                return (start_offset + seg.valid_join_key_pos[row_index]) as isize;
            }
            row_index -= valid_len;
            start_offset += seg.row_count();
        }
        -1
    }

    /// Total bytes across all finalized segments (mirrors Go `getTotalUsedBytesInSegments`).
    // go: rowTable.getTotalUsedBytesInSegments L1
    pub fn get_total_used_bytes_in_segments(&self) -> i64 {
        self.segments
            .iter()
            .filter(|s| s.finalized)
            .map(RowTableSegment::total_used_bytes)
            .sum()
    }

    /// Moves all segments from `other` into `self` (zero-copy `Vec` append).
    // go: rowTable.merge L1
    pub fn merge(&mut self, other: &mut RowTable) {
        self.segments.append(&mut other.segments);
    }

    /// Total row count across all segments.
    // go: rowTable.rowCount L1
    pub fn row_count(&self) -> u64 {
        self.segments.iter().map(|s| s.row_count() as u64).sum()
    }

    /// Total valid-key row count across all segments.
    // go: rowTable.validKeyCount L1
    pub fn valid_key_count(&self) -> u64 {
        self.segments.iter().map(|s| s.valid_key_count()).sum()
    }
}
