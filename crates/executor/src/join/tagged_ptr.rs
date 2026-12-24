//! go-file: pkg/executor/join/tagged_ptr.go
//!
//! Safe Rust replacement for Go's `taggedPtr` (`uintptr` packing a heap address and tag bits,
//! block D12.6, spec `specs/D12.6-hash-join/v2-spec.md` §4.3).
//!
//! Zero `unsafe`: [`RowRef`] packs the 24-bit hash tag together with a 1-based 30-bit segment
//! index and a 10-bit intra-segment row index (`0..1024`) into a single `u64`:
//!
//! ```text
//! RowRef(u64) = [ tag : 24 bits ][ seg : 30 bits (1-based) ][ row : 10 bits ]
//! ```
//!
//! `RowRef::NIL` (`RowRef(0)`) has `seg == 0` and mirrors Go's `taggedPtr(0)`.

/// Maximum number of hash-tag bits stored in the MSBs of a [`RowRef`].
///
/// Matches Go's `maxTaggedBits = int8(24)`.
pub const MAX_TAGGED_BITS: u8 = 24;

/// Bitmask for the lower 40 address bits of a 64-bit tagged pointer (`0x00ff_ffff_ffff`).
///
/// Matches Go's `maxTaggedMask = uint64(0xffffffffff)`.
pub const MAX_TAGGED_MASK: u64 = 0x00ff_ffff_ffff;

/// Byte width of a bucket slot / next-row link (`8` bytes on 64-bit platforms).
///
/// Matches Go's `taggedPointerLen = int64(unsafe.Sizeof(taggedPtr(0)))`.
pub const TAGGED_POINTER_LEN: i64 = std::mem::size_of::<RowRef>() as i64;

/// Bit width of the intra-segment row index (`0..1024`, matching `MAX_ROW_TABLE_SEGMENT_SIZE`).
const ROW_IDX_BITS: u32 = 10;
const ROW_IDX_MASK: u64 = (1u64 << ROW_IDX_BITS) - 1;
/// Maximum 0-based segment index encodable in 30 bits (1-based `seg` fits in `1..=0x3fff_ffff`).
const SEG_IDX_BITS: u32 = 30;
pub(crate) const SEG_IDX_MASK: u64 = (1u64 << SEG_IDX_BITS) - 1;

/// Safe index-based equivalent of Go's `taggedPtr`.
///
/// Layout: `[tag: 24][seg_plus_1: 30][row: 10]`. `RowRef(0)` is the nil sentinel (`seg == 0`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[repr(transparent)]
pub struct RowRef(pub u64);

impl RowRef {
    /// Nil sentinel (`RowRef(0)`), equivalent to Go's `taggedPtr(0)`.
    pub const NIL: RowRef = RowRef(0);

    /// Returns true if this reference is nil (`0`).
    // glue: nil check replacing `ptr == 0`
    #[inline]
    pub const fn is_nil(self) -> bool {
        self.0 == 0
    }

    /// Raw `u64` representation (stored in bucket arrays and row `next` headers).
    // glue: raw u64 conversion
    #[inline]
    pub const fn as_u64(self) -> u64 {
        self.0
    }

    /// Packs a 0-based `(seg_idx, row_idx)` without tag bits into the lower 40 bits.
    // glue: safe row index encoding replacing unsafe.Pointer
    #[inline]
    pub fn from_location(seg_idx: usize, row_idx: usize) -> RowRef {
        debug_assert!(
            row_idx <= ROW_IDX_MASK as usize,
            "row_idx {row_idx} exceeds 10-bit segment row limit"
        );
        debug_assert!(
            (seg_idx as u64) < SEG_IDX_MASK,
            "seg_idx {seg_idx} exceeds 30-bit segment limit"
        );
        let seg_one_based = (seg_idx as u64) + 1;
        RowRef((seg_one_based << ROW_IDX_BITS) | (row_idx as u64))
    }

    /// Unpacks `(seg_idx, row_idx)` from a non-nil [`RowRef`] (ignoring tag bits in bits 40..64).
    // glue: safe row index decoding
    #[inline]
    pub const fn location(self) -> Option<(usize, usize)> {
        let seg_one_based = (self.0 >> ROW_IDX_BITS) & SEG_IDX_MASK;
        if seg_one_based == 0 {
            None
        } else {
            let seg_idx = (seg_one_based - 1) as usize;
            let row_idx = (self.0 & ROW_IDX_MASK) as usize;
            Some((seg_idx, row_idx))
        }
    }

    /// Returns the untagged `(seg_plus_1, row)` lower 40 bits as a [`RowRef`].
    // glue: untagged row identity for hash/equality checks
    #[inline]
    pub const fn untagged(self) -> RowRef {
        RowRef(self.0 & MAX_TAGGED_MASK)
    }
}

/// Mask helper for the tag bits stored in the MSBs of [`RowRef`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TagPtrHelper {
    /// Mask selecting the tag bits in a [`RowRef`] (`((1 << tagged_bits) - 1) << (64 - tagged_bits)`).
    pub(crate) tagged_mask: u64,
}

impl TagPtrHelper {
    /// Creates a [`TagPtrHelper`] initialized with the fixed 24-bit tag mask (`MAX_TAGGED_BITS`).
    ///
    /// Go computes `min(24, LeadingZeros64(seg start | end))` per segment and takes the minimum
    /// across segments at merge (`join_row_table.go:131`, `hash_join_v2.go:266`), which is 24
    /// under Go's 40-bit `0xc0<<32` arena hint. Rust's [`RowRef`] always reserves the top 24 bits.
    // glue: fixed 24-bit TagPtrHelper constructor (L2, spec §4.3)
    #[inline]
    pub fn new_default() -> Self {
        let mut h = Self::default();
        h.init(MAX_TAGGED_BITS);
        h
    }

    /// Initializes `tagged_mask` for `tagged_bits` MSB tag bits (`0..=64`).
    // go: tagPtrHelper.init L1
    #[inline]
    pub fn init(&mut self, tagged_bits: u8) {
        if tagged_bits == 0 {
            self.tagged_mask = 0;
            return;
        }
        let hash_value_tagged_mask = if tagged_bits >= 64 {
            u64::MAX
        } else {
            (1u64 << tagged_bits) - 1
        };
        let hash_value_tagged_offset = 64u32.saturating_sub(u32::from(tagged_bits));
        self.tagged_mask = hash_value_tagged_mask << hash_value_tagged_offset;
    }

    /// Extracts the tag bits of `hash_value` positioned in the MSBs.
    // go: tagPtrHelper.getTaggedValue L1
    #[inline]
    pub const fn get_tagged_value(&self, hash_value: u64) -> u64 {
        hash_value & self.tagged_mask
    }

    /// Combines `tagged_value` (already masked into the MSBs) with an untagged [`RowRef`].
    // go: tagPtrHelper.toTaggedPtr L2 (packs RowRef index instead of unsafe.Pointer, spec §4.3)
    #[inline]
    pub const fn to_tagged_ptr(&self, tagged_value: u64, row_ref: RowRef) -> RowRef {
        RowRef((row_ref.0 & MAX_TAGGED_MASK) | tagged_value)
    }

    /// Clears the tag bits from `t_ptr` and returns the untagged row location `(seg_idx, row_idx)`.
    // go: tagPtrHelper.toUnsafePointer L2 (decodes RowRef index instead of unsafe.Pointer, spec §4.3)
    #[inline]
    pub const fn to_row_location(&self, t_ptr: RowRef) -> Option<(usize, usize)> {
        let cleared = RowRef(t_ptr.0 & !self.tagged_mask);
        cleared.location()
    }
}

/// Computes the number of usable MSB tag bits from an address `ptr` (capped at [`MAX_TAGGED_BITS`]).
///
/// Production `RowRef` always uses 24 tag bits (L2); this helper preserves Go's exact bit-counting
/// logic for unit-test parity (`TestTaggedBits`).
// go: getTaggedBitsFromUintptr L1
#[inline]
pub fn get_tagged_bits_from_uintptr(ptr: usize) -> u8 {
    if std::mem::size_of::<usize>() != 8 {
        return 0;
    }
    let lz = (ptr as u64).leading_zeros() as u8;
    lz.min(MAX_TAGGED_BITS)
}
