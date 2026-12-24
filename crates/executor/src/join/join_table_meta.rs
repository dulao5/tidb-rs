//! go-file: pkg/executor/join/join_table_meta.go
//!
//! Row-layout metadata for Hash Join v2 (`joinTableMeta`, `keyProp`, `newTableMeta`, block D12.6,
//! spec `specs/D12.6-hash-join/v2-spec.md` §4.3 & §4.5.2).
//!
//! All metadata slices (`row_columns_order`, `columns_size`, `serialize_modes`, `fake_key_byte`)
//! are owned flat `Vec`s so hot build/probe loops borrow `&JoinTableMeta` with zero `Arc` clones.

use std::collections::HashSet;

use tidb_base::mysql;
use tidb_chunk::codec::{VarElemLen, get_fixed_len_pub};
use tidb_codec::codec::{KeepVarColumnLength, NeedSignFlag, Normal, SerializeMode};
use tidb_parser::types::FieldType;
use tidb_types::collate::{can_use_raw_mem_as_key, get_collator};

use super::join_row_table::{RowTableSegment, SIZE_OF_LENGTH_FIELD, SIZE_OF_NEXT_PTR};

/// Join key comparison / storage mode in Hash Join v2 (`base_join_probe.go:37-46`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyMode {
    /// Single 8-byte integer-like key without a sign flag.
    OneInt64 = 0,
    /// Fixed-length serialized key (single or multi-column).
    FixedSerializedKey = 1,
    /// Variable-length serialized key.
    VariableSerializedKey = 2,
}

/// Byte layout metadata for a Hash Join v2 build-side row table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JoinTableMeta {
    /// Whether all saved columns in `row_columns_order` have fixed width.
    ///
    /// Note: does NOT guarantee the full row has constant byte stride if join keys are
    /// non-inlined and variable-length (`!is_join_keys_fixed_length`). Use [`Self::row_stride`]
    /// to check for a constant full-row byte stride.
    pub is_fixed_length: bool,
    /// Total fixed byte length of saved columns when `is_fixed_length` is true; `0` otherwise.
    pub row_length: usize,
    /// Whether the join key portion has a fixed byte length.
    pub is_join_keys_fixed_length: bool,
    /// Fixed join key byte length, or `-1` when `!is_join_keys_fixed_length`.
    pub join_keys_length: isize,
    /// Whether all join keys are stored inlined as the leading saved columns.
    pub is_join_keys_inlined: bool,
    /// Byte length of the row null map (`4`-byte aligned when `need_used_flag` is true).
    pub null_map_length: usize,
    /// Mapping from row-table column slot to build-chunk column index.
    pub row_columns_order: Vec<usize>,
    /// Fixed byte size per saved column, or [`VarElemLen`] (`-1`) for variable-length columns.
    pub columns_size: Vec<isize>,
    /// Key serialization mode per build join key.
    pub serialize_modes: Vec<SerializeMode>,
    /// Number of leading saved columns needed to evaluate `other_condition`.
    pub column_count_needed_for_other_condition: usize,
    /// Total column count of the build-side input chunk.
    pub total_column_number: usize,
    /// Bit offset of column 0 in the null map (`1` when `need_used_flag`, `0` otherwise).
    pub col_offset_in_null_map: usize,
    /// Key matching mode.
    pub key_mode: KeyMode,
    /// Byte offset from row start to `row_data`, or `-1` for variable-length non-inlined keys.
    pub row_data_offset: isize,
    /// Zero placeholder key written for invalid-key rows when fixed-length and non-inlined.
    pub fake_key_byte: Vec<u8>,
    /// Whether the join requires per-row `used` tracking (outer-build outer join).
    pub need_used_flag: bool,
    /// Constant 8-byte-aligned full row stride when `is_fixed_length && is_join_keys_fixed_length`.
    pub fixed_row_stride: Option<usize>,
}

impl JoinTableMeta {
    /// Returns the constant 8-byte-aligned row stride iff both saved columns and join keys are
    /// fixed-length (`is_fixed_length && is_join_keys_fixed_length`).
    // glue: safe fixed-stride pre-reservation and direct-offset helper (spec §4.3)
    #[inline]
    pub const fn row_stride(&self) -> Option<usize> {
        self.fixed_row_stride
    }

    /// Reads the 8-byte little-endian serialized key length stored right after `[next][null_map]`.
    // go: joinTableMeta.getSerializedKeyLength L2 (little-endian slice read replacing unsafe pointer deref)
    #[inline]
    pub fn get_serialized_key_length(&self, row_bytes: &[u8]) -> u64 {
        let off = SIZE_OF_NEXT_PTR + self.null_map_length;
        u64::from_le_bytes(
            row_bytes[off..off + SIZE_OF_LENGTH_FIELD]
                .try_into()
                .expect("row bytes too short for serialized key length"),
        )
    }

    /// Returns whether reading `column_index` from Go's null map is thread-safe without atomic
    /// `uint32` loads.
    ///
    /// Preserved for Go parity tests (`TestReadNullMapThreadSafe`); in Rust, `used` lives in a
    /// separate per-segment atomic bitmap so row bytes are always read-only during probe.
    // go: joinTableMeta.isReadNullMapThreadSafe L1
    #[inline]
    pub fn is_read_null_map_thread_safe(&self, column_index: usize) -> bool {
        let may_concurrent_write = self.col_offset_in_null_map == 1 && column_index < 31;
        !may_concurrent_write
    }

    /// Extracts the serialized key slice from `row_bytes` (used in tests and key comparison).
    // go: joinTableMeta.getKeyBytes L2 (safe slice replacing unsafe pointer arithmetic)
    #[inline]
    pub fn get_key_bytes<'a>(&self, row_bytes: &'a [u8]) -> &'a [u8] {
        let base = SIZE_OF_NEXT_PTR + self.null_map_length;
        match self.key_mode {
            KeyMode::OneInt64 => &row_bytes[base..base + 8],
            KeyMode::FixedSerializedKey => {
                let len = usize::try_from(self.join_keys_length)
                    .expect("FixedSerializedKey must have non-negative join_keys_length");
                &row_bytes[base..base + len]
            }
            KeyMode::VariableSerializedKey => {
                let key_len = self.get_serialized_key_length(row_bytes) as usize;
                let start = base + SIZE_OF_LENGTH_FIELD;
                &row_bytes[start..start + key_len]
            }
        }
    }

    /// Computes the byte offset from `row_bytes` start to the first saved column (`row_data`).
    // go: joinTableMeta.advanceToRowData L2 (returns byte offset directly from safe row slice)
    #[inline]
    pub fn advance_to_row_data(&self, row_bytes: &[u8]) -> usize {
        if self.row_data_offset == -1 {
            SIZE_OF_NEXT_PTR
                + self.null_map_length
                + SIZE_OF_LENGTH_FIELD
                + (self.get_serialized_key_length(row_bytes) as usize)
        } else {
            self.row_data_offset as usize
        }
    }

    /// Returns whether saved column `column_index` (in row-table order) is SQL NULL.
    // go: joinTableMeta.isColumnNull L2 (safe slice index replacing unsafe.Add)
    #[inline]
    pub fn is_column_null(&self, row_bytes: &[u8], column_index: usize) -> bool {
        let bit_pos = column_index + self.col_offset_in_null_map;
        let byte_index = bit_pos / 8;
        let bit_index = bit_pos % 8;
        (row_bytes[SIZE_OF_NEXT_PTR + byte_index] & (1u8 << (7 - bit_index))) != 0
    }

    /// Thread-safe null check for saved column `column_index`.
    ///
    /// Because Rust moves `used` out of the row bytes into a per-segment atomic bitmap, row bytes
    /// are immutable during probe and plain slice reads are already race-free.
    // go: joinTableMeta.isColumnNullThreadSafe L2 (row bytes are read-only during probe because used flag is stored in per-segment atomic bitmap, spec §4.3)
    #[inline]
    pub fn is_column_null_thread_safe(&self, row_bytes: &[u8], column_index: usize) -> bool {
        self.is_column_null(row_bytes, column_index)
    }

    /// Marks `row_idx` in `seg` as matched via the segment's independent atomic bitmap.
    // go: joinTableMeta.setUsedFlag L2 (writes per-segment AtomicU64 bitmap with read-before-write instead of atomic uint32 on null map, spec §4.3 & §4.5.2)
    #[inline]
    pub fn set_used_flag(&self, seg: &RowTableSegment, row_idx: usize) {
        seg.set_used_flag(row_idx);
    }

    /// Returns whether `row_idx` in `seg` was marked matched during probe.
    // go: joinTableMeta.isCurrentRowUsed L2 (reads per-segment AtomicU64 bitmap instead of null map bit 0, spec §4.3)
    #[inline]
    pub fn is_current_row_used(&self, seg: &RowTableSegment, row_idx: usize) -> bool {
        seg.is_row_used(row_idx)
    }
}

/// Key properties derived from a single key column's [`FieldType`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeyProp {
    pub can_be_inlined: bool,
    pub key_length: isize,
    pub is_key_integer: bool,
    pub is_key_unsigned: bool,
}

/// Inspects `tp` to classify whether a join key can be inlined, its fixed/var length, and integer
/// signedness.
// go: getKeyProp L1
pub fn get_key_prop(tp: &FieldType) -> KeyProp {
    match tp.get_type() {
        mysql::TypeTiny
        | mysql::TypeShort
        | mysql::TypeInt24
        | mysql::TypeLong
        | mysql::TypeLonglong
        | mysql::TypeYear
        | mysql::TypeDuration => {
            let mut is_key_unsigned = mysql::has_unsigned_flag(tp.get_flag());
            if tp.get_type() == mysql::TypeYear {
                // year type is always unsigned
                is_key_unsigned = true;
            } else if tp.get_type() == mysql::TypeDuration {
                // duration type is always signed
                is_key_unsigned = false;
            }
            KeyProp {
                can_be_inlined: true,
                key_length: get_fixed_len_pub(tp),
                is_key_integer: true,
                is_key_unsigned,
            }
        }
        mysql::TypeVarchar
        | mysql::TypeVarString
        | mysql::TypeString
        | mysql::TypeBlob
        | mysql::TypeTinyBlob
        | mysql::TypeMediumBlob
        | mysql::TypeLongBlob => {
            let collator = get_collator(tp.get_collate());
            KeyProp {
                can_be_inlined: can_use_raw_mem_as_key(collator),
                key_length: VarElemLen,
                is_key_integer: false,
                is_key_unsigned: false,
            }
        }
        mysql::TypeDate | mysql::TypeDatetime | mysql::TypeTimestamp => {
            // date related type will use uint64 as serialized key
            KeyProp {
                can_be_inlined: false,
                key_length: 8,
                is_key_integer: true,
                is_key_unsigned: true,
            }
        }
        mysql::TypeFloat => {
            // float will use float64 as serialized key
            KeyProp {
                can_be_inlined: false,
                key_length: 8,
                is_key_integer: false,
                is_key_unsigned: false,
            }
        }
        mysql::TypeNewDecimal => {
            // Although decimal is fixed length, its serialized key is not fixed length
            KeyProp {
                can_be_inlined: false,
                key_length: VarElemLen,
                is_key_integer: false,
                is_key_unsigned: false,
            }
        }
        mysql::TypeEnum => {
            if mysql::has_enum_set_as_int_flag(tp.get_flag()) {
                // enum int type is always unsigned
                KeyProp {
                    can_be_inlined: false,
                    key_length: 8,
                    is_key_integer: true,
                    is_key_unsigned: true,
                }
            } else {
                KeyProp {
                    can_be_inlined: false,
                    key_length: VarElemLen,
                    is_key_integer: false,
                    is_key_unsigned: false,
                }
            }
        }
        mysql::TypeBit => {
            // bit type is always unsigned
            KeyProp {
                can_be_inlined: false,
                key_length: 8,
                is_key_integer: true,
                is_key_unsigned: true,
            }
        }
        _ => KeyProp {
            can_be_inlined: false,
            key_length: get_fixed_len_pub(tp),
            is_key_integer: false,
            is_key_unsigned: false,
        },
    }
}

/// Builds a [`JoinTableMeta`] matching Go `newTableMeta` (`join_table_meta.go:176-352`).
///
/// `output_columns == None` corresponds to Go's `outputColumns == nil` (all build columns saved);
/// `output_columns == Some(&[])` corresponds to Go's non-nil empty `[]int{}` (0 output columns).
// go: newTableMeta L1
pub fn new_table_meta(
    build_key_index: &[usize],
    build_types: &[FieldType],
    build_key_types: &[FieldType],
    probe_key_types: &[FieldType],
    columns_used_by_other_condition: &[usize],
    output_columns: Option<&[usize]>,
    need_used_flag: bool,
) -> JoinTableMeta {
    let mut is_fixed_length = true;
    let mut row_length: usize = 0;
    let total_column_number = build_types.len();

    let mut columns_need_to_be_saved: HashSet<usize> = HashSet::with_capacity(build_types.len());
    let mut update_meta = |index: usize| {
        if columns_need_to_be_saved.insert(index) {
            let length = get_fixed_len_pub(&build_types[index]);
            if length == VarElemLen {
                is_fixed_length = false;
            } else {
                row_length += length as usize;
            }
        }
    };

    match output_columns {
        None => {
            // outputColumns = nil means all columns are needed
            for index in 0..build_types.len() {
                update_meta(index);
            }
        }
        Some(out_cols) => {
            for &index in out_cols {
                update_meta(index);
            }
            for &index in columns_used_by_other_condition {
                update_meta(index);
            }
        }
    }

    let mut is_join_keys_fixed_length = true;
    let mut join_keys_length: isize = 0;
    let mut is_join_keys_inlined = true;
    let mut key_index_map: HashSet<usize> = HashSet::with_capacity(build_key_index.len());
    let mut serialize_modes: Vec<SerializeMode> = Vec::with_capacity(build_key_index.len());
    let mut is_all_key_integer = true;
    let mut var_length_key_number = 0usize;

    for (index, &key_index) in build_key_index.iter().enumerate() {
        let key_type = &build_key_types[index];
        let prop = get_key_prop(key_type);
        if prop.key_length != VarElemLen {
            join_keys_length += prop.key_length;
        } else {
            is_join_keys_fixed_length = false;
            var_length_key_number += 1;
        }
        if !prop.can_be_inlined {
            is_join_keys_inlined = false;
        }
        if prop.is_key_integer {
            let build_unsigned = prop.is_key_unsigned;
            let probe_key_prop = get_key_prop(&probe_key_types[index]);
            if !probe_key_prop.is_key_integer {
                panic!("build key is integer but probe key is not integer, should not happens");
            }
            let probe_unsigned = probe_key_prop.is_key_unsigned;
            if build_unsigned != probe_unsigned {
                serialize_modes.push(NeedSignFlag);
                is_join_keys_inlined = false;
                if is_join_keys_fixed_length {
                    // an extra sign flag is needed in this case
                    join_keys_length += 1;
                }
            } else {
                serialize_modes.push(Normal);
            }
        } else {
            is_all_key_integer = false;
            if prop.key_length == VarElemLen {
                // keep var column by default for var length column
                serialize_modes.push(KeepVarColumnLength);
            } else {
                serialize_modes.push(Normal);
            }
        }
        key_index_map.insert(key_index);
    }

    if !is_join_keys_fixed_length {
        join_keys_length = -1;
    }
    if build_key_index.len() != key_index_map.len() {
        // has duplicated key, cannot be inlined
        is_join_keys_inlined = false;
    }
    if !is_join_keys_inlined {
        if var_length_key_number == 1 {
            // if key is not inlined and there is only one var-length key, no need to record var length
            for mode in &mut serialize_modes {
                if *mode == KeepVarColumnLength {
                    *mode = Normal;
                }
            }
        }
    } else {
        for &index in build_key_index {
            update_meta(index);
        }
    }

    if !is_fixed_length {
        row_length = 0;
    }

    // Construct the column order
    let saved_count = columns_need_to_be_saved.len();
    let mut row_columns_order: Vec<usize> = Vec::with_capacity(saved_count);
    let mut columns_size: Vec<isize> = Vec::with_capacity(saved_count);
    let mut used_column_map: HashSet<usize> = HashSet::with_capacity(saved_count);

    let mut update_column_order = |index: usize| -> usize {
        if used_column_map.insert(index) {
            row_columns_order.push(index);
            columns_size.push(get_fixed_len_pub(&build_types[index]));
        }
        used_column_map.len()
    };

    if is_join_keys_inlined {
        for &index in build_key_index {
            update_column_order(index);
        }
    }
    let mut column_count_needed_for_other_condition = 0usize;
    if !columns_used_by_other_condition.is_empty() {
        for &index in columns_used_by_other_condition {
            column_count_needed_for_other_condition = update_column_order(index);
        }
    }
    match output_columns {
        None => {
            for index in 0..build_types.len() {
                update_column_order(index);
            }
        }
        Some(out_cols) => {
            for &index in out_cols {
                update_column_order(index);
            }
        }
    }

    let key_mode =
        if is_all_key_integer && build_key_index.len() == 1 && serialize_modes[0] != NeedSignFlag {
            KeyMode::OneInt64
        } else if is_join_keys_fixed_length {
            KeyMode::FixedSerializedKey
        } else {
            KeyMode::VariableSerializedKey
        };

    let (col_offset_in_null_map, null_map_length) = if need_used_flag {
        // 4-byte alignment matching Go's atomic uint32 nullMap layout
        (1, (saved_count + 1).div_ceil(32) * 4)
    } else {
        (0, saved_count.div_ceil(8))
    };

    let mut row_data_offset: isize = -1;
    if is_join_keys_inlined {
        if is_join_keys_fixed_length {
            row_data_offset = (SIZE_OF_NEXT_PTR + null_map_length) as isize;
        } else {
            row_data_offset = (SIZE_OF_NEXT_PTR + null_map_length + SIZE_OF_LENGTH_FIELD) as isize;
        }
    } else if is_join_keys_fixed_length {
        row_data_offset = (SIZE_OF_NEXT_PTR + null_map_length) as isize + join_keys_length;
    }

    let fake_key_byte = if is_join_keys_fixed_length && !is_join_keys_inlined {
        vec![0u8; join_keys_length as usize]
    } else {
        Vec::new()
    };

    // Constant full-row byte stride exists iff BOTH saved columns AND join keys are fixed-length.
    let fixed_row_stride = if is_fixed_length && is_join_keys_fixed_length {
        debug_assert!(row_data_offset >= 0);
        let unaligned = row_data_offset as usize + row_length;
        Some(unaligned.next_multiple_of(8))
    } else {
        None
    };

    JoinTableMeta {
        is_fixed_length,
        row_length,
        is_join_keys_fixed_length,
        join_keys_length,
        is_join_keys_inlined,
        null_map_length,
        row_columns_order,
        columns_size,
        serialize_modes,
        column_count_needed_for_other_condition,
        total_column_number,
        col_offset_in_null_map,
        key_mode,
        row_data_offset,
        fake_key_byte,
        need_used_flag,
        fixed_row_stride,
    }
}
