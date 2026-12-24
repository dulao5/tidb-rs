//! Unit tests for Hash Join v2 Slice S1 (`tagged_ptr`, `join_table_meta`, `join_row_table`,
//! `row_table_builder`, `hash_table_v2`, `hash_join_v2_core`; spec
//! `specs/D12.6-hash-join/v2-spec.md` §4.3, §4.5, §9.2).
//!
//! Ports all five Go S1 test files (`tagged_ptr_test.go`, `join_table_meta_test.go`,
//! `join_row_table_test.go`, `row_table_builder_test.go`, `hash_table_v2_test.go`) plus
//! Rust-specific tests for fixed-stride invariants, spilled/empty 32-slot `SubTable` allocation,
//! `TrackedAlloc` accounting/zeroing, `used` bitmap isolation, and the B4 `RowRef` chain-lookup
//! micro-benchmark.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Instant;

use tidb_base::mysql;
use tidb_chunk::chunk::{Chunk, new_chunk_with_capacity};
use tidb_codec::codec::{KeepVarColumnLength, NeedSignFlag, Normal, SerializeMode};
use tidb_expression::eval::RpnState;
use tidb_expression::expression::EvalState;
use tidb_expression::scalar_function::{ast_func as ast, new_function};
use tidb_expression::{Column, Constant, Expr, ExprRef};
use tidb_memory::TrackedAlloc;
use tidb_memory::sqlkiller::SqlKiller;
use tidb_memory::tracker::new_tracker;
use tidb_parser::types::FieldType;
use tidb_types::MyDecimal;
use tidb_types::datum::new_int_datum;
use tidb_types::enum_type::Enum;
use tidb_types::field_type::new_field_type;
use tidb_types::json::parse_binary_json_from_string;
use tidb_types::set_type::Set;
use tidb_types::time::{Duration, from_date, new_time};

use super::hash_join_v2_core::{
    HashTableContext, check_balance, create_build_task_list, setup_partition_info,
};
use super::hash_table_v2::{
    HashTableV2, MINIMAL_HASH_TABLE_LEN, SubTable, new_join_hash_table_for_test, new_sub_table,
};
use super::join_row_table::{
    MAX_ROW_TABLE_SEGMENT_BYTE_SIZE, MAX_ROW_TABLE_SEGMENT_SIZE, RowTable, RowTableSegment,
    SIZE_OF_LENGTH_FIELD, SIZE_OF_NEXT_PTR, get_next_row_address, new_row_table,
};
use super::join_table_meta::{JoinTableMeta, KeyMode, new_table_meta};
use super::row_table_builder::create_row_table_builder;
use super::tagged_ptr::{
    MAX_TAGGED_BITS, MAX_TAGGED_MASK, RowRef, TagPtrHelper, get_tagged_bits_from_uintptr,
};
use crate::adapter::tests::MockSession;
use crate::glue::SessionContext;

/// Simple deterministic PRNG (xorshift64*) for reproducible random chunks without external crates.
struct Rng64(u64);

impl Rng64 {
    fn new(seed: u64) -> Self {
        Self(seed.max(1))
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    fn next_usize(&mut self, bound: usize) -> usize {
        (self.next_u64() as usize) % bound
    }
}

fn ft(tp: u8) -> FieldType {
    new_field_type(tp)
}

fn ft_flag(tp: u8, flag: usize) -> FieldType {
    let mut t = new_field_type(tp);
    t.add_flag(flag);
    t
}

fn to_nullable_types(types: &[FieldType]) -> Vec<FieldType> {
    types
        .iter()
        .map(|t| {
            let mut c = t.clone();
            c.del_flag(mysql::NotNullFlag);
            c
        })
        .collect()
}

/// Generates a deterministic random chunk with all requested field types (including ~10% NULLs for
/// nullable columns).
fn gen_random_chunk(types: &[FieldType], rows: usize, seed: u64) -> Chunk {
    let mut rng = Rng64::new(seed);
    let mut chk = new_chunk_with_capacity(types, rows.max(1));
    for r in 0..rows {
        for (c, tp) in types.iter().enumerate() {
            let nullable = !mysql::has_not_null_flag(tp.get_flag());
            if nullable && rng.next_usize(10) == 0 {
                chk.append_null(c);
                continue;
            }
            match tp.get_type() {
                mysql::TypeTiny => {
                    let v = (rng.next_u64() % 200) as i64 - 100;
                    chk.append_int64(c, v);
                }
                mysql::TypeYear => {
                    let v = 1970 + (rng.next_u64() % 100) as i64;
                    chk.append_int64(c, v);
                }
                mysql::TypeLonglong => {
                    if mysql::has_unsigned_flag(tp.get_flag()) {
                        chk.append_uint64(c, rng.next_u64() % 50_000);
                    } else {
                        let v = (rng.next_u64() % 50_000) as i64 - 10_000;
                        chk.append_int64(c, v);
                    }
                }
                mysql::TypeDuration => {
                    let secs = (rng.next_u64() % 86_400) as i64;
                    chk.append_duration(
                        c,
                        Duration {
                            duration: secs * 1_000_000_000,
                            fsp: 0,
                        },
                    );
                }
                mysql::TypeEnum => {
                    let val = (rng.next_u64() % 3) + 1;
                    let name = match val {
                        1 => b"a".to_vec(),
                        2 => b"b".to_vec(),
                        _ => b"c".to_vec(),
                    };
                    chk.append_enum(c, &Enum { name, value: val });
                }
                mysql::TypeSet => {
                    let val = (rng.next_u64() % 3) + 1;
                    let name = match val {
                        1 => b"x".to_vec(),
                        2 => b"y".to_vec(),
                        _ => b"x,y".to_vec(),
                    };
                    chk.append_set(c, &Set { name, value: val });
                }
                mysql::TypeBit => {
                    let b = [(rng.next_u64() & 0xff) as u8];
                    chk.append_bytes(c, &b);
                }
                mysql::TypeJSON => {
                    let j =
                        parse_binary_json_from_string(format!("{}", r % 100).as_bytes()).unwrap();
                    chk.append_json(c, &j);
                }
                mysql::TypeFloat => {
                    let f = ((rng.next_u64() % 10_000) as f32) / 10.0 - 500.0;
                    chk.append_float32(c, f);
                }
                mysql::TypeDouble => {
                    let f = ((rng.next_u64() % 100_000) as f64) / 100.0 - 500.0;
                    chk.append_float64(c, f);
                }
                mysql::TypeVarString | mysql::TypeVarchar | mysql::TypeString => {
                    let len = (rng.next_u64() % 16) as usize;
                    let s: Vec<u8> = (0..len)
                        .map(|_| b'a' + (rng.next_u64() % 26) as u8)
                        .collect();
                    chk.append_string(c, &s);
                }
                mysql::TypeBlob => {
                    let len = (rng.next_u64() % 16) as usize;
                    let b: Vec<u8> = (0..len).map(|_| (rng.next_u64() & 0xff) as u8).collect();
                    chk.append_bytes(c, &b);
                }
                mysql::TypeDatetime | mysql::TypeTimestamp | mysql::TypeDate => {
                    let day = 1 + (rng.next_u64() % 28) as isize;
                    let core = from_date(2024, 6, day, 0, 0, 0, 0);
                    let t = new_time(core, tp.get_type(), 0);
                    chk.append_time(c, t);
                }
                mysql::TypeNewDecimal => {
                    let mut d = MyDecimal::default();
                    d.from_int((rng.next_u64() % 100_000) as i64 - 50_000);
                    chk.append_my_decimal(c, &d);
                }
                other => panic!("unsupported test type {other}"),
            }
        }
    }
    chk
}

fn create_simple_filter(sctx: &MockSession) -> Vec<ExprRef> {
    let int_tp = ft(mysql::TypeLonglong);
    let col0 = Expr::Column(Column {
        index: 0,
        ret_type: Arc::new(int_tp.clone()),
        ..Column::default()
    })
    .into_ref();
    let c = Expr::Constant(Constant::new(new_int_datum(10_000), int_tp)).into_ref();
    let sf = new_function(
        &*sctx.get_expr_ctx(),
        ast::GT,
        ft(mysql::TypeTiny),
        vec![col0, c],
    )
    .expect("create simple filter");
    vec![sf]
}

fn create_impossible_filter(sctx: &MockSession) -> Vec<ExprRef> {
    let int_tp = ft(mysql::TypeLonglong);
    let col0 = Expr::Column(Column {
        index: 0,
        ret_type: Arc::new(int_tp.clone()),
        ..Column::default()
    })
    .into_ref();
    let gt = new_function(
        &*sctx.get_expr_ctx(),
        ast::GT,
        ft(mysql::TypeTiny),
        vec![
            Arc::clone(&col0),
            Expr::Constant(Constant::new(new_int_datum(10_000), int_tp.clone())).into_ref(),
        ],
    )
    .unwrap();
    let lt = new_function(
        &*sctx.get_expr_ctx(),
        ast::LT,
        ft(mysql::TypeTiny),
        vec![
            col0,
            Expr::Constant(Constant::new(new_int_datum(5_000), int_tp)).into_ref(),
        ],
    )
    .unwrap();
    vec![gt, lt]
}

/// Checks every row in every segment is 8-byte aligned and matches `meta.row_stride()` when fixed.
fn check_row_location_alignment_and_stride(row_tables: &[Option<RowTable>], meta: &JoinTableMeta) {
    let stride = meta.row_stride();
    for rt in row_tables.iter().flatten() {
        for seg in &rt.segments {
            assert_eq!(seg.raw_data.len() % 8, 0, "raw_data must be 8-byte aligned");
            for (idx, &off) in seg.row_start_offset.iter().enumerate() {
                assert_eq!(off % 8, 0, "row offset must be 8-byte aligned");
                if let Some(s) = stride {
                    assert_eq!(
                        off as usize,
                        idx * s,
                        "fixed-stride offset mismatch at row {idx} (stride={s})"
                    );
                }
            }
        }
    }
}

/// Decodes saved columns directly from `row_bytes` according to `meta` and compares every column
/// against the expected chunk row `expected_logical_idx`.
fn verify_decoded_row_columns(
    meta: &JoinTableMeta,
    row_bytes: &[u8],
    chk: &Chunk,
    expected_logical_idx: usize,
) {
    let expected_row = chk.get_row(expected_logical_idx);
    let mut cursor = meta.advance_to_row_data(row_bytes);
    for (slot_idx, &orig_col_idx) in meta.row_columns_order.iter().enumerate() {
        let is_null = meta.is_column_null(row_bytes, slot_idx);
        assert_eq!(
            expected_row.is_null(orig_col_idx),
            is_null,
            "null mismatch at slot {slot_idx} (orig col {orig_col_idx}) row {expected_logical_idx}"
        );
        let col_size = meta.columns_size[slot_idx];
        let raw_slice = if col_size > 0 {
            let len = col_size as usize;
            let s = &row_bytes[cursor..cursor + len];
            cursor += len;
            s
        } else {
            let len = u64::from_le_bytes(
                row_bytes[cursor..cursor + SIZE_OF_LENGTH_FIELD]
                    .try_into()
                    .unwrap(),
            ) as usize;
            cursor += SIZE_OF_LENGTH_FIELD;
            let s = &row_bytes[cursor..cursor + len];
            cursor += len;
            s
        };
        if !is_null {
            assert_eq!(
                expected_row.get_raw(orig_col_idx),
                raw_slice,
                "raw bytes mismatch at slot {slot_idx} (orig col {orig_col_idx}) row {expected_logical_idx}"
            );
        }
    }
}

// ================================================================================================
// 1. tagged_ptr_test.go parity
// ================================================================================================

#[test]
fn test_tagged_bits() {
    let mut p: usize = 0;
    for i in 0..=64usize {
        let tagged_bits = get_tagged_bits_from_uintptr(p);
        let expected = ((64 - i) as u8).min(MAX_TAGGED_BITS);
        assert_eq!(expected, tagged_bits, "i={i}");
        p = p.wrapping_shl(1) | 1;
    }
}

#[test]
fn test_tag_helper_init() {
    let mut mask = !MAX_TAGGED_MASK;
    for tagged_bits in (0..=MAX_TAGGED_BITS).rev() {
        let mut helper = TagPtrHelper::default();
        helper.init(tagged_bits);
        assert_eq!(mask, helper.tagged_mask, "tagged_bits={tagged_bits}");
        mask = mask.wrapping_shl(1);
    }
}

#[test]
fn test_tag_helper_row_ref() {
    let helper = TagPtrHelper::new_default();
    assert_eq!(helper.tagged_mask, !MAX_TAGGED_MASK);
    assert!(RowRef::NIL.is_nil());
    assert_eq!(RowRef::NIL.location(), None);

    let tagged_value = 0x12_3456u64 << (64 - MAX_TAGGED_BITS);
    assert_eq!(helper.get_tagged_value(tagged_value), tagged_value);

    let locs = [(0usize, 0usize), (0, 1023), (17, 512), (100_000, 1023)];
    for &(seg_idx, row_idx) in &locs {
        let r = RowRef::from_location(seg_idx, row_idx);
        assert!(!r.is_nil());
        assert_eq!(r.location(), Some((seg_idx, row_idx)));
        let tagged = helper.to_tagged_ptr(tagged_value, r);
        assert_eq!(helper.get_tagged_value(tagged.as_u64()), tagged_value);
        assert_eq!(helper.to_row_location(tagged), Some((seg_idx, row_idx)));
        assert_eq!(tagged.untagged(), r);
    }
}

// ================================================================================================
// 2. join_table_meta_test.go parity
// ================================================================================================

#[test]
fn test_join_table_meta_key_mode() {
    let tiny_tp = ft(mysql::TypeTiny);
    let int_tp = ft(mysql::TypeLonglong);
    let uint_tp = ft_flag(mysql::TypeLonglong, mysql::UnsignedFlag);
    let year_tp = ft(mysql::TypeYear);
    let duration_tp = ft(mysql::TypeDuration);
    let enum_tp = ft(mysql::TypeEnum);
    let enum_int_tp = ft_flag(mysql::TypeEnum, mysql::EnumSetAsIntFlag);
    let set_tp = ft(mysql::TypeSet);
    let bit_tp = ft(mysql::TypeBit);
    let json_tp = ft(mysql::TypeJSON);
    let float_tp = ft(mysql::TypeFloat);
    let double_tp = ft(mysql::TypeDouble);
    let string_tp = ft(mysql::TypeVarString);
    let date_tp = ft(mysql::TypeDatetime);
    let decimal_tp = ft(mysql::TypeNewDecimal);

    type KeyModeCase = (
        Vec<usize>,
        Vec<FieldType>,
        Vec<FieldType>,
        Vec<FieldType>,
        KeyMode,
    );
    let cases: Vec<KeyModeCase> = vec![
        // OneInt64 for basic fixed size integer-like types
        (
            vec![0],
            vec![tiny_tp.clone()],
            vec![tiny_tp.clone()],
            vec![tiny_tp],
            KeyMode::OneInt64,
        ),
        (
            vec![0],
            vec![year_tp.clone()],
            vec![year_tp.clone()],
            vec![year_tp],
            KeyMode::OneInt64,
        ),
        (
            vec![0],
            vec![duration_tp.clone()],
            vec![duration_tp.clone()],
            vec![duration_tp],
            KeyMode::OneInt64,
        ),
        (
            vec![0],
            vec![bit_tp.clone()],
            vec![bit_tp.clone()],
            vec![bit_tp],
            KeyMode::OneInt64,
        ),
        (
            vec![0],
            vec![int_tp.clone()],
            vec![int_tp.clone()],
            vec![int_tp.clone()],
            KeyMode::OneInt64,
        ),
        (
            vec![0],
            vec![uint_tp.clone()],
            vec![uint_tp.clone()],
            vec![uint_tp.clone()],
            KeyMode::OneInt64,
        ),
        (
            vec![0],
            vec![date_tp.clone()],
            vec![date_tp.clone()],
            vec![date_tp.clone()],
            KeyMode::OneInt64,
        ),
        (
            vec![0],
            vec![enum_int_tp.clone()],
            vec![enum_int_tp.clone()],
            vec![enum_int_tp],
            KeyMode::OneInt64,
        ),
        // FixedSerializedKey for signed/unsigned mismatch
        (
            vec![0],
            vec![int_tp.clone()],
            vec![int_tp.clone()],
            vec![uint_tp.clone()],
            KeyMode::FixedSerializedKey,
        ),
        (
            vec![0],
            vec![uint_tp.clone()],
            vec![uint_tp],
            vec![int_tp.clone()],
            KeyMode::FixedSerializedKey,
        ),
        // FixedSerializedKey for float/double
        (
            vec![0],
            vec![float_tp.clone()],
            vec![float_tp.clone()],
            vec![float_tp],
            KeyMode::FixedSerializedKey,
        ),
        (
            vec![0],
            vec![double_tp.clone()],
            vec![double_tp.clone()],
            vec![double_tp],
            KeyMode::FixedSerializedKey,
        ),
        // FixedSerializedKey for multiple fixed-size join keys
        (
            vec![0, 1],
            vec![date_tp.clone(), int_tp.clone()],
            vec![date_tp.clone(), int_tp.clone()],
            vec![date_tp, int_tp.clone()],
            KeyMode::FixedSerializedKey,
        ),
        (
            vec![0, 1],
            vec![int_tp.clone(), int_tp.clone()],
            vec![int_tp.clone(), int_tp.clone()],
            vec![int_tp.clone(), int_tp.clone()],
            KeyMode::FixedSerializedKey,
        ),
        // VariableSerializedKey for decimal / string-like types
        (
            vec![0],
            vec![decimal_tp.clone()],
            vec![decimal_tp.clone()],
            vec![decimal_tp],
            KeyMode::VariableSerializedKey,
        ),
        (
            vec![0],
            vec![enum_tp.clone()],
            vec![enum_tp.clone()],
            vec![enum_tp],
            KeyMode::VariableSerializedKey,
        ),
        (
            vec![0],
            vec![set_tp.clone()],
            vec![set_tp.clone()],
            vec![set_tp],
            KeyMode::VariableSerializedKey,
        ),
        (
            vec![0],
            vec![json_tp.clone()],
            vec![json_tp.clone()],
            vec![json_tp],
            KeyMode::VariableSerializedKey,
        ),
        (
            vec![0],
            vec![string_tp.clone()],
            vec![string_tp.clone()],
            vec![string_tp.clone()],
            KeyMode::VariableSerializedKey,
        ),
        (
            vec![0, 1],
            vec![int_tp.clone(), string_tp.clone()],
            vec![int_tp.clone(), string_tp.clone()],
            vec![int_tp, string_tp],
            KeyMode::VariableSerializedKey,
        ),
    ];

    for (idx, (key_idx, build_tps, build_key_tps, probe_key_tps, expected)) in
        cases.iter().enumerate()
    {
        let meta = new_table_meta(
            key_idx,
            build_tps,
            build_key_tps,
            probe_key_tps,
            &[],
            Some(&[]),
            false,
        );
        assert_eq!(meta.key_mode, *expected, "case {idx}");
    }
}

#[test]
fn test_join_table_meta_key_inlined_and_fixed() {
    let tiny_tp = ft(mysql::TypeTiny);
    let int_tp = ft(mysql::TypeLonglong);
    let uint_tp = ft_flag(mysql::TypeLonglong, mysql::UnsignedFlag);
    let year_tp = ft(mysql::TypeYear);
    let duration_tp = ft(mysql::TypeDuration);
    let enum_tp = ft(mysql::TypeEnum);
    let enum_int_tp = ft_flag(mysql::TypeEnum, mysql::EnumSetAsIntFlag);
    let set_tp = ft(mysql::TypeSet);
    let bit_tp = ft(mysql::TypeBit);
    let json_tp = ft(mysql::TypeJSON);
    let float_tp = ft(mysql::TypeFloat);
    let double_tp = ft(mysql::TypeDouble);
    let string_tp = ft(mysql::TypeVarString);
    let blob_tp = ft(mysql::TypeBlob);
    let date_tp = ft(mysql::TypeDatetime);
    let decimal_tp = ft(mysql::TypeNewDecimal);

    struct Case {
        key_idx: Vec<usize>,
        build_tps: Vec<FieldType>,
        build_key_tps: Vec<FieldType>,
        probe_key_tps: Vec<FieldType>,
        inlined: bool,
        fixed: bool,
        key_len: isize,
    }

    let cases = vec![
        Case {
            key_idx: vec![0],
            build_tps: vec![tiny_tp.clone()],
            build_key_tps: vec![tiny_tp.clone()],
            probe_key_tps: vec![tiny_tp],
            inlined: true,
            fixed: true,
            key_len: 8,
        },
        Case {
            key_idx: vec![0],
            build_tps: vec![int_tp.clone()],
            build_key_tps: vec![int_tp.clone()],
            probe_key_tps: vec![int_tp.clone()],
            inlined: true,
            fixed: true,
            key_len: 8,
        },
        Case {
            key_idx: vec![0],
            build_tps: vec![uint_tp.clone()],
            build_key_tps: vec![uint_tp.clone()],
            probe_key_tps: vec![uint_tp.clone()],
            inlined: true,
            fixed: true,
            key_len: 8,
        },
        Case {
            key_idx: vec![0],
            build_tps: vec![year_tp.clone()],
            build_key_tps: vec![year_tp.clone()],
            probe_key_tps: vec![year_tp],
            inlined: true,
            fixed: true,
            key_len: 8,
        },
        Case {
            key_idx: vec![0],
            build_tps: vec![duration_tp.clone()],
            build_key_tps: vec![duration_tp.clone()],
            probe_key_tps: vec![duration_tp.clone()],
            inlined: true,
            fixed: true,
            key_len: 8,
        },
        Case {
            key_idx: vec![0, 1],
            build_tps: vec![int_tp.clone(), duration_tp.clone()],
            build_key_tps: vec![int_tp.clone(), duration_tp.clone()],
            probe_key_tps: vec![int_tp.clone(), duration_tp],
            inlined: true,
            fixed: true,
            key_len: 16,
        },
        Case {
            key_idx: vec![0],
            build_tps: vec![blob_tp.clone()],
            build_key_tps: vec![blob_tp.clone()],
            probe_key_tps: vec![blob_tp.clone()],
            inlined: true,
            fixed: false,
            key_len: -1,
        },
        Case {
            key_idx: vec![0, 1],
            build_tps: vec![blob_tp.clone(), int_tp.clone()],
            build_key_tps: vec![blob_tp.clone(), int_tp.clone()],
            probe_key_tps: vec![blob_tp, int_tp.clone()],
            inlined: true,
            fixed: false,
            key_len: -1,
        },
        Case {
            key_idx: vec![0],
            build_tps: vec![uint_tp.clone()],
            build_key_tps: vec![uint_tp],
            probe_key_tps: vec![int_tp.clone()],
            inlined: false,
            fixed: true,
            key_len: 9,
        },
        Case {
            key_idx: vec![0],
            build_tps: vec![enum_int_tp.clone()],
            build_key_tps: vec![enum_int_tp.clone()],
            probe_key_tps: vec![enum_int_tp],
            inlined: false,
            fixed: true,
            key_len: 8,
        },
        Case {
            key_idx: vec![0],
            build_tps: vec![double_tp.clone()],
            build_key_tps: vec![double_tp.clone()],
            probe_key_tps: vec![double_tp],
            inlined: false,
            fixed: true,
            key_len: 8,
        },
        Case {
            key_idx: vec![0],
            build_tps: vec![float_tp.clone()],
            build_key_tps: vec![float_tp.clone()],
            probe_key_tps: vec![float_tp],
            inlined: false,
            fixed: true,
            key_len: 8,
        },
        Case {
            key_idx: vec![0],
            build_tps: vec![date_tp.clone()],
            build_key_tps: vec![date_tp.clone()],
            probe_key_tps: vec![date_tp],
            inlined: false,
            fixed: true,
            key_len: 8,
        },
        Case {
            key_idx: vec![0],
            build_tps: vec![bit_tp.clone()],
            build_key_tps: vec![bit_tp.clone()],
            probe_key_tps: vec![bit_tp.clone()],
            inlined: false,
            fixed: true,
            key_len: 8,
        },
        Case {
            key_idx: vec![0, 1],
            build_tps: vec![bit_tp.clone(), int_tp.clone()],
            build_key_tps: vec![bit_tp.clone(), int_tp.clone()],
            probe_key_tps: vec![bit_tp, int_tp.clone()],
            inlined: false,
            fixed: true,
            key_len: 16,
        },
        Case {
            key_idx: vec![0],
            build_tps: vec![decimal_tp.clone()],
            build_key_tps: vec![decimal_tp.clone()],
            probe_key_tps: vec![decimal_tp.clone()],
            inlined: false,
            fixed: false,
            key_len: -1,
        },
        Case {
            key_idx: vec![0],
            build_tps: vec![enum_tp.clone()],
            build_key_tps: vec![enum_tp.clone()],
            probe_key_tps: vec![enum_tp.clone()],
            inlined: false,
            fixed: false,
            key_len: -1,
        },
        Case {
            key_idx: vec![0],
            build_tps: vec![set_tp.clone()],
            build_key_tps: vec![set_tp.clone()],
            probe_key_tps: vec![set_tp],
            inlined: false,
            fixed: false,
            key_len: -1,
        },
        Case {
            key_idx: vec![0],
            build_tps: vec![string_tp.clone()],
            build_key_tps: vec![string_tp.clone()],
            probe_key_tps: vec![string_tp],
            inlined: false,
            fixed: false,
            key_len: -1,
        },
        Case {
            key_idx: vec![0],
            build_tps: vec![json_tp.clone()],
            build_key_tps: vec![json_tp.clone()],
            probe_key_tps: vec![json_tp],
            inlined: false,
            fixed: false,
            key_len: -1,
        },
        Case {
            key_idx: vec![0, 1],
            build_tps: vec![decimal_tp.clone(), int_tp.clone()],
            build_key_tps: vec![decimal_tp.clone(), int_tp.clone()],
            probe_key_tps: vec![decimal_tp.clone(), int_tp.clone()],
            inlined: false,
            fixed: false,
            key_len: -1,
        },
        Case {
            key_idx: vec![0, 1],
            build_tps: vec![enum_tp.clone(), int_tp.clone()],
            build_key_tps: vec![enum_tp.clone(), int_tp.clone()],
            probe_key_tps: vec![enum_tp.clone(), int_tp],
            inlined: false,
            fixed: false,
            key_len: -1,
        },
        Case {
            key_idx: vec![0, 1],
            build_tps: vec![enum_tp.clone(), decimal_tp.clone()],
            build_key_tps: vec![enum_tp.clone(), decimal_tp.clone()],
            probe_key_tps: vec![enum_tp, decimal_tp],
            inlined: false,
            fixed: false,
            key_len: -1,
        },
    ];

    for (idx, c) in cases.iter().enumerate() {
        let meta = new_table_meta(
            &c.key_idx,
            &c.build_tps,
            &c.build_key_tps,
            &c.probe_key_tps,
            &[],
            Some(&[]),
            false,
        );
        assert_eq!(meta.is_join_keys_inlined, c.inlined, "case {idx}");
        assert_eq!(meta.is_join_keys_fixed_length, c.fixed, "case {idx}");
        assert_eq!(meta.join_keys_length, c.key_len, "case {idx}");
        // row_stride must be None whenever join keys are variable-length, even if output_columns=[]
        // leaves is_fixed_length == true.
        if !c.fixed {
            assert_eq!(
                meta.row_stride(),
                None,
                "case {idx} must not have fixed stride"
            );
        } else if meta.is_fixed_length {
            assert!(
                meta.row_stride().is_some(),
                "case {idx} should have fixed stride"
            );
        }
    }
}

#[test]
fn test_read_null_map_thread_safe() {
    let tiny_tp = ft(mysql::TypeTiny);
    let with_used = new_table_meta(
        &[0],
        std::slice::from_ref(&tiny_tp),
        std::slice::from_ref(&tiny_tp),
        std::slice::from_ref(&tiny_tp),
        &[],
        Some(&[]),
        true,
    );
    for col in 0..100 {
        assert_eq!(col >= 31, with_used.is_read_null_map_thread_safe(col));
    }
    let without_used = new_table_meta(
        &[0],
        std::slice::from_ref(&tiny_tp),
        std::slice::from_ref(&tiny_tp),
        std::slice::from_ref(&tiny_tp),
        &[],
        Some(&[]),
        false,
    );
    for col in 0..100 {
        assert!(without_used.is_read_null_map_thread_safe(col));
    }
}

#[test]
fn test_join_table_meta_serialized_mode() {
    let int_tp = ft(mysql::TypeLonglong);
    let uint_tp = ft_flag(mysql::TypeLonglong, mysql::UnsignedFlag);
    let string_tp = ft(mysql::TypeVarString);
    let blob_tp = ft(mysql::TypeBlob);
    let decimal_tp = ft(mysql::TypeNewDecimal);
    let enum_tp = ft(mysql::TypeEnum);
    let enum_int_tp = ft_flag(mysql::TypeEnum, mysql::EnumSetAsIntFlag);
    let set_tp = ft(mysql::TypeSet);
    let json_tp = ft(mysql::TypeJSON);

    type ModeCase = (
        Vec<usize>,
        Vec<FieldType>,
        Vec<FieldType>,
        Vec<FieldType>,
        Vec<SerializeMode>,
    );
    let cases: Vec<ModeCase> = vec![
        (
            vec![0, 1],
            vec![decimal_tp.clone(), int_tp.clone()],
            vec![decimal_tp.clone(), int_tp.clone()],
            vec![decimal_tp.clone(), int_tp.clone()],
            vec![Normal, Normal],
        ),
        (
            vec![0, 1],
            vec![uint_tp.clone(), int_tp.clone()],
            vec![uint_tp.clone(), int_tp.clone()],
            vec![int_tp.clone(), int_tp.clone()],
            vec![NeedSignFlag, Normal],
        ),
        (
            vec![0],
            vec![uint_tp.clone()],
            vec![uint_tp.clone()],
            vec![int_tp.clone()],
            vec![NeedSignFlag],
        ),
        (
            vec![0, 1],
            vec![int_tp.clone(), blob_tp.clone()],
            vec![int_tp.clone(), blob_tp.clone()],
            vec![int_tp.clone(), blob_tp.clone()],
            vec![Normal, KeepVarColumnLength],
        ),
        (
            vec![0],
            vec![blob_tp.clone()],
            vec![blob_tp.clone()],
            vec![blob_tp.clone()],
            vec![KeepVarColumnLength],
        ),
        // blob is not inlined because of NeedSignFlag on col 0 -> single var col downgrades to Normal
        (
            vec![0, 1],
            vec![int_tp.clone(), blob_tp.clone()],
            vec![int_tp.clone(), blob_tp.clone()],
            vec![uint_tp, blob_tp.clone()],
            vec![NeedSignFlag, Normal],
        ),
        (
            vec![0, 1],
            vec![string_tp.clone(), blob_tp.clone()],
            vec![string_tp.clone(), blob_tp.clone()],
            vec![string_tp.clone(), blob_tp],
            vec![KeepVarColumnLength, KeepVarColumnLength],
        ),
        (
            vec![0, 1],
            vec![string_tp.clone(), decimal_tp.clone()],
            vec![string_tp.clone(), decimal_tp.clone()],
            vec![string_tp, decimal_tp.clone()],
            vec![KeepVarColumnLength, KeepVarColumnLength],
        ),
        (
            vec![0, 1, 2, 3],
            vec![
                set_tp.clone(),
                json_tp.clone(),
                decimal_tp.clone(),
                enum_tp.clone(),
            ],
            vec![
                set_tp.clone(),
                json_tp.clone(),
                decimal_tp.clone(),
                enum_tp.clone(),
            ],
            vec![
                set_tp.clone(),
                json_tp.clone(),
                decimal_tp.clone(),
                enum_tp.clone(),
            ],
            vec![
                KeepVarColumnLength,
                KeepVarColumnLength,
                KeepVarColumnLength,
                KeepVarColumnLength,
            ],
        ),
        (
            vec![0, 1, 2],
            vec![set_tp.clone(), json_tp.clone(), decimal_tp.clone()],
            vec![set_tp.clone(), json_tp.clone(), decimal_tp.clone()],
            vec![set_tp.clone(), json_tp.clone(), decimal_tp.clone()],
            vec![
                KeepVarColumnLength,
                KeepVarColumnLength,
                KeepVarColumnLength,
            ],
        ),
        (
            vec![0, 1],
            vec![json_tp.clone(), decimal_tp.clone()],
            vec![json_tp.clone(), decimal_tp.clone()],
            vec![json_tp, decimal_tp],
            vec![KeepVarColumnLength, KeepVarColumnLength],
        ),
        (
            vec![0, 1],
            vec![set_tp.clone(), enum_tp.clone()],
            vec![set_tp.clone(), enum_tp.clone()],
            vec![set_tp.clone(), enum_tp.clone()],
            vec![KeepVarColumnLength, KeepVarColumnLength],
        ),
        (
            vec![0, 1],
            vec![enum_int_tp.clone(), enum_tp.clone()],
            vec![enum_int_tp.clone(), enum_tp.clone()],
            vec![enum_int_tp.clone(), enum_tp],
            vec![Normal, Normal],
        ),
        (
            vec![0, 1],
            vec![set_tp.clone(), enum_int_tp.clone()],
            vec![set_tp.clone(), enum_int_tp.clone()],
            vec![set_tp, enum_int_tp],
            vec![Normal, Normal],
        ),
    ];

    for (idx, (key_idx, build_tps, build_key_tps, probe_key_tps, expected)) in
        cases.iter().enumerate()
    {
        let meta = new_table_meta(
            key_idx,
            build_tps,
            build_key_tps,
            probe_key_tps,
            &[],
            Some(&[]),
            false,
        );
        assert_eq!(meta.serialize_modes, *expected, "case {idx}");
    }
}

#[test]
fn test_join_table_meta_row_columns_order() {
    let int_tp = ft(mysql::TypeLonglong);
    let string_tp = ft(mysql::TypeVarString);
    let date_tp = ft(mysql::TypeDatetime);
    let decimal_tp = ft(mysql::TypeNewDecimal);

    struct Case {
        key_idx: Vec<usize>,
        build_tps: Vec<FieldType>,
        build_key_tps: Vec<FieldType>,
        probe_key_tps: Vec<FieldType>,
        other_cols: Vec<usize>,
        output_cols: Option<Vec<usize>>,
        expected: Vec<usize>,
    }

    let cases = vec![
        Case {
            key_idx: vec![0],
            build_tps: vec![string_tp.clone(), int_tp.clone()],
            build_key_tps: vec![string_tp.clone()],
            probe_key_tps: vec![string_tp.clone()],
            other_cols: vec![],
            output_cols: Some(vec![]),
            expected: vec![],
        },
        Case {
            key_idx: vec![1],
            build_tps: vec![int_tp.clone(), int_tp.clone()],
            build_key_tps: vec![int_tp.clone()],
            probe_key_tps: vec![int_tp.clone()],
            other_cols: vec![],
            output_cols: Some(vec![]),
            expected: vec![1],
        },
        Case {
            key_idx: vec![2],
            build_tps: vec![int_tp.clone(), int_tp.clone(), int_tp.clone()],
            build_key_tps: vec![int_tp.clone()],
            probe_key_tps: vec![int_tp.clone()],
            other_cols: vec![],
            output_cols: Some(vec![0, 1, 2]),
            expected: vec![2, 0, 1],
        },
        Case {
            key_idx: vec![0],
            build_tps: vec![
                string_tp.clone(),
                string_tp.clone(),
                date_tp.clone(),
                decimal_tp.clone(),
            ],
            build_key_tps: vec![string_tp.clone()],
            probe_key_tps: vec![string_tp.clone()],
            other_cols: vec![2, 3],
            output_cols: Some(vec![0, 1, 2, 3]),
            expected: vec![2, 3, 0, 1],
        },
        Case {
            key_idx: vec![0],
            build_tps: vec![
                string_tp.clone(),
                string_tp.clone(),
                date_tp.clone(),
                decimal_tp.clone(),
            ],
            build_key_tps: vec![string_tp.clone()],
            probe_key_tps: vec![string_tp.clone()],
            other_cols: vec![3, 2],
            output_cols: Some(vec![0, 1, 2, 3]),
            expected: vec![3, 2, 0, 1],
        },
        Case {
            key_idx: vec![0],
            build_tps: vec![
                string_tp.clone(),
                string_tp.clone(),
                date_tp.clone(),
                decimal_tp.clone(),
            ],
            build_key_tps: vec![string_tp.clone()],
            probe_key_tps: vec![string_tp.clone()],
            other_cols: vec![3, 2],
            output_cols: Some(vec![]),
            expected: vec![3, 2],
        },
        Case {
            key_idx: vec![4],
            build_tps: vec![
                string_tp.clone(),
                string_tp.clone(),
                date_tp.clone(),
                decimal_tp.clone(),
                int_tp.clone(),
            ],
            build_key_tps: vec![int_tp.clone()],
            probe_key_tps: vec![int_tp.clone()],
            other_cols: vec![2, 0],
            output_cols: Some(vec![0, 1, 2, 3, 4]),
            expected: vec![4, 2, 0, 1, 3],
        },
        Case {
            key_idx: vec![0],
            build_tps: vec![
                string_tp.clone(),
                string_tp.clone(),
                date_tp.clone(),
                decimal_tp.clone(),
                int_tp.clone(),
            ],
            build_key_tps: vec![string_tp.clone()],
            probe_key_tps: vec![string_tp.clone()],
            other_cols: vec![],
            output_cols: Some(vec![4, 1, 0, 2, 3]),
            expected: vec![4, 1, 0, 2, 3],
        },
        Case {
            key_idx: vec![0],
            build_tps: vec![
                string_tp.clone(),
                string_tp.clone(),
                date_tp,
                decimal_tp,
                int_tp,
            ],
            build_key_tps: vec![string_tp.clone()],
            probe_key_tps: vec![string_tp],
            other_cols: vec![],
            output_cols: None,
            expected: vec![0, 1, 2, 3, 4],
        },
    ];

    for (idx, c) in cases.iter().enumerate() {
        let meta = new_table_meta(
            &c.key_idx,
            &c.build_tps,
            &c.build_key_tps,
            &c.probe_key_tps,
            &c.other_cols,
            c.output_cols.as_deref(),
            false,
        );
        assert_eq!(meta.row_columns_order, c.expected, "case {idx}");
    }
}

#[test]
fn test_join_table_meta_null_map_length() {
    let int_tp = ft(mysql::TypeLonglong);
    let uint_tp = ft_flag(mysql::TypeLonglong, mysql::UnsignedFlag);
    let not_null_int = ft_flag(mysql::TypeLonglong, mysql::NotNullFlag);
    let string_tp = ft(mysql::TypeVarString);

    type NullMapCase = (
        Vec<usize>,
        Vec<FieldType>,
        Vec<FieldType>,
        Vec<FieldType>,
        Option<Vec<usize>>,
        bool,
        usize,
    );
    let cases: Vec<NullMapCase> = vec![
        (
            vec![0],
            vec![int_tp.clone()],
            vec![int_tp.clone()],
            vec![int_tp.clone()],
            None,
            false,
            1,
        ),
        (
            vec![0],
            vec![int_tp.clone(); 9],
            vec![int_tp.clone()],
            vec![int_tp.clone()],
            None,
            false,
            2,
        ),
        (
            vec![0],
            vec![not_null_int.clone()],
            vec![not_null_int.clone()],
            vec![not_null_int],
            None,
            false,
            1,
        ),
        (
            vec![0],
            vec![string_tp.clone()],
            vec![string_tp.clone()],
            vec![string_tp.clone()],
            Some(vec![]),
            false,
            0,
        ),
        (
            vec![0],
            vec![
                string_tp.clone(),
                int_tp.clone(),
                int_tp.clone(),
                int_tp.clone(),
            ],
            vec![string_tp.clone()],
            vec![string_tp.clone()],
            Some(vec![]),
            false,
            0,
        ),
        (
            vec![0],
            vec![int_tp.clone()],
            vec![int_tp.clone()],
            vec![int_tp.clone()],
            None,
            true,
            4,
        ),
        (
            vec![0],
            vec![string_tp.clone(), int_tp.clone()],
            vec![string_tp.clone()],
            vec![string_tp.clone()],
            Some(vec![1]),
            true,
            4,
        ),
        (
            vec![0],
            vec![string_tp.clone(), int_tp.clone()],
            vec![string_tp.clone()],
            vec![string_tp.clone()],
            Some(vec![0]),
            true,
            4,
        ),
        (
            vec![0, 1],
            vec![string_tp.clone(), int_tp.clone()],
            vec![string_tp.clone(), int_tp.clone()],
            vec![string_tp.clone(), int_tp.clone()],
            Some(vec![]),
            true,
            4,
        ),
        (
            vec![0],
            vec![int_tp.clone()],
            vec![int_tp],
            vec![uint_tp],
            Some(vec![]),
            true,
            4,
        ),
        (
            vec![0],
            vec![string_tp.clone()],
            vec![string_tp.clone()],
            vec![string_tp.clone()],
            Some(vec![]),
            true,
            4,
        ),
        (
            vec![0, 1],
            vec![string_tp.clone(), string_tp.clone()],
            vec![string_tp.clone(), string_tp.clone()],
            vec![string_tp.clone(), string_tp],
            Some(vec![]),
            true,
            4,
        ),
    ];

    for (idx, (key_idx, build_tps, build_key_tps, probe_key_tps, out_cols, need_used, expected)) in
        cases.iter().enumerate()
    {
        let meta = new_table_meta(
            key_idx,
            build_tps,
            build_key_tps,
            probe_key_tps,
            &[],
            out_cols.as_deref(),
            *need_used,
        );
        assert_eq!(meta.null_map_length, *expected, "case {idx}");
    }
}

#[test]
fn test_join_table_meta_duplicate_keys_and_fixed_stride() {
    let int_tp = ft(mysql::TypeLonglong);
    let string_tp = ft(mysql::TypeVarString);

    // Duplicate build key column index cannot be inlined, but still has fixed key length 16.
    let dup = new_table_meta(
        &[0, 0],
        std::slice::from_ref(&int_tp),
        &[int_tp.clone(), int_tp.clone()],
        &[int_tp.clone(), int_tp.clone()],
        &[],
        Some(&[0]),
        false,
    );
    assert!(!dup.is_join_keys_inlined);
    assert!(dup.is_join_keys_fixed_length);
    assert_eq!(dup.join_keys_length, 16);
    assert_eq!(dup.row_data_offset, 8 + 1 + 16);
    assert_eq!(dup.row_stride(), Some((25usize + 8).next_multiple_of(8)));

    // Fixed saved columns (empty) + variable non-inlined key -> is_fixed_length=true,
    // is_join_keys_fixed_length=false => fixed_row_stride MUST be None.
    let var_key_empty_out = new_table_meta(
        &[0],
        std::slice::from_ref(&string_tp),
        std::slice::from_ref(&string_tp),
        std::slice::from_ref(&string_tp),
        &[],
        Some(&[]),
        false,
    );
    assert!(var_key_empty_out.is_fixed_length);
    assert!(!var_key_empty_out.is_join_keys_fixed_length);
    assert_eq!(var_key_empty_out.row_stride(), None);
}

// ================================================================================================
// 3. join_row_table_test.go parity + independent atomic used bitmap
// ================================================================================================

#[test]
fn test_fixed_offset_in_row_layout() {
    assert_eq!(SIZE_OF_NEXT_PTR, 8);
    assert_eq!(SIZE_OF_LENGTH_FIELD, 8);
}

#[test]
fn test_used_bitmap_read_before_write_and_isolation() {
    let tracker = new_tracker(-1, -1);
    let alloc = TrackedAlloc::new(tracker);
    let mut seg = RowTableSegment::new(MAX_ROW_TABLE_SEGMENT_SIZE, 0, alloc);
    for i in 0..MAX_ROW_TABLE_SEGMENT_SIZE {
        seg.row_start_offset.push((i * 16) as u64);
        seg.raw_data.extend_from_slice(&[0xaa; 16]);
    }
    let raw_snapshot = seg.raw_data.to_vec();
    seg.init_used_bitmap(true);
    assert!(seg.used.is_some());

    // Multi-threaded concurrent marking of overlapping and disjoint rows.
    std::thread::scope(|s| {
        for t in 0..4usize {
            let seg_ref = &seg;
            s.spawn(move || {
                for i in (0..MAX_ROW_TABLE_SEGMENT_SIZE).step_by(2) {
                    if (i / 2) % 4 == t || i % 16 == 0 {
                        seg_ref.set_used_flag(i);
                        // Repeated call exercises the read-before-write fast path.
                        seg_ref.set_used_flag(i);
                    }
                }
            });
        }
    });

    for i in 0..MAX_ROW_TABLE_SEGMENT_SIZE {
        assert_eq!(seg.is_row_used(i), i % 2 == 0, "row {i}");
    }
    // Row bytes stayed strictly read-only.
    assert_eq!(seg.raw_data.as_slice(), raw_snapshot.as_slice());
}

// ================================================================================================
// 4. row_table_builder_test.go parity
// ================================================================================================

#[allow(clippy::too_many_arguments)]
fn run_check_keys(
    with_sel: bool,
    build_filter: &[ExprRef],
    build_key_index: &[usize],
    build_types: &[FieldType],
    build_key_types: &[FieldType],
    probe_key_types: &[FieldType],
    keep_filtered_rows: bool,
) {
    let meta = new_table_meta(
        build_key_index,
        build_types,
        build_key_types,
        probe_key_types,
        &[],
        Some(&[1]),
        false,
    );
    let has_nullable_key = build_key_types
        .iter()
        .any(|t| !mysql::has_not_null_flag(t.get_flag()));
    let mut chk = gen_random_chunk(build_types, 2049, 42);
    if with_sel {
        let sel: Vec<usize> = (0..chk.num_rows()).filter(|i| i % 3 != 0).collect();
        chk.set_sel(Some(sel));
    }

    let sctx = MockSession::new(0);
    let eval_ctx = sctx.expr_ctx.get_eval_ctx();
    let eval_state = EvalState::new();
    let mut rpn = RpnState::default();
    let (part_num, part_mask_offset) = setup_partition_info(1);
    let mut ht_ctx = HashTableContext::new(1, part_num);
    let worker_alloc = ht_ctx.worker_alloc();
    let killer = SqlKiller::default();

    let mut builder = create_row_table_builder(
        build_key_index.to_vec(),
        build_key_types.to_vec(),
        part_num,
        has_nullable_key,
        !build_filter.is_empty(),
        keep_filtered_rows,
    );
    builder
        .process_one_chunk(
            &mut chk,
            &eval_ctx.type_ctx_ref(),
            &*eval_ctx,
            &eval_state,
            &mut rpn,
            true,
            build_filter,
            &meta,
            part_mask_offset,
            part_num,
            &mut ht_ctx,
            0,
            &worker_alloc,
            &killer,
        )
        .expect("process_one_chunk");
    builder.append_remaining_row_locations(0, &mut ht_ctx, meta.need_used_flag);
    assert_eq!(chk.num_rows(), builder.used_rows.len());

    check_row_location_alignment_and_stride(&ht_ctx.row_tables[0], &meta);
    let rt = ht_ctx.row_tables[0][0]
        .as_ref()
        .expect("partition 0 rowTable");

    if keep_filtered_rows {
        assert_eq!(builder.used_rows.len() as u64, rt.row_count());
        let mut valid_idx = 0usize;
        for (logical, &physical) in builder.used_rows.iter().enumerate() {
            let filtered = builder.has_filter && !builder.filter_vector[physical];
            let null_key = builder.has_nullable_key && builder.null_key_vector[physical];
            if filtered || null_key {
                continue;
            }
            let pos = rt.get_valid_join_key_pos(valid_idx);
            assert_eq!(logical as isize, pos);
            let row_slice = rt.get_row_slice(pos as usize).expect("row slice");
            assert_eq!(
                builder.serialized_key_vector_buffer[logical].as_slice(),
                meta.get_key_bytes(row_slice),
                "key mismatch at logical {logical}"
            );
            valid_idx += 1;
        }
        assert_eq!(-1, rt.get_valid_join_key_pos(valid_idx));
    } else {
        let mut row_idx = 0usize;
        for (logical, &physical) in builder.used_rows.iter().enumerate() {
            let filtered = builder.has_filter && !builder.filter_vector[physical];
            let null_key = builder.has_nullable_key && builder.null_key_vector[physical];
            if filtered || null_key {
                continue;
            }
            let row_slice = rt.get_row_slice(row_idx).expect("row slice");
            assert_eq!(
                builder.serialized_key_vector_buffer[logical].as_slice(),
                meta.get_key_bytes(row_slice),
                "key mismatch at logical {logical}"
            );
            row_idx += 1;
        }
        assert!(rt.get_row_slice(row_idx).is_none());
    }
}

#[test]
fn test_large_column() {
    let int_tp = ft(mysql::TypeLonglong);
    let string_tp = ft(mysql::TypeVarString);
    let build_types = vec![int_tp.clone(), string_tp.clone()];
    let build_key_index = vec![0, 1];
    let meta = new_table_meta(
        &build_key_index,
        &build_types,
        &build_types,
        &build_types,
        &[],
        Some(&[1]),
        false,
    );

    let rows = 512usize; // 512 * 256 KiB = 128 MiB -> forces multiple 64 MiB segment splits
    let mut chk = new_chunk_with_capacity(&build_types, rows);
    let string_val = vec![b'x'; 256 * 1024];
    for i in 0..rows {
        chk.append_int64(0, i as i64);
        chk.append_bytes(1, &string_val);
    }

    let sctx = MockSession::new(0);
    let eval_ctx = sctx.expr_ctx.get_eval_ctx();
    let eval_state = EvalState::new();
    let mut rpn = RpnState::default();
    let (part_num, part_mask_offset) = setup_partition_info(1);
    let mut ht_ctx = HashTableContext::new(1, part_num);
    let worker_alloc = ht_ctx.worker_alloc();
    let killer = SqlKiller::default();

    let mut builder =
        create_row_table_builder(build_key_index, build_types, part_num, true, false, false);
    builder
        .process_one_chunk(
            &mut chk,
            &eval_ctx.type_ctx_ref(),
            &*eval_ctx,
            &eval_state,
            &mut rpn,
            true,
            &[],
            &meta,
            part_mask_offset,
            part_num,
            &mut ht_ctx,
            0,
            &worker_alloc,
            &killer,
        )
        .expect("process_one_chunk");
    builder.append_remaining_row_locations(0, &mut ht_ctx, meta.need_used_flag);
    assert_eq!(rows, builder.used_rows.len());
    check_row_location_alignment_and_stride(&ht_ctx.row_tables[0], &meta);

    let rt = ht_ctx.row_tables[0][0].as_ref().unwrap();
    assert!(
        rt.segments.len() >= 2,
        "expected 64 MiB byte-cap segment splits"
    );
    for seg in &rt.segments {
        assert!(seg.raw_data.len() < MAX_ROW_TABLE_SEGMENT_BYTE_SIZE * 2);
        assert!(seg.hash_values.len() < MAX_ROW_TABLE_SEGMENT_SIZE);
    }
}

#[test]
fn test_key() {
    let sctx = MockSession::new(0);
    let int_tp = ft(mysql::TypeLonglong);
    let uint_tp = ft_flag(mysql::TypeLonglong, mysql::UnsignedFlag);
    let string_tp = ft(mysql::TypeVarString);
    let blob_tp = ft(mysql::TypeBlob);
    let not_null_int = ft_flag(mysql::TypeLonglong, mysql::NotNullFlag);

    // inlined fixed-length keys
    let tps = vec![int_tp.clone(), uint_tp.clone(), uint_tp.clone()];
    run_check_keys(
        false,
        &[],
        &[0],
        &tps,
        std::slice::from_ref(&int_tp),
        std::slice::from_ref(&int_tp),
        false,
    );
    run_check_keys(
        false,
        &[],
        &[0],
        &tps,
        std::slice::from_ref(&int_tp),
        std::slice::from_ref(&int_tp),
        true,
    );

    let nn_tps = vec![not_null_int.clone(), uint_tp.clone(), uint_tp.clone()];
    run_check_keys(
        false,
        &[],
        &[0],
        &nn_tps,
        std::slice::from_ref(&not_null_int),
        std::slice::from_ref(&not_null_int),
        false,
    );
    run_check_keys(
        false,
        &[],
        &[0],
        &nn_tps,
        std::slice::from_ref(&not_null_int),
        std::slice::from_ref(&not_null_int),
        true,
    );

    // inlined variable-length keys
    let inlined_var = vec![blob_tp.clone(), int_tp.clone(), uint_tp.clone()];
    run_check_keys(
        false,
        &[],
        &[0, 1],
        &inlined_var,
        &[blob_tp.clone(), int_tp.clone()],
        &[blob_tp.clone(), int_tp.clone()],
        false,
    );
    run_check_keys(
        false,
        &[],
        &[0, 1],
        &inlined_var,
        &[blob_tp.clone(), int_tp.clone()],
        &[blob_tp.clone(), int_tp.clone()],
        true,
    );

    // non-inlined fixed-length keys (signed vs unsigned)
    run_check_keys(
        false,
        &[],
        &[0],
        &tps,
        std::slice::from_ref(&int_tp),
        std::slice::from_ref(&uint_tp),
        false,
    );
    run_check_keys(
        false,
        &[],
        &[0],
        &tps,
        std::slice::from_ref(&int_tp),
        std::slice::from_ref(&uint_tp),
        true,
    );

    // non-inlined variable-length keys
    let non_inlined_var = vec![string_tp.clone(), int_tp.clone(), uint_tp.clone()];
    run_check_keys(
        false,
        &[],
        &[0, 1],
        &non_inlined_var,
        &[string_tp.clone(), int_tp.clone()],
        &[string_tp.clone(), int_tp.clone()],
        false,
    );
    run_check_keys(
        false,
        &[],
        &[0, 1],
        &non_inlined_var,
        &[string_tp.clone(), int_tp.clone()],
        &[string_tp.clone(), int_tp.clone()],
        true,
    );

    let multi_reordered = vec![
        string_tp.clone(),
        int_tp.clone(),
        blob_tp.clone(),
        uint_tp.clone(),
    ];
    let multi_key_tps = vec![blob_tp, string_tp, int_tp.clone()];
    run_check_keys(
        false,
        &[],
        &[2, 0, 1],
        &multi_reordered,
        &multi_key_tps,
        &multi_key_tps,
        false,
    );
    run_check_keys(
        false,
        &[],
        &[2, 0, 1],
        &multi_reordered,
        &multi_key_tps,
        &multi_key_tps,
        true,
    );

    // with Sel and buildFilter
    run_check_keys(
        true,
        &[],
        &[0],
        &tps,
        std::slice::from_ref(&int_tp),
        std::slice::from_ref(&int_tp),
        true,
    );
    run_check_keys(
        true,
        &[],
        &[0],
        &tps,
        std::slice::from_ref(&int_tp),
        std::slice::from_ref(&int_tp),
        false,
    );

    let filter = create_simple_filter(&sctx);
    run_check_keys(
        true,
        &filter,
        &[0],
        &tps,
        std::slice::from_ref(&int_tp),
        std::slice::from_ref(&int_tp),
        true,
    );
    run_check_keys(
        true,
        &filter,
        &[0],
        &tps,
        std::slice::from_ref(&int_tp),
        std::slice::from_ref(&int_tp),
        false,
    );
    run_check_keys(
        true,
        &filter,
        &[0],
        &nn_tps,
        std::slice::from_ref(&not_null_int),
        std::slice::from_ref(&not_null_int),
        true,
    );
    run_check_keys(
        true,
        &filter,
        &[0],
        &nn_tps,
        std::slice::from_ref(&not_null_int),
        std::slice::from_ref(&not_null_int),
        false,
    );
}

#[allow(clippy::too_many_arguments)]
fn run_check_columns(
    sctx: &MockSession,
    with_sel: bool,
    build_filter: &[ExprRef],
    build_key_index: &[usize],
    build_types: &[FieldType],
    build_key_types: &[FieldType],
    probe_key_types: &[FieldType],
    keep_filtered_rows: bool,
    other_cols: &[usize],
    output_cols: &[usize],
    need_used_flag: bool,
) {
    let meta = new_table_meta(
        build_key_index,
        build_types,
        build_key_types,
        probe_key_types,
        other_cols,
        Some(output_cols),
        need_used_flag,
    );
    let has_nullable_key = build_key_types
        .iter()
        .any(|t| !mysql::has_not_null_flag(t.get_flag()));
    let mut chk = gen_random_chunk(build_types, 257, 1337);
    if with_sel {
        let sel: Vec<usize> = (0..chk.num_rows()).filter(|i| i % 3 != 0).collect();
        chk.set_sel(Some(sel));
    }

    let eval_ctx = sctx.expr_ctx.get_eval_ctx();
    let eval_state = EvalState::new();
    let mut rpn = RpnState::default();
    let (part_num, part_mask_offset) = setup_partition_info(1);
    let mut ht_ctx = HashTableContext::new(1, part_num);
    let worker_alloc = ht_ctx.worker_alloc();
    let killer = SqlKiller::default();

    let mut builder = create_row_table_builder(
        build_key_index.to_vec(),
        build_key_types.to_vec(),
        part_num,
        has_nullable_key,
        !build_filter.is_empty(),
        keep_filtered_rows,
    );
    builder
        .process_one_chunk(
            &mut chk,
            &eval_ctx.type_ctx_ref(),
            &*eval_ctx,
            &eval_state,
            &mut rpn,
            true,
            build_filter,
            &meta,
            part_mask_offset,
            part_num,
            &mut ht_ctx,
            0,
            &worker_alloc,
            &killer,
        )
        .expect("process_one_chunk");
    builder.append_remaining_row_locations(0, &mut ht_ctx, meta.need_used_flag);
    check_row_location_alignment_and_stride(&ht_ctx.row_tables[0], &meta);

    let rt = ht_ctx.row_tables[0][0].as_ref().expect("row table");
    let mut row_idx = 0usize;
    for (logical, &physical) in builder.used_rows.iter().enumerate() {
        if !keep_filtered_rows {
            let filtered = builder.has_filter && !builder.filter_vector[physical];
            let null_key = builder.has_nullable_key && builder.null_key_vector[physical];
            if filtered || null_key {
                continue;
            }
        }
        let row_bytes = rt.get_row_slice(row_idx).expect("row slice");
        verify_decoded_row_columns(&meta, row_bytes, &chk, logical);
        row_idx += 1;
    }
    assert_eq!(row_idx as u64, rt.row_count());
    assert!(rt.get_row_slice(row_idx).is_none());
}

#[test]
fn test_columns_basic() {
    let sctx = MockSession::new(0);
    let nn_int = ft_flag(mysql::TypeLonglong, mysql::NotNullFlag);
    let nn_uint = ft_flag(
        mysql::TypeLonglong,
        mysql::UnsignedFlag | mysql::NotNullFlag,
    );
    let nn_str = ft_flag(mysql::TypeVarString, mysql::NotNullFlag);
    let nn_blob = ft_flag(mysql::TypeBlob, mysql::NotNullFlag);

    let int_tp = ft(mysql::TypeLonglong);
    let uint_tp = ft_flag(mysql::TypeLonglong, mysql::UnsignedFlag);
    let str_tp = ft(mysql::TypeVarString);
    let blob_tp = ft(mysql::TypeBlob);

    let build_tps = vec![
        nn_int.clone(),
        nn_int.clone(),
        nn_str,
        nn_uint,
        nn_blob,
        nn_int.clone(),
    ];
    let build_tps_null = vec![
        int_tp.clone(),
        int_tp.clone(),
        str_tp,
        uint_tp,
        blob_tp,
        int_tp.clone(),
    ];

    let other_conds: &[&[usize]] = &[&[2, 3], &[0, 2], &[]];
    let output_cols: &[&[usize]] = &[&[0, 1, 2, 3, 4, 5], &[2, 3, 4, 5, 1, 0]];
    let filter = create_simple_filter(&sctx);
    let filters: &[&[ExprRef]] = &[&filter, &[]];

    for other in other_conds {
        for out in output_cols {
            for keep in [true, false] {
                for used_flag in [true, false] {
                    for flt in filters {
                        for with_sel in [true, false] {
                            run_check_columns(
                                &sctx,
                                with_sel,
                                flt,
                                &[0],
                                &build_tps,
                                std::slice::from_ref(&nn_int),
                                std::slice::from_ref(&nn_int),
                                keep,
                                other,
                                out,
                                used_flag,
                            );
                            run_check_columns(
                                &sctx,
                                with_sel,
                                flt,
                                &[0],
                                &build_tps_null,
                                std::slice::from_ref(&int_tp),
                                std::slice::from_ref(&int_tp),
                                keep,
                                other,
                                out,
                                used_flag,
                            );
                        }
                    }
                }
            }
        }
    }
}

#[test]
fn test_columns_all_data_types() {
    let sctx = MockSession::new(0);
    let tiny = ft_flag(mysql::TypeTiny, mysql::NotNullFlag);
    let build_tps = vec![
        tiny.clone(),
        ft_flag(mysql::TypeLonglong, mysql::NotNullFlag),
        ft_flag(
            mysql::TypeLonglong,
            mysql::UnsignedFlag | mysql::NotNullFlag,
        ),
        ft_flag(mysql::TypeYear, mysql::NotNullFlag),
        ft_flag(mysql::TypeDuration, mysql::NotNullFlag),
        ft_flag(mysql::TypeEnum, mysql::NotNullFlag),
        ft_flag(
            mysql::TypeEnum,
            mysql::EnumSetAsIntFlag | mysql::NotNullFlag,
        ),
        ft_flag(mysql::TypeSet, mysql::NotNullFlag),
        ft_flag(mysql::TypeBit, mysql::NotNullFlag),
        ft_flag(mysql::TypeJSON, mysql::NotNullFlag),
        ft_flag(mysql::TypeFloat, mysql::NotNullFlag),
        ft_flag(mysql::TypeDouble, mysql::NotNullFlag),
        ft_flag(mysql::TypeVarString, mysql::NotNullFlag),
        ft_flag(mysql::TypeDatetime, mysql::NotNullFlag),
        ft_flag(mysql::TypeNewDecimal, mysql::NotNullFlag),
        ft_flag(mysql::TypeTimestamp, mysql::NotNullFlag),
        ft_flag(mysql::TypeDate, mysql::NotNullFlag),
    ];
    let nullable_tps = to_nullable_types(&build_tps);
    let nullable_tiny = to_nullable_types(std::slice::from_ref(&tiny));
    let out_cols: Vec<usize> = (0..build_tps.len()).collect();

    for keep in [true, false] {
        for used_flag in [true, false] {
            run_check_columns(
                &sctx,
                false,
                &[],
                &[0],
                &build_tps,
                std::slice::from_ref(&tiny),
                std::slice::from_ref(&tiny),
                keep,
                &[],
                &out_cols,
                used_flag,
            );
            run_check_columns(
                &sctx,
                false,
                &[],
                &[0],
                &nullable_tps,
                &nullable_tiny,
                &nullable_tiny,
                keep,
                &[],
                &out_cols,
                used_flag,
            );
        }
    }
}

#[test]
fn test_balance_of_filtered_rows() {
    let sctx = MockSession::new(0);
    let int_tp = ft(mysql::TypeLonglong);
    let build_tps = vec![
        int_tp.clone(),
        ft(mysql::TypeVarString),
        ft(mysql::TypeBlob),
    ];
    let meta = new_table_meta(
        &[0],
        &build_tps,
        std::slice::from_ref(&int_tp),
        std::slice::from_ref(&int_tp),
        &[],
        Some(&[]),
        false,
    );
    let filter = create_impossible_filter(&sctx);
    let mut chk = gen_random_chunk(&build_tps, 3000, 7);

    let (part_num, part_mask_offset) = setup_partition_info(4);
    assert_eq!(part_num, 4);
    let mut ht_ctx = HashTableContext::new(4, part_num);
    let worker_alloc = ht_ctx.worker_alloc();
    let eval_ctx = sctx.expr_ctx.get_eval_ctx();
    let eval_state = EvalState::new();
    let mut rpn = RpnState::default();
    let killer = SqlKiller::default();

    let mut builder = create_row_table_builder(vec![0], vec![int_tp], part_num, true, true, true);
    builder
        .process_one_chunk(
            &mut chk,
            &eval_ctx.type_ctx_ref(),
            &*eval_ctx,
            &eval_state,
            &mut rpn,
            true,
            &filter,
            &meta,
            part_mask_offset,
            part_num,
            &mut ht_ctx,
            0,
            &worker_alloc,
            &killer,
        )
        .expect("process_one_chunk");
    builder.append_remaining_row_locations(0, &mut ht_ctx, meta.need_used_flag);

    for p in 0..part_num {
        let rt = ht_ctx.row_tables[0][p].as_ref().unwrap();
        assert_eq!(rt.row_count(), (3000 / part_num) as u64);
    }
}

#[test]
fn test_setup_partition_info() {
    let cases: &[(usize, usize, u32)] = &[
        (1, 1, 64),
        (2, 2, 63),
        (3, 4, 62),
        (4, 4, 62),
        (5, 8, 61),
        (6, 8, 61),
        (7, 8, 61),
        (8, 8, 61),
        (9, 16, 60),
        (10, 16, 60),
        (11, 16, 60),
        (12, 16, 60),
        (13, 16, 60),
        (14, 16, 60),
        (15, 16, 60),
        (16, 16, 60),
        (17, 16, 60),
        (18, 16, 60),
        (100, 16, 60),
    ];
    for &(conc, exp_part, exp_off) in cases {
        assert_eq!(
            setup_partition_info(conc),
            (exp_part, exp_off),
            "conc={conc}"
        );
    }
}

// ================================================================================================
// 5. hash_table_v2_test.go parity
// ================================================================================================

fn create_mock_row_table(
    max_rows_per_seg: usize,
    segment_count: usize,
    fixed_size: bool,
    rng: &mut Rng64,
    alloc: &TrackedAlloc,
) -> RowTable {
    let mut rt = new_row_table();
    for _ in 0..segment_count {
        let rows = if fixed_size {
            max_rows_per_seg
        } else {
            rng.next_usize(max_rows_per_seg) + 1
        };
        let mut seg = RowTableSegment::new(rows, rows * 8, alloc.clone());
        seg.raw_data.resize(rows * 8, 0);
        for j in 0..rows {
            seg.row_start_offset.push((j * 8) as u64);
            seg.hash_values.push(rng.next_u64());
            seg.valid_join_key_pos.push(j);
        }
        seg.finalized = true;
        rt.segments.push(seg);
    }
    rt
}

fn build_row_table_with_rows(rows: usize) -> (RowTable, u8, TrackedAlloc) {
    let tiny = ft_flag(mysql::TypeTiny, mysql::NotNullFlag);
    let build_tps = vec![tiny.clone()];
    let meta = new_table_meta(
        &[0],
        &build_tps,
        std::slice::from_ref(&tiny),
        std::slice::from_ref(&tiny),
        &[],
        Some(&[]),
        false,
    );
    let mut chk = gen_random_chunk(&build_tps, rows, 99);
    let sctx = MockSession::new(0);
    let eval_ctx = sctx.expr_ctx.get_eval_ctx();
    let eval_state = EvalState::new();
    let mut rpn = RpnState::default();
    let (part_num, part_mask_offset) = setup_partition_info(1);
    let mut ht_ctx = HashTableContext::new(1, part_num);
    let worker_alloc = ht_ctx.worker_alloc();
    let killer = SqlKiller::default();

    let mut builder = create_row_table_builder(vec![0], vec![tiny], part_num, false, false, false);
    builder
        .process_one_chunk(
            &mut chk,
            &eval_ctx.type_ctx_ref(),
            &*eval_ctx,
            &eval_state,
            &mut rpn,
            true,
            &[],
            &meta,
            part_mask_offset,
            part_num,
            &mut ht_ctx,
            0,
            &worker_alloc,
            &killer,
        )
        .expect("process_one_chunk");
    builder.append_remaining_row_locations(0, &mut ht_ctx, meta.need_used_flag);

    let rt = ht_ctx.row_tables[0][0].take().expect("rowTable");
    let tagged_bits = rt
        .segments
        .iter()
        .map(|s| s.tagged_bits)
        .min()
        .unwrap_or(MAX_TAGGED_BITS);
    (rt, tagged_bits, ht_ctx.base_alloc)
}

#[test]
fn test_hash_table_size() {
    let tracker = new_tracker(-1, -1);
    let alloc = TrackedAlloc::new(tracker);
    let mut rng = Rng64::new(1);

    let cases = [
        (2, 5, 32),
        (32, 1, 64),
        (33, 1, 64),
        (64, 1, 128),
        (65, 1, 128),
    ];
    for (rows, segs, expected_len) in cases {
        let rt = create_mock_row_table(rows, segs, true, &mut rng, &alloc);
        let st = new_sub_table(rt, alloc.clone());
        assert_eq!(st.hash_table.len(), expected_len);
    }
}

fn assert_all_rows_chained_once(st: &SubTable, tag_helper: &TagPtrHelper) {
    let mut row_set: HashSet<(usize, usize)> =
        HashSet::with_capacity(st.row_data.row_count() as usize);
    for (seg_idx, seg) in st.row_data.segments.iter().enumerate() {
        for row_idx in 0..seg.row_count() {
            assert!(row_set.insert((seg_idx, row_idx)));
        }
    }
    let mut visited = 0u64;
    for slot in &st.hash_table {
        let mut cur = RowRef(slot.load(std::sync::atomic::Ordering::Relaxed));
        while !cur.is_nil() {
            visited += 1;
            let loc = tag_helper.to_row_location(cur).expect("valid RowRef");
            assert!(row_set.remove(&loc), "duplicate or unknown RowRef {loc:?}");
            let row_slice = st.row_data.segments[loc.0].get_row_slice(loc.1);
            // hash_value = 0 disables early tag exit so every chained node is visited.
            cur = get_next_row_address(row_slice, tag_helper, 0);
        }
    }
    assert!(
        row_set.is_empty(),
        "{} rows missing from hash table",
        row_set.len()
    );
    assert_eq!(visited, st.row_data.row_count());
}

#[test]
fn test_build() {
    let (rt, tagged_bits, alloc) = build_row_table_with_rows(100_000);
    let mut tag_helper = TagPtrHelper::default();
    tag_helper.init(tagged_bits);
    let mut st = new_sub_table(rt, alloc);
    let seg_cnt = st.row_data.segments.len();
    st.build(0, seg_cnt, &tag_helper);
    assert_all_rows_chained_once(&st, &tag_helper);
}

#[test]
fn test_concurrent_build() {
    let (rt, tagged_bits, alloc) = build_row_table_with_rows(300_000);
    let mut tag_helper = TagPtrHelper::default();
    tag_helper.init(tagged_bits);
    let mut st = new_sub_table(rt, alloc);
    let seg_cnt = st.row_data.segments.len();
    let threads = 3usize;
    assert!(seg_cnt >= threads);

    let buckets = &st.hash_table;
    let pos_mask = st.pos_mask;
    let mut remaining: &mut [RowTableSegment] = &mut st.row_data.segments;
    let mut start_idx = 0usize;
    let mut chunks_mut: Vec<(usize, &mut [RowTableSegment])> = Vec::with_capacity(threads);
    for t in 0..threads {
        let end_idx = if t + 1 == threads {
            seg_cnt
        } else {
            seg_cnt / threads * (t + 1)
        };
        let take = end_idx - start_idx;
        let (head, tail) = remaining.split_at_mut(take);
        chunks_mut.push((start_idx, head));
        remaining = tail;
        start_idx = end_idx;
    }

    std::thread::scope(|s| {
        for (start, seg_slice) in chunks_mut {
            let th = &tag_helper;
            s.spawn(move || {
                SubTable::build_segment_slice(start, seg_slice, buckets, pos_mask, false, th);
            });
        }
    });

    assert_all_rows_chained_once(&st, &tag_helper);
}

#[test]
fn test_lookup() {
    let (rt, tagged_bits, alloc) = build_row_table_with_rows(100_000);
    let mut tag_helper = TagPtrHelper::default();
    tag_helper.init(tagged_bits);
    let mut st = new_sub_table(rt, alloc);
    let seg_cnt = st.row_data.segments.len();
    st.build(0, seg_cnt, &tag_helper);

    for (seg_idx, seg) in st.row_data.segments.iter().enumerate() {
        for row_idx in 0..seg.row_count() {
            let h = seg.hash_values[row_idx];
            let mut candidate = st.lookup(h, &tag_helper);
            let mut found = false;
            while !candidate.is_nil() {
                let loc = tag_helper.to_row_location(candidate).unwrap();
                if loc == (seg_idx, row_idx) {
                    found = true;
                    break;
                }
                let row_slice = st.row_data.segments[loc.0].get_row_slice(loc.1);
                candidate = get_next_row_address(row_slice, &tag_helper, h);
            }
            assert!(found, "failed to find ({seg_idx}, {row_idx})");
        }
    }
}

fn check_row_iter(table: &HashTableV2, scan_concurrency: usize) {
    let total = table.total_row_count();
    let mut row_set: HashSet<(usize, usize, usize)> = HashSet::with_capacity(total as usize);
    for (p, st_opt) in table.tables.iter().enumerate() {
        if let Some(st) = st_opt {
            for (s, seg) in st.row_data.segments.iter().enumerate() {
                for r in 0..seg.row_count() {
                    assert!(row_set.insert((p, s, r)));
                }
            }
        }
    }

    let per_scan = total / (scan_concurrency as u64);
    let mut visited = 0u64;
    for i in 0..scan_concurrency as u64 {
        let start = per_scan * i;
        let end = if i + 1 == scan_concurrency as u64 {
            total
        } else {
            per_scan * (i + 1)
        };
        let mut it = table.create_row_iter(start, end);
        while !it.is_end() {
            visited += 1;
            let loc = it.current_location();
            assert!(row_set.remove(&loc));
            let _ = it.get_value();
            it.next_row();
        }
    }
    assert_eq!(visited, total);
    assert!(row_set.is_empty());
}

#[test]
fn test_row_iter() {
    let tracker = new_tracker(-1, -1);
    let alloc = TrackedAlloc::new(tracker);
    let mut rng = Rng64::new(77);

    for part_num in [1usize, 4, 8] {
        let rts: Vec<RowTable> = (0..part_num)
            .map(|_| create_mock_row_table(256, 8, false, &mut rng, &alloc))
            .collect();
        let ht = new_join_hash_table_for_test(rts, &alloc);
        check_row_iter(&ht, part_num);
    }

    // With each partition empty in turn
    for part_num in [1usize, 4, 8] {
        for empty_p in 0..part_num {
            let rts: Vec<RowTable> = (0..part_num)
                .map(|p| {
                    if p == empty_p {
                        create_mock_row_table(0, 0, true, &mut rng, &alloc)
                    } else {
                        create_mock_row_table(256, 8, false, &mut rng, &alloc)
                    }
                })
                .collect();
            let ht = new_join_hash_table_for_test(rts, &alloc);
            check_row_iter(&ht, part_num);
        }
    }
}

// ================================================================================================
// 6. S1-specific tests: spilled/empty 32-slot SubTable, check_balance/create_build_task_list,
//    TrackedAlloc zeroing, and B4 RowRef chain-lookup micro-benchmark
// ================================================================================================

#[test]
fn test_merge_row_tables_spilled_and_empty_partitions_get_32_slot_subtable() {
    let mut ht_ctx = HashTableContext::new(2, 4);
    let alloc0 = ht_ctx.worker_alloc();
    let alloc1 = ht_ctx.worker_alloc();
    let mut rng = Rng64::new(11);

    // Worker 0 populates partition 0 & 1; worker 1 populates partition 1 & 2; partition 3 empty.
    ht_ctx.row_tables[0][0] = Some(create_mock_row_table(16, 2, true, &mut rng, &alloc0));
    ht_ctx.row_tables[0][1] = Some(create_mock_row_table(16, 1, true, &mut rng, &alloc0));
    ht_ctx.row_tables[1][1] = Some(create_mock_row_table(16, 2, true, &mut rng, &alloc1));
    ht_ctx.row_tables[1][2] = Some(create_mock_row_table(16, 1, true, &mut rng, &alloc1));

    // Mark partition 1 as spilled.
    let total_segs = ht_ctx
        .merge_row_tables_to_hash_table(4, &[false, true, false, false])
        .unwrap();
    assert_eq!(total_segs, 6);

    // All 4 partitions MUST have Some(SubTable), with spilled (1) and empty (3) getting 32 slots.
    for p in 0..4 {
        let st = ht_ctx.hash_table.tables[p]
            .as_ref()
            .expect("SubTable must exist");
        match p {
            1 | 3 => {
                assert_eq!(st.hash_table.len(), MINIMAL_HASH_TABLE_LEN);
                assert!(st.is_row_table_empty);
                assert!(st.is_hash_table_empty);
            }
            0 => {
                assert_eq!(st.row_data.row_count(), 32);
                assert_eq!(st.hash_table.len(), 64);
            }
            2 => {
                assert_eq!(st.row_data.row_count(), 16);
                assert_eq!(st.hash_table.len(), 32);
            }
            _ => unreachable!(),
        }
    }
}

#[test]
fn test_check_balance_and_create_build_task_list() {
    let tracker = new_tracker(-1, -1);
    let alloc = TrackedAlloc::new(tracker);
    let mut rng = Rng64::new(5);

    // Balanced: concurrency == partition_number == 4, each partition has 4 segments.
    let mut balanced = HashTableV2::new(4);
    for p in 0..4 {
        balanced.tables[p] = Some(new_sub_table(
            create_mock_row_table(8, 4, true, &mut rng, &alloc),
            alloc.clone(),
        ));
    }
    assert!(check_balance(4, 4, 16, &balanced));
    let tasks = create_build_task_list(4, 4, 16, &balanced);
    assert_eq!(tasks.len(), 4);
    for (p, t) in tasks.iter().enumerate() {
        assert_eq!((t.partition_idx, t.seg_start_idx, t.seg_end_idx), (p, 0, 4));
    }

    // Unbalanced: partition 0 has 10 segments, others have 0 -> round-robin sliced by seg_step = 10/4 = 2.
    let mut unbalanced = HashTableV2::new(4);
    unbalanced.tables[0] = Some(new_sub_table(
        create_mock_row_table(8, 10, true, &mut rng, &alloc),
        alloc.clone(),
    ));
    for p in 1..4 {
        unbalanced.tables[p] = Some(new_sub_table(new_row_table(), alloc.clone()));
    }
    assert!(!check_balance(4, 4, 10, &unbalanced));
    let tasks = create_build_task_list(4, 4, 10, &unbalanced);
    assert_eq!(tasks.len(), 5);
    assert_eq!(tasks[0].seg_start_idx, 0);
    assert_eq!(tasks[0].seg_end_idx, 2);
    assert_eq!(tasks[4].seg_start_idx, 8);
    assert_eq!(tasks[4].seg_end_idx, 10);
}

#[test]
fn test_tracked_alloc_accounting_and_zeroing() {
    let mut ht_ctx = HashTableContext::new(2, 2);
    let alloc0 = ht_ctx.worker_alloc();
    let alloc1 = ht_ctx.worker_alloc();
    let mut rng = Rng64::new(23);

    ht_ctx.row_tables[0][0] = Some(create_mock_row_table(512, 4, true, &mut rng, &alloc0));
    ht_ctx.row_tables[1][1] = Some(create_mock_row_table(512, 4, true, &mut rng, &alloc1));
    alloc0.flush();
    alloc1.flush();
    let after_build = ht_ctx.memory_tracker.bytes_consumed();
    assert!(
        after_build > 0,
        "expected positive tracked bytes, got {after_build}"
    );

    ht_ctx
        .merge_row_tables_to_hash_table(2, &[false, false])
        .unwrap();
    let after_merge = ht_ctx.memory_tracker.bytes_consumed();
    assert!(
        after_merge >= after_build,
        "hash table buckets should increase tracked bytes ({after_merge} vs {after_build})"
    );

    ht_ctx.clear_hash_table();
    let tracker = Arc::clone(&ht_ctx.memory_tracker);
    ht_ctx.reset();
    drop(alloc0);
    drop(alloc1);
    drop(ht_ctx);
    assert_eq!(
        tracker.bytes_consumed(),
        0,
        "all TrackedAlloc bytes must return to 0 after clear + reset + drop"
    );
}

/// B4 micro-benchmark (`specs/D12.6-hash-join/v2-spec.md` §4.3): measures `RowRef` chain-lookup
/// overhead for chain lengths 1, 4, and 16 (comparing fixed-stride direct indexing vs
/// `row_start_offset` indirection). Run with:
/// `cargo test --release -p tidb-executor --lib bench_row_ref_chain_lookup -- --ignored --nocapture`
#[test]
#[ignore]
fn bench_row_ref_chain_lookup() {
    let tracker = new_tracker(-1, -1);
    let alloc = TrackedAlloc::new(tracker);
    let tag_helper = TagPtrHelper::new_default();
    let row_stride = 24usize;
    let bucket_count = 4096usize;
    let pos_mask = (bucket_count - 1) as u64;

    for chain_len in [1usize, 4, 16] {
        let total_rows = bucket_count * chain_len;
        let seg_count = total_rows.div_ceil(MAX_ROW_TABLE_SEGMENT_SIZE);
        let mut rt = new_row_table();
        let mut remaining = total_rows;
        let mut bucket_cursor = 0usize;
        for _ in 0..seg_count {
            let n = remaining.min(MAX_ROW_TABLE_SEGMENT_SIZE);
            let mut seg = RowTableSegment::new(n, n * row_stride, alloc.clone());
            seg.raw_data.resize(n * row_stride, 0);
            for i in 0..n {
                seg.row_start_offset.push((i * row_stride) as u64);
                let b = (bucket_cursor % bucket_count) as u64;
                let h = (b.wrapping_mul(0x9e37_79b9_7f4a_7c15) & !pos_mask) | b;
                seg.hash_values.push(h);
                seg.valid_join_key_pos.push(i);
                bucket_cursor += 1;
            }
            seg.finalized = true;
            rt.segments.push(seg);
            remaining -= n;
        }

        let mut st = new_sub_table(rt, alloc.clone());
        let seg_cnt = st.row_data.segments.len();
        st.build(0, seg_cnt, &tag_helper);

        let probes: Vec<u64> = (0..bucket_count as u64)
            .map(|b| (b.wrapping_mul(0x9e37_79b9_7f4a_7c15) & !pos_mask) | b)
            .collect();
        let iters = 250usize; // 250 * 4096 = ~1.024M lookups

        for (label, stride_opt) in [("fixed_stride", Some(row_stride)), ("offset_table", None)] {
            let start = Instant::now();
            let mut acc = 0u64;
            for _ in 0..iters {
                for &h in &probes {
                    let mut cur = st.lookup(h, &tag_helper);
                    while !cur.is_nil() {
                        let slice = st.get_row_slice_by_ref(cur, stride_opt).unwrap();
                        acc = acc.wrapping_add(u64::from(slice[8]));
                        cur = get_next_row_address(slice, &tag_helper, h);
                    }
                }
            }
            let elapsed = start.elapsed();
            let ops = (iters * probes.len()) as f64;
            let ns_per_op = (elapsed.as_secs_f64() * 1e9) / ops;
            println!(
                "B4 RowRef chain_len={chain_len:>2} mode={label:<12}: {ns_per_op:.2} ns/lookup ({:.2} ns/node, acc={acc})",
                ns_per_op / (chain_len as f64)
            );
        }
    }
}
