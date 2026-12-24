//! Unit, differential, and micro-benchmark tests for Hash Join v2 Slice S2 (`base_join_probe`,
//! `inner_join_probe`, `outer_join_probe`; spec `specs/D12.6-hash-join/v2-spec.md` §4.6, §5.2,
//! §9.2).
//!
//! Covers:
//! - Full ports of Go's `inner_join_probe_test.go`, `left_outer_join_probe_test.go`, and
//!   `right_outer_join_probe_test.go` (basic, all 18 data types + 4 composite key modes,
//!   `other_condition`, `Sel`, `leftFilter`/`rightFilter`, empty `lUsed`/`rUsed`, both build sides).
//! - Randomized differential testing comparing Rust Hash Join v2 Core against Rust Hash Join v1
//!   Core across Inner / LeftOuter / RightOuter, inner/outer build, NULLs, many-to-many duplicate
//!   keys, `utf8mb4_general_ci` collation, `other_condition`, `Sel`, and small `required_rows`
//!   (3, 7, 31, 33) forcing chunk-boundary resumption.
//! - Concurrency-1 batch-end unmatched-row ordering and `remain_cap` boundary verification (§4.6).
//! - Spill-partition seam, `SqlKiller` interruption, `probe_collision`, `reset_probe`, and
//!   probe-only `other_condition` (`column_count_needed_for_other_condition == 0`).
//! - `--release` micro-benchmark (`#[ignore]`) comparing read-before-write `used` flag updates vs
//!   unconditional `fetch_or` under single-thread and 4-thread contention (S1 review nit).

use std::cmp::Ordering;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Barrier, OnceLock};
use std::time::Instant;

use tidb_base::mysql;
use tidb_chunk::chunk::{self, Chunk, new_chunk_with_capacity};
use tidb_chunk::chunk_util::copy_selected_rows as col_copy_selected_rows;
use tidb_chunk::compare::get_compare_func;
use tidb_chunk::mutrow::mut_row_from_types;
use tidb_chunk::row::Row;
use tidb_codec::codec::equal_chunk_row;
use tidb_expression::chunk_executor::vectorized_filter;
use tidb_expression::eval::RpnState;
use tidb_expression::expression::{EvalState, eval_bool};
use tidb_expression::scalar_function::{ast_func as ast, new_function};
use tidb_expression::{Column, Constant, Expr, ExprRef};
use tidb_memory::sqlkiller::SqlKiller;
use tidb_memory::tracker::new_tracker;
use tidb_parser::types::FieldType;
use tidb_planner::logicalop::logical_join::JoinType;
use tidb_types::MyDecimal;
use tidb_types::datum::{Datum, new_int_datum};
use tidb_types::enum_type::Enum;
use tidb_types::field_type::new_field_type;
use tidb_types::json::parse_binary_json_from_string;
use tidb_types::set_type::Set;
use tidb_types::time::{Duration, from_date, new_time};

use super::base_join_probe::{JoinProbeV2, new_join_probe};
use super::hash_join_v1_core::{
    BuildSide, BuildSideSlot, BuildWorkerV1, HashJoinCtxV1, ProbeStep, ProbeWorkerV1,
};
use super::hash_join_v2_core::{
    BuildTask, HashJoinCtxV2Core, HashTableContext, setup_partition_info,
};
use super::hash_table_v1::{HashContext, new_hash_row_container};
use super::join_table_meta::new_table_meta;
use super::joiner::{JoinerCtx, new_joiner};
use super::row_table_builder::create_row_table_builder;
use crate::adapter::tests::MockSession;
use crate::glue::SessionContext;

/// Deterministic xorshift64* PRNG for reproducible test chunks without external dependencies.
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

fn copy_selected_chunk_rows(src: &Chunk, dst: &mut Chunk, selected: &[bool]) {
    if src.num_rows() == 0 {
        return;
    }
    assert!(src.sel().is_none() && dst.sel().is_none());
    let copy_cols = src.num_cols().min(dst.num_cols());
    if copy_cols == 0 {
        let num_sel = selected.iter().filter(|&&b| b).count();
        dst.set_num_virtual_rows(dst.get_num_virtual_rows() + num_sel);
        return;
    }
    let old_len = dst.num_rows();
    for j in 0..copy_cols {
        col_copy_selected_rows(dst.column_mut(j), src.column(j), selected);
    }
    let added = dst.num_rows() - old_len;
    dst.set_num_virtual_rows(dst.get_num_virtual_rows() + added);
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

fn create_gt_other_condition(
    sctx: &MockSession,
    left_col_idx: usize,
    left_tp: FieldType,
    right_col_idx: usize,
    right_tp: FieldType,
) -> Vec<ExprRef> {
    let a = Expr::Column(Column {
        index: left_col_idx as isize,
        ret_type: Arc::new(left_tp),
        ..Column::default()
    })
    .into_ref();
    let b = Expr::Column(Column {
        index: right_col_idx as isize,
        ret_type: Arc::new(right_tp),
        ..Column::default()
    })
    .into_ref();
    let sf = new_function(
        &*sctx.get_expr_ctx(),
        ast::GT,
        ft(mysql::TypeTiny),
        vec![a, b],
    )
    .expect("create other condition");
    vec![sf]
}

fn contains_null_key(row: Row<'_>, key_index: &[usize]) -> bool {
    key_index.iter().any(|&idx| row.is_null(idx))
}

fn append_to_result_chk(
    left_row: Option<Row<'_>>,
    right_row: Option<Row<'_>>,
    left_used: &[usize],
    right_used: &[usize],
    result_chk: &mut Chunk,
) {
    let l_wide = match left_row {
        None => {
            for index in 0..left_used.len() {
                result_chk.column_mut(index).append_null();
            }
            let cur = result_chk.get_num_virtual_rows();
            result_chk.set_num_virtual_rows(cur + 1);
            left_used.len()
        }
        Some(lr) => result_chk.append_row_by_col_idxs(lr, Some(left_used)),
    };
    match right_row {
        None => {
            for index in 0..right_used.len() {
                result_chk.column_mut(index + l_wide).append_null();
            }
        }
        Some(rr) => {
            result_chk.append_partial_row_by_col_idxs(l_wide, rr, Some(right_used));
        }
    }
}

fn check_virtual_rows(result_chunks: &[Chunk]) {
    for chk in result_chunks {
        assert!(!chk.is_in_complete_chunk(), "chunk left incomplete");
        let num_rows = chk.get_num_virtual_rows();
        for i in 0..chk.num_cols() {
            assert_eq!(
                num_rows,
                chk.column(i).rows(),
                "col {i} rows mismatch virtual rows"
            );
        }
    }
}

fn check_chunks_equal(expected_chunks: &[Chunk], result_chunks: &[Chunk], schema: &[FieldType]) {
    let expected_num: usize = expected_chunks.iter().map(Chunk::num_rows).sum();
    let result_num: usize = result_chunks.iter().map(Chunk::num_rows).sum();
    assert_eq!(expected_num, result_num, "row count mismatch");
    if expected_num == 0 || schema.is_empty() {
        return;
    }
    let cmp_funcs: Vec<_> = schema
        .iter()
        .map(|tp| get_compare_func(tp).expect("compare func for schema type"))
        .collect();

    let mut expected_rows: Vec<(usize, usize)> = Vec::with_capacity(expected_num);
    for (ci, chk) in expected_chunks.iter().enumerate() {
        for ri in 0..chk.num_rows() {
            expected_rows.push((ci, ri));
        }
    }
    let mut result_rows: Vec<(usize, usize)> = Vec::with_capacity(result_num);
    for (ci, chk) in result_chunks.iter().enumerate() {
        for ri in 0..chk.num_rows() {
            result_rows.push((ci, ri));
        }
    }

    let cmp_row = |a: Row<'_>, b: Row<'_>| -> Ordering {
        for (col, f) in cmp_funcs.iter().enumerate() {
            let c = f(a, col, b, col);
            if c < 0 {
                return Ordering::Less;
            }
            if c > 0 {
                return Ordering::Greater;
            }
        }
        Ordering::Equal
    };

    expected_rows.sort_by(|&(c1, r1), &(c2, r2)| {
        cmp_row(
            expected_chunks[c1].get_row(r1),
            expected_chunks[c2].get_row(r2),
        )
    });
    result_rows.sort_by(|&(c1, r1), &(c2, r2)| {
        cmp_row(result_chunks[c1].get_row(r1), result_chunks[c2].get_row(r2))
    });

    for i in 0..expected_rows.len() {
        let (ec, er) = expected_rows[i];
        let (rc, rr) = result_rows[i];
        assert_eq!(
            cmp_row(
                expected_chunks[ec].get_row(er),
                result_chunks[rc].get_row(rr)
            ),
            Ordering::Equal,
            "sorted row mismatch at index {i}"
        );
    }
}

#[allow(clippy::too_many_arguments)]
fn gen_nested_loop_result(
    sctx: &MockSession,
    join_type: JoinType,
    left_filter: &[ExprRef],
    right_filter: &[ExprRef],
    left_chunks: &[Chunk],
    right_chunks: &[Chunk],
    left_key_index: &[usize],
    right_key_index: &[usize],
    left_types: &[FieldType],
    right_types: &[FieldType],
    left_key_types: &[FieldType],
    right_key_types: &[FieldType],
    left_used: &[usize],
    right_used: &[usize],
    other_condition: &[ExprRef],
    result_types: &[FieldType],
) -> Vec<Chunk> {
    let eval_ctx = sctx.get_expr_ctx().get_eval_ctx();
    let eval_state = EvalState::new();
    let mut rpn = RpnState::default();
    let type_ctx = eval_ctx.type_ctx_ref();
    let max_chunk_size = 1024usize;
    let mut return_chks = Vec::new();
    let mut result_chk = chunk::new(result_types, max_chunk_size, max_chunk_size);
    let mut shallow_types = Vec::with_capacity(left_types.len() + right_types.len());
    shallow_types.extend_from_slice(left_types);
    shallow_types.extend_from_slice(right_types);
    let mut shallow_row = mut_row_from_types(&shallow_types);

    let mut eval_other = |lr: Row<'_>, rr: Row<'_>| -> bool {
        if other_condition.is_empty() {
            return true;
        }
        shallow_row.shallow_copy_partial_row(0, lr);
        shallow_row.shallow_copy_partial_row(left_types.len(), rr);
        let (ok, _) = eval_bool(
            &*eval_ctx,
            &eval_state,
            other_condition,
            shallow_row.to_row(),
        )
        .unwrap();
        ok
    };

    match join_type {
        JoinType::InnerJoin => {
            for lc in left_chunks {
                for li in 0..lc.num_rows() {
                    let lr = lc.get_row(li);
                    for rc in right_chunks {
                        for ri in 0..rc.num_rows() {
                            if result_chk.is_full() {
                                return_chks.push(result_chk);
                                result_chk =
                                    chunk::new(result_types, max_chunk_size, max_chunk_size);
                            }
                            let rr = rc.get_row(ri);
                            let mut valid = !contains_null_key(lr, left_key_index)
                                && !contains_null_key(rr, right_key_index);
                            if valid {
                                valid = equal_chunk_row(
                                    &type_ctx,
                                    lr,
                                    left_key_types,
                                    left_key_index,
                                    rr,
                                    right_key_types,
                                    right_key_index,
                                )
                                .unwrap();
                            }
                            if valid {
                                valid = eval_other(lr, rr);
                            }
                            if valid {
                                append_to_result_chk(
                                    Some(lr),
                                    Some(rr),
                                    left_used,
                                    right_used,
                                    &mut result_chk,
                                );
                            }
                        }
                    }
                }
            }
        }
        JoinType::LeftOuterJoin => {
            let mut filter_vec = Vec::new();
            for lc in left_chunks {
                let mut lc_mut = lc.clone();
                if !left_filter.is_empty() {
                    filter_vec = vectorized_filter(
                        &*eval_ctx,
                        &eval_state,
                        &mut rpn,
                        true,
                        left_filter,
                        &mut lc_mut,
                        std::mem::take(&mut filter_vec),
                    )
                    .unwrap();
                }
                for li in 0..lc_mut.num_rows() {
                    let filter_idx = lc_mut.sel().map_or(li, |s| s[li]);
                    let lr = lc_mut.get_row(li);
                    if !left_filter.is_empty() && !filter_vec[filter_idx] {
                        append_to_result_chk(
                            Some(lr),
                            None,
                            left_used,
                            right_used,
                            &mut result_chk,
                        );
                        if result_chk.is_full() {
                            return_chks.push(result_chk);
                            result_chk = chunk::new(result_types, max_chunk_size, max_chunk_size);
                        }
                        continue;
                    }
                    let mut matched = false;
                    for rc in right_chunks {
                        for ri in 0..rc.num_rows() {
                            if result_chk.is_full() {
                                return_chks.push(result_chk);
                                result_chk =
                                    chunk::new(result_types, max_chunk_size, max_chunk_size);
                            }
                            let rr = rc.get_row(ri);
                            let mut valid = !contains_null_key(lr, left_key_index)
                                && !contains_null_key(rr, right_key_index);
                            if valid {
                                valid = equal_chunk_row(
                                    &type_ctx,
                                    lr,
                                    left_key_types,
                                    left_key_index,
                                    rr,
                                    right_key_types,
                                    right_key_index,
                                )
                                .unwrap();
                            }
                            if valid {
                                valid = eval_other(lr, rr);
                            }
                            if valid {
                                matched = true;
                                append_to_result_chk(
                                    Some(lr),
                                    Some(rr),
                                    left_used,
                                    right_used,
                                    &mut result_chk,
                                );
                            }
                        }
                    }
                    if !matched {
                        append_to_result_chk(
                            Some(lr),
                            None,
                            left_used,
                            right_used,
                            &mut result_chk,
                        );
                        if result_chk.is_full() {
                            return_chks.push(result_chk);
                            result_chk = chunk::new(result_types, max_chunk_size, max_chunk_size);
                        }
                    }
                }
            }
        }
        JoinType::RightOuterJoin => {
            let mut filter_vec = Vec::new();
            for rc in right_chunks {
                let mut rc_mut = rc.clone();
                if !right_filter.is_empty() {
                    filter_vec = vectorized_filter(
                        &*eval_ctx,
                        &eval_state,
                        &mut rpn,
                        true,
                        right_filter,
                        &mut rc_mut,
                        std::mem::take(&mut filter_vec),
                    )
                    .unwrap();
                }
                for ri in 0..rc_mut.num_rows() {
                    let filter_idx = rc_mut.sel().map_or(ri, |s| s[ri]);
                    let rr = rc_mut.get_row(ri);
                    if !right_filter.is_empty() && !filter_vec[filter_idx] {
                        append_to_result_chk(
                            None,
                            Some(rr),
                            left_used,
                            right_used,
                            &mut result_chk,
                        );
                        if result_chk.is_full() {
                            return_chks.push(result_chk);
                            result_chk = chunk::new(result_types, max_chunk_size, max_chunk_size);
                        }
                        continue;
                    }
                    let mut matched = false;
                    for lc in left_chunks {
                        for li in 0..lc.num_rows() {
                            if result_chk.is_full() {
                                return_chks.push(result_chk);
                                result_chk =
                                    chunk::new(result_types, max_chunk_size, max_chunk_size);
                            }
                            let lr = lc.get_row(li);
                            let mut valid = !contains_null_key(lr, left_key_index)
                                && !contains_null_key(rr, right_key_index);
                            if valid {
                                valid = equal_chunk_row(
                                    &type_ctx,
                                    lr,
                                    left_key_types,
                                    left_key_index,
                                    rr,
                                    right_key_types,
                                    right_key_index,
                                )
                                .unwrap();
                            }
                            if valid {
                                valid = eval_other(lr, rr);
                            }
                            if valid {
                                matched = true;
                                append_to_result_chk(
                                    Some(lr),
                                    Some(rr),
                                    left_used,
                                    right_used,
                                    &mut result_chk,
                                );
                            }
                        }
                    }
                    if !matched {
                        append_to_result_chk(
                            None,
                            Some(rr),
                            left_used,
                            right_used,
                            &mut result_chk,
                        );
                        if result_chk.is_full() {
                            return_chks.push(result_chk);
                            result_chk = chunk::new(result_types, max_chunk_size, max_chunk_size);
                        }
                    }
                }
            }
        }
        other => panic!("unsupported join type {other:?}"),
    }

    if result_chk.num_rows() > 0 {
        return_chks.push(result_chk);
    }
    return_chks
}

#[allow(clippy::too_many_arguments)]
fn run_v2_probe_pipeline(
    sctx: &MockSession,
    left_chunks: &[Chunk],
    right_chunks: &[Chunk],
    left_key_index: &[usize],
    right_key_index: &[usize],
    left_key_types: &[FieldType],
    right_key_types: &[FieldType],
    left_types: &[FieldType],
    right_types: &[FieldType],
    right_as_build_side: bool,
    left_used: &[usize],
    right_used: &[usize],
    left_used_other: &[usize],
    right_used_other: &[usize],
    left_filter: &[ExprRef],
    right_filter: &[ExprRef],
    other_condition: &[ExprRef],
    concurrency: usize,
    join_type: JoinType,
    required_rows: usize,
) -> (Vec<Chunk>, Vec<FieldType>) {
    let (
        build_key_index,
        probe_key_index,
        build_key_types,
        probe_key_types,
        build_types,
        build_used,
        build_used_other,
        build_filter,
        probe_filter,
        need_used_flag,
    ) = if right_as_build_side {
        (
            right_key_index,
            left_key_index,
            right_key_types,
            left_key_types,
            right_types,
            right_used,
            right_used_other,
            right_filter,
            left_filter,
            join_type == JoinType::RightOuterJoin,
        )
    } else {
        (
            left_key_index,
            right_key_index,
            left_key_types,
            right_key_types,
            left_types,
            left_used,
            left_used_other,
            left_filter,
            right_filter,
            join_type == JoinType::LeftOuterJoin,
        )
    };

    let mut joined_types = Vec::with_capacity(left_types.len() + right_types.len());
    joined_types.extend_from_slice(left_types);
    joined_types.extend_from_slice(right_types);

    let mut result_types = Vec::with_capacity(left_used.len() + right_used.len());
    for &col_idx in left_used {
        let mut tp = left_types[col_idx].clone();
        if join_type == JoinType::RightOuterJoin {
            tp.del_flag(mysql::NotNullFlag);
        }
        result_types.push(tp);
    }
    for &col_idx in right_used {
        let mut tp = right_types[col_idx].clone();
        if join_type == JoinType::LeftOuterJoin {
            tp.del_flag(mysql::NotNullFlag);
        }
        result_types.push(tp);
    }

    let meta = new_table_meta(
        build_key_index,
        build_types,
        build_key_types,
        probe_key_types,
        build_used_other,
        Some(build_used),
        need_used_flag,
    );
    let (partition_number, partition_mask_offset) = setup_partition_info(concurrency);
    let ctx = HashJoinCtxV2Core {
        hash_table_meta: meta,
        join_type,
        right_as_build_side,
        concurrency,
        partition_number,
        partition_mask_offset,
        max_chunk_size: required_rows,
        enable_vectorized_expression: true,
        build_filter: build_filter.to_vec(),
        probe_filter: probe_filter.to_vec(),
        other_condition: other_condition.to_vec(),
        l_used: left_used.to_vec(),
        r_used: right_used.to_vec(),
        l_used_in_other_condition: left_used_other.to_vec(),
        r_used_in_other_condition: right_used_other.to_vec(),
    };

    let mut ht_ctx = HashTableContext::new(1, partition_number);
    let worker_alloc = ht_ctx.worker_alloc();
    let mut join_probe = new_join_probe(
        &ctx,
        0,
        join_type,
        probe_key_index.to_vec(),
        &joined_types,
        probe_key_types.to_vec(),
        right_as_build_side,
    );

    let has_nullable_build_key = build_key_types
        .iter()
        .any(|t| !mysql::has_not_null_flag(t.get_flag()));
    let mut builder = create_row_table_builder(
        build_key_index.to_vec(),
        build_key_types.to_vec(),
        partition_number,
        has_nullable_build_key,
        !build_filter.is_empty(),
        join_probe.need_scan_row_table(),
    );

    let eval_ctx = sctx.get_expr_ctx().get_eval_ctx();
    let eval_state = EvalState::new();
    let mut rpn = RpnState::default();
    let type_ctx = eval_ctx.type_ctx_ref();
    let killer = SqlKiller::default();

    let (build_chunks, probe_chunks) = if right_as_build_side {
        (right_chunks, left_chunks)
    } else {
        (left_chunks, right_chunks)
    };

    for bc in build_chunks {
        let mut bc_mut = bc.clone();
        builder
            .process_one_chunk(
                &mut bc_mut,
                &type_ctx,
                &*eval_ctx,
                &eval_state,
                &mut rpn,
                true,
                build_filter,
                &ctx.hash_table_meta,
                partition_mask_offset,
                partition_number,
                &mut ht_ctx,
                0,
                &worker_alloc,
                &killer,
            )
            .expect("process_one_chunk");
    }
    builder.append_remaining_row_locations(0, &mut ht_ctx, need_used_flag);
    ht_ctx
        .merge_row_tables_to_hash_table(partition_number, &[])
        .expect("merge_row_tables_to_hash_table");
    for p in 0..partition_number {
        let seg_len = ht_ctx.hash_table.tables[p]
            .as_ref()
            .unwrap()
            .row_data
            .segments
            .len();
        ht_ctx.build(BuildTask {
            partition_idx: p,
            seg_start_idx: 0,
            seg_end_idx: seg_len,
        });
    }

    let mut result_chunks = Vec::new();
    let mut out_chk = chunk::new(&result_types, required_rows, required_rows);
    let spilled = vec![false; partition_number];
    for pc in probe_chunks {
        join_probe
            .set_chunk_for_probe(
                pc.clone(),
                &type_ctx,
                &*eval_ctx,
                &eval_state,
                &mut rpn,
                &ctx,
                &ht_ctx.hash_table,
                &ht_ctx.tag_helper,
                &spilled,
            )
            .expect("set_chunk_for_probe");
        while !join_probe.is_current_chunk_probe_done() {
            join_probe
                .probe(
                    &mut out_chk,
                    &*eval_ctx,
                    &eval_state,
                    &mut rpn,
                    &ctx,
                    &ht_ctx.hash_table,
                    &ht_ctx.tag_helper,
                    &killer,
                )
                .expect("probe");
            if out_chk.is_full() {
                result_chunks.push(out_chk);
                out_chk = chunk::new(&result_types, required_rows, required_rows);
            }
        }
    }

    if join_probe.need_scan_row_table() {
        let mut scan_probes: Vec<JoinProbeV2> = (0..concurrency)
            .map(|wid| {
                new_join_probe(
                    &ctx,
                    wid,
                    join_type,
                    probe_key_index.to_vec(),
                    &joined_types,
                    probe_key_types.to_vec(),
                    right_as_build_side,
                )
            })
            .collect();
        for prober in &mut scan_probes {
            prober.init_for_scan_row_table(&ht_ctx.hash_table, concurrency);
            while !prober.is_scan_row_table_done() {
                prober
                    .scan_row_table(&mut out_chk, &ht_ctx.hash_table, &ctx, &killer)
                    .expect("scan_row_table");
                if out_chk.is_full() {
                    result_chunks.push(out_chk);
                    out_chk = chunk::new(&result_types, required_rows, required_rows);
                }
            }
        }
    }

    if out_chk.num_rows() > 0 {
        result_chunks.push(out_chk);
    }
    check_virtual_rows(&result_chunks);
    (result_chunks, result_types)
}

#[allow(clippy::too_many_arguments)]
fn test_join_probe(
    with_sel: bool,
    left_key_index: &[usize],
    right_key_index: &[usize],
    left_key_types: &[FieldType],
    right_key_types: &[FieldType],
    left_types: &[FieldType],
    right_types: &[FieldType],
    right_as_build_side: bool,
    left_used_opt: Option<&[usize]>,
    right_used_opt: Option<&[usize]>,
    left_used_other: &[usize],
    right_used_other: &[usize],
    left_filter: &[ExprRef],
    right_filter: &[ExprRef],
    other_condition: &[ExprRef],
    concurrency: usize,
    join_type: JoinType,
    input_row_number: usize,
    seed: u64,
) {
    let left_used: Vec<usize> = match left_used_opt {
        Some(v) => v.to_vec(),
        None => (0..left_types.len()).collect(),
    };
    let right_used: Vec<usize> = match right_used_opt {
        Some(v) => v.to_vec(),
        None => (0..right_types.len()).collect(),
    };
    let (build_types, probe_types) = if right_as_build_side {
        (right_types, left_types)
    } else {
        (left_types, right_types)
    };

    let chunk_number = 3usize;
    let selected: Vec<bool> = (0..input_row_number).map(|i| i % 3 == 0).collect();
    let mut build_chunks = Vec::with_capacity(chunk_number);
    let mut probe_chunks = Vec::with_capacity(chunk_number);

    for i in 0..chunk_number {
        if build_types.len() >= probe_types.len() {
            let bc = gen_random_chunk(build_types, input_row_number, seed + (i as u64) * 31 + 1);
            let mut pc = gen_random_chunk(
                probe_types,
                input_row_number * 2 / 3,
                seed + (i as u64) * 31 + 17,
            );
            copy_selected_chunk_rows(&bc, &mut pc, &selected);
            build_chunks.push(bc);
            probe_chunks.push(pc);
        } else {
            let pc = gen_random_chunk(probe_types, input_row_number, seed + (i as u64) * 31 + 1);
            let mut bc = gen_random_chunk(
                build_types,
                input_row_number * 2 / 3,
                seed + (i as u64) * 31 + 17,
            );
            copy_selected_chunk_rows(&pc, &mut bc, &selected);
            build_chunks.push(bc);
            probe_chunks.push(pc);
        }
    }

    if with_sel {
        let sel: Vec<usize> = (0..input_row_number).filter(|i| i % 9 != 0).collect();
        for c in &mut build_chunks {
            let capped: Vec<usize> = sel.iter().copied().filter(|&x| x < c.num_rows()).collect();
            c.set_sel(Some(capped));
        }
        for c in &mut probe_chunks {
            let capped: Vec<usize> = sel.iter().copied().filter(|&x| x < c.num_rows()).collect();
            c.set_sel(Some(capped));
        }
    }

    let (left_chunks, right_chunks) = if right_as_build_side {
        (&probe_chunks, &build_chunks)
    } else {
        (&build_chunks, &probe_chunks)
    };

    let sctx = MockSession::new(0);
    let (result_chunks, result_types) = run_v2_probe_pipeline(
        &sctx,
        left_chunks,
        right_chunks,
        left_key_index,
        right_key_index,
        left_key_types,
        right_key_types,
        left_types,
        right_types,
        right_as_build_side,
        &left_used,
        &right_used,
        left_used_other,
        right_used_other,
        left_filter,
        right_filter,
        other_condition,
        concurrency,
        join_type,
        1024,
    );

    let expected_chunks = gen_nested_loop_result(
        &sctx,
        join_type,
        left_filter,
        right_filter,
        left_chunks,
        right_chunks,
        left_key_index,
        right_key_index,
        left_types,
        right_types,
        left_key_types,
        right_key_types,
        &left_used,
        &right_used,
        other_condition,
        &result_types,
    );
    check_chunks_equal(&expected_chunks, &result_chunks, &result_types);
}

fn all_18_non_null_types() -> Vec<FieldType> {
    let tiny_tp = ft_flag(mysql::TypeTiny, mysql::NotNullFlag);
    let int_tp = ft_flag(mysql::TypeLonglong, mysql::NotNullFlag);
    let uint_tp = ft_flag(
        mysql::TypeLonglong,
        mysql::NotNullFlag | mysql::UnsignedFlag,
    );
    let year_tp = ft_flag(mysql::TypeYear, mysql::NotNullFlag);
    let dur_tp = ft_flag(mysql::TypeDuration, mysql::NotNullFlag);
    let mut enum_tp = ft_flag(mysql::TypeEnum, mysql::NotNullFlag);
    enum_tp.set_elems(Some(vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]));
    let mut enum_int_tp = ft_flag(
        mysql::TypeEnum,
        mysql::NotNullFlag | mysql::EnumSetAsIntFlag,
    );
    enum_int_tp.set_elems(Some(vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]));
    let mut set_tp = ft_flag(mysql::TypeSet, mysql::NotNullFlag);
    set_tp.set_elems(Some(vec![b"x".to_vec(), b"y".to_vec()]));
    let bit_tp = ft_flag(mysql::TypeBit, mysql::NotNullFlag);
    let json_tp = ft_flag(mysql::TypeJSON, mysql::NotNullFlag);
    let float_tp = ft_flag(mysql::TypeFloat, mysql::NotNullFlag);
    let double_tp = ft_flag(mysql::TypeDouble, mysql::NotNullFlag);
    let string_tp = ft_flag(mysql::TypeVarString, mysql::NotNullFlag);
    let datetime_tp = ft_flag(mysql::TypeDatetime, mysql::NotNullFlag);
    let decimal_tp = ft_flag(mysql::TypeNewDecimal, mysql::NotNullFlag);
    let timestamp_tp = ft_flag(mysql::TypeTimestamp, mysql::NotNullFlag);
    let date_tp = ft_flag(mysql::TypeDate, mysql::NotNullFlag);
    let blob_tp = ft_flag(mysql::TypeBlob, mysql::NotNullFlag);
    vec![
        tiny_tp,
        int_tp,
        uint_tp,
        year_tp,
        dur_tp,
        enum_tp,
        enum_int_tp,
        set_tp,
        bit_tp,
        json_tp,
        float_tp,
        double_tp,
        string_tp,
        datetime_tp,
        decimal_tp,
        timestamp_tp,
        date_tp,
        blob_tp,
    ]
}

fn run_basic_suite(join_type: JoinType, concurrency: usize, with_filter: bool) {
    let tiny_tp = ft_flag(mysql::TypeTiny, mysql::NotNullFlag);
    let int_tp = ft_flag(mysql::TypeLonglong, mysql::NotNullFlag);
    let uint_tp = ft_flag(
        mysql::TypeLonglong,
        mysql::NotNullFlag | mysql::UnsignedFlag,
    );
    let string_tp = ft_flag(mysql::TypeVarString, mysql::NotNullFlag);

    let l_types = vec![
        int_tp.clone(),
        string_tp.clone(),
        uint_tp.clone(),
        string_tp.clone(),
        tiny_tp.clone(),
    ];
    let mut r_types = l_types.clone();
    r_types.extend_from_slice(&l_types);
    let mut r_types1 = vec![
        uint_tp.clone(),
        string_tp.clone(),
        int_tp.clone(),
        string_tp.clone(),
        tiny_tp.clone(),
    ];
    r_types1.extend_from_slice(&r_types1.clone());

    let sctx = MockSession::new(0);
    let simple_filter = create_simple_filter(&sctx);
    let filter_variants: &[bool] = if with_filter {
        &[false, true]
    } else {
        &[false]
    };

    type BasicCase<'a> = (
        &'a [usize],
        &'a [usize],
        Vec<FieldType>,
        Vec<FieldType>,
        &'a [FieldType],
        &'a [FieldType],
        Option<&'a [usize]>,
        Option<&'a [usize]>,
    );
    let cases: Vec<BasicCase<'_>> = vec![
        (
            &[0],
            &[0],
            vec![int_tp.clone()],
            vec![int_tp.clone()],
            &l_types,
            &r_types,
            None,
            None,
        ),
        (
            &[0],
            &[0],
            vec![int_tp.clone()],
            vec![int_tp.clone()],
            &l_types,
            &r_types,
            Some(&[0, 1, 2, 3]),
            Some(&[]),
        ),
        (
            &[0],
            &[0],
            vec![int_tp.clone()],
            vec![int_tp.clone()],
            &l_types,
            &r_types,
            Some(&[]),
            Some(&[0, 1, 2, 3]),
        ),
        (
            &[0],
            &[0],
            vec![int_tp.clone()],
            vec![int_tp.clone()],
            &l_types,
            &r_types,
            Some(&[]),
            Some(&[]),
        ),
        (
            &[0],
            &[0],
            vec![int_tp.clone()],
            vec![int_tp.clone()],
            &l_types,
            &r_types,
            Some(&[0, 2]),
            Some(&[1, 3]),
        ),
        (
            &[0],
            &[0],
            vec![int_tp.clone()],
            vec![uint_tp.clone()],
            &l_types,
            &r_types1,
            Some(&[0, 1, 2, 3]),
            Some(&[0, 1, 2, 3]),
        ),
        (
            &[0, 1],
            &[0, 1],
            vec![int_tp.clone(), string_tp.clone()],
            vec![int_tp.clone(), string_tp.clone()],
            &l_types,
            &r_types,
            Some(&[0, 1, 2, 3]),
            Some(&[0, 1, 2, 3]),
        ),
    ];

    for (ci, tc) in cases.iter().enumerate() {
        for &right_as_build in &[true, false] {
            for &use_filter in filter_variants {
                let (lf, rf): (&[ExprRef], &[ExprRef]) = if !use_filter {
                    (&[], &[])
                } else if join_type == JoinType::LeftOuterJoin {
                    (&simple_filter, &[])
                } else {
                    (&[], &simple_filter)
                };
                test_join_probe(
                    false,
                    tc.0,
                    tc.1,
                    &tc.2,
                    &tc.3,
                    tc.4,
                    tc.5,
                    right_as_build,
                    tc.6,
                    tc.7,
                    &[],
                    &[],
                    lf,
                    rf,
                    &[],
                    concurrency,
                    join_type,
                    80,
                    100 + (ci as u64) * 17,
                );
                test_join_probe(
                    false,
                    tc.0,
                    tc.1,
                    &to_nullable_types(&tc.2),
                    &to_nullable_types(&tc.3),
                    &to_nullable_types(tc.4),
                    &to_nullable_types(tc.5),
                    right_as_build,
                    tc.6,
                    tc.7,
                    &[],
                    &[],
                    lf,
                    rf,
                    &[],
                    concurrency,
                    join_type,
                    80,
                    200 + (ci as u64) * 17,
                );
            }
        }
    }
}

fn run_all_join_keys_suite(join_type: JoinType, concurrency: usize) {
    let l_types = all_18_non_null_types();
    let r_types = l_types.clone();
    let nullable_l = to_nullable_types(&l_types);
    let nullable_r = to_nullable_types(&r_types);
    let used: Vec<usize> = (0..l_types.len()).collect();

    for i in 0..l_types.len() {
        for &right_as_build in &[true, false] {
            let kt = vec![l_types[i].clone()];
            let nkt = to_nullable_types(&kt);
            test_join_probe(
                false,
                &[i],
                &[i],
                &kt,
                &kt,
                &l_types,
                &r_types,
                right_as_build,
                Some(&used),
                Some(&used),
                &[],
                &[],
                &[],
                &[],
                &[],
                concurrency,
                join_type,
                50,
                300 + (i as u64) * 13,
            );
            test_join_probe(
                false,
                &[i],
                &[i],
                &nkt,
                &nkt,
                &nullable_l,
                &nullable_r,
                right_as_build,
                Some(&used),
                Some(&used),
                &[],
                &[],
                &[],
                &[],
                &[],
                concurrency,
                join_type,
                50,
                400 + (i as u64) * 13,
            );
        }
    }

    // 4 composite key modes: fixed-inlined (1,2), var-inlined (1,17), fixed-not-inlined (1,13),
    // var-not-inlined (1,14).
    for &(k0, k1, seed) in &[(1, 2, 500u64), (1, 17, 520), (1, 13, 540), (1, 14, 560)] {
        let kt = vec![l_types[k0].clone(), l_types[k1].clone()];
        let nkt = to_nullable_types(&kt);
        for &right_as_build in &[true, false] {
            test_join_probe(
                false,
                &[k0, k1],
                &[k0, k1],
                &kt,
                &kt,
                &l_types,
                &r_types,
                right_as_build,
                Some(&used),
                Some(&used),
                &[],
                &[],
                &[],
                &[],
                &[],
                concurrency,
                join_type,
                50,
                seed,
            );
            test_join_probe(
                false,
                &[k0, k1],
                &[k0, k1],
                &nkt,
                &nkt,
                &nullable_l,
                &nullable_r,
                right_as_build,
                Some(&used),
                Some(&used),
                &[],
                &[],
                &[],
                &[],
                &[],
                concurrency,
                join_type,
                50,
                seed + 7,
            );
        }
    }
}

fn run_other_cond_and_sel_suite(join_type: JoinType, concurrency: usize, with_sel: bool) {
    let int_tp = ft_flag(mysql::TypeLonglong, mysql::NotNullFlag);
    let nullable_int_tp = ft(mysql::TypeLonglong);
    let uint_tp = ft_flag(
        mysql::TypeLonglong,
        mysql::NotNullFlag | mysql::UnsignedFlag,
    );
    let string_tp = ft_flag(mysql::TypeVarString, mysql::NotNullFlag);

    let l_types = vec![
        int_tp.clone(),
        int_tp.clone(),
        string_tp.clone(),
        uint_tp.clone(),
        string_tp.clone(),
    ];
    let mut r_types = l_types.clone();
    r_types.extend_from_slice(&l_types);

    let sctx = MockSession::new(0);
    let other_cond = create_gt_other_condition(
        &sctx,
        1,
        nullable_int_tp.clone(),
        8,
        nullable_int_tp.clone(),
    );
    let simple_filter = create_simple_filter(&sctx);
    let filter_variants: &[bool] = if join_type == JoinType::InnerJoin {
        &[false]
    } else {
        &[false, true]
    };

    for &right_as_build in &[true, false] {
        for &use_filter in filter_variants {
            let (lf, rf): (&[ExprRef], &[ExprRef]) = if !use_filter {
                (&[], &[])
            } else if join_type == JoinType::LeftOuterJoin {
                (&simple_filter, &[])
            } else {
                (&[], &simple_filter)
            };
            type UsedPair<'a> = (Option<&'a [usize]>, Option<&'a [usize]>);
            let used_combos: &[UsedPair<'_>] = &[
                (Some(&[1, 2, 4]), Some(&[0])),
                (Some(&[]), Some(&[])),
                (None, None),
            ];
            for (ci, &(lu, ru)) in used_combos.iter().enumerate() {
                test_join_probe(
                    with_sel,
                    &[0],
                    &[0],
                    std::slice::from_ref(&int_tp),
                    std::slice::from_ref(&int_tp),
                    &l_types,
                    &r_types,
                    right_as_build,
                    lu,
                    ru,
                    &[1],
                    &[3],
                    lf,
                    rf,
                    &other_cond,
                    concurrency,
                    join_type,
                    if with_sel { 120 } else { 80 },
                    600 + (ci as u64) * 19,
                );
                test_join_probe(
                    with_sel,
                    &[0],
                    &[0],
                    std::slice::from_ref(&nullable_int_tp),
                    std::slice::from_ref(&nullable_int_tp),
                    &to_nullable_types(&l_types),
                    &to_nullable_types(&r_types),
                    right_as_build,
                    lu,
                    ru,
                    &[1],
                    &[3],
                    lf,
                    rf,
                    &other_cond,
                    concurrency,
                    join_type,
                    if with_sel { 120 } else { 80 },
                    700 + (ci as u64) * 19,
                );
            }
        }
    }
}

#[test]
fn test_inner_join_probe_basic() {
    run_basic_suite(JoinType::InnerJoin, 4, false);
}

#[test]
fn test_inner_join_probe_all_join_keys() {
    run_all_join_keys_suite(JoinType::InnerJoin, 4);
}

#[test]
fn test_inner_join_probe_other_condition() {
    run_other_cond_and_sel_suite(JoinType::InnerJoin, 4, false);
}

#[test]
fn test_inner_join_probe_with_sel() {
    run_other_cond_and_sel_suite(JoinType::InnerJoin, 4, true);
}

#[test]
fn test_left_outer_join_probe_basic() {
    run_basic_suite(JoinType::LeftOuterJoin, 4, true);
}

#[test]
fn test_left_outer_join_probe_all_join_keys() {
    run_all_join_keys_suite(JoinType::LeftOuterJoin, 4);
}

#[test]
fn test_left_outer_join_probe_other_condition() {
    run_other_cond_and_sel_suite(JoinType::LeftOuterJoin, 4, false);
}

#[test]
fn test_left_outer_join_probe_with_sel() {
    run_other_cond_and_sel_suite(JoinType::LeftOuterJoin, 4, true);
}

#[test]
fn test_right_outer_join_probe_basic() {
    run_basic_suite(JoinType::RightOuterJoin, 3, true);
}

#[test]
fn test_right_outer_join_probe_all_join_keys() {
    run_all_join_keys_suite(JoinType::RightOuterJoin, 3);
}

#[test]
fn test_right_outer_join_probe_other_condition() {
    run_other_cond_and_sel_suite(JoinType::RightOuterJoin, 3, false);
}

#[test]
fn test_right_outer_join_probe_with_sel() {
    run_other_cond_and_sel_suite(JoinType::RightOuterJoin, 3, true);
}

/// Drives Rust's existing Hash Join v1 Core (`BuildWorkerV1` + `ProbeWorkerV1` + `new_joiner`)
/// synchronously so we can differentially validate Hash Join v2 Core against v1 Core.
#[allow(clippy::too_many_arguments)]
fn run_v1_core_pipeline(
    sctx: &MockSession,
    left_chunks: &[Chunk],
    right_chunks: &[Chunk],
    left_key_index: &[usize],
    right_key_index: &[usize],
    left_types: &[FieldType],
    right_types: &[FieldType],
    right_as_build_side: bool,
    left_used: &[usize],
    right_used: &[usize],
    other_condition: &[ExprRef],
    join_type: JoinType,
    required_rows: usize,
) -> Vec<Chunk> {
    let use_outer_to_build = (join_type == JoinType::LeftOuterJoin && !right_as_build_side)
        || (join_type == JoinType::RightOuterJoin && right_as_build_side);
    let is_outer_join =
        join_type == JoinType::LeftOuterJoin || join_type == JoinType::RightOuterJoin;
    let outer_is_right = match join_type {
        JoinType::RightOuterJoin => true,
        JoinType::LeftOuterJoin => false,
        JoinType::InnerJoin => !right_as_build_side,
        other => panic!("unsupported join type {other:?}"),
    };

    let (build_chunks, probe_chunks, build_key_idx, probe_key_idx, build_types, probe_types) =
        if right_as_build_side {
            (
                right_chunks,
                left_chunks,
                right_key_index,
                left_key_index,
                right_types,
                left_types,
            )
        } else {
            (
                left_chunks,
                right_chunks,
                left_key_index,
                right_key_index,
                left_types,
                right_types,
            )
        };

    let build_key_types: Vec<FieldType> = build_key_idx
        .iter()
        .map(|&i| build_types[i].clone())
        .collect();
    let probe_key_types: Vec<FieldType> = probe_key_idx
        .iter()
        .map(|&i| probe_types[i].clone())
        .collect();

    let eval_ctx = sctx.get_expr_ctx().get_eval_ctx();
    let type_ctx = eval_ctx.type_ctx_ref().into_owned();
    let joiner_ctx = JoinerCtx {
        eval_ctx: Arc::clone(&eval_ctx),
        enable_vectorized_expression: true,
        init_chunk_size: required_rows,
        max_chunk_size: required_rows,
    };

    let default_inner_len = if outer_is_right {
        left_types.len()
    } else {
        right_types.len()
    };
    let default_inner = vec![Datum::default(); default_inner_len];
    let children_used = [left_used.to_vec(), right_used.to_vec()];
    let joiner = new_joiner(
        &joiner_ctx,
        join_type,
        outer_is_right,
        &default_inner,
        other_condition.to_vec(),
        left_types,
        right_types,
        Some(&children_used),
        false,
    )
    .expect("new_joiner");

    let ctx = HashJoinCtxV1 {
        sess_ctx: joiner_ctx,
        concurrency: 1,
        is_null_eq: vec![false; build_key_idx.len()],
        join_type,
        is_null_aware: false,
        use_outer_to_build,
        is_outer_join,
        probe_types: probe_key_types,
        build_types: build_key_types.clone(),
        outer_filter: Vec::new(),
    };

    let h_ctx = HashContext {
        all_types: build_key_types,
        key_col_idx: build_key_idx.to_vec(),
        na_key_col_idx: Vec::new(),
        ..HashContext::default()
    };
    let materialize = |chks: &[Chunk], types: &[FieldType]| -> Vec<Chunk> {
        chks.iter()
            .map(|c| {
                if c.sel().is_none() {
                    return c.clone();
                }
                let mut out = new_chunk_with_capacity(types, c.num_rows().max(1));
                for r in 0..c.num_rows() {
                    out.append_row(c.get_row(r));
                }
                out
            })
            .collect()
    };
    let build_chunks_mat = materialize(build_chunks, build_types);
    let probe_chunks_mat = materialize(probe_chunks, probe_types);

    let mut row_container =
        new_hash_row_container(type_ctx.clone(), required_rows, h_ctx, build_types.to_vec());
    let mem_tracker = new_tracker(0, -1);
    let mut outer_matched_status = Vec::new();
    let mut build_worker = BuildWorkerV1::new(build_key_idx.to_vec(), Vec::new());
    for bc in &build_chunks_mat {
        build_worker
            .build_hash_table_for_chunk(
                &ctx,
                &mut row_container,
                &mut outer_matched_status,
                &mem_tracker,
                bc.clone(),
            )
            .expect("v1 build");
    }

    let slot: BuildSideSlot = Arc::new(OnceLock::new());
    let _ = slot.set(BuildSide {
        row_container,
        outer_matched_status,
    });

    let mut result_types = Vec::with_capacity(left_used.len() + right_used.len());
    for &i in left_used {
        let mut tp = left_types[i].clone();
        if join_type == JoinType::RightOuterJoin {
            tp.del_flag(mysql::NotNullFlag);
        }
        result_types.push(tp);
    }
    for &i in right_used {
        let mut tp = right_types[i].clone();
        if join_type == JoinType::LeftOuterJoin {
            tp.del_flag(mysql::NotNullFlag);
        }
        result_types.push(tp);
    }

    let mut probe_worker = ProbeWorkerV1::new(0, probe_key_idx.to_vec(), Vec::new(), joiner);
    probe_worker.begin(&ctx, Arc::clone(&slot));
    let killer = SqlKiller::default();

    let mut result_chunks = Vec::new();
    let mut out_chk = chunk::new(&result_types, required_rows, required_rows);
    for pc in &probe_chunks_mat {
        let mut pc_mut = pc.clone();
        loop {
            let step = if use_outer_to_build {
                probe_worker
                    .join2_chunk_for_outer_hash_join(&type_ctx, &killer, &pc_mut, &mut out_chk)
                    .expect("v1 outer probe")
            } else {
                probe_worker
                    .join2_chunk(&ctx, &type_ctx, &killer, &mut pc_mut, &mut out_chk)
                    .expect("v1 probe")
            };
            match step {
                ProbeStep::Full => {
                    result_chunks.push(out_chk);
                    out_chk = chunk::new(&result_types, required_rows, required_rows);
                }
                ProbeStep::Done => break,
            }
        }
    }

    if use_outer_to_build {
        while let ProbeStep::Full = probe_worker
            .handle_unmatched_rows_from_hash_table(1, &mut out_chk)
            .expect("v1 unmatched")
        {
            result_chunks.push(out_chk);
            out_chk = chunk::new(&result_types, required_rows, required_rows);
        }
    }
    if out_chk.num_rows() > 0 {
        result_chunks.push(out_chk);
    }
    result_chunks
}

/// Randomized differential property test comparing Rust Hash Join v2 Core against Rust Hash Join
/// v1 Core across Inner / LeftOuter / RightOuter, inner/outer build, NULL keys, many-to-many
/// duplicate keys, `utf8mb4_general_ci` collation, `other_condition`, `Sel`, and small
/// `required_rows` forcing frequent resumption across chunk & 32-row batch boundaries.
#[test]
fn test_v2_core_matches_v1_core_randomized() {
    let sctx = MockSession::new(0);
    let int_tp = ft(mysql::TypeLonglong);
    let mut ci_str_tp = ft(mysql::TypeVarchar);
    ci_str_tp.set_collate("utf8mb4_general_ci");
    let l_types = vec![int_tp.clone(), ci_str_tp.clone(), int_tp.clone()];
    let r_types = vec![int_tp.clone(), ci_str_tp.clone(), int_tp.clone()];
    let other_cond = create_gt_other_condition(&sctx, 2, int_tp.clone(), 5, int_tp.clone());

    let gen_skewed_chunk = |seed: u64, rows: usize, with_sel: bool| -> Chunk {
        let mut rng = Rng64::new(seed);
        let mut chk = new_chunk_with_capacity(&l_types, rows);
        let tokens: &[&[u8]] = &[b"Alpha", b"alpha", b"ALPHA", b"Beta", b"beta", b"Gamma"];
        for _ in 0..rows {
            // High duplication + ~15% NULLs to exercise chains and NULL exclusion.
            if rng.next_usize(7) == 0 {
                chk.append_null(0);
            } else {
                chk.append_int64(0, (rng.next_u64() % 6) as i64);
            }
            if rng.next_usize(8) == 0 {
                chk.append_null(1);
            } else {
                chk.append_string(1, tokens[rng.next_usize(tokens.len())]);
            }
            if rng.next_usize(10) == 0 {
                chk.append_null(2);
            } else {
                chk.append_int64(2, (rng.next_u64() % 20) as i64 - 10);
            }
        }
        if with_sel {
            let sel: Vec<usize> = (0..rows).filter(|i| i % 4 != 1).collect();
            chk.set_sel(Some(sel));
        }
        chk
    };

    for &join_type in &[
        JoinType::InnerJoin,
        JoinType::LeftOuterJoin,
        JoinType::RightOuterJoin,
    ] {
        for &right_as_build in &[true, false] {
            for &use_other in &[false, true] {
                for &(with_sel, req_rows, seed) in &[
                    (false, 3usize, 1001u64),
                    (true, 7usize, 2002u64),
                    (false, 31usize, 3003u64),
                    (true, 33usize, 4004u64),
                ] {
                    let left_chunks = vec![
                        gen_skewed_chunk(seed, 28, with_sel),
                        gen_skewed_chunk(seed + 11, 24, with_sel),
                    ];
                    let right_chunks = vec![
                        gen_skewed_chunk(seed + 23, 26, with_sel),
                        gen_skewed_chunk(seed + 37, 22, with_sel),
                    ];
                    let oc: &[ExprRef] = if use_other { &other_cond } else { &[] };
                    let (lu_other, ru_other): (&[usize], &[usize]) =
                        if use_other { (&[2], &[2]) } else { (&[], &[]) };
                    let key_idx = &[0, 1];
                    let key_types = vec![int_tp.clone(), ci_str_tp.clone()];
                    let l_used = &[0, 1, 2];
                    let r_used = &[0, 1, 2];

                    let (v2_chunks, result_types) = run_v2_probe_pipeline(
                        &sctx,
                        &left_chunks,
                        &right_chunks,
                        key_idx,
                        key_idx,
                        &key_types,
                        &key_types,
                        &l_types,
                        &r_types,
                        right_as_build,
                        l_used,
                        r_used,
                        lu_other,
                        ru_other,
                        &[],
                        &[],
                        oc,
                        4,
                        join_type,
                        req_rows,
                    );
                    let v1_chunks = run_v1_core_pipeline(
                        &sctx,
                        &left_chunks,
                        &right_chunks,
                        key_idx,
                        key_idx,
                        &l_types,
                        &r_types,
                        right_as_build,
                        l_used,
                        r_used,
                        oc,
                        join_type,
                        req_rows,
                    );
                    check_chunks_equal(&v1_chunks, &v2_chunks, &result_types);
                }
            }
        }
    }
}

/// Verifies Go's exact concurrency-1 batch-end unmatched-row ordering and `remain_cap` placement
/// in `outerJoinProbe.probeForInnerSideBuild` (`v2-spec.md` §4.6).
#[test]
fn test_outer_inner_build_concurrency1_unmatched_order_and_remain_cap() {
    let sctx = MockSession::new(0);
    let int_tp = ft_flag(mysql::TypeLonglong, mysql::NotNullFlag);
    let types = vec![int_tp.clone()];

    // Build side (inner): keys [1, 3]
    let mut build_chk = new_chunk_with_capacity(&types, 2);
    build_chk.append_int64(0, 1);
    build_chk.append_int64(0, 3);

    // Probe side (outer): keys [0, 1, 2, 3, 4]
    let mut probe_chk = new_chunk_with_capacity(&types, 5);
    for k in 0..5 {
        probe_chk.append_int64(0, k);
    }

    // With required_rows = 4 and concurrency = 1, `probeForInnerSideBuild` decrements
    // `remain_cap` on every iteration (including end-of-chain transitions):
    //   iter 1: row 0 (no match) -> row=1, remain_cap=3
    //   iter 2: row 1 (match 1)  -> emit (1,1), next=NIL, remain_cap=2
    //   iter 3: row 1 (end)      -> row=2, remain_cap=1
    //   iter 4: row 2 (no match) -> row=3, remain_cap=0
    // Batch 1 emits matched (1,1) first, then batch-end unmatched (0,NULL) and (2,NULL).
    // Batch 2 continues at row 3: emits matched (3,3), then unmatched (4,NULL).
    let (chunks, _) = run_v2_probe_pipeline(
        &sctx,
        &[probe_chk],
        &[build_chk],
        &[0],
        &[0],
        std::slice::from_ref(&int_tp),
        std::slice::from_ref(&int_tp),
        &types,
        &types,
        true,
        &[0],
        &[0],
        &[],
        &[],
        &[],
        &[],
        &[],
        1,
        JoinType::LeftOuterJoin,
        4,
    );

    let mut actual: Vec<(i64, Option<i64>)> = Vec::new();
    for chk in &chunks {
        assert!(
            chk.num_rows() <= 4,
            "output chunk {} exceeded required_rows 4",
            chk.num_rows()
        );
        for r in 0..chk.num_rows() {
            let row = chk.get_row(r);
            let l = row.get_int64(0);
            let rv = if row.is_null(1) {
                None
            } else {
                Some(row.get_int64(1))
            };
            actual.push((l, rv));
        }
    }
    // Exact Go batch-end unmatched order across the two batches.
    assert_eq!(
        actual,
        vec![(1, Some(1)), (0, None), (2, None), (3, Some(3)), (4, None)]
    );
}

/// Tests S5 `spilled_partitions` seam, `SqlKiller` cancellation + `in_complete_chunk` restoration,
/// `SetChunkForProbe` unfinished-chunk error, `reset_probe`, and probe-only `other_condition`
/// (`column_count_needed_for_other_condition == 0`).
#[test]
fn test_probe_spill_seam_killer_and_probe_only_other_condition() {
    let sctx = MockSession::new(0);
    let eval_ctx = sctx.get_expr_ctx().get_eval_ctx();
    let eval_state = EvalState::new();
    let mut rpn = RpnState::default();
    let type_ctx = eval_ctx.type_ctx_ref();

    let int_tp = ft_flag(mysql::TypeLonglong, mysql::NotNullFlag);
    let types = vec![int_tp.clone(), int_tp.clone()];

    // Probe-only other_condition: left col 1 > 5 (zero build columns referenced).
    let probe_only_oc = vec![
        new_function(
            &*sctx.get_expr_ctx(),
            ast::GT,
            ft(mysql::TypeTiny),
            vec![
                Expr::Column(Column {
                    index: 1,
                    ret_type: Arc::new(int_tp.clone()),
                    ..Column::default()
                })
                .into_ref(),
                Expr::Constant(Constant::new(new_int_datum(5), int_tp.clone())).into_ref(),
            ],
        )
        .unwrap(),
    ];

    let mut lc = new_chunk_with_capacity(&types, 10);
    let mut rc = new_chunk_with_capacity(&types, 10);
    for i in 0..10i64 {
        lc.append_int64(0, i);
        lc.append_int64(1, i);
        rc.append_int64(0, i);
        rc.append_int64(1, i * 10);
    }

    // 1. Probe-only other_condition (meta.column_count_needed_for_other_condition == 0).
    for &jt in &[JoinType::InnerJoin, JoinType::LeftOuterJoin] {
        let (res, rt) = run_v2_probe_pipeline(
            &sctx,
            std::slice::from_ref(&lc),
            std::slice::from_ref(&rc),
            &[0],
            &[0],
            std::slice::from_ref(&int_tp),
            std::slice::from_ref(&int_tp),
            &types,
            &types,
            true,
            &[0, 1],
            &[0, 1],
            &[1],
            &[],
            &[],
            &[],
            &probe_only_oc,
            2,
            jt,
            16,
        );
        let exp = gen_nested_loop_result(
            &sctx,
            jt,
            &[],
            &[],
            std::slice::from_ref(&lc),
            std::slice::from_ref(&rc),
            &[0],
            &[0],
            &types,
            &types,
            std::slice::from_ref(&int_tp),
            std::slice::from_ref(&int_tp),
            &[0, 1],
            &[0, 1],
            &probe_only_oc,
            &rt,
        );
        check_chunks_equal(&exp, &res, &rt);
    }

    // 2. Spilled partition seam + killer + unfinished-chunk guard + reset_probe.
    let (partition_number, partition_mask_offset) = setup_partition_info(4);
    let meta = new_table_meta(
        &[0],
        &types,
        std::slice::from_ref(&int_tp),
        std::slice::from_ref(&int_tp),
        &[],
        Some(&[0, 1]),
        false,
    );
    let ctx = HashJoinCtxV2Core {
        hash_table_meta: meta,
        join_type: JoinType::LeftOuterJoin,
        right_as_build_side: true,
        concurrency: 4,
        partition_number,
        partition_mask_offset,
        max_chunk_size: 16,
        enable_vectorized_expression: true,
        build_filter: Vec::new(),
        probe_filter: Vec::new(),
        other_condition: Vec::new(),
        l_used: vec![0, 1],
        r_used: vec![0, 1],
        l_used_in_other_condition: Vec::new(),
        r_used_in_other_condition: Vec::new(),
    };
    let mut ht_ctx = HashTableContext::new(1, partition_number);
    let worker_alloc = ht_ctx.worker_alloc();
    let mut builder = create_row_table_builder(
        vec![0],
        vec![int_tp.clone()],
        partition_number,
        false,
        false,
        false,
    );
    let killer = SqlKiller::default();
    let mut rc_mut = rc.clone();
    builder
        .process_one_chunk(
            &mut rc_mut,
            &type_ctx,
            &*eval_ctx,
            &eval_state,
            &mut rpn,
            true,
            &[],
            &ctx.hash_table_meta,
            partition_mask_offset,
            partition_number,
            &mut ht_ctx,
            0,
            &worker_alloc,
            &killer,
        )
        .unwrap();
    builder.append_remaining_row_locations(0, &mut ht_ctx, false);
    ht_ctx
        .merge_row_tables_to_hash_table(partition_number, &[])
        .unwrap();
    for p in 0..partition_number {
        let segs = ht_ctx.hash_table.tables[p]
            .as_ref()
            .unwrap()
            .row_data
            .segments
            .len();
        ht_ctx.build(BuildTask {
            partition_idx: p,
            seg_start_idx: 0,
            seg_end_idx: segs,
        });
    }

    let joined_types = vec![
        int_tp.clone(),
        int_tp.clone(),
        int_tp.clone(),
        int_tp.clone(),
    ];
    let mut probe = new_join_probe(
        &ctx,
        0,
        JoinType::LeftOuterJoin,
        vec![0],
        &joined_types,
        vec![int_tp.clone()],
        true,
    );
    probe.set_probe_spill_field_types(super::hash_join_v2_core::get_probe_spill_chunk_field_types(
        &[int_tp.clone(), int_tp.clone()],
    ));

    // All partitions spilled -> immediately done, 0 rows emitted.
    let all_spilled = vec![true; partition_number];
    probe
        .set_chunk_for_probe(
            lc.clone(),
            &type_ctx,
            &*eval_ctx,
            &eval_state,
            &mut rpn,
            &ctx,
            &ht_ctx.hash_table,
            &ht_ctx.tag_helper,
            &all_spilled,
        )
        .unwrap();
    assert!(probe.is_current_chunk_probe_done());
    assert!(probe.take_current_chunk().is_some());

    // Partial spill (partitions 0, 1 spilled): spilled rows must NOT be emitted as unmatched.
    let mut partial_spilled = vec![false; partition_number];
    partial_spilled[0] = true;
    partial_spilled[1] = true;
    probe
        .set_chunk_for_probe(
            lc.clone(),
            &type_ctx,
            &*eval_ctx,
            &eval_state,
            &mut rpn,
            &ctx,
            &ht_ctx.hash_table,
            &ht_ctx.tag_helper,
            &partial_spilled,
        )
        .unwrap();
    let spilled_count = match &probe {
        JoinProbeV2::Outer(o) => o.base.spilled_idx.len(),
        JoinProbeV2::Inner(_) => unreachable!(),
    };
    assert!(spilled_count > 0 && spilled_count < lc.num_rows());

    // Calling set_chunk_for_probe before previous chunk finishes must error.
    let err = probe
        .set_chunk_for_probe(
            lc.clone(),
            &type_ctx,
            &*eval_ctx,
            &eval_state,
            &mut rpn,
            &ctx,
            &ht_ctx.hash_table,
            &ht_ctx.tag_helper,
            &partial_spilled,
        )
        .unwrap_err();
    assert!(err.to_string().contains("Previous chunk is not probed yet"));

    // SqlKiller interrupts probe and cleanly restores `in_complete_chunk == false`.
    let result_types = vec![
        int_tp.clone(),
        int_tp.clone(),
        ft(mysql::TypeLonglong),
        ft(mysql::TypeLonglong),
    ];
    let mut out_chk = chunk::new(&result_types, 16, 16);
    let killed = SqlKiller::default();
    killed.send_kill_signal(tidb_memory::sqlkiller::QueryInterrupted);
    assert!(
        probe
            .probe(
                &mut out_chk,
                &*eval_ctx,
                &eval_state,
                &mut rpn,
                &ctx,
                &ht_ctx.hash_table,
                &ht_ctx.tag_helper,
                &killed,
            )
            .is_err()
    );
    assert!(!out_chk.is_in_complete_chunk());

    // Reset and finish probing with a fresh chunk: emitted rows == total - spilled_count.
    probe.reset_probe(false);
    probe.take_current_chunk();
    probe
        .set_chunk_for_probe(
            lc.clone(),
            &type_ctx,
            &*eval_ctx,
            &eval_state,
            &mut rpn,
            &ctx,
            &ht_ctx.hash_table,
            &ht_ctx.tag_helper,
            &partial_spilled,
        )
        .unwrap();
    let mut out_chk2 = chunk::new(&result_types, 16, 16);
    while !probe.is_current_chunk_probe_done() {
        probe
            .probe(
                &mut out_chk2,
                &*eval_ctx,
                &eval_state,
                &mut rpn,
                &ctx,
                &ht_ctx.hash_table,
                &ht_ctx.tag_helper,
                &killer,
            )
            .unwrap();
    }
    assert_eq!(out_chk2.num_rows(), lc.num_rows() - spilled_count);
    probe.reset_probe_collision();
    assert_eq!(probe.get_probe_collision(), 0);
}

/// Micro-benchmark (Lucky S1 review nit #2) comparing read-before-write `used` flag updates
/// (`if (word.load(Relaxed) & mask) == 0 { word.fetch_or(mask, Relaxed); }`) against
/// unconditional `word.fetch_or(mask, Relaxed)` under both single-threaded hot reuse and
/// 4-thread concurrent probe contention on a 1024-row segment bitmap (16 `AtomicU64` words).
///
/// Run with:
/// `cargo test --release -p tidb-executor --lib join::hash_join_v2_s2_tests::bench_used_flag_read_before_write_vs_unconditional_fetch_or -- --ignored --nocapture`
#[test]
#[ignore]
fn bench_used_flag_read_before_write_vs_unconditional_fetch_or() {
    const WORDS: usize = 16; // 1024 rows = 16 * 64 bits = 2 cache lines on 64B CPUs
    const ST_ITERS: usize = 20_000_000;
    const MT_THREADS: usize = 4;
    const MT_ITERS_PER_THREAD: usize = 10_000_000;

    // 1. Single-threaded hot-key reuse.
    let bitmap_rbw: Vec<AtomicU64> = (0..WORDS).map(|_| AtomicU64::new(0)).collect();
    let t0 = Instant::now();
    for i in 0..ST_ITERS {
        let row_idx = i & 1023;
        let word = &bitmap_rbw[row_idx >> 6];
        let mask = 1u64 << (row_idx & 63);
        if (word.load(AtomicOrdering::Relaxed) & mask) == 0 {
            word.fetch_or(mask, AtomicOrdering::Relaxed);
        }
    }
    let st_rbw_ns = t0.elapsed().as_nanos() as f64 / ST_ITERS as f64;

    let bitmap_cas: Vec<AtomicU64> = (0..WORDS).map(|_| AtomicU64::new(0)).collect();
    let t1 = Instant::now();
    for i in 0..ST_ITERS {
        let row_idx = i & 1023;
        let word = &bitmap_cas[row_idx >> 6];
        let mask = 1u64 << (row_idx & 63);
        word.fetch_or(mask, AtomicOrdering::Relaxed);
    }
    let st_cas_ns = t1.elapsed().as_nanos() as f64 / ST_ITERS as f64;

    // 2. 4-thread concurrent contention on shared hot build rows.
    let mt_rbw_bitmap = Arc::new((0..WORDS).map(|_| AtomicU64::new(0)).collect::<Vec<_>>());
    let start_bar = Arc::new(Barrier::new(MT_THREADS + 1));
    let mut handles = Vec::with_capacity(MT_THREADS);
    for tid in 0..MT_THREADS {
        let bm = Arc::clone(&mt_rbw_bitmap);
        let bar = Arc::clone(&start_bar);
        handles.push(std::thread::spawn(move || {
            bar.wait();
            for i in 0..MT_ITERS_PER_THREAD {
                let row_idx = (i + tid * 17) & 1023;
                let word = &bm[row_idx >> 6];
                let mask = 1u64 << (row_idx & 63);
                if (word.load(AtomicOrdering::Relaxed) & mask) == 0 {
                    word.fetch_or(mask, AtomicOrdering::Relaxed);
                }
            }
        }));
    }
    start_bar.wait();
    let t2 = Instant::now();
    for h in handles {
        h.join().unwrap();
    }
    let mt_rbw_ns = t2.elapsed().as_nanos() as f64 / (MT_THREADS * MT_ITERS_PER_THREAD) as f64;

    let mt_cas_bitmap = Arc::new((0..WORDS).map(|_| AtomicU64::new(0)).collect::<Vec<_>>());
    let start_bar2 = Arc::new(Barrier::new(MT_THREADS + 1));
    let mut handles2 = Vec::with_capacity(MT_THREADS);
    for tid in 0..MT_THREADS {
        let bm = Arc::clone(&mt_cas_bitmap);
        let bar = Arc::clone(&start_bar2);
        handles2.push(std::thread::spawn(move || {
            bar.wait();
            for i in 0..MT_ITERS_PER_THREAD {
                let row_idx = (i + tid * 17) & 1023;
                let word = &bm[row_idx >> 6];
                let mask = 1u64 << (row_idx & 63);
                word.fetch_or(mask, AtomicOrdering::Relaxed);
            }
        }));
    }
    start_bar2.wait();
    let t3 = Instant::now();
    for h in handles2 {
        h.join().unwrap();
    }
    let mt_cas_ns = t3.elapsed().as_nanos() as f64 / (MT_THREADS * MT_ITERS_PER_THREAD) as f64;

    // Sanity check all 1024 bits set in every bitmap.
    for w in bitmap_rbw
        .iter()
        .chain(bitmap_cas.iter())
        .chain(mt_rbw_bitmap.iter())
        .chain(mt_cas_bitmap.iter())
    {
        assert_eq!(w.load(AtomicOrdering::Relaxed), u64::MAX);
    }

    eprintln!(
        "used-flag bench (1024-row segment, 16 AtomicU64 words):\n  1-thread: read-before-write = {st_rbw_ns:.2} ns/op, unconditional fetch_or = {st_cas_ns:.2} ns/op (speedup {:.2}x)\n  4-thread: read-before-write = {mt_rbw_ns:.2} ns/op, unconditional fetch_or = {mt_cas_ns:.2} ns/op (speedup {:.2}x)",
        st_cas_ns / st_rbw_ns,
        mt_cas_ns / mt_rbw_ns,
    );
}
