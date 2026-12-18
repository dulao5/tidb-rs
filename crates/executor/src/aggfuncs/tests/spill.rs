//! Unit tests for aggregate spill serialization and deserialization:
//! - Full `Alloc -> Update -> SerializePartialResult -> Chunk -> DeserializePartialResult ->
//!   MergePartialResult -> AppendFinalResult2Chunk` round-trip for the 7 aggregate families
//!   (`SUM`, `AVG`, `COUNT`, `BIT_OR`/`BIT_XOR`/`BIT_AND`, `GROUP_CONCAT`, `JSON_ARRAYAGG`,
//!   `JSON_OBJECTAGG`).
//! - Memory accounting (`TrackedAlloc`) verification on deserialized variable-length partial
//!   results (`GROUP_CONCAT`, `JSON_ARRAYAGG`, `JSON_OBJECTAGG`) returning to 0 on drop.
//! - Direct `SerializeHelper` / `DeserializeHelper` round-trip for all 32 helper pairs (including
//!   the `FIRST_ROW` and `MAX`/`MIN` helpers).

use std::sync::Arc;

use tidb_base::mysql::{
    self, TypeBlob, TypeDate, TypeDatetime, TypeDouble, TypeLonglong, TypeNewDecimal, TypeVarchar,
    UnsignedFlag,
};
use tidb_chunk::ColAlloc;
use tidb_chunk::chunk::new_chunk_with_capacity;
use tidb_chunk::row::Row;
use tidb_expression::aggregation::{AggFunctionMode, new_agg_func_desc};
use tidb_expression::ast_funcs as ast;
use tidb_expression::context::{BuildContext, EvalContext};
use tidb_expression::expression::EvalState;
use tidb_expression::{Column, Constant, Expr, ExprRef};
use tidb_memory::TrackedAlloc;
use tidb_memory::tracker::new_tracker;
use tidb_parser::types::FieldType;
use tidb_sessionctx::exprstatic as es;
use tidb_types::datum::{Datum, new_string_datum};
use tidb_types::enum_type::Enum;
use tidb_types::field_type::new_field_type;
use tidb_types::json::parse_binary_json_from_string;
use tidb_types::mydecimal::{MyDecimal, new_dec_from_int};
use tidb_types::set_type::Set;
use tidb_types::time::{Duration, from_date, new_time};

use super::super::func_first_row::PartialResult4FirstRow;
use super::super::func_max_min::PartialResult4MaxMin;
use super::super::spill_deserialize_helper::new_deserialize_helper;
use super::super::spill_serialize_helper::new_serialize_helper;
use super::super::{AggFunc, build};

fn col_expr(idx: isize, tp: FieldType) -> ExprRef {
    Arc::new(Expr::Column(Column {
        index: idx,
        ret_type: Arc::new(tp),
        ..Default::default()
    }))
}

fn const_str_expr(s: &[u8]) -> ExprRef {
    let ft = new_field_type(TypeVarchar);
    Arc::new(Expr::Constant(Constant::new(new_string_datum(s), ft)))
}

fn build_agg(
    name: &str,
    args: Vec<ExprRef>,
    mode: AggFunctionMode,
    ordinal: isize,
) -> Box<dyn AggFunc> {
    let ctx = es::new_expr_context(vec![]);
    let mut desc = new_agg_func_desc(&*ctx, name, args, false).unwrap();
    desc.mode = mode;
    build(&*ctx, &desc, ordinal)
        .unwrap()
        .expect("build should return an AggFunc")
}

fn build_agg_pair(
    name: &str,
    args: Vec<ExprRef>,
    ordinal: isize,
) -> (Box<dyn AggFunc>, Box<dyn AggFunc>) {
    let ctx = es::new_expr_context(vec![]);
    let desc = new_agg_func_desc(&*ctx, name, args, false).unwrap();
    let ordinals: &[isize] = if name == ast::AggFuncAvg {
        &[ordinal, ordinal + 1]
    } else {
        &[ordinal]
    };
    let (partial_desc, final_desc) = desc.split(ordinals);
    let partial = build(&*ctx, &partial_desc, ordinal)
        .unwrap()
        .expect("partial build should return an AggFunc");
    let final_f = build(&*ctx, &final_desc, ordinal)
        .unwrap()
        .expect("final build should return an AggFunc");
    (partial, final_f)
}

fn spill_roundtrip_and_merge(
    partial_agg: &dyn AggFunc,
    final_agg: &dyn AggFunc,
    sctx: &dyn EvalContext,
    st: &EvalState,
    input_a: &[Row<'_>],
    input_b: &[Row<'_>],
    output_ft: FieldType,
) -> Datum {
    let mut pr_a = partial_agg.alloc_partial_result();
    partial_agg
        .update_partial_result(sctx, st, input_a, &mut pr_a)
        .unwrap();
    let mut pr_b = partial_agg.alloc_partial_result();
    partial_agg
        .update_partial_result(sctx, st, input_b, &mut pr_b)
        .unwrap();

    let mut spill_chk = new_chunk_with_capacity(&[new_field_type(TypeBlob)], 4);
    let mut ser_helper = new_serialize_helper();
    partial_agg.serialize_partial_result(&pr_a, &mut spill_chk, &mut ser_helper);
    partial_agg.serialize_partial_result(&pr_b, &mut spill_chk, &mut ser_helper);
    assert_eq!(spill_chk.num_rows(), 2);

    let mut restored = final_agg.deserialize_partial_result(&spill_chk);
    assert_eq!(restored.len(), 2);

    let mut dst = final_agg.alloc_partial_result();
    for src in &mut restored {
        final_agg.merge_partial_result(sctx, src, &mut dst).unwrap();
    }

    let mut out_chk = new_chunk_with_capacity(std::slice::from_ref(&output_ft), 1);
    final_agg
        .append_final_result2_chunk(sctx, &mut dst, &mut out_chk)
        .unwrap();
    out_chk.get_row(0).get_datum(0, &output_ft)
}

#[test]
fn spill_roundtrip_sum_avg_count_bitfuncs() {
    let ctx = es::new_expr_context(vec![]);
    let ec = ctx.get_eval_ctx();
    let sctx: &dyn EvalContext = &*ec;
    let st = EvalState::default();

    // 1. SUM float64 + AVG float64 + COUNT real
    let ft_f64 = new_field_type(TypeDouble);
    let mut chk_f = new_chunk_with_capacity(std::slice::from_ref(&ft_f64), 6);
    chk_f.append_float64(0, 1.5);
    chk_f.append_null(0);
    chk_f.append_float64(0, 2.5);
    chk_f.append_float64(0, 6.0);
    let rows_a = [chk_f.get_row(0), chk_f.get_row(1)];
    let rows_b = [chk_f.get_row(2), chk_f.get_row(3)];

    let (sum_fp, sum_ff) = build_agg_pair(ast::AggFuncSum, vec![col_expr(0, ft_f64.clone())], 0);
    let d = spill_roundtrip_and_merge(
        &*sum_fp,
        &*sum_ff,
        sctx,
        &st,
        &rows_a,
        &rows_b,
        ft_f64.clone(),
    );
    assert_eq!(d.get_float64(), 10.0);

    let (avg_fp, avg_ff) = build_agg_pair(ast::AggFuncAvg, vec![col_expr(0, ft_f64.clone())], 0);
    let d = spill_roundtrip_and_merge(
        &*avg_fp,
        &*avg_ff,
        sctx,
        &st,
        &rows_a,
        &rows_b,
        ft_f64.clone(),
    );
    assert!((d.get_float64() - (10.0 / 3.0)).abs() < 1e-12);

    let (cnt_fp, cnt_ff) = build_agg_pair(ast::AggFuncCount, vec![col_expr(0, ft_f64.clone())], 0);
    let d = spill_roundtrip_and_merge(
        &*cnt_fp,
        &*cnt_ff,
        sctx,
        &st,
        &rows_a,
        &rows_b,
        new_field_type(TypeLonglong),
    );
    assert_eq!(d.get_int64(), 3);

    // 2. SUM decimal + AVG decimal
    let mut ft_dec = new_field_type(TypeNewDecimal);
    ft_dec.set_flen(20);
    ft_dec.set_decimal(4);
    let mut chk_d = new_chunk_with_capacity(&[ft_dec.clone()], 4);
    let mut d1 = MyDecimal::default();
    d1.from_string(b"12.3400").unwrap();
    let mut d2 = MyDecimal::default();
    d2.from_string(b"87.6600").unwrap();
    chk_d.append_my_decimal(0, &d1);
    chk_d.append_null(0);
    chk_d.append_my_decimal(0, &d2);
    let dr_a = [chk_d.get_row(0), chk_d.get_row(1)];
    let dr_b = [chk_d.get_row(2)];

    let (sum_dp, sum_df) = build_agg_pair(ast::AggFuncSum, vec![col_expr(0, ft_dec.clone())], 0);
    let d = spill_roundtrip_and_merge(&*sum_dp, &*sum_df, sctx, &st, &dr_a, &dr_b, ft_dec.clone());
    assert_eq!(d.get_mysql_decimal().to_string(), b"100.0000");

    let (avg_dp, avg_df) = build_agg_pair(ast::AggFuncAvg, vec![col_expr(0, ft_dec.clone())], 0);
    let mut avg_out = new_field_type(TypeNewDecimal);
    avg_out.set_flen(24);
    avg_out.set_decimal(8);
    let d = spill_roundtrip_and_merge(&*avg_dp, &*avg_df, sctx, &st, &dr_a, &dr_b, avg_out);
    assert_eq!(d.get_mysql_decimal().to_string(), b"50.00000000");

    // 3. COUNT int + BIT_OR / BIT_XOR / BIT_AND
    let ft_int = new_field_type(TypeLonglong);
    let mut ft_uint = new_field_type(TypeLonglong);
    ft_uint.add_flag(UnsignedFlag);
    let mut chk_i = new_chunk_with_capacity(std::slice::from_ref(&ft_int), 4);
    chk_i.append_int64(0, 0b1100);
    chk_i.append_null(0);
    chk_i.append_int64(0, 0b1010);
    chk_i.append_int64(0, 0b1110);
    let ir_a = [chk_i.get_row(0), chk_i.get_row(1)];
    let ir_b = [chk_i.get_row(2), chk_i.get_row(3)];

    for (name, expected) in [
        (ast::AggFuncBitOr, 0b1110_u64),
        (ast::AggFuncBitXor, 0b1100 ^ 0b1010 ^ 0b1110),
        (ast::AggFuncBitAnd, 0b1000_u64),
    ] {
        let (p, f) = build_agg_pair(name, vec![col_expr(0, ft_int.clone())], 0);
        let d = spill_roundtrip_and_merge(&*p, &*f, sctx, &st, &ir_a, &ir_b, ft_uint.clone());
        assert_eq!(d.get_uint64(), expected, "mismatch for {name}");
    }
}

#[test]
fn spill_roundtrip_group_concat_and_memory_tracking() {
    let ctx = es::new_expr_context(vec![]);
    let ec = ctx.get_eval_ctx();
    let sctx: &dyn EvalContext = &*ec;
    let st = EvalState::default();

    let ft_str = new_field_type(TypeVarchar);
    let mut chk = new_chunk_with_capacity(std::slice::from_ref(&ft_str), 4);
    chk.append_string(0, b"alpha");
    chk.append_string(0, b"beta");
    chk.append_null(0);
    chk.append_string(0, b"gamma");

    let tracker = new_tracker(100, -1);
    let tracked = TrackedAlloc::new(Arc::clone(&tracker));
    let alloc = ColAlloc::Tracked(tracked.clone());
    let mut agg = build_agg(
        ast::AggFuncGroupConcat,
        vec![col_expr(0, ft_str.clone()), const_str_expr(b"|")],
        AggFunctionMode::CompleteMode,
        0,
    );
    agg.set_alloc(alloc);

    let mut pr_non_empty = agg.alloc_partial_result();
    agg.update_partial_result(
        sctx,
        &st,
        &[chk.get_row(0), chk.get_row(1)],
        &mut pr_non_empty,
    )
    .unwrap();
    let mut pr_null_only = agg.alloc_partial_result();
    agg.update_partial_result(sctx, &st, &[chk.get_row(2)], &mut pr_null_only)
        .unwrap();
    let mut pr_tail = agg.alloc_partial_result();
    agg.update_partial_result(sctx, &st, &[chk.get_row(3)], &mut pr_tail)
        .unwrap();

    let mut spill_chk = new_chunk_with_capacity(&[new_field_type(TypeBlob)], 3);
    let mut ser = new_serialize_helper();
    agg.serialize_partial_result(&pr_non_empty, &mut spill_chk, &mut ser);
    agg.serialize_partial_result(&pr_null_only, &mut spill_chk, &mut ser);
    agg.serialize_partial_result(&pr_tail, &mut spill_chk, &mut ser);
    drop(pr_non_empty);
    drop(pr_null_only);
    drop(pr_tail);
    tracked.flush();
    assert_eq!(tracker.bytes_consumed(), 0);

    let mut restored = agg.deserialize_partial_result(&spill_chk);
    assert_eq!(restored.len(), 3);
    // Deserialized buffers are allocated through ColAlloc and tracked.
    tracked.flush();
    assert!(tracker.bytes_consumed() > 0);

    // Middle row was NULL-only, so appending it directly must emit NULL.
    let mut null_out = new_chunk_with_capacity(std::slice::from_ref(&ft_str), 1);
    agg.append_final_result2_chunk(sctx, &mut restored[1], &mut null_out)
        .unwrap();
    assert!(null_out.get_row(0).is_null(0));

    // Merge all 3 rows and verify output.
    let mut dst = agg.alloc_partial_result();
    for pr in &mut restored {
        agg.merge_partial_result(sctx, pr, &mut dst).unwrap();
    }
    let mut out = new_chunk_with_capacity(std::slice::from_ref(&ft_str), 1);
    agg.append_final_result2_chunk(sctx, &mut dst, &mut out)
        .unwrap();
    assert_eq!(out.get_row(0).get_bytes(0), b"alpha|beta|gamma");

    drop(restored);
    drop(dst);
    tracked.flush();
    assert_eq!(tracker.bytes_consumed(), 0);
}

#[test]
fn spill_roundtrip_json_arrayagg_and_objectagg_with_tracking() {
    let ctx = es::new_expr_context(vec![]);
    let ec = ctx.get_eval_ctx();
    let sctx: &dyn EvalContext = &*ec;
    let st = EvalState::default();

    let ft_str = new_field_type(TypeVarchar);
    let ft_int = new_field_type(TypeLonglong);
    let ft_json = new_field_type(mysql::TypeJSON);
    let mut chk = new_chunk_with_capacity(&[ft_str.clone(), ft_int.clone()], 4);
    chk.append_string(0, b"k1");
    chk.append_int64(1, 10);
    chk.append_string(0, b"k2");
    chk.append_int64(1, 20);
    chk.append_string(0, b"k1");
    chk.append_int64(1, 99);

    let tracker = new_tracker(101, -1);
    let tracked = TrackedAlloc::new(Arc::clone(&tracker));
    let alloc = ColAlloc::Tracked(tracked.clone());

    // JSON_ARRAYAGG
    let mut arr_agg = build_agg(
        ast::AggFuncJsonArrayagg,
        vec![col_expr(1, ft_int.clone())],
        AggFunctionMode::CompleteMode,
        0,
    );
    arr_agg.set_alloc(alloc.clone());

    let mut p1 = arr_agg.alloc_partial_result();
    arr_agg
        .update_partial_result(sctx, &st, &[chk.get_row(0), chk.get_row(1)], &mut p1)
        .unwrap();
    let mut p2 = arr_agg.alloc_partial_result();
    arr_agg
        .update_partial_result(sctx, &st, &[chk.get_row(2)], &mut p2)
        .unwrap();

    let mut spill_chk = new_chunk_with_capacity(&[new_field_type(TypeBlob)], 2);
    let mut ser = new_serialize_helper();
    arr_agg.serialize_partial_result(&p1, &mut spill_chk, &mut ser);
    arr_agg.serialize_partial_result(&p2, &mut spill_chk, &mut ser);
    drop(p1);
    drop(p2);
    tracked.flush();
    assert_eq!(tracker.bytes_consumed(), 0);

    let mut restored = arr_agg.deserialize_partial_result(&spill_chk);
    tracked.flush();
    assert!(tracker.bytes_consumed() > 0);
    let mut dst = arr_agg.alloc_partial_result();
    for pr in &mut restored {
        arr_agg.merge_partial_result(sctx, pr, &mut dst).unwrap();
    }
    let mut out = new_chunk_with_capacity(std::slice::from_ref(&ft_json), 1);
    arr_agg
        .append_final_result2_chunk(sctx, &mut dst, &mut out)
        .unwrap();
    assert_eq!(out.get_row(0).get_json(0).string(), b"[10, 20, 99]");
    drop(restored);
    drop(dst);
    tracked.flush();
    assert_eq!(tracker.bytes_consumed(), 0);

    // JSON_OBJECTAGG (with key overwrite across spilled partitions + string/JSON/opaque/time/dur)
    let mut obj_agg = build_agg(
        ast::AggFuncJsonObjectAgg,
        vec![col_expr(0, ft_str.clone()), col_expr(1, ft_int.clone())],
        AggFunctionMode::CompleteMode,
        0,
    );
    obj_agg.set_alloc(alloc.clone());

    let mut o1 = obj_agg.alloc_partial_result();
    obj_agg
        .update_partial_result(sctx, &st, &[chk.get_row(0), chk.get_row(1)], &mut o1)
        .unwrap();
    let mut o2 = obj_agg.alloc_partial_result();
    obj_agg
        .update_partial_result(sctx, &st, &[chk.get_row(2)], &mut o2)
        .unwrap();

    let mut spill_obj = new_chunk_with_capacity(&[new_field_type(TypeBlob)], 2);
    obj_agg.serialize_partial_result(&o1, &mut spill_obj, &mut ser);
    obj_agg.serialize_partial_result(&o2, &mut spill_obj, &mut ser);
    drop(o1);
    drop(o2);
    tracked.flush();
    assert_eq!(tracker.bytes_consumed(), 0);

    let mut restored = obj_agg.deserialize_partial_result(&spill_obj);
    tracked.flush();
    assert!(tracker.bytes_consumed() > 0);
    let mut dst = obj_agg.alloc_partial_result();
    for pr in &mut restored {
        obj_agg.merge_partial_result(sctx, pr, &mut dst).unwrap();
    }
    let mut out = new_chunk_with_capacity(std::slice::from_ref(&ft_json), 1);
    obj_agg
        .append_final_result2_chunk(sctx, &mut dst, &mut out)
        .unwrap();
    assert_eq!(
        out.get_row(0).get_json(0).string(),
        br#"{"k1": 99, "k2": 20}"#
    );
    drop(restored);
    drop(dst);
    tracked.flush();
    assert_eq!(tracker.bytes_consumed(), 0);

    // Variable-length & temporal JSON_OBJECTAGG value types (String, BinaryJSON, Opaque/Blob,
    // Time, Duration) round-tripped through spill with TrackedAlloc accounting.
    let ft_blob = new_field_type(TypeBlob);
    let ft_dt = new_field_type(TypeDatetime);
    let ft_dur = new_field_type(mysql::TypeDuration);
    let mut var_chk = new_chunk_with_capacity(
        &[
            ft_str.clone(),
            ft_str.clone(),
            ft_json.clone(),
            ft_blob.clone(),
            ft_dt.clone(),
            ft_dur.clone(),
        ],
        1,
    );
    let tm = new_time(from_date(2026, 12, 18, 8, 9, 10, 0), TypeDatetime, 0);
    let dur = Duration {
        duration: 3_661_000_000_000,
        fsp: 0,
    };
    let nested = parse_binary_json_from_string(br#"{"nested":[1,2]}"#).unwrap();
    var_chk.append_string(0, b"k");
    var_chk.append_string(1, b"hello-json");
    var_chk.append_json(2, &nested);
    var_chk.append_bytes(3, &[0xDE, 0xAD, 0xBE, 0xEF]);
    var_chk.append_time(4, tm);
    var_chk.append_duration(5, dur);

    for (val_col, val_ft, expected_prefix) in [
        (1, ft_str.clone(), br#"{"k": "hello-json"}"#.as_slice()),
        (
            2,
            ft_json.clone(),
            br#"{"k": {"nested": [1, 2]}}"#.as_slice(),
        ),
        (
            3,
            ft_blob.clone(),
            br#"{"k": "base64:type252:3q2+7w=="}"#.as_slice(),
        ),
        (
            4,
            ft_dt.clone(),
            br#"{"k": "2026-12-18 08:09:10.000000"}"#.as_slice(),
        ),
        (5, ft_dur.clone(), br#"{"k": "01:01:01.000000"}"#.as_slice()),
    ] {
        let mut o_agg = build_agg(
            ast::AggFuncJsonObjectAgg,
            vec![col_expr(0, ft_str.clone()), col_expr(val_col, val_ft)],
            AggFunctionMode::CompleteMode,
            0,
        );
        o_agg.set_alloc(alloc.clone());
        let mut pr = o_agg.alloc_partial_result();
        o_agg
            .update_partial_result(sctx, &st, &[var_chk.get_row(0)], &mut pr)
            .unwrap();
        let mut s_chk = new_chunk_with_capacity(std::slice::from_ref(&ft_blob), 1);
        o_agg.serialize_partial_result(&pr, &mut s_chk, &mut ser);
        drop(pr);
        tracked.flush();
        assert_eq!(tracker.bytes_consumed(), 0);

        let mut restored = o_agg.deserialize_partial_result(&s_chk);
        tracked.flush();
        assert!(tracker.bytes_consumed() > 0);
        let mut out_v = new_chunk_with_capacity(std::slice::from_ref(&ft_json), 1);
        o_agg
            .append_final_result2_chunk(sctx, &mut restored[0], &mut out_v)
            .unwrap();
        assert_eq!(
            out_v.get_row(0).get_json(0).string(),
            expected_prefix,
            "mismatch for JSON_OBJECTAGG value col {val_col}"
        );
        drop(restored);
        tracked.flush();
        assert_eq!(tracker.bytes_consumed(), 0);
    }
}

#[test]
fn spill_helpers_first_row_and_max_min_all_types_roundtrip() {
    let mut ser = new_serialize_helper();
    let ft_blob = new_field_type(TypeBlob);
    let mut chk = new_chunk_with_capacity(&[ft_blob], 32);

    let dec = new_dec_from_int(-987654);
    let tm = new_time(from_date(2026, 12, 18, 10, 20, 30, 123456), TypeDatetime, 6);
    let dur = Duration {
        duration: 42_000_000_000,
        fsp: 3,
    };
    let bj = parse_binary_json_from_string(br#"{"x":1}"#).unwrap();
    let en = Enum {
        name: b"e1".to_vec(),
        value: 1,
    };
    let st = Set {
        name: b"s1,s2".to_vec(),
        value: 3,
    };

    // MaxMin variants (11)
    let mm_int = PartialResult4MaxMin {
        val: -7_i64,
        is_null: false,
    };
    let mm_uint = PartialResult4MaxMin {
        val: 99_u64,
        is_null: false,
    };
    let mm_dec = PartialResult4MaxMin {
        val: dec,
        is_null: false,
    };
    let mm_f32 = PartialResult4MaxMin {
        val: 1.5_f32,
        is_null: false,
    };
    let mm_f64 = PartialResult4MaxMin {
        val: -2.25_f64,
        is_null: false,
    };
    let mm_time = PartialResult4MaxMin {
        val: tm,
        is_null: false,
    };
    let mm_dur = PartialResult4MaxMin {
        val: dur,
        is_null: false,
    };
    let mm_str = PartialResult4MaxMin {
        val: b"maxstr".to_vec(),
        is_null: false,
    };
    let mm_json = PartialResult4MaxMin {
        val: bj.clone(),
        is_null: false,
    };
    let mm_enum = PartialResult4MaxMin {
        val: en.clone(),
        is_null: false,
    };
    let mm_set = PartialResult4MaxMin {
        val: st.clone(),
        is_null: true,
    };

    chk.append_bytes(0, ser.serialize_partial_result4_max_min_int(&mm_int));
    chk.append_bytes(0, ser.serialize_partial_result4_max_min_uint(&mm_uint));
    chk.append_bytes(0, ser.serialize_partial_result4_max_min_decimal(&mm_dec));
    chk.append_bytes(0, ser.serialize_partial_result4_max_min_float32(&mm_f32));
    chk.append_bytes(0, ser.serialize_partial_result4_max_min_float64(&mm_f64));
    chk.append_bytes(0, ser.serialize_partial_result4_max_min_time(&mm_time));
    chk.append_bytes(0, ser.serialize_partial_result4_max_min_duration(&mm_dur));
    chk.append_bytes(0, ser.serialize_partial_result4_max_min_string(&mm_str));
    chk.append_bytes(0, ser.serialize_partial_result4_max_min_json(&mm_json));
    chk.append_bytes(0, ser.serialize_partial_result4_max_min_enum(&mm_enum));
    chk.append_bytes(0, ser.serialize_partial_result4_max_min_set(&mm_set));

    // FirstRow variants (10)
    let fr_int = PartialResult4FirstRow {
        is_null: false,
        got_first_row: true,
        val: 123_i64,
    };
    let fr_f32 = PartialResult4FirstRow {
        is_null: false,
        got_first_row: true,
        val: -3.5_f32,
    };
    let fr_f64 = PartialResult4FirstRow {
        is_null: true,
        got_first_row: true,
        val: 0.0_f64,
    };
    let fr_dec = PartialResult4FirstRow {
        is_null: false,
        got_first_row: true,
        val: dec,
    };
    let fr_str = PartialResult4FirstRow {
        is_null: false,
        got_first_row: true,
        val: b"first".to_vec(),
    };
    let fr_time = PartialResult4FirstRow {
        is_null: false,
        got_first_row: true,
        val: tm,
    };
    let fr_dur = PartialResult4FirstRow {
        is_null: false,
        got_first_row: true,
        val: dur,
    };
    let fr_json = PartialResult4FirstRow {
        is_null: false,
        got_first_row: true,
        val: bj.clone(),
    };
    let fr_enum = PartialResult4FirstRow {
        is_null: false,
        got_first_row: true,
        val: en.clone(),
    };
    let fr_set = PartialResult4FirstRow {
        is_null: false,
        got_first_row: false,
        val: st.clone(),
    };

    chk.append_bytes(0, ser.serialize_partial_result4_first_row_int(&fr_int));
    chk.append_bytes(0, ser.serialize_partial_result4_first_row_float32(&fr_f32));
    chk.append_bytes(0, ser.serialize_partial_result4_first_row_float64(&fr_f64));
    chk.append_bytes(0, ser.serialize_partial_result4_first_row_decimal(&fr_dec));
    chk.append_bytes(0, ser.serialize_partial_result4_first_row_string(&fr_str));
    chk.append_bytes(0, ser.serialize_partial_result4_first_row_time(&fr_time));
    chk.append_bytes(0, ser.serialize_partial_result4_first_row_duration(&fr_dur));
    chk.append_bytes(0, ser.serialize_partial_result4_first_row_json(&fr_json));
    chk.append_bytes(0, ser.serialize_partial_result4_first_row_enum(&fr_enum));
    chk.append_bytes(0, ser.serialize_partial_result4_first_row_set(&fr_set));

    let mut de = new_deserialize_helper(chk.column(0), chk.num_rows());

    let mut o_int = PartialResult4MaxMin {
        val: 0_i64,
        is_null: true,
    };
    assert!(de.deserialize_partial_result4_max_min_int(&mut o_int));
    assert_eq!((o_int.is_null, o_int.val), (false, -7));

    let mut o_uint = PartialResult4MaxMin {
        val: 0_u64,
        is_null: true,
    };
    assert!(de.deserialize_partial_result4_max_min_uint(&mut o_uint));
    assert_eq!((o_uint.is_null, o_uint.val), (false, 99));

    let mut o_dec = PartialResult4MaxMin {
        val: MyDecimal::default(),
        is_null: true,
    };
    assert!(de.deserialize_partial_result4_max_min_decimal(&mut o_dec));
    assert_eq!(
        (o_dec.is_null, o_dec.val.to_string()),
        (false, dec.to_string())
    );

    let mut o_f32 = PartialResult4MaxMin {
        val: 0.0_f32,
        is_null: true,
    };
    assert!(de.deserialize_partial_result4_max_min_float32(&mut o_f32));
    assert_eq!((o_f32.is_null, o_f32.val), (false, 1.5));

    let mut o_f64 = PartialResult4MaxMin {
        val: 0.0_f64,
        is_null: true,
    };
    assert!(de.deserialize_partial_result4_max_min_float64(&mut o_f64));
    assert_eq!((o_f64.is_null, o_f64.val), (false, -2.25));

    let mut o_time = PartialResult4MaxMin {
        val: new_time(from_date(0, 0, 0, 0, 0, 0, 0), TypeDate, 0),
        is_null: true,
    };
    assert!(de.deserialize_partial_result4_max_min_time(&mut o_time));
    assert_eq!((o_time.is_null, o_time.val), (false, tm));

    let mut o_dur = PartialResult4MaxMin {
        val: Duration::default(),
        is_null: true,
    };
    assert!(de.deserialize_partial_result4_max_min_duration(&mut o_dur));
    assert_eq!((o_dur.is_null, o_dur.val), (false, dur));

    let mut o_str = PartialResult4MaxMin {
        val: Vec::new(),
        is_null: true,
    };
    assert!(de.deserialize_partial_result4_max_min_string(&mut o_str));
    assert_eq!(
        (o_str.is_null, o_str.val.as_slice()),
        (false, b"maxstr".as_slice())
    );

    let mut o_json = PartialResult4MaxMin {
        val: bj.clone(),
        is_null: true,
    };
    assert!(de.deserialize_partial_result4_max_min_json(&mut o_json));
    assert!(!o_json.is_null);
    assert_eq!(o_json.val.string(), bj.string());

    let mut o_enum = PartialResult4MaxMin {
        val: Enum::default(),
        is_null: true,
    };
    assert!(de.deserialize_partial_result4_max_min_enum(&mut o_enum));
    assert_eq!((o_enum.is_null, o_enum.val), (false, en.clone()));

    let mut o_set = PartialResult4MaxMin {
        val: Set::default(),
        is_null: false,
    };
    assert!(de.deserialize_partial_result4_max_min_set(&mut o_set));
    assert_eq!((o_set.is_null, o_set.val), (true, st.clone()));

    // FirstRow readback
    let mut r_int = PartialResult4FirstRow {
        is_null: true,
        got_first_row: false,
        val: 0_i64,
    };
    assert!(de.deserialize_partial_result4_first_row_int(&mut r_int));
    assert_eq!(
        (r_int.is_null, r_int.got_first_row, r_int.val),
        (false, true, 123)
    );

    let mut r_f32 = PartialResult4FirstRow {
        is_null: true,
        got_first_row: false,
        val: 0.0_f32,
    };
    assert!(de.deserialize_partial_result4_first_row_float32(&mut r_f32));
    assert_eq!(
        (r_f32.is_null, r_f32.got_first_row, r_f32.val),
        (false, true, -3.5)
    );

    let mut r_f64 = PartialResult4FirstRow {
        is_null: false,
        got_first_row: false,
        val: 1.0_f64,
    };
    assert!(de.deserialize_partial_result4_first_row_float64(&mut r_f64));
    assert_eq!(
        (r_f64.is_null, r_f64.got_first_row, r_f64.val),
        (true, true, 0.0)
    );

    let mut r_dec = PartialResult4FirstRow {
        is_null: true,
        got_first_row: false,
        val: MyDecimal::default(),
    };
    assert!(de.deserialize_partial_result4_first_row_decimal(&mut r_dec));
    assert_eq!(
        (r_dec.is_null, r_dec.got_first_row, r_dec.val.to_string()),
        (false, true, dec.to_string())
    );

    let mut r_str = PartialResult4FirstRow {
        is_null: true,
        got_first_row: false,
        val: Vec::new(),
    };
    assert!(de.deserialize_partial_result4_first_row_string(&mut r_str));
    assert_eq!(
        (r_str.is_null, r_str.got_first_row, r_str.val.as_slice()),
        (false, true, b"first".as_slice())
    );

    let mut r_time = PartialResult4FirstRow {
        is_null: true,
        got_first_row: false,
        val: new_time(from_date(0, 0, 0, 0, 0, 0, 0), TypeDate, 0),
    };
    assert!(de.deserialize_partial_result4_first_row_time(&mut r_time));
    assert_eq!(
        (r_time.is_null, r_time.got_first_row, r_time.val),
        (false, true, tm)
    );

    let mut r_dur = PartialResult4FirstRow {
        is_null: true,
        got_first_row: false,
        val: Duration::default(),
    };
    assert!(de.deserialize_partial_result4_first_row_duration(&mut r_dur));
    assert_eq!(
        (r_dur.is_null, r_dur.got_first_row, r_dur.val),
        (false, true, dur)
    );

    let mut r_json = PartialResult4FirstRow {
        is_null: true,
        got_first_row: false,
        val: bj.clone(),
    };
    assert!(de.deserialize_partial_result4_first_row_json(&mut r_json));
    assert_eq!(
        (r_json.is_null, r_json.got_first_row, r_json.val.string()),
        (false, true, bj.string())
    );

    let mut r_enum = PartialResult4FirstRow {
        is_null: true,
        got_first_row: false,
        val: Enum::default(),
    };
    assert!(de.deserialize_partial_result4_first_row_enum(&mut r_enum));
    assert_eq!(
        (r_enum.is_null, r_enum.got_first_row, r_enum.val),
        (false, true, en)
    );

    let mut r_set = PartialResult4FirstRow {
        is_null: true,
        got_first_row: true,
        val: Set::default(),
    };
    assert!(de.deserialize_partial_result4_first_row_set(&mut r_set));
    assert_eq!(
        (r_set.is_null, r_set.got_first_row, r_set.val),
        (false, false, st)
    );

    // Exhausted helper returns false.
    assert!(!de.deserialize_partial_result4_first_row_int(&mut r_int));
}

#[test]
fn spill_roundtrip_first_row_all_ten_types() {
    let ctx = es::new_expr_context(vec![]);
    let ec = ctx.get_eval_ctx();
    let sctx: &dyn EvalContext = &*ec;
    let st = EvalState::default();

    let mut ft_f32 = new_field_type(mysql::TypeFloat);
    ft_f32.set_flen(12);
    let ft_f64 = new_field_type(TypeDouble);
    let ft_int = new_field_type(TypeLonglong);
    let ft_str = new_field_type(TypeVarchar);
    let ft_dt = new_field_type(TypeDatetime);
    let ft_dur = new_field_type(mysql::TypeDuration);
    let ft_json = new_field_type(mysql::TypeJSON);
    let mut ft_dec = new_field_type(TypeNewDecimal);
    ft_dec.set_flen(20);
    ft_dec.set_decimal(2);
    let mut ft_enum = new_field_type(mysql::TypeEnum);
    ft_enum.set_elems(Some(vec![b"e1".to_vec(), b"e2".to_vec()]));
    let mut ft_set = new_field_type(mysql::TypeSet);
    ft_set.set_elems(Some(vec![b"s1".to_vec(), b"s2".to_vec()]));

    let mut dec1 = MyDecimal::default();
    dec1.from_string(b"12.34").unwrap();
    let mut dec2 = MyDecimal::default();
    dec2.from_string(b"56.78").unwrap();
    let tm1 = new_time(from_date(2026, 1, 2, 3, 4, 5, 0), TypeDatetime, 0);
    let tm2 = new_time(from_date(2026, 6, 7, 8, 9, 10, 0), TypeDatetime, 0);
    let dur1 = Duration {
        duration: 1_000_000_000,
        fsp: 0,
    };
    let dur2 = Duration {
        duration: 2_000_000_000,
        fsp: 0,
    };
    let bj1 = parse_binary_json_from_string(br#"{"a":1}"#).unwrap();
    let bj2 = parse_binary_json_from_string(br#"{"a":2}"#).unwrap();
    let en1 = Enum {
        name: b"e1".to_vec(),
        value: 1,
    };
    let en2 = Enum {
        name: b"e2".to_vec(),
        value: 2,
    };
    let st1 = Set {
        name: b"s1".to_vec(),
        value: 1,
    };
    let st2 = Set {
        name: b"s2".to_vec(),
        value: 2,
    };

    let fts = vec![
        ft_int.clone(),
        ft_f32.clone(),
        ft_f64.clone(),
        ft_str.clone(),
        ft_dt.clone(),
        ft_dur.clone(),
        ft_json.clone(),
        ft_dec.clone(),
        ft_enum.clone(),
        ft_set.clone(),
    ];
    let mut chk = new_chunk_with_capacity(&fts, 3);
    // Row 0: non-null first value; Row 1: NULL; Row 2: second non-null value
    chk.append_int64(0, 11);
    chk.append_null(0);
    chk.append_int64(0, 22);
    chk.append_float32(1, 1.25);
    chk.append_null(1);
    chk.append_float32(1, 2.5);
    chk.append_float64(2, 3.5);
    chk.append_null(2);
    chk.append_float64(2, 4.5);
    chk.append_string(3, b"first-val");
    chk.append_null(3);
    chk.append_string(3, b"second-val");
    chk.append_time(4, tm1);
    chk.append_null(4);
    chk.append_time(4, tm2);
    chk.append_duration(5, dur1);
    chk.append_null(5);
    chk.append_duration(5, dur2);
    chk.append_json(6, &bj1);
    chk.append_null(6);
    chk.append_json(6, &bj2);
    chk.append_my_decimal(7, &dec1);
    chk.append_null(7);
    chk.append_my_decimal(7, &dec2);
    chk.append_enum(8, &en1);
    chk.append_null(8);
    chk.append_enum(8, &en2);
    chk.append_set(9, &st1);
    chk.append_null(9);
    chk.append_set(9, &st2);

    // Case A: first partial has row 0 (got_first_row=true, is_null=false), second has row 2 -> keeps row 0.
    // Case B: first partial has row 1 (got_first_row=true, is_null=true), second has row 2 -> keeps NULL.
    for (col_idx, ft) in fts.iter().enumerate() {
        let (p, f) = build_agg_pair(
            ast::AggFuncFirstRow,
            vec![col_expr(col_idx as isize, ft.clone())],
            0,
        );
        let got_non_null = spill_roundtrip_and_merge(
            &*p,
            &*f,
            sctx,
            &st,
            &[chk.get_row(0)],
            &[chk.get_row(2)],
            ft.clone(),
        );
        let want_non_null = chk.get_row(0).get_datum(col_idx, ft);
        assert_eq!(
            format!("{got_non_null:?}"),
            format!("{want_non_null:?}"),
            "FIRST_ROW non-null mismatch on col {col_idx}"
        );

        let got_null = spill_roundtrip_and_merge(
            &*p,
            &*f,
            sctx,
            &st,
            &[chk.get_row(1)],
            &[chk.get_row(2)],
            ft.clone(),
        );
        assert!(
            got_null.is_null(),
            "FIRST_ROW NULL mismatch on col {col_idx}"
        );
    }
}

#[test]
fn spill_roundtrip_max_min_all_types_and_time_sliding() {
    let ctx = es::new_expr_context(vec![]);
    let ec = ctx.get_eval_ctx();
    let sctx: &dyn EvalContext = &*ec;
    let st = EvalState::default();

    let ft_int = new_field_type(TypeLonglong);
    let mut ft_uint = new_field_type(TypeLonglong);
    ft_uint.add_flag(UnsignedFlag);
    let mut ft_f32 = new_field_type(mysql::TypeFloat);
    ft_f32.set_flen(12);
    let ft_f64 = new_field_type(TypeDouble);
    let mut ft_dec = new_field_type(TypeNewDecimal);
    ft_dec.set_flen(20);
    ft_dec.set_decimal(2);
    let ft_str = new_field_type(TypeVarchar);
    let ft_dt = new_field_type(TypeDatetime);
    let ft_dur = new_field_type(mysql::TypeDuration);
    let ft_json = new_field_type(mysql::TypeJSON);
    let mut ft_enum = new_field_type(mysql::TypeEnum);
    ft_enum.set_elems(Some(vec![b"a".to_vec(), b"b".to_vec()]));
    let mut ft_set = new_field_type(mysql::TypeSet);
    ft_set.set_elems(Some(vec![b"x".to_vec(), b"y".to_vec()]));

    let mut dec_lo = MyDecimal::default();
    dec_lo.from_string(b"-5.50").unwrap();
    let mut dec_hi = MyDecimal::default();
    dec_hi.from_string(b"9.75").unwrap();
    let tm_lo = new_time(from_date(2025, 1, 1, 0, 0, 0, 0), TypeDatetime, 0);
    let tm_hi = new_time(from_date(2026, 12, 31, 23, 59, 59, 0), TypeDatetime, 0);
    let dur_lo = Duration {
        duration: 5_000_000_000,
        fsp: 0,
    };
    let dur_hi = Duration {
        duration: 50_000_000_000,
        fsp: 0,
    };
    let bj_lo = parse_binary_json_from_string(b"10").unwrap();
    let bj_hi = parse_binary_json_from_string(b"20").unwrap();
    let en_lo = Enum {
        name: b"a".to_vec(),
        value: 1,
    };
    let en_hi = Enum {
        name: b"b".to_vec(),
        value: 2,
    };
    let st_lo = Set {
        name: b"x".to_vec(),
        value: 1,
    };
    let st_hi = Set {
        name: b"y".to_vec(),
        value: 2,
    };

    let fts = vec![
        ft_int.clone(),
        ft_uint.clone(),
        ft_f32.clone(),
        ft_f64.clone(),
        ft_dec.clone(),
        ft_str.clone(),
        ft_dt.clone(),
        ft_dur.clone(),
        ft_json.clone(),
        ft_enum.clone(),
        ft_set.clone(),
    ];
    let mut chk = new_chunk_with_capacity(&fts, 3);
    // Row 0: low; Row 1: NULL; Row 2: high
    chk.append_int64(0, -10);
    chk.append_null(0);
    chk.append_int64(0, 42);
    chk.append_uint64(1, 5);
    chk.append_null(1);
    chk.append_uint64(1, u64::MAX - 1);
    chk.append_float32(2, -1.5);
    chk.append_null(2);
    chk.append_float32(2, 9.25);
    chk.append_float64(3, -100.5);
    chk.append_null(3);
    chk.append_float64(3, 200.75);
    chk.append_my_decimal(4, &dec_lo);
    chk.append_null(4);
    chk.append_my_decimal(4, &dec_hi);
    chk.append_string(5, b"aaa");
    chk.append_null(5);
    chk.append_string(5, b"zzz");
    chk.append_time(6, tm_lo);
    chk.append_null(6);
    chk.append_time(6, tm_hi);
    chk.append_duration(7, dur_lo);
    chk.append_null(7);
    chk.append_duration(7, dur_hi);
    chk.append_json(8, &bj_lo);
    chk.append_null(8);
    chk.append_json(8, &bj_hi);
    chk.append_enum(9, &en_lo);
    chk.append_null(9);
    chk.append_enum(9, &en_hi);
    chk.append_set(10, &st_lo);
    chk.append_null(10);
    chk.append_set(10, &st_hi);

    for (col_idx, ft) in fts.iter().enumerate() {
        for (func_name, expected_row) in [(ast::AggFuncMin, 0usize), (ast::AggFuncMax, 2usize)] {
            let (p, f) = build_agg_pair(func_name, vec![col_expr(col_idx as isize, ft.clone())], 0);
            let got = spill_roundtrip_and_merge(
                &*p,
                &*f,
                sctx,
                &st,
                &[chk.get_row(0), chk.get_row(1)],
                &[chk.get_row(1), chk.get_row(2)],
                ft.clone(),
            );
            let want = chk.get_row(expected_row).get_datum(col_idx, ft);
            assert_eq!(
                format!("{got:?}"),
                format!("{want:?}"),
                "{func_name} mismatch on col {col_idx}"
            );

            // All-NULL spilled groups stay NULL.
            let got_null = spill_roundtrip_and_merge(
                &*p,
                &*f,
                sctx,
                &st,
                &[chk.get_row(1)],
                &[chk.get_row(1)],
                ft.clone(),
            );
            assert!(
                got_null.is_null(),
                "{func_name} NULL mismatch on col {col_idx}"
            );
        }
    }

    // Also exercise MaxMin4TimeSliding's SerializePartialResult / DeserializePartialResult.
    use super::super::BaseAggFunc;
    use super::super::func_max_min::{BaseMaxMinAggFunc, MaxMin4Time, MaxMin4TimeSliding};
    use tidb_types::collate::get_collator;
    let sliding = MaxMin4TimeSliding::new(MaxMin4Time {
        base: BaseMaxMinAggFunc {
            base: BaseAggFunc {
                args: vec![col_expr(6, ft_dt.clone())],
                ordinal: 0,
                ret_tp: Some(Arc::new(ft_dt.clone())),
            },
            is_max: true,
            collator: get_collator(ft_dt.get_collate()),
        },
    });
    let mut pr_hi = sliding.alloc_partial_result();
    sliding
        .update_partial_result(sctx, &st, &[chk.get_row(0), chk.get_row(2)], &mut pr_hi)
        .unwrap();
    let mut pr_null = sliding.alloc_partial_result();
    sliding
        .update_partial_result(sctx, &st, &[chk.get_row(1)], &mut pr_null)
        .unwrap();

    let mut spill_chk = new_chunk_with_capacity(&[new_field_type(TypeBlob)], 2);
    let mut ser = new_serialize_helper();
    sliding.serialize_partial_result(&pr_hi, &mut spill_chk, &mut ser);
    sliding.serialize_partial_result(&pr_null, &mut spill_chk, &mut ser);
    let mut restored = sliding.deserialize_partial_result(&spill_chk);
    assert_eq!(restored.len(), 2);

    let mut out_chk = new_chunk_with_capacity(std::slice::from_ref(&ft_dt), 2);
    sliding
        .append_final_result2_chunk(sctx, &mut restored[0], &mut out_chk)
        .unwrap();
    sliding
        .append_final_result2_chunk(sctx, &mut restored[1], &mut out_chk)
        .unwrap();
    assert_eq!(out_chk.get_row(0).get_time(0), tm_hi);
    assert!(out_chk.get_row(1).is_null(0));
}

/// Regression test for `#1248`: `VAR_POP`/`VAR_SAMP`/`STDDEV_POP`/`STDDEV_SAMP`,
/// `APPROX_COUNT_DISTINCT`, `APPROX_PERCENTILE` x5 types, and `FIRST_ROW`/`MAX`/`MIN` on
/// `VectorFloat32`.
#[test]
fn spill_roundtrip_issue_1248_serializers() {
    use tidb_types::datum::new_int_datum;
    use tidb_types::vector::must_create_vector_float32;

    let ctx = es::new_expr_context(vec![]);
    let ec = ctx.get_eval_ctx();
    let sctx: &dyn EvalContext = &*ec;
    let st = EvalState::default();

    let ft_int = new_field_type(TypeLonglong);
    let ft_f64 = new_field_type(TypeDouble);
    let ft_str = new_field_type(TypeVarchar);
    let ft_dt = new_field_type(TypeDatetime);
    let ft_dur = new_field_type(mysql::TypeDuration);
    let ft_vec = new_field_type(mysql::TypeTiDBVectorFloat32);
    let mut ft_dec = new_field_type(TypeNewDecimal);
    ft_dec.set_flen(20);
    ft_dec.set_decimal(2);

    // 1. VAR_POP / VAR_SAMP / STDDEV_POP / STDDEV_SAMP (#1248)
    {
        let mut chk = new_chunk_with_capacity(std::slice::from_ref(&ft_f64), 5);
        for v in [2.0_f64, 4.0, 4.0, 4.0, 5.0] {
            chk.append_float64(0, v);
        }
        let rows_a = [chk.get_row(0), chk.get_row(1)];
        let rows_b = [chk.get_row(2), chk.get_row(3), chk.get_row(4)];
        let all_rows = [
            chk.get_row(0),
            chk.get_row(1),
            chk.get_row(2),
            chk.get_row(3),
            chk.get_row(4),
        ];

        for name in [
            ast::AggFuncVarPop,
            ast::AggFuncVarSamp,
            ast::AggFuncStddevPop,
            ast::AggFuncStddevSamp,
        ] {
            let agg = build_agg(
                name,
                vec![col_expr(0, ft_f64.clone())],
                AggFunctionMode::CompleteMode,
                0,
            );
            let got = spill_roundtrip_and_merge(
                &*agg,
                &*agg,
                sctx,
                &st,
                &rows_a,
                &rows_b,
                ft_f64.clone(),
            );
            let mut pr = agg.alloc_partial_result();
            agg.update_partial_result(sctx, &st, &all_rows, &mut pr)
                .unwrap();
            let mut out = new_chunk_with_capacity(std::slice::from_ref(&ft_f64), 1);
            agg.append_final_result2_chunk(sctx, &mut pr, &mut out)
                .unwrap();
            let want = out.get_row(0).get_datum(0, &ft_f64);
            assert!(
                (got.get_float64() - want.get_float64()).abs() < 1e-12,
                "{name}: got={got:?} want={want:?}"
            );
        }
    }

    // 2. APPROX_COUNT_DISTINCT across Original / Partial1 / Partial2 / Final (#1248)
    {
        let mut chk = new_chunk_with_capacity(std::slice::from_ref(&ft_int), 6);
        for v in [10_i64, 20, 30, 20, 40, 50] {
            chk.append_int64(0, v);
        }
        let rows_a = [chk.get_row(0), chk.get_row(1), chk.get_row(2)];
        let rows_b = [chk.get_row(3), chk.get_row(4), chk.get_row(5)];

        for mode in [
            AggFunctionMode::CompleteMode,
            AggFunctionMode::Partial1Mode,
            AggFunctionMode::Partial2Mode,
            AggFunctionMode::FinalMode,
        ] {
            let agg = build_agg(
                ast::AggFuncApproxCountDistinct,
                vec![col_expr(0, ft_int.clone())],
                mode,
                0,
            );
            let mut pr_a = agg.alloc_partial_result();
            let mut pr_b = agg.alloc_partial_result();
            if matches!(
                mode,
                AggFunctionMode::CompleteMode | AggFunctionMode::Partial1Mode
            ) {
                agg.update_partial_result(sctx, &st, &rows_a, &mut pr_a)
                    .unwrap();
                agg.update_partial_result(sctx, &st, &rows_b, &mut pr_b)
                    .unwrap();
            }
            let mut spill_chk = new_chunk_with_capacity(&[new_field_type(TypeBlob)], 2);
            let mut ser = new_serialize_helper();
            agg.serialize_partial_result(&pr_a, &mut spill_chk, &mut ser);
            agg.serialize_partial_result(&pr_b, &mut spill_chk, &mut ser);
            let mut restored = agg.deserialize_partial_result(&spill_chk);
            assert_eq!(restored.len(), 2, "mode={mode:?}");
            let mut dst = agg.alloc_partial_result();
            for r in &mut restored {
                agg.merge_partial_result(sctx, r, &mut dst).unwrap();
            }
            if mode == AggFunctionMode::CompleteMode {
                let mut out = new_chunk_with_capacity(std::slice::from_ref(&ft_int), 1);
                agg.append_final_result2_chunk(sctx, &mut dst, &mut out)
                    .unwrap();
                assert_eq!(out.get_row(0).get_int64(0), 5);
            }
        }
    }

    // 3. APPROX_PERCENTILE across all 5 types + TrackedAlloc verification (#1248)
    {
        let tracker = new_tracker(201, -1);
        let tracked = TrackedAlloc::new(Arc::clone(&tracker));
        let alloc = ColAlloc::Tracked(tracked.clone());

        let pct = Arc::new(Expr::Constant(Constant::new(
            new_int_datum(50),
            new_field_type(mysql::TypeLong),
        )));
        let fts = vec![
            ft_int.clone(),
            ft_f64.clone(),
            ft_dec.clone(),
            ft_dt.clone(),
            ft_dur.clone(),
        ];
        let mut chk = new_chunk_with_capacity(&fts, 4);
        for i in 1..=4_i64 {
            chk.append_int64(0, i * 10);
            chk.append_float64(1, (i * 10) as f64);
            let mut d = MyDecimal::default();
            d.from_string(format!("{}.50", i * 10).as_bytes()).unwrap();
            chk.append_my_decimal(2, &d);
            chk.append_time(
                3,
                new_time(from_date(2026, 1, i as isize, 0, 0, 0, 0), TypeDatetime, 0),
            );
            chk.append_duration(
                4,
                Duration {
                    duration: i * 1_000_000_000,
                    fsp: 0,
                },
            );
        }
        let rows_a = [chk.get_row(0), chk.get_row(1)];
        let rows_b = [chk.get_row(2), chk.get_row(3)];

        for (col_idx, ft) in fts.iter().enumerate() {
            let mut agg = build_agg(
                ast::AggFuncApproxPercentile,
                vec![col_expr(col_idx as isize, ft.clone()), Arc::clone(&pct)],
                AggFunctionMode::CompleteMode,
                0,
            );
            agg.set_alloc(alloc.clone());
            let got =
                spill_roundtrip_and_merge(&*agg, &*agg, sctx, &st, &rows_a, &rows_b, ft.clone());
            let want = chk.get_row(1).get_datum(col_idx, ft);
            assert_eq!(
                format!("{got:?}"),
                format!("{want:?}"),
                "APPROX_PERCENTILE mismatch on col {col_idx}"
            );
            tracked.flush();
            assert_eq!(
                tracker.bytes_consumed(),
                0,
                "APPROX_PERCENTILE memory leak on col {col_idx}"
            );
        }

        // BasePercentile fallback (unsupported input type such as VARCHAR) must still emit
        // marker rows during spill so Chunk::num_rows() stays aligned.
        let mut chk_s = new_chunk_with_capacity(std::slice::from_ref(&ft_str), 2);
        chk_s.append_string(0, b"alpha");
        chk_s.append_string(0, b"beta");
        let base_pct = build_agg(
            ast::AggFuncApproxPercentile,
            vec![col_expr(0, ft_str.clone()), Arc::clone(&pct)],
            AggFunctionMode::CompleteMode,
            0,
        );
        let got_base = spill_roundtrip_and_merge(
            &*base_pct,
            &*base_pct,
            sctx,
            &st,
            &[chk_s.get_row(0)],
            &[chk_s.get_row(1)],
            ft_str.clone(),
        );
        assert!(got_base.is_null(), "BasePercentile must yield NULL");
    }

    // 4. FIRST_ROW / MIN / MAX on VectorFloat32 (#1248)
    {
        let v1 = must_create_vector_float32(&[1.0_f32, 2.0, 3.0]);
        let v2 = must_create_vector_float32(&[4.0_f32, 5.0, 6.0]);
        let mut chk = new_chunk_with_capacity(std::slice::from_ref(&ft_vec), 3);
        chk.append_vector_float32(0, &v1);
        chk.append_null(0);
        chk.append_vector_float32(0, &v2);

        for (name, expected_row) in [
            (ast::AggFuncFirstRow, 0usize),
            (ast::AggFuncMin, 0usize),
            (ast::AggFuncMax, 2usize),
        ] {
            let (p, f) = build_agg_pair(name, vec![col_expr(0, ft_vec.clone())], 0);
            let got = spill_roundtrip_and_merge(
                &*p,
                &*f,
                sctx,
                &st,
                &[chk.get_row(0), chk.get_row(1)],
                &[chk.get_row(1), chk.get_row(2)],
                ft_vec.clone(),
            );
            let want = chk.get_row(expected_row).get_datum(0, &ft_vec);
            assert_eq!(
                format!("{got:?}"),
                format!("{want:?}"),
                "{name} VectorFloat32"
            );

            // All-NULL spilled group stays NULL.
            let got_null = spill_roundtrip_and_merge(
                &*p,
                &*f,
                sctx,
                &st,
                &[chk.get_row(1)],
                &[chk.get_row(1)],
                ft_vec.clone(),
            );
            assert!(got_null.is_null(), "{name} VectorFloat32 NULL");
        }
    }
}

/// Regression test for `#1249`: `JSON_ARRAYAGG(NULL)` and `JSON_OBJECTAGG(k, NULL)` spill
/// round-trip (must preserve JSON `null` instead of panicking on `None` in `SerializeInterface`).
#[test]
fn spill_roundtrip_issue_1249_json_null() {
    let ctx = es::new_expr_context(vec![]);
    let ec = ctx.get_eval_ctx();
    let sctx: &dyn EvalContext = &*ec;
    let st = EvalState::default();

    let ft_int = new_field_type(TypeLonglong);
    let ft_str = new_field_type(TypeVarchar);
    let ft_json = new_field_type(mysql::TypeJSON);

    {
        let tracker = new_tracker(202, -1);
        let tracked = TrackedAlloc::new(Arc::clone(&tracker));
        let alloc = ColAlloc::Tracked(tracked.clone());

        let mut chk = new_chunk_with_capacity(&[ft_str.clone(), ft_int.clone()], 3);
        chk.append_string(0, b"a");
        chk.append_int64(1, 1);
        chk.append_string(0, b"b");
        chk.append_null(1);
        chk.append_string(0, b"c");
        chk.append_int64(1, 3);

        let mut arr_agg = build_agg(
            ast::AggFuncJsonArrayagg,
            vec![col_expr(1, ft_int.clone())],
            AggFunctionMode::CompleteMode,
            0,
        );
        arr_agg.set_alloc(alloc.clone());
        let got_arr = spill_roundtrip_and_merge(
            &*arr_agg,
            &*arr_agg,
            sctx,
            &st,
            &[chk.get_row(0), chk.get_row(1)],
            &[chk.get_row(2)],
            ft_json.clone(),
        );
        assert_eq!(got_arr.get_mysql_json().string(), b"[1, null, 3]");

        let mut obj_agg = build_agg(
            ast::AggFuncJsonObjectAgg,
            vec![col_expr(0, ft_str.clone()), col_expr(1, ft_int.clone())],
            AggFunctionMode::CompleteMode,
            0,
        );
        obj_agg.set_alloc(alloc.clone());
        let got_obj = spill_roundtrip_and_merge(
            &*obj_agg,
            &*obj_agg,
            sctx,
            &st,
            &[chk.get_row(0), chk.get_row(1)],
            &[chk.get_row(2)],
            ft_json.clone(),
        );
        assert_eq!(
            got_obj.get_mysql_json().string(),
            br#"{"a": 1, "b": null, "c": 3}"#
        );

        tracked.flush();
        assert_eq!(tracker.bytes_consumed(), 0);
    }
}
