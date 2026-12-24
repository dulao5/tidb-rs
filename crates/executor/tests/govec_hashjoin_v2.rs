//! Replays the govec `hashjoin_meta` and `hashjoin_rowtable` vectors
//! (`tidb-rs-tracker/govec/domains/hashjoin_{meta,rowtable}.go`, block D12.6 Slice S1)
//! against Go TiDB v8.5.8.

use std::io::Read;
use std::sync::Arc;

use serde_json::{Value, json};
use tidb_base::mysql;
use tidb_chunk::chunk::{self, Chunk};
use tidb_executor::join::hash_join_v2_core::{HashTableContext, setup_partition_info};
use tidb_executor::join::join_row_table::SIZE_OF_NEXT_PTR;
use tidb_executor::join::join_table_meta::new_table_meta;
use tidb_executor::join::row_table_builder::create_row_table_builder;
use tidb_expression::eval::RpnState;
use tidb_expression::expression::EvalState;
use tidb_expression::scalar_function::{ast_func as ast, new_function};
use tidb_expression::{BuildContext, Column, Constant, Expr, ExprRef};
use tidb_memory::sqlkiller::SqlKiller;
use tidb_parser::types::FieldType;
use tidb_sessionctx::exprstatic::new_expr_context;
use tidb_types::MyDecimal;
use tidb_types::collate::set_new_collation_enabled_for_test;
use tidb_types::core_time::CoreTime;
use tidb_types::datum::new_int_datum;
use tidb_types::enum_type::Enum;
use tidb_types::field_type::new_field_type;
use tidb_types::json::parse_binary_json_from_string;
use tidb_types::set_type::Set;
use tidb_types::time::{Duration, new_time};

const GO_TARGET: &str = if cfg!(target_arch = "x86_64") {
    "amd64"
} else if cfg!(target_arch = "aarch64") {
    "arm64"
} else {
    "unsupported"
};

fn vector_path(domain: &str) -> String {
    format!(
        "{}/tests/vectors/v8.5.8/{GO_TARGET}/{domain}.jsonl.gz",
        env!("CARGO_MANIFEST_DIR")
    )
}

fn read_records(path: &str, domain: &str) -> Vec<Value> {
    let mut gz = flate2::read::GzDecoder::new(
        std::fs::File::open(path).unwrap_or_else(|e| panic!("open {path}: {e}")),
    );
    let mut text = String::new();
    gz.read_to_string(&mut text).unwrap();
    let mut lines = text.lines();
    let header: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(header["domain"], domain);
    lines
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .collect()
}

fn hex_encode(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

fn ft_of(spec: &Value) -> FieldType {
    let a = spec.as_array().unwrap();
    let tp = a[0].as_u64().unwrap() as u8;
    let mut ft = FieldType::new(tp);
    ft.set_flag(a[1].as_u64().unwrap() as usize);
    ft.set_collate(a[2].as_str().unwrap());
    let flen = a[3].as_i64().unwrap() as isize;
    ft.set_flen(flen);
    if tp == mysql::TypeDuration {
        ft.set_decimal(flen % 7);
    }
    if tp == mysql::TypeEnum {
        ft.set_elems(Some(vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]));
    } else if tp == mysql::TypeSet {
        ft.set_elems(Some(vec![b"x".to_vec(), b"y".to_vec()]));
    }
    ft
}

fn kind(ft: &FieldType) -> &'static str {
    match ft.get_type() {
        mysql::TypeTiny
        | mysql::TypeShort
        | mysql::TypeInt24
        | mysql::TypeLong
        | mysql::TypeLonglong
        | mysql::TypeYear => {
            if mysql::has_unsigned_flag(ft.get_flag()) {
                "u64"
            } else {
                "i64"
            }
        }
        mysql::TypeFloat => "f32",
        mysql::TypeDouble => "f64",
        mysql::TypeNewDecimal => "dec",
        mysql::TypeDate | mysql::TypeDatetime | mysql::TypeTimestamp => "time",
        mysql::TypeDuration => "dur",
        mysql::TypeJSON => "json",
        mysql::TypeEnum | mysql::TypeSet => "nv",
        mysql::TypeNull => "null",
        _ => "bytes",
    }
}

fn s_u64(v: &Value) -> u64 {
    v.as_str().unwrap().parse().unwrap()
}

fn s_i64(v: &Value) -> i64 {
    v.as_str().unwrap().parse().unwrap()
}

fn append_cell(c: &mut Chunk, ft: &FieldType, col: usize, v: &Value) {
    if v.is_null() {
        c.append_null(col);
        return;
    }
    match kind(ft) {
        "i64" => c.append_int64(col, s_i64(v)),
        "u64" => c.append_uint64(col, s_u64(v)),
        "f32" => c.append_float32(col, f32::from_bits(s_u64(v) as u32)),
        "f64" => c.append_float64(col, f64::from_bits(s_u64(v))),
        "dec" => {
            let mut d = MyDecimal::default();
            let _ = d.from_string(v.as_str().unwrap().as_bytes());
            c.append_my_decimal(col, &d);
        }
        "time" => {
            let a = v.as_array().unwrap();
            let t = new_time(
                CoreTime(s_u64(&a[0])),
                a[1].as_u64().unwrap() as u8,
                a[2].as_i64().unwrap() as isize,
            );
            c.append_time(col, t);
        }
        "dur" => {
            let a = v.as_array().unwrap();
            let d = Duration {
                duration: s_i64(&a[0]),
                fsp: a[1].as_i64().unwrap() as isize,
            };
            c.append_duration(col, d);
        }
        "json" => {
            let j = parse_binary_json_from_string(v.as_str().unwrap().as_bytes()).unwrap();
            c.append_json(col, &j);
        }
        "nv" => {
            let a = v.as_array().unwrap();
            let name = unhex(a[0].as_str().unwrap());
            let value = a[1].as_u64().unwrap();
            if ft.get_type() == mysql::TypeEnum {
                c.append_enum(col, &Enum { name, value });
            } else {
                c.append_set(col, &Set { name, value });
            }
        }
        _ => {
            let b = unhex(v.as_str().unwrap());
            if ft.get_type() == mysql::TypeVarchar {
                c.append_string(col, &b);
            } else {
                c.append_bytes(col, &b);
            }
        }
    }
}

fn usize_vec(v: &Value) -> Vec<usize> {
    v.as_array()
        .map(|a| a.iter().map(|x| x.as_u64().unwrap() as usize).collect())
        .unwrap_or_default()
}

fn ft_vec(v: &Value) -> Vec<FieldType> {
    v.as_array().unwrap().iter().map(ft_of).collect()
}

#[test]
fn govec_hashjoin_meta() {
    set_new_collation_enabled_for_test(true);
    let path =
        std::env::var("GOVEC_HASHJOIN_META_FILE").unwrap_or_else(|_| vector_path("hashjoin_meta"));
    let records = read_records(&path, "hashjoin_meta");
    assert!(!records.is_empty());

    for (idx, rec) in records.iter().enumerate() {
        assert_eq!(rec["op"], "meta");
        let args = rec["args"].as_array().unwrap();
        let build_key_index = usize_vec(&args[0]);
        let build_types = ft_vec(&args[1]);
        let build_key_types = ft_vec(&args[2]);
        let probe_key_types = ft_vec(&args[3]);
        let other_cond_cols = usize_vec(&args[4]);
        let output_cols: Option<Vec<usize>> = if args[5].is_null() {
            None
        } else {
            Some(usize_vec(&args[5]))
        };
        let need_used_flag = args[6].as_bool().unwrap();

        let meta = new_table_meta(
            &build_key_index,
            &build_types,
            &build_key_types,
            &probe_key_types,
            &other_cond_cols,
            output_cols.as_deref(),
            need_used_flag,
        );

        let ts: Vec<bool> = (0..35)
            .map(|c| meta.is_read_null_map_thread_safe(c))
            .collect();
        let modes: Vec<i64> = meta.serialize_modes.iter().map(|m| m.0 as i64).collect();
        let actual = json!({
            "is_fixed_length": meta.is_fixed_length,
            "row_length": meta.row_length,
            "is_join_keys_fixed_length": meta.is_join_keys_fixed_length,
            "join_keys_length": meta.join_keys_length,
            "is_join_keys_inlined": meta.is_join_keys_inlined,
            "null_map_length": meta.null_map_length,
            "row_columns_order": meta.row_columns_order,
            "columns_size": meta.columns_size,
            "serialize_modes": modes,
            "column_count_needed_for_other_condition": meta.column_count_needed_for_other_condition,
            "total_column_number": meta.total_column_number,
            "col_offset_in_null_map": meta.col_offset_in_null_map,
            "key_mode": meta.key_mode as i64,
            "row_data_offset": meta.row_data_offset,
            "fake_key_byte_len": meta.fake_key_byte.len(),
            "read_null_map_thread_safe": ts,
        });
        assert_eq!(
            actual, rec["out"],
            "hashjoin_meta mismatch at record {idx} (src={})",
            rec["src"]
        );
    }
}

#[test]
fn govec_hashjoin_rowtable() {
    set_new_collation_enabled_for_test(true);
    let path = std::env::var("GOVEC_HASHJOIN_ROWTABLE_FILE")
        .unwrap_or_else(|_| vector_path("hashjoin_rowtable"));
    let records = read_records(&path, "hashjoin_rowtable");
    assert!(!records.is_empty());

    let expr_ctx = new_expr_context(Vec::new());
    let eval_ctx = expr_ctx.get_eval_ctx();
    let eval_state = EvalState::new();
    let mut rpn = RpnState::default();
    let killer = SqlKiller::new();

    for (idx, rec) in records.iter().enumerate() {
        assert_eq!(rec["op"], "build");
        let args = rec["args"].as_array().unwrap();
        let cfg = &args[0];
        let rows = args[1].as_array().unwrap();

        let build_key_index = usize_vec(&cfg["build_key_index"]);
        let build_types = ft_vec(&cfg["build_types"]);
        let build_key_types = ft_vec(&cfg["build_key_types"]);
        let probe_key_types = ft_vec(&cfg["probe_key_types"]);
        let other_cond_cols = usize_vec(&cfg["other_cond_cols"]);
        let output_cols_is_nil = cfg["output_cols_is_nil"].as_bool().unwrap();
        let output_cols: Option<Vec<usize>> = if output_cols_is_nil {
            None
        } else {
            Some(usize_vec(&cfg["output_cols"]))
        };
        let need_used_flag = cfg["need_used_flag"].as_bool().unwrap();
        let keep_filtered_rows = cfg["keep_filtered_rows"].as_bool().unwrap();
        let concurrency = cfg["concurrency"].as_u64().unwrap() as usize;
        let max_seg_rows = cfg["max_seg_rows"].as_u64().unwrap() as usize;

        let mut chk = chunk::new_chunk_with_capacity(&build_types, rows.len().max(1));
        for row in rows {
            for (c, cell) in row.as_array().unwrap().iter().enumerate() {
                append_cell(&mut chk, &build_types[c], c, cell);
            }
        }
        if let Some(sel_arr) = cfg.get("sel").and_then(Value::as_array)
            && !sel_arr.is_empty()
        {
            let sel: Vec<usize> = sel_arr
                .iter()
                .map(|x| x.as_u64().unwrap() as usize)
                .collect();
            chk.set_sel(Some(sel));
        }

        let mut build_filter: Vec<ExprRef> = Vec::new();
        if let Some(threshold) = cfg.get("filter_col0_gt").and_then(Value::as_i64) {
            let col0 = Expr::Column(Column {
                index: 0,
                ret_type: Arc::new(build_types[0].clone()),
                ..Column::default()
            })
            .into_ref();
            let cst = Expr::Constant(Constant::new(
                new_int_datum(threshold),
                new_field_type(mysql::TypeLonglong),
            ))
            .into_ref();
            let sf = new_function(
                &*expr_ctx,
                ast::GT,
                new_field_type(mysql::TypeTiny),
                vec![col0, cst],
            )
            .unwrap();
            build_filter.push(sf);
        }

        let meta = new_table_meta(
            &build_key_index,
            &build_types,
            &build_key_types,
            &probe_key_types,
            &other_cond_cols,
            output_cols.as_deref(),
            need_used_flag,
        );
        let has_nullable_key = build_key_types
            .iter()
            .any(|t| !mysql::has_not_null_flag(t.get_flag()));
        let (part_num, part_mask_offset) = setup_partition_info(concurrency);
        let mut ht_ctx = HashTableContext::new(1, part_num);
        let worker_alloc = ht_ctx.worker_alloc();

        let mut builder = create_row_table_builder(
            build_key_index,
            build_key_types,
            part_num,
            has_nullable_key,
            !build_filter.is_empty(),
            keep_filtered_rows,
        );
        if max_seg_rows > 0 {
            builder.max_row_table_segment_size = max_seg_rows;
        }
        let res = builder.process_one_chunk(
            &mut chk,
            &eval_ctx.type_ctx_ref(),
            &*eval_ctx,
            &eval_state,
            &mut rpn,
            true,
            &build_filter,
            &meta,
            part_mask_offset,
            part_num,
            &mut ht_ctx,
            0,
            &worker_alloc,
            &killer,
        );
        if !rec["err"].is_null() {
            let exp_msg = rec["err"]["msg"].as_str().unwrap_or("");
            let got_err = res.expect_err("expected error").to_string();
            assert_eq!(got_err, exp_msg, "record {idx}");
            continue;
        }
        res.unwrap_or_else(|e| panic!("record {idx} unexpected err: {e}"));
        builder.append_remaining_row_locations(0, &mut ht_ctx, meta.need_used_flag);

        let mut parts_json = Vec::with_capacity(part_num);
        for p in 0..part_num {
            let mut segs_json = Vec::new();
            if let Some(rt) = &ht_ctx.row_tables[0][p] {
                for seg in &rt.segments {
                    if let Some(stride) = meta.row_stride() {
                        for (r, &off) in seg.row_start_offset.iter().enumerate() {
                            assert_eq!(
                                off as usize,
                                r * stride,
                                "record {idx} p={p} fixed stride mismatch"
                            );
                        }
                    }
                    let hashes: Vec<String> =
                        seg.hash_values.iter().map(|h| h.to_string()).collect();
                    let valid: Vec<usize> = seg.valid_join_key_pos.iter().copied().collect();
                    let mut row_hexes = Vec::with_capacity(seg.get_row_num());
                    for r in 0..seg.get_row_num() {
                        let b = seg.get_row_bytes(r);
                        assert!(b.len() >= SIZE_OF_NEXT_PTR);
                        row_hexes.push(hex_encode(&b[SIZE_OF_NEXT_PTR..]));
                    }
                    segs_json.push(json!({
                        "hash_values": hashes,
                        "valid_join_key_pos": valid,
                        "rows": row_hexes,
                    }));
                }
            }
            parts_json.push(json!({ "segments": segs_json }));
        }

        let actual = json!({
            "partition_number": part_num,
            "partition_mask_offset": part_mask_offset,
            "partitions": parts_json,
        });
        assert_eq!(
            actual, rec["out"],
            "hashjoin_rowtable mismatch at record {idx} (src={})",
            rec["src"]
        );
    }
}
