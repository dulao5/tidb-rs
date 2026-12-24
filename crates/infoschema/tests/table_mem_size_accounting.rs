//! Verifies that `Table::mem_size()` (used by InfoSchema v2's SIEVE cache to enforce
//! `tidb_schema_cache_size`) matches actual live heap allocations measured by a counting
//! `#[global_allocator]` within 10%, across regular tables, wide tables, partitioned tables
//! (HASH, RANGE, LIST COLUMNS, and 1,000-partition tables), and non-null / object / array
//! defaults.
//!
//! Kept in its own integration test binary with a single test entry point so the global
//! counting allocator observes only sequential allocations without interference from parallel
//! test threads.

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicIsize, Ordering};
use std::time::Instant;

use tidb_base::gostd::json::Value;
use tidb_base::mysql::{
    NotNullFlag, PriKeyFlag, TypeDatetime, TypeLonglong, TypeNewDecimal, TypeVarchar,
};
use tidb_infoschema::autoid::Allocators;
use tidb_infoschema::sieve::new_sieve;
use tidb_infoschema::table::TableRef;
use tidb_infoschema::tables::table_from_meta;
use tidb_model::{
    AnyValue, ColumnInfo, IndexColumn, IndexInfo, PartitionDefinition, PartitionInfo,
    PolicyRefInfo, StatePublic, TableInfo,
};
use tidb_parser::model::{CIStr, PartitionTypeHash, PartitionTypeList, PartitionTypeRange};
use tidb_parser::types::FieldType;

struct CountingAlloc;

static LIVE_BYTES: AtomicIsize = AtomicIsize::new(0);

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc;

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            LIVE_BYTES.fetch_add(layout.size() as isize, Ordering::Relaxed);
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            LIVE_BYTES.fetch_add(layout.size() as isize, Ordering::Relaxed);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE_BYTES.fetch_sub(layout.size() as isize, Ordering::Relaxed);
        unsafe { System.dealloc(ptr, layout) };
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let new_ptr = unsafe { System.realloc(ptr, layout, new_size) };
        if !new_ptr.is_null() {
            LIVE_BYTES.fetch_add(
                new_size as isize - layout.size() as isize,
                Ordering::Relaxed,
            );
        }
        new_ptr
    }
}

fn build_base_table(
    table_id: i64,
    table_name: &str,
    num_cols: usize,
    num_idxs: usize,
) -> TableInfo {
    let mut cols = Vec::with_capacity(num_cols);
    for i in 0..num_cols {
        let cid = (i + 1) as i64;
        let col_name = if i == 0 {
            "id".to_string()
        } else {
            format!("c{i}")
        };
        let (tp, flen, decimal, charset, collate) = match i % 4 {
            0 => (TypeLonglong, 20, 0, "binary", "binary"),
            1 => (TypeVarchar, 64, -1, "utf8mb4", "utf8mb4_bin"),
            2 => (TypeDatetime, 19, 0, "binary", "binary"),
            _ => (TypeNewDecimal, 16, 2, "binary", "binary"),
        };
        let mut ft = FieldType::new(tp);
        ft.set_flen(flen);
        ft.set_decimal(decimal);
        ft.set_flag(NotNullFlag | if i == 0 { PriKeyFlag } else { 0 });
        ft.set_charset(charset);
        ft.set_collate(collate);
        cols.push(Arc::new(ColumnInfo {
            id: cid,
            name: CIStr::new(&col_name),
            offset: i as isize,
            field_type: ft,
            state: StatePublic,
            version: 2,
            ..Default::default()
        }));
    }

    let mut idxs = Vec::with_capacity(num_idxs);
    for i in 0..num_idxs {
        let col_off = (i + 1).min(num_cols - 1);
        let col_name = format!("c{col_off}");
        idxs.push(Arc::new(IndexInfo {
            id: (i + 1) as i64,
            name: CIStr::new(&format!("idx_c{col_off}")),
            table: CIStr::new(table_name),
            columns: Some(vec![IndexColumn {
                name: CIStr::new(&col_name),
                offset: col_off as isize,
                length: -1,
                ..Default::default()
            }]),
            state: StatePublic,
            ..Default::default()
        }));
    }

    TableInfo {
        id: table_id,
        name: CIStr::new(table_name),
        charset: "utf8mb4".into(),
        collate: "utf8mb4_bin".into(),
        columns: Some(cols),
        indices: Some(idxs),
        state: StatePublic,
        pk_is_handle: true,
        version: 5,
        max_column_id: num_cols as i64,
        max_index_id: num_idxs as i64,
        ..Default::default()
    }
}

fn build_table_json(table_id: i64, table_name: &str, num_cols: usize, num_idxs: usize) -> Vec<u8> {
    build_base_table(table_id, table_name, num_cols, num_idxs)
        .marshal_json()
        .unwrap()
        .into_bytes()
}

fn build_hash_partitioned_json(
    table_id: i64,
    table_name: &str,
    num_cols: usize,
    num_idxs: usize,
    num_parts: usize,
) -> Vec<u8> {
    let mut ti = build_base_table(table_id, table_name, num_cols, num_idxs);
    let defs: Vec<PartitionDefinition> = (0..num_parts)
        .map(|p| PartitionDefinition {
            id: table_id * 10_000 + p as i64 + 1,
            name: CIStr::new(&format!("p{p}")),
            ..Default::default()
        })
        .collect();
    ti.partition = Some(Box::new(PartitionInfo {
        type_: PartitionTypeHash,
        expr: "`id`".into(),
        enable: true,
        definitions: Some(defs),
        num: num_parts as u64,
        ..Default::default()
    }));
    ti.marshal_json().unwrap().into_bytes()
}

fn build_range_partitioned_json(
    table_id: i64,
    table_name: &str,
    num_cols: usize,
    num_idxs: usize,
    num_parts: usize,
) -> Vec<u8> {
    let mut ti = build_base_table(table_id, table_name, num_cols, num_idxs);
    let defs: Vec<PartitionDefinition> = (0..num_parts)
        .map(|p| {
            let bound = if p + 1 == num_parts {
                "MAXVALUE".to_string()
            } else {
                ((p + 1) * 1000).to_string()
            };
            PartitionDefinition {
                id: table_id * 10_000 + p as i64 + 1,
                name: CIStr::new(&format!("p{p}")),
                less_than: Some(vec![bound]),
                ..Default::default()
            }
        })
        .collect();
    ti.partition = Some(Box::new(PartitionInfo {
        type_: PartitionTypeRange,
        expr: "`id`".into(),
        enable: true,
        definitions: Some(defs),
        num: num_parts as u64,
        ..Default::default()
    }));
    ti.marshal_json().unwrap().into_bytes()
}

fn build_list_columns_partitioned_json(
    table_id: i64,
    table_name: &str,
    num_cols: usize,
    num_idxs: usize,
    num_parts: usize,
) -> Vec<u8> {
    let mut ti = build_base_table(table_id, table_name, num_cols, num_idxs);
    ti.placement_policy_ref = Some(Box::new(PolicyRefInfo {
        id: 77,
        name: CIStr::new("policy_tbl"),
    }));
    let defs: Vec<PartitionDefinition> = (0..num_parts)
        .map(|p| PartitionDefinition {
            id: table_id * 10_000 + p as i64 + 1,
            name: CIStr::new(&format!("p{p}")),
            in_values: Some(vec![
                Some(vec![format!("'region_{p}_a'"), format!("{}", p * 10 + 1)]),
                Some(vec![format!("'region_{p}_b'"), format!("{}", p * 10 + 2)]),
            ]),
            placement_policy_ref: Some(Box::new(PolicyRefInfo {
                id: 100 + p as i64,
                name: CIStr::new(&format!("policy_p{p}")),
            })),
            comment: format!("list partition {p}"),
            ..Default::default()
        })
        .collect();
    ti.partition = Some(Box::new(PartitionInfo {
        type_: PartitionTypeList,
        columns: Some(vec![CIStr::new("c1"), CIStr::new("id")]),
        enable: true,
        definitions: Some(defs),
        num: num_parts as u64,
        ..Default::default()
    }));
    ti.marshal_json().unwrap().into_bytes()
}

fn measure_payloads(label: &str, jsons: &[Vec<u8>]) -> (f64, f64) {
    let n = jsons.len();
    // Warm up global `LazyLock`s (e.g. charset/collate interner) outside the measurement window.
    {
        let mut warm = TableInfo::default();
        warm.unmarshal_json_strict(&jsons[0]).unwrap();
        let _t = table_from_meta(Allocators::default(), Arc::new(warm)).unwrap();
    }

    // Reserve the holding Vec outside the measured delta so its backing buffer isn't counted.
    let mut held: Vec<TableRef> = Vec::with_capacity(n);
    let live_before = LIVE_BYTES.load(Ordering::SeqCst);

    for raw in jsons {
        let mut ti = TableInfo::default();
        let warns = ti.unmarshal_json_strict(raw).unwrap();
        assert!(warns.is_empty(), "[{label}] unexpected warnings: {warns:?}");
        let tbl = table_from_meta(Allocators::default(), Arc::new(ti)).unwrap();
        held.push(tbl);
    }

    let live_after = LIVE_BYTES.load(Ordering::SeqCst);
    let actual_per_table = (live_after - live_before) as f64 / n as f64;
    let accounted_per_table = held.iter().map(|t| t.mem_size() as f64).sum::<f64>() / n as f64;
    let rel_err = (accounted_per_table - actual_per_table).abs() / actual_per_table;

    eprintln!(
        "[{label}] actual_heap={actual_per_table:.1} B, \
         accounted_mem_size={accounted_per_table:.1} B, diff={:+.1} B ({:+.2}%)",
        accounted_per_table - actual_per_table,
        (accounted_per_table - actual_per_table) / actual_per_table * 100.0
    );

    assert!(
        rel_err <= 0.10,
        "[{label}] accounted mem_size ({accounted_per_table:.1} B) differs from actual live heap \
         ({actual_per_table:.1} B) by {:.2}% (> 10%)",
        rel_err * 100.0
    );

    drop(held);
    (actual_per_table, accounted_per_table)
}

fn measure_and_assert(label: &str, num_cols: usize, num_idxs: usize) {
    const N: usize = 20;
    let jsons: Vec<Vec<u8>> = (0..N)
        .map(|i| {
            build_table_json(
                10_000 + i as i64,
                &format!("tbl_{i:04}"),
                num_cols,
                num_idxs,
            )
        })
        .collect();
    measure_payloads(label, &jsons);
}

#[test]
fn table_mem_size_matches_actual_heap_within_10pct() {
    measure_and_assert("regular_10col", 10, 2);
    measure_and_assert("wide_147col", 147, 4);

    // Partitioned tables: HASH 4 / 16 / 64, RANGE 16, LIST COLUMNS 16 (+ policy refs).
    for num_parts in [4usize, 16, 64] {
        let jsons: Vec<Vec<u8>> = (0..10)
            .map(|i| {
                build_hash_partitioned_json(
                    20_000 + i as i64,
                    &format!("hash_{num_parts}_{i:02}"),
                    10,
                    2,
                    num_parts,
                )
            })
            .collect();
        measure_payloads(&format!("hash_{num_parts}_10col"), &jsons);
    }

    {
        let jsons: Vec<Vec<u8>> = (0..10)
            .map(|i| {
                build_range_partitioned_json(
                    30_000 + i as i64,
                    &format!("range_16_{i:02}"),
                    10,
                    2,
                    16,
                )
            })
            .collect();
        measure_payloads("range_16_10col", &jsons);
    }

    {
        let jsons: Vec<Vec<u8>> = (0..10)
            .map(|i| {
                build_list_columns_partitioned_json(
                    40_000 + i as i64,
                    &format!("list_cols_16_{i:02}"),
                    10,
                    2,
                    16,
                )
            })
            .collect();
        measure_payloads("list_columns_16_10col", &jsons);
    }

    // 1,000-partition table: verify both accounting accuracy and load/accounting speed.
    {
        let raw_1000 = build_hash_partitioned_json(50_001, "hash_1000", 10, 2, 1000);
        measure_payloads("hash_1000_10col", std::slice::from_ref(&raw_1000));

        let mut ti = TableInfo::default();
        ti.unmarshal_json_strict(&raw_1000).unwrap();
        let ti = Arc::new(ti);
        let t0 = Instant::now();
        let tbl = table_from_meta(Allocators::default(), ti).unwrap();
        let elapsed = t0.elapsed();
        eprintln!(
            "[hash_1000_10col] table_from_meta(1000 parts)={:?}, mem_size={} B",
            elapsed,
            tbl.mem_size()
        );
    }

    // Verify exact-capacity JSON decoding leaves zero Vec slack, and verify non-null defaults
    // (String, Int, Object, Array) plus a hidden column stay within 10% (and object default
    // does not under-count BTreeMap leaf nodes).
    let mut ti = TableInfo::default();
    let raw = build_table_json(99_001, "tbl_defaults", 10, 2);
    ti.unmarshal_json_strict(&raw).unwrap();
    let cols = ti.columns.as_mut().unwrap();
    assert_eq!(
        cols.capacity(),
        cols.len(),
        "cols vec should have exact capacity"
    );
    let idxs = ti.indices.as_ref().unwrap();
    assert_eq!(
        idxs.capacity(),
        idxs.len(),
        "indices vec should have exact capacity"
    );
    for idx in idxs {
        let icols = idx.columns.as_ref().unwrap();
        assert_eq!(
            icols.capacity(),
            icols.len(),
            "index columns vec should have exact capacity"
        );
    }

    Arc::make_mut(&mut cols[1]).default_value =
        AnyValue::Value(Value::String("default_val".into()));
    Arc::make_mut(&mut cols[2]).default_value = AnyValue::Value(Value::Int(42));
    let mut obj = BTreeMap::new();
    obj.insert("k".to_string(), Value::String("v".into()));
    Arc::make_mut(&mut cols[3]).default_value = AnyValue::Value(Value::Object(obj));
    Arc::make_mut(&mut cols[4]).default_value = AnyValue::Value(Value::Array(vec![
        Value::Int(1),
        Value::String("two".into()),
    ]));
    Arc::make_mut(&mut cols[9]).hidden = true;
    let raw_custom = ti.marshal_json().unwrap().into_bytes();
    let custom_jsons = vec![raw_custom; 10];
    let (actual_custom, accounted_custom) =
        measure_payloads("defaults_obj_arr_hidden", &custom_jsons);
    assert!(
        accounted_custom >= actual_custom * 0.98,
        "object/array defaults should not materially under-account: accounted={accounted_custom:.1} B < actual={actual_custom:.1} B"
    );

    // Verify SIEVE insert + eviction on partitioned tables balances back to 0 bytes exactly.
    {
        let raw_p16 = build_hash_partitioned_json(60_001, "sieve_part", 10, 2, 16);
        let mut ti1 = TableInfo::default();
        ti1.unmarshal_json_strict(&raw_p16).unwrap();
        let tbl1 = table_from_meta(Allocators::default(), Arc::new(ti1)).unwrap();
        let sz = tbl1.mem_size();
        assert!(
            sz > 20_000,
            "HASH 16 partitioned table mem_size should include partitions, got {sz}"
        );

        let cache = new_sieve::<i64, TableRef>(sz * 4);
        cache.set(1, Arc::clone(&tbl1));
        assert!(cache.size() >= sz);
        assert!(cache.remove(&1));
        assert_eq!(
            cache.size(),
            0,
            "SIEVE size must return to 0 after removing partitioned table"
        );
    }
}
