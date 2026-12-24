//! Verifies that `Table::mem_size()` (used by InfoSchema v2's SIEVE cache to enforce
//! `tidb_schema_cache_size`) matches actual live heap allocations measured by a counting
//! `#[global_allocator]` within `[0.98, 1.15]` across regular tables, wide tables, JSON
//! object/array defaults (0, 1, 3 nested, 12, and 30 keys), and hidden columns.
//!
//! Partitioned tables with eagerly built `PartitionExpr` (matching production `tidb-server`
//! after `tidb_planner::register_expression_hooks()`) are verified in
//! `crates/planner/tests/partition_mem_size_accounting.rs`.
//!
//! Kept in its own integration test binary with a single test entry point so the global
//! counting allocator observes only sequential allocations without interference from parallel
//! test threads.

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicIsize, Ordering};

use tidb_base::gostd::json::Value;
use tidb_base::mysql::{
    NotNullFlag, PriKeyFlag, TypeDatetime, TypeLonglong, TypeNewDecimal, TypeVarchar,
};
use tidb_infoschema::autoid::Allocators;
use tidb_infoschema::sieve::new_sieve;
use tidb_infoschema::table::TableRef;
use tidb_infoschema::tables::table_from_meta;
use tidb_model::{
    AnyValue, ColumnInfo, IndexColumn, IndexInfo, PartitionDefinition, PartitionInfo, StatePublic,
    TableInfo,
};
use tidb_parser::model::{CIStr, PartitionTypeHash};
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

fn measure_payloads(label: &str, jsons: &[Vec<u8>]) {
    let n = jsons.len();
    {
        let mut warm = TableInfo::default();
        warm.unmarshal_json_strict(&jsons[0]).unwrap();
        let _t = table_from_meta(Allocators::default(), Arc::new(warm)).unwrap();
    }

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
    let ratio = accounted_per_table / actual_per_table;

    eprintln!(
        "[{label}] actual_heap={actual_per_table:.1} B, \
         accounted_mem_size={accounted_per_table:.1} B, diff={:+.1} B ({:+.2}%)",
        accounted_per_table - actual_per_table,
        (ratio - 1.0) * 100.0
    );

    assert!(
        (0.98..=1.15).contains(&ratio),
        "[{label}] accounted mem_size ({accounted_per_table:.1} B) / actual live heap \
         ({actual_per_table:.1} B) = {ratio:.4} outside [0.98, 1.15]"
    );

    drop(held);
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

fn make_object_default(num_keys: usize) -> Value {
    let mut obj = BTreeMap::new();
    for i in 0..num_keys {
        obj.insert(format!("key_{i:02}"), Value::String(format!("val_{i:02}")));
    }
    Value::Object(obj)
}

#[test]
fn table_mem_size_matches_actual_heap_bounds() {
    measure_and_assert("regular_10col", 10, 2);
    measure_and_assert("wide_147col", 147, 4);

    // Exact-capacity JSON decoding leaves zero Vec slack.
    let mut ti = TableInfo::default();
    let raw = build_table_json(99_001, "tbl_defaults", 10, 2);
    ti.unmarshal_json_strict(&raw).unwrap();
    let cols = ti.columns.as_mut().unwrap();
    assert_eq!(cols.capacity(), cols.len(), "cols vec exact capacity");
    let idxs = ti.indices.as_ref().unwrap();
    assert_eq!(idxs.capacity(), idxs.len(), "indices vec exact capacity");
    for idx in idxs {
        let icols = idx.columns.as_ref().unwrap();
        assert_eq!(
            icols.capacity(),
            icols.len(),
            "index columns vec exact capacity"
        );
    }

    // String, Int, Array, hidden column, and JSON Object defaults across 0, 1, nested 3, 12, 30 keys.
    for (label, obj_val) in [
        ("obj_0_keys", make_object_default(0)),
        ("obj_1_key", make_object_default(1)),
        ("obj_3_nested", {
            let mut inner = BTreeMap::new();
            inner.insert("nested_a".to_string(), Value::String("x".into()));
            inner.insert("nested_b".to_string(), Value::Int(7));
            let mut outer = BTreeMap::new();
            outer.insert("k0".to_string(), Value::Object(inner));
            outer.insert("k1".to_string(), Value::String("v1".into()));
            outer.insert("k2".to_string(), Value::Int(2));
            Value::Object(outer)
        }),
        ("obj_12_keys", make_object_default(12)),
        ("obj_30_keys", make_object_default(30)),
    ] {
        let mut ti_case = build_base_table(99_100, "tbl_defaults", 10, 2);
        let c = ti_case.columns.as_mut().unwrap();
        Arc::make_mut(&mut c[1]).default_value =
            AnyValue::Value(Value::String("default_val".into()));
        Arc::make_mut(&mut c[2]).default_value = AnyValue::Value(Value::Int(42));
        Arc::make_mut(&mut c[3]).default_value = AnyValue::Value(obj_val);
        Arc::make_mut(&mut c[4]).default_value = AnyValue::Value(Value::Array(vec![
            Value::Int(1),
            Value::String("two".into()),
        ]));
        Arc::make_mut(&mut c[9]).hidden = true;
        let raw_custom = ti_case.marshal_json().unwrap().into_bytes();
        measure_payloads(label, &vec![raw_custom; 10]);
    }

    // SIEVE insert + eviction on a partitioned table balances back to 0 bytes exactly.
    {
        let mut ti_p = build_base_table(60_001, "sieve_part", 10, 2);
        let defs: Vec<PartitionDefinition> = (0..16)
            .map(|p| PartitionDefinition {
                id: 60_001 * 10_000 + p as i64 + 1,
                name: CIStr::new(&format!("p{p}")),
                ..Default::default()
            })
            .collect();
        ti_p.partition = Some(Box::new(PartitionInfo {
            type_: PartitionTypeHash,
            expr: "`id`".into(),
            enable: true,
            definitions: Some(defs),
            num: 16,
            ..Default::default()
        }));
        let raw_p16 = ti_p.marshal_json().unwrap().into_bytes();
        let mut decoded = TableInfo::default();
        decoded.unmarshal_json_strict(&raw_p16).unwrap();
        let tbl1 = table_from_meta(Allocators::default(), Arc::new(decoded)).unwrap();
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
