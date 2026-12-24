//! Verifies that `Table::mem_size()` (used by InfoSchema v2's SIEVE cache to enforce
//! `tidb_schema_cache_size`) matches actual live heap allocations measured by a counting
//! `#[global_allocator]` within 10%, for both a 10-column table and a 147-column wide table.
//!
//! Kept in its own integration test binary so the global counting allocator observes only
//! this test's allocations without interference from parallel tests.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::Arc;
use std::sync::atomic::{AtomicIsize, Ordering};

use tidb_base::mysql::{
    NotNullFlag, PriKeyFlag, TypeDatetime, TypeLonglong, TypeNewDecimal, TypeVarchar,
};
use tidb_infoschema::autoid::Allocators;
use tidb_infoschema::table::TableRef;
use tidb_infoschema::tables::table_from_meta;
use tidb_model::{ColumnInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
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

fn build_table_json(table_id: i64, table_name: &str, num_cols: usize, num_idxs: usize) -> Vec<u8> {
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

    let ti = TableInfo {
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
    };
    ti.marshal_json().unwrap().into_bytes()
}

fn measure_and_assert(label: &str, num_cols: usize, num_idxs: usize) {
    const N: usize = 20;

    // Pre-build JSON payloads outside the measurement window so only retained `TableRef`
    // allocations are counted, and warm up global `LazyLock`s (e.g. charset/collate interner).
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
    {
        let mut warm = TableInfo::default();
        warm.unmarshal_json_strict(&jsons[0]).unwrap();
        let _t = table_from_meta(Allocators::default(), Arc::new(warm)).unwrap();
    }

    // Reserve the holding Vec outside the measured delta so its backing buffer isn't counted.
    let mut held: Vec<TableRef> = Vec::with_capacity(N);
    let live_before = LIVE_BYTES.load(Ordering::SeqCst);

    for raw in &jsons {
        let mut ti = TableInfo::default();
        let warns = ti.unmarshal_json_strict(raw).unwrap();
        assert!(warns.is_empty(), "unexpected warnings: {warns:?}");
        let tbl = table_from_meta(Allocators::default(), Arc::new(ti)).unwrap();
        held.push(tbl);
    }

    let live_after = LIVE_BYTES.load(Ordering::SeqCst);
    let actual_total = (live_after - live_before) as f64;
    let actual_per_table = actual_total / N as f64;
    let accounted_per_table = held.iter().map(|t| t.mem_size() as f64).sum::<f64>() / N as f64;
    let rel_err = (accounted_per_table - actual_per_table).abs() / actual_per_table;

    eprintln!(
        "[{label}] cols={num_cols} idxs={num_idxs}: actual_heap={actual_per_table:.1} B, \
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
}

#[test]
fn table_mem_size_matches_actual_heap_within_10pct() {
    measure_and_assert("regular_10col", 10, 2);
    measure_and_assert("wide_147col", 147, 4);

    // Also verify non-null defaults (String + Int) and an explicit hidden column stay well
    // within 10% and that exact-capacity JSON decoding leaves zero Vec slack.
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

    // Mutate one column to have a String default, one to have an Int default, and one hidden.
    Arc::make_mut(&mut cols[1]).default_value =
        tidb_model::AnyValue::Value(tidb_base::gostd::json::Value::String("default_val".into()));
    Arc::make_mut(&mut cols[2]).default_value =
        tidb_model::AnyValue::Value(tidb_base::gostd::json::Value::Int(42));
    Arc::make_mut(&mut cols[9]).hidden = true;
    let raw_custom = ti.marshal_json().unwrap().into_bytes();

    const N: usize = 10;
    let mut held: Vec<TableRef> = Vec::with_capacity(N);
    let live_before = LIVE_BYTES.load(Ordering::SeqCst);
    for _ in 0..N {
        let mut t = TableInfo::default();
        t.unmarshal_json_strict(&raw_custom).unwrap();
        held.push(table_from_meta(Allocators::default(), Arc::new(t)).unwrap());
    }
    let live_after = LIVE_BYTES.load(Ordering::SeqCst);
    let actual = (live_after - live_before) as f64 / N as f64;
    let accounted = held.iter().map(|t| t.mem_size() as f64).sum::<f64>() / N as f64;
    let rel_err = (accounted - actual).abs() / actual;
    eprintln!(
        "[defaults_and_hidden] actual_heap={actual:.1} B, accounted_mem_size={accounted:.1} B, \
         diff={:+.1} B ({:+.2}%)",
        accounted - actual,
        (accounted - actual) / actual * 100.0
    );
    assert!(
        rel_err <= 0.10,
        "defaults_and_hidden error {:.2}% exceeds 10%",
        rel_err * 100.0
    );
    drop(held);
}
