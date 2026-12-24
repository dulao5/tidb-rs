//! Verifies that `Table::mem_size()` matches actual live heap allocations within `[0.98, 1.15]`
//! for partitioned tables **with `tidb_planner::register_expression_hooks()` active** (the
//! production path where `PartitionExpr` is built eagerly in `new_partitioned_table`).
//!
//! Covers HASH (4 / 16 / 64 / 1000), RANGE (`id` 16), RANGE with function (`year(c2)` 16 / 64 /
//! 256 / 1000), RANGE COLUMNS (`(c1, id)` 16), LIST (`id` 16 / 64 / 256), and LIST COLUMNS
//! (`(c1, id)` 16 + placement policy refs), and reports both full `table_from_meta` time and
//! isolated `recompute_mem_size` accounting time for 1,000-partition tables.
//!
//! Kept in its own integration test binary with a single test entry point so the global
//! counting allocator observes only sequential allocations without interference from parallel
//! test threads.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::Arc;
use std::sync::atomic::{AtomicIsize, Ordering};
use std::time::Instant;

use tidb_base::mysql::{
    NotNullFlag, PriKeyFlag, TypeDatetime, TypeLonglong, TypeNewDecimal, TypeVarchar,
};
use tidb_infoschema::autoid::Allocators;
use tidb_infoschema::table::TableRef;
use tidb_infoschema::tables::partition::PartitionedTableImpl;
use tidb_infoschema::tables::table_from_meta;
use tidb_model::{
    ColumnInfo, IndexColumn, IndexInfo, PartitionDefinition, PartitionInfo, PolicyRefInfo,
    StatePublic, TableInfo,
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

fn build_hash_json(table_id: i64, table_name: &str, num_parts: usize) -> Vec<u8> {
    let mut ti = build_base_table(table_id, table_name, 10, 2);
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

fn build_range_json(table_id: i64, table_name: &str, expr: &str, num_parts: usize) -> Vec<u8> {
    let mut ti = build_base_table(table_id, table_name, 10, 2);
    let defs: Vec<PartitionDefinition> = (0..num_parts)
        .map(|p| {
            let bound = if p + 1 == num_parts {
                "MAXVALUE".to_string()
            } else {
                (2000 + p as i64).to_string()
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
        expr: expr.into(),
        enable: true,
        definitions: Some(defs),
        num: num_parts as u64,
        ..Default::default()
    }));
    ti.marshal_json().unwrap().into_bytes()
}

fn build_range_columns_json(table_id: i64, table_name: &str, num_parts: usize) -> Vec<u8> {
    let mut ti = build_base_table(table_id, table_name, 10, 2);
    let defs: Vec<PartitionDefinition> = (0..num_parts)
        .map(|p| {
            let less_than = if p + 1 == num_parts {
                vec!["MAXVALUE".to_string(), "MAXVALUE".to_string()]
            } else {
                vec![format!("'k_{p:04}'"), ((p + 1) * 1000).to_string()]
            };
            PartitionDefinition {
                id: table_id * 10_000 + p as i64 + 1,
                name: CIStr::new(&format!("p{p}")),
                less_than: Some(less_than),
                ..Default::default()
            }
        })
        .collect();
    ti.partition = Some(Box::new(PartitionInfo {
        type_: PartitionTypeRange,
        columns: Some(vec![CIStr::new("c1"), CIStr::new("id")]),
        enable: true,
        definitions: Some(defs),
        num: num_parts as u64,
        ..Default::default()
    }));
    ti.marshal_json().unwrap().into_bytes()
}

fn build_list_json(table_id: i64, table_name: &str, num_parts: usize) -> Vec<u8> {
    let mut ti = build_base_table(table_id, table_name, 10, 2);
    let defs: Vec<PartitionDefinition> = (0..num_parts)
        .map(|p| {
            let base = (p as i64) * 4;
            PartitionDefinition {
                id: table_id * 10_000 + p as i64 + 1,
                name: CIStr::new(&format!("p{p}")),
                in_values: Some(vec![
                    Some(vec![(base + 1).to_string()]),
                    Some(vec![(base + 2).to_string()]),
                    Some(vec![(base + 3).to_string()]),
                    Some(vec![(base + 4).to_string()]),
                ]),
                ..Default::default()
            }
        })
        .collect();
    ti.partition = Some(Box::new(PartitionInfo {
        type_: PartitionTypeList,
        expr: "`id`".into(),
        enable: true,
        definitions: Some(defs),
        num: num_parts as u64,
        ..Default::default()
    }));
    ti.marshal_json().unwrap().into_bytes()
}

fn build_list_columns_json(table_id: i64, table_name: &str, num_parts: usize) -> Vec<u8> {
    let mut ti = build_base_table(table_id, table_name, 10, 2);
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

fn measure_partitioned(label: &str, jsons: &[Vec<u8>]) {
    let n = jsons.len();
    // Warm up global `LazyLock`s (expression builtins, charset/collate interner, parser tables)
    // outside the measurement window.
    {
        let mut warm = TableInfo::default();
        warm.unmarshal_json_strict(&jsons[0]).unwrap();
        let t = table_from_meta(Allocators::default(), Arc::new(warm)).unwrap();
        assert!(
            t.get_partitioned_table()
                .expect("must be partitioned")
                .partition_expr()
                .expect("partition_expr must succeed")
                .is_some(),
            "[{label}] warm-up table must have eagerly built PartitionExpr"
        );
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

    // Verify PartitionExpr was eagerly populated at construction (no lazy allocation on access).
    for tbl in &held {
        let pt = tbl
            .as_any()
            .downcast_ref::<PartitionedTableImpl>()
            .expect("must be PartitionedTableImpl");
        assert!(
            pt.has_partition_expr_eagerly_built(),
            "[{label}] PartitionExpr must be eagerly built at construction"
        );
        assert_eq!(
            pt.recompute_mem_size(),
            tbl.mem_size(),
            "[{label}] cached mem_size must equal recomputed mem_size"
        );
    }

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

fn time_1000_part(label: &str, raw: &[u8]) {
    let mut ti = TableInfo::default();
    ti.unmarshal_json_strict(raw).unwrap();
    let ti = Arc::new(ti);

    let t0 = Instant::now();
    let tbl = table_from_meta(Allocators::default(), ti).unwrap();
    let total_elapsed = t0.elapsed();

    let pt = tbl
        .as_any()
        .downcast_ref::<PartitionedTableImpl>()
        .expect("must be PartitionedTableImpl");
    assert!(pt.has_partition_expr_eagerly_built());

    let t1 = Instant::now();
    let recomputed = pt.recompute_mem_size();
    let acct_elapsed = t1.elapsed();
    assert_eq!(recomputed, tbl.mem_size());

    eprintln!(
        "[{label}] table_from_meta(1000 parts)={total_elapsed:?}, \
         accounting_only={acct_elapsed:?} ({:.2}% of build), mem_size={} B",
        acct_elapsed.as_secs_f64() / total_elapsed.as_secs_f64() * 100.0,
        recomputed
    );
}

#[test]
fn partitioned_table_mem_size_with_eager_expr_matches_heap_bounds() {
    tidb_planner::register_expression_hooks();

    // HASH 4 / 16 / 64 / 1000 (`id`)
    for num_parts in [4usize, 16, 64] {
        let jsons: Vec<Vec<u8>> = (0..5)
            .map(|i| {
                build_hash_json(
                    20_000 + i as i64,
                    &format!("hash_{num_parts}_{i}"),
                    num_parts,
                )
            })
            .collect();
        measure_partitioned(&format!("hash_{num_parts}_10col"), &jsons);
    }

    // RANGE 16 (`id`)
    {
        let jsons: Vec<Vec<u8>> = (0..5)
            .map(|i| build_range_json(30_000 + i as i64, &format!("range_16_{i}"), "`id`", 16))
            .collect();
        measure_partitioned("range_id_16_10col", &jsons);
    }

    // RANGE with function expression (`year(c2)`) at 16 / 64 / 256
    for num_parts in [16usize, 64, 256] {
        let jsons: Vec<Vec<u8>> = (0..3)
            .map(|i| {
                build_range_json(
                    31_000 + i as i64,
                    &format!("range_yr_{num_parts}_{i}"),
                    "year(`c2`)",
                    num_parts,
                )
            })
            .collect();
        measure_partitioned(&format!("range_year_{num_parts}_10col"), &jsons);
    }

    // RANGE COLUMNS (`c1`, `id`) at 16
    {
        let jsons: Vec<Vec<u8>> = (0..5)
            .map(|i| build_range_columns_json(32_000 + i as i64, &format!("range_cols_16_{i}"), 16))
            .collect();
        measure_partitioned("range_columns_16_10col", &jsons);
    }

    // LIST (`id`, 4 values/partition) at 16 / 64 / 256
    for num_parts in [16usize, 64, 256] {
        let jsons: Vec<Vec<u8>> = (0..3)
            .map(|i| {
                build_list_json(
                    40_000 + i as i64,
                    &format!("list_{num_parts}_{i}"),
                    num_parts,
                )
            })
            .collect();
        measure_partitioned(&format!("list_id_{num_parts}_10col"), &jsons);
    }

    // LIST COLUMNS (`c1`, `id`) + placement policy refs at 16
    {
        let jsons: Vec<Vec<u8>> = (0..5)
            .map(|i| build_list_columns_json(41_000 + i as i64, &format!("list_cols_16_{i}"), 16))
            .collect();
        measure_partitioned("list_columns_16_10col", &jsons);
    }

    // 1,000-partition HASH & RANGE year(c2): accounting accuracy + build vs accounting timing.
    let raw_hash_1000 = build_hash_json(50_001, "hash_1000", 1000);
    measure_partitioned("hash_1000_10col", std::slice::from_ref(&raw_hash_1000));
    time_1000_part("hash_1000_10col", &raw_hash_1000);

    let raw_range_year_1000 = build_range_json(50_002, "range_year_1000", "year(`c2`)", 1000);
    measure_partitioned(
        "range_year_1000_10col",
        std::slice::from_ref(&raw_range_year_1000),
    );
    time_1000_part("range_year_1000_10col", &raw_range_year_1000);
}
