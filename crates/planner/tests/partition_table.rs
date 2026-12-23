//! Comprehensive tests for Deep Line A3 PART1:
//! - `D08.2`/`D09.2`: `ParseSimpleExpr`, `buildSimpleExpr`, `register_expression_hooks`
//! - `D06.4`: `tables/partition.rs` (`PartitionedTable`, `Partition`, `PartitionTableWithGivenSets`,
//!   `PartitionExpr` for `RANGE`, `RANGE COLUMNS`, `HASH`, `KEY`, `LIST`, `LIST COLUMNS`,
//!   `FindPartitionByName`, `LocatePartitionByRange`, `LocateRanges`, N13 `Arc` sharing).

use std::collections::HashSet;
use std::sync::Arc;

use tidb_base::mysql::{TypeDatetime, TypeLong, TypeLonglong, TypeVarchar, UnsignedFlag};
use tidb_expression::simple_rewriter::{BuildOptions, parse_simple_expr};
use tidb_infoschema::autoid::Allocators;
use tidb_infoschema::table::{
    ErrNoPartitionForGivenValue, ErrRowDoesNotMatchGivenPartitionSet, ErrUnknownPartition,
    table_from_meta,
};
use tidb_infoschema::tables::partition::{
    find_partition_by_name, new_partition_expr_build_ctx, new_partition_table_with_given_sets,
};
use tidb_model::{ColumnInfo, PartitionDefinition, PartitionInfo, StatePublic, TableInfo};
use tidb_parser::model::{
    CIStr, PartitionTypeHash, PartitionTypeKey, PartitionTypeList, PartitionTypeRange,
};
use tidb_sessionctx::ranger::Range;
use tidb_types::datum::{
    Datum, max_value_datum, min_not_null_datum, new_int_datum, new_string_datum, new_uint_datum,
};
use tidb_types::field_type::new_field_type;

fn make_col(id: i64, name: &str, offset: isize, tp: u8, unsigned: bool) -> Arc<ColumnInfo> {
    let mut ft = new_field_type(tp);
    if unsigned {
        ft.add_flag(UnsignedFlag);
    }
    if tp == TypeVarchar {
        ft.set_flen(64);
        ft.set_charset("utf8mb4");
        ft.set_collate("utf8mb4_bin");
    }
    Arc::new(ColumnInfo {
        id,
        name: CIStr::new(name),
        offset,
        field_type: ft,
        state: StatePublic,
        ..Default::default()
    })
}

fn make_table(
    id: i64,
    name: &str,
    cols: Vec<Arc<ColumnInfo>>,
    pi: PartitionInfo,
) -> Arc<TableInfo> {
    Arc::new(TableInfo {
        id,
        name: CIStr::new(name),
        columns: Some(cols),
        state: StatePublic,
        version: 5,
        max_column_id: 10,
        partition: Some(Box::new(pi)),
        ..Default::default()
    })
}

fn def_lt(id: i64, name: &str, lt: &[&str]) -> PartitionDefinition {
    PartitionDefinition {
        id,
        name: CIStr::new(name),
        less_than: Some(lt.iter().map(|s| (*s).to_owned()).collect()),
        ..Default::default()
    }
}

fn def_in(id: i64, name: &str, groups: &[&[&str]]) -> PartitionDefinition {
    PartitionDefinition {
        id,
        name: CIStr::new(name),
        in_values: Some(
            groups
                .iter()
                .map(|g| Some(g.iter().map(|s| (*s).to_owned()).collect()))
                .collect(),
        ),
        ..Default::default()
    }
}

fn def_plain(id: i64, name: &str) -> PartitionDefinition {
    PartitionDefinition {
        id,
        name: CIStr::new(name),
        ..Default::default()
    }
}

#[test]
fn range_and_range_columns_partition_expr_and_locate() {
    tidb_planner::register_expression_hooks();
    let ctx = new_partition_expr_build_ctx();
    let ectx = ctx.get_eval_ctx();

    // 1. RANGE(a) with signed bounds + MAXVALUE
    let tbl_info = make_table(
        10,
        "t_range",
        vec![make_col(1, "a", 0, TypeLong, false)],
        PartitionInfo {
            type_: PartitionTypeRange,
            expr: "`a`".to_owned(),
            enable: true,
            num: 3,
            definitions: Some(vec![
                def_lt(101, "p0", &["10"]),
                def_lt(102, "p1", &["20"]),
                def_lt(103, "p2", &["MAXVALUE"]),
            ]),
            ..Default::default()
        },
    );
    let tbl = table_from_meta(Allocators::default(), Arc::clone(&tbl_info)).unwrap();
    let pt = tbl.get_partitioned_table().expect("partitioned");
    let pe = pt.partition_expr().unwrap().expect("PartitionExpr");
    assert!(pe.for_range_pruning.as_ref().unwrap().max_value);
    assert_eq!(pt.get_partition_column_ids(), vec![1]);
    assert_eq!(pt.get_partition_column_names(), vec![CIStr::new("a")]);

    // NULL -> p0 (idx 0)
    assert_eq!(
        pt.get_partition_idx_by_row(ectx.as_ref(), &[Datum::default()])
            .unwrap(),
        0
    );
    assert_eq!(
        pt.get_partition_idx_by_row(ectx.as_ref(), &[new_int_datum(9)])
            .unwrap(),
        0
    );
    assert_eq!(
        pt.get_partition_idx_by_row(ectx.as_ref(), &[new_int_datum(10)])
            .unwrap(),
        1
    );
    assert_eq!(
        pt.get_partition_idx_by_row(ectx.as_ref(), &[new_int_datum(19)])
            .unwrap(),
        1
    );
    assert_eq!(
        pt.get_partition_idx_by_row(ectx.as_ref(), &[new_int_datum(20)])
            .unwrap(),
        2
    );
    assert_eq!(
        pt.get_partition_by_row(ectx.as_ref(), &[new_int_datum(15)])
            .unwrap()
            .get_physical_id(),
        102
    );

    // N13 Arc sharing: partition columns share the exact same Arc pointers as parent,
    // and per N13 §3 Rule 4 child Partition holds no parent pointer.
    let p1 = pt.get_partition(102).expect("p1");
    assert_eq!(p1.get_physical_id(), 102);
    assert!(p1.get_partitioned_table().is_none());
    assert!(Arc::ptr_eq(&p1.cols()[0], &tbl.cols()[0]));

    // FindPartitionByName (case-insensitive + unknown error 1735)
    assert_eq!(find_partition_by_name(&tbl_info, "P1").unwrap(), 102);
    let err = find_partition_by_name(&tbl_info, "p99").unwrap_err();
    assert_eq!(err.code(), ErrUnknownPartition.code());

    // PartitionTableWithGivenSets
    let restricted = new_partition_table_with_given_sets(Arc::clone(&tbl), HashSet::from([102i64]));
    let rpt = restricted.get_partitioned_table().unwrap();
    assert_eq!(rpt.get_all_partition_ids(), vec![102]);
    assert_eq!(
        rpt.get_partition_by_row(ectx.as_ref(), &[new_int_datum(15)])
            .unwrap()
            .get_physical_id(),
        102
    );
    let err = rpt
        .get_partition_by_row(ectx.as_ref(), &[new_int_datum(5)])
        .err()
        .expect("outside given partition set");
    assert_eq!(err.code(), ErrRowDoesNotMatchGivenPartitionSet.code());

    // 2. Unsigned RANGE(u) > i64::MAX without MAXVALUE -> ErrNoPartitionForGivenValue
    let big = (i64::MAX as u64) + 100;
    let tbl_u = make_table(
        11,
        "t_range_u",
        vec![make_col(1, "u", 0, TypeLonglong, true)],
        PartitionInfo {
            type_: PartitionTypeRange,
            expr: "`u`".to_owned(),
            enable: true,
            num: 2,
            definitions: Some(vec![
                def_lt(111, "p0", &["100"]),
                def_lt(112, "p1", &[&big.to_string()]),
            ]),
            ..Default::default()
        },
    );
    let tbl_u = table_from_meta(Allocators::default(), tbl_u).unwrap();
    let pt_u = tbl_u.get_partitioned_table().unwrap();
    assert_eq!(
        pt_u.get_partition_idx_by_row(ectx.as_ref(), &[new_uint_datum(big - 1)])
            .unwrap(),
        1
    );
    let err = pt_u
        .get_partition_idx_by_row(ectx.as_ref(), &[new_uint_datum(big)])
        .unwrap_err();
    assert_eq!(err.code(), ErrNoPartitionForGivenValue.code());

    // 3. RANGE COLUMNS(a, b) with MAXVALUE on second column + out-of-range
    let tbl_rc = make_table(
        12,
        "t_rc",
        vec![
            make_col(1, "a", 0, TypeLong, false),
            make_col(2, "b", 1, TypeLong, false),
        ],
        PartitionInfo {
            type_: PartitionTypeRange,
            columns: Some(vec![CIStr::new("a"), CIStr::new("b")]),
            enable: true,
            num: 2,
            definitions: Some(vec![
                def_lt(121, "p0", &["10", "MAXVALUE"]),
                def_lt(122, "p1", &["20", "5"]),
            ]),
            ..Default::default()
        },
    );
    let tbl_rc = table_from_meta(Allocators::default(), tbl_rc).unwrap();
    let pt_rc = tbl_rc.get_partitioned_table().unwrap();
    assert_eq!(pt_rc.get_partition_column_ids(), vec![1, 2]);
    // (10, 999) <= (10) -> p0 (because second column is MAXVALUE)
    assert_eq!(
        pt_rc
            .get_partition_idx_by_row(ectx.as_ref(), &[new_int_datum(10), new_int_datum(999)])
            .unwrap(),
        0
    );
    // (11, 0) < (20, 5) -> p1
    assert_eq!(
        pt_rc
            .get_partition_idx_by_row(ectx.as_ref(), &[new_int_datum(11), new_int_datum(0)])
            .unwrap(),
        1
    );
    // (20, 5) is not < (20, 5) -> ErrNoPartitionForGivenValue
    let err = pt_rc
        .get_partition_idx_by_row(ectx.as_ref(), &[new_int_datum(20), new_int_datum(5)])
        .unwrap_err();
    assert_eq!(err.code(), ErrNoPartitionForGivenValue.code());
}

#[test]
fn hash_and_key_partition_expr_and_locate() {
    tidb_planner::register_expression_hooks();
    let ctx = new_partition_expr_build_ctx();
    let ectx = ctx.get_eval_ctx();

    // 1. HASH(a) with negative value + NULL
    let tbl_h = make_table(
        20,
        "t_hash",
        vec![make_col(1, "a", 0, TypeLong, false)],
        PartitionInfo {
            type_: PartitionTypeHash,
            expr: "`a`".to_owned(),
            enable: true,
            num: 4,
            definitions: Some(vec![
                def_plain(201, "p0"),
                def_plain(202, "p1"),
                def_plain(203, "p2"),
                def_plain(204, "p3"),
            ]),
            ..Default::default()
        },
    );
    let tbl_h = table_from_meta(Allocators::default(), tbl_h).unwrap();
    let pt_h = tbl_h.get_partitioned_table().unwrap();
    assert!(pt_h.partition_expr().unwrap().unwrap().orig_expr.is_some());
    assert_eq!(
        pt_h.get_partition_idx_by_row(ectx.as_ref(), &[new_int_datum(-7)])
            .unwrap(),
        3
    );
    assert_eq!(
        pt_h.get_partition_idx_by_row(ectx.as_ref(), &[new_int_datum(6)])
            .unwrap(),
        2
    );

    // 2. HASH(a + 1) expression with NULL -> 0
    let tbl_he = make_table(
        21,
        "t_hash_expr",
        vec![make_col(1, "a", 0, TypeLong, false)],
        PartitionInfo {
            type_: PartitionTypeHash,
            expr: "`a` + 1".to_owned(),
            enable: true,
            num: 4,
            definitions: Some(vec![
                def_plain(211, "p0"),
                def_plain(212, "p1"),
                def_plain(213, "p2"),
                def_plain(214, "p3"),
            ]),
            ..Default::default()
        },
    );
    let tbl_he = table_from_meta(Allocators::default(), tbl_he).unwrap();
    let pt_he = tbl_he.get_partitioned_table().unwrap();
    assert_eq!(
        pt_he
            .get_partition_idx_by_row(ectx.as_ref(), &[Datum::default()])
            .unwrap(),
        0
    );
    assert_eq!(
        pt_he
            .get_partition_idx_by_row(ectx.as_ref(), &[new_int_datum(2)])
            .unwrap(),
        3
    );

    // 3. KEY(a, b)
    let tbl_k = make_table(
        22,
        "t_key",
        vec![
            make_col(1, "a", 0, TypeLong, false),
            make_col(2, "b", 1, TypeVarchar, false),
        ],
        PartitionInfo {
            type_: PartitionTypeKey,
            columns: Some(vec![CIStr::new("a"), CIStr::new("b")]),
            enable: true,
            num: 4,
            definitions: Some(vec![
                def_plain(221, "p0"),
                def_plain(222, "p1"),
                def_plain(223, "p2"),
                def_plain(224, "p3"),
            ]),
            ..Default::default()
        },
    );
    let tbl_k = table_from_meta(Allocators::default(), tbl_k).unwrap();
    let pt_k = tbl_k.get_partitioned_table().unwrap();
    let idx = pt_k
        .get_partition_idx_by_row(
            ectx.as_ref(),
            &[new_int_datum(42), new_string_datum(b"hello".to_vec())],
        )
        .unwrap();
    assert!((0..4).contains(&idx));
    let idx_null = pt_k
        .get_partition_idx_by_row(ectx.as_ref(), &[Datum::default(), Datum::default()])
        .unwrap();
    assert!((0..4).contains(&idx_null));
}

#[test]
fn list_and_list_columns_partition_expr_locate_and_ranges() {
    tidb_planner::register_expression_hooks();
    let ctx = new_partition_expr_build_ctx();
    let ectx = ctx.get_eval_ctx();

    // 1. LIST(a) with NULL + DEFAULT + range pruning
    let tbl_l = make_table(
        30,
        "t_list",
        vec![make_col(1, "a", 0, TypeLong, false)],
        PartitionInfo {
            type_: PartitionTypeList,
            expr: "`a`".to_owned(),
            enable: true,
            num: 3,
            definitions: Some(vec![
                def_in(301, "p0", &[&["1"], &["5"], &["NULL"]]),
                def_in(302, "p1", &[&["10"], &["20"]]),
                def_in(303, "pdef", &[&["DEFAULT"]]),
            ]),
            ..Default::default()
        },
    );
    let tbl_l = table_from_meta(Allocators::default(), tbl_l).unwrap();
    let pt_l = tbl_l.get_partitioned_table().unwrap();
    assert_eq!(
        pt_l.get_partition_idx_by_row(ectx.as_ref(), &[Datum::default()])
            .unwrap(),
        0
    );
    assert_eq!(
        pt_l.get_partition_idx_by_row(ectx.as_ref(), &[new_int_datum(10)])
            .unwrap(),
        1
    );
    assert_eq!(
        pt_l.get_partition_idx_by_row(ectx.as_ref(), &[new_int_datum(999)])
            .unwrap(),
        2
    );

    let pe_l = pt_l.partition_expr().unwrap().unwrap();
    let flp = pe_l.for_list_pruning.as_ref().unwrap();
    assert_eq!(flp.get_default_idx(), 2);
    // Range [2, 10] hits p1 (10) + pdef (2), not p0 (1, 5? 5 is in [2, 10] -> hits p0 too!)
    let range_2_10 = Range {
        low_val: vec![new_int_datum(2)],
        high_val: vec![new_int_datum(10)],
        low_exclude: false,
        high_exclude: false,
        ..Default::default()
    };
    let got = flp
        .locate_partition_by_range(ectx.as_ref(), &range_2_10)
        .unwrap();
    assert_eq!(got, HashSet::from([0, 1, 2]));
    // Range (5, 10) hits only default (2)
    let range_open = Range {
        low_val: vec![new_int_datum(5)],
        high_val: vec![new_int_datum(10)],
        low_exclude: true,
        high_exclude: true,
        ..Default::default()
    };
    let got_open = flp
        .locate_partition_by_range(ectx.as_ref(), &range_open)
        .unwrap();
    assert_eq!(got_open, HashSet::from([2]));

    // 2. LIST COLUMNS(a, b) with multi-group intersection + DEFAULT + LocateRanges
    let tbl_lc = make_table(
        31,
        "t_lc",
        vec![
            make_col(1, "a", 0, TypeLong, false),
            make_col(2, "b", 1, TypeVarchar, false),
        ],
        PartitionInfo {
            type_: PartitionTypeList,
            columns: Some(vec![CIStr::new("a"), CIStr::new("b")]),
            enable: true,
            num: 3,
            definitions: Some(vec![
                def_in(311, "p0", &[&["1", "'x'"], &["1", "'y'"]]),
                def_in(312, "p1", &[&["1", "'z'"], &["2", "'x'"]]),
                def_in(313, "pdef", &[&["DEFAULT"]]),
            ]),
            ..Default::default()
        },
    );
    let tbl_lc = table_from_meta(Allocators::default(), tbl_lc).unwrap();
    let pt_lc = tbl_lc.get_partitioned_table().unwrap();
    assert_eq!(
        pt_lc
            .get_partition_idx_by_row(
                ectx.as_ref(),
                &[new_int_datum(1), new_string_datum(b"y".to_vec())]
            )
            .unwrap(),
        0
    );
    assert_eq!(
        pt_lc
            .get_partition_idx_by_row(
                ectx.as_ref(),
                &[new_int_datum(1), new_string_datum(b"z".to_vec())]
            )
            .unwrap(),
        1
    );
    assert_eq!(
        pt_lc
            .get_partition_idx_by_row(
                ectx.as_ref(),
                &[new_int_datum(2), new_string_datum(b"z".to_vec())]
            )
            .unwrap(),
        2
    );

    let pe_lc = pt_lc.partition_expr().unwrap().unwrap();
    let flcp = &pe_lc.for_list_pruning.as_ref().unwrap().col_prunes[0];
    assert!(flcp.has_default());
    let r_all = Range {
        low_val: vec![min_not_null_datum()],
        high_val: vec![max_value_datum()],
        low_exclude: false,
        high_exclude: false,
        ..Default::default()
    };
    let locs = flcp
        .locate_ranges(&ectx.type_ctx(), &ectx.err_ctx(), &r_all, 2)
        .unwrap();
    // Should include locations for a=1, a=2, and the special DEFAULT location (part_idx=2, group_idxs=[-1]).
    assert_eq!(locs.len(), 3);
    assert_eq!(locs.last().unwrap().0[0].part_idx, 2);
    assert_eq!(locs.last().unwrap().0[0].group_idxs, vec![-1]);

    // 3. ParseSimpleExpr + buildSimpleExpr with TableInfo & target cast
    let target_ft = new_field_type(TypeDatetime);
    let opts = BuildOptions::with_table_info("test", tbl_l.meta()).with_cast_expr_to(&target_ft);
    let expr = parse_simple_expr(&ctx, "'2026-12-08 10:20:30'", &opts).unwrap();
    let val = expr
        .eval(
            ectx.as_ref(),
            &tidb_expression::EvalState::new(),
            tidb_chunk::Row::default(),
        )
        .unwrap();
    assert_eq!(val.kind(), tidb_types::datum::KindMysqlTime);
    let _ = Datum::default();
}

#[test]
fn deferred_blocked_partition_expr_and_virtual_array_cast_column() {
    tidb_planner::register_expression_hooks();

    // 1. Unported builtin in PARTITION BY (`nextval(ts)` -> blocked-by:X; all non-X builtins
    //    are now ported after D08.10): `table_from_meta` must succeed so InfoSchema/MDL reload
    //    never deadlocks Go TiDB's DDL syncer, while `partition_expr()` and
    //    `get_partition_idx_by_row()` surface the deferred `blocked-by:X` error pre-`open()`.
    let t_unported = make_table(
        70,
        "t_unix_ts",
        vec![make_col(1, "ts", 0, tidb_base::mysql::TypeTimestamp, false)],
        PartitionInfo {
            type_: PartitionTypeRange,
            expr: "nextval(`ts`)".to_owned(),
            enable: true,
            num: 2,
            definitions: Some(vec![
                PartitionDefinition {
                    id: 701,
                    name: CIStr::new("p0"),
                    less_than: Some(vec!["1700000000".to_owned()]),
                    ..Default::default()
                },
                PartitionDefinition {
                    id: 702,
                    name: CIStr::new("pmax"),
                    less_than: Some(vec!["MAXVALUE".to_owned()]),
                    ..Default::default()
                },
            ]),
            ..Default::default()
        },
    );
    let tbl = table_from_meta(Allocators::default(), t_unported)
        .expect("table_from_meta must defer blocked-by:* partition expr errors");
    let pt = tbl.get_partitioned_table().expect("partitioned table");
    let pe_err = pt.partition_expr().err().expect("expected deferred error");
    assert_eq!(
        tidb_base::blocked::blocked_by(&pe_err),
        Some("X"),
        "unexpected error: {pe_err}"
    );
    let ctx = new_partition_expr_build_ctx();
    let ectx = ctx.get_eval_ctx();
    let row_err = pt
        .get_partition_idx_by_row(ectx.as_ref(), &[new_int_datum(1)])
        .unwrap_err();
    assert_eq!(
        tidb_base::blocked::blocked_by(&row_err),
        Some("X"),
        "unexpected row error: {row_err}"
    );

    // 1b. Ported D08.9 MISC2a builtin in PARTITION BY (`INET_ATON(s)`) now builds cleanly.
    let t_inet = make_table(
        72,
        "t_inet",
        vec![make_col(1, "s", 0, tidb_base::mysql::TypeVarchar, false)],
        PartitionInfo {
            type_: PartitionTypeRange,
            expr: "inet_aton(`s`)".to_owned(),
            enable: true,
            num: 2,
            definitions: Some(vec![
                PartitionDefinition {
                    id: 721,
                    name: CIStr::new("p0"),
                    less_than: Some(vec!["2130706433".to_owned()]),
                    ..Default::default()
                },
                PartitionDefinition {
                    id: 722,
                    name: CIStr::new("pmax"),
                    less_than: Some(vec!["MAXVALUE".to_owned()]),
                    ..Default::default()
                },
            ]),
            ..Default::default()
        },
    );
    let tbl_inet =
        table_from_meta(Allocators::default(), t_inet).expect("inet_aton table_from_meta");
    assert!(
        tbl_inet
            .get_partitioned_table()
            .expect("partitioned table")
            .partition_expr()
            .is_ok(),
        "inet_aton partition_expr should build cleanly after MISC2a"
    );

    // 2. Real Go error (unknown column in PARTITION BY) still fails eagerly in `table_from_meta`.
    let t_bad_col = make_table(
        71,
        "t_bad_col",
        vec![make_col(1, "a", 0, TypeLong, false)],
        PartitionInfo {
            type_: PartitionTypeRange,
            expr: "`no_such_col`".to_owned(),
            enable: true,
            num: 1,
            definitions: Some(vec![PartitionDefinition {
                id: 711,
                name: CIStr::new("p0"),
                less_than: Some(vec!["10".to_owned()]),
                ..Default::default()
            }]),
            ..Default::default()
        },
    );
    let bad_err = table_from_meta(Allocators::default(), t_bad_col)
        .err()
        .expect("expected eager Go error");
    assert!(
        tidb_base::blocked::blocked_by(&bad_err).is_none(),
        "real Go error must not be deferred or treated as blocked-by: {bad_err}"
    );

    // 3. Partitioned table with a multi-valued index hidden virtual generated column using
    //    `CAST(j AS UNSIGNED ARRAY)`: `register_expression_hooks` must allow cast-to-array and
    //    use `generatedexpr::{parse_expression, simple_resolve_name}` + `build_simple_expr`
    //    matching Go v8.5.8 `ColumnInfos2ColumnsAndNames`.
    let mut mvi_col = (*make_col(3, "_V$_idx_0", 2, TypeLonglong, true)).clone();
    mvi_col.hidden = true;
    mvi_col.generated_expr_string = "cast(`j` as unsigned array)".to_owned();
    mvi_col.generated_stored = false;
    mvi_col.field_type.set_array(true);
    let t_mvi = make_table(
        72,
        "t_part_mvi_cast",
        vec![
            make_col(1, "id", 0, TypeLong, false),
            make_col(2, "j", 1, tidb_base::mysql::TypeJSON, false),
            Arc::new(mvi_col),
        ],
        PartitionInfo {
            type_: PartitionTypeHash,
            expr: "`id`".to_owned(),
            enable: true,
            num: 4,
            definitions: Some(vec![
                PartitionDefinition {
                    id: 721,
                    name: CIStr::new("p0"),
                    ..Default::default()
                },
                PartitionDefinition {
                    id: 722,
                    name: CIStr::new("p1"),
                    ..Default::default()
                },
                PartitionDefinition {
                    id: 723,
                    name: CIStr::new("p2"),
                    ..Default::default()
                },
                PartitionDefinition {
                    id: 724,
                    name: CIStr::new("p3"),
                    ..Default::default()
                },
            ]),
            ..Default::default()
        },
    );
    let mvi_tbl = table_from_meta(Allocators::default(), t_mvi).expect(
        "table_from_meta must build partitioned table with CAST(... AS ... ARRAY) virtual column",
    );
    let mvi_pt = mvi_tbl.get_partitioned_table().expect("partitioned table");
    let pe = mvi_pt
        .partition_expr()
        .expect("partition_expr must not fail on CAST(... AS ... ARRAY) virtual column")
        .expect("partition_expr present");
    assert!(pe.expr.is_some());
    assert_eq!(
        mvi_pt
            .get_partition_idx_by_row(ectx.as_ref(), &[new_int_datum(5)])
            .unwrap(),
        1
    );
}
