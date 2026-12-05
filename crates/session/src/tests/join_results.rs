//! Joins and the batch point get run through the session on the new stack: the rows, the
//! result columns and the EXPLAIN text of each statement are what Go v8.5.8 returns.
//!
//! The tables are Go's after
//! `CREATE TABLE sbtest1 (id BIGINT NOT NULL PRIMARY KEY, c CHAR(120))` and
//! `CREATE TABLE t2 (a INT, b INT, KEY idx_a (a))` (no primary key: `t2` has
//! `_tidb_rowid`). `sbtest1` holds `id` 1..=10 with `c` = "c01".."c10"; `t2` holds the rows of
//! [`T2_ROWS`].
//!
//! The expected EXPLAIN rows are the tracker's govec explain records of the same tables and
//! statements (`govec/domains/explain.go`, source `sys/session_join_plan`, replayed by
//! `crates/planner/tests/govec_explain.rs`); the expected result columns are the output
//! schema and names Go's `planner.Optimize` gives the same statements over the same tables
//! (`colNames2ResultFields`: the type of a column is the `RetType` of the plan's schema
//! column). The rows follow from the data; a hash join's output order is not fixed, so the
//! rows of a join are compared sorted.

use super::sbtest_results::{Col, Ran, run_text, texts};
use super::*;

use tidb_base::mysql::{
    MultipleKeyFlag, NoDefaultValueFlag, NotNullFlag, PriKeyFlag, TypeLong, TypeLonglong,
    TypeString,
};
use tidb_model::{ColumnInfo, DBInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::{FieldType, UnspecifiedLength};
use tidb_types::datum::{Datum, new_int_datum};

const SBTEST1_ID: i64 = 110;
const T2_ID: i64 = 111;

/// The rows of `t2`: `(_tidb_rowid, a, b)`.
const T2_ROWS: [(i64, Option<i64>, Option<i64>); 7] = [
    (1, Some(1), Some(2)),
    (2, Some(1), Some(5)),
    (3, Some(2), Some(3)),
    (4, Some(3), None),
    (5, None, Some(7)),
    (6, Some(1), Some(20)),
    (7, Some(3), Some(9)),
];

/// A column of the fixture's tables as Go stores it.
fn column(
    id: i64,
    name: &str,
    tp: u8,
    flen: isize,
    flag: usize,
    charset: &str,
    collate: &str,
) -> Arc<ColumnInfo> {
    let mut ft = FieldType::new(tp);
    ft.set_flen(flen);
    ft.set_decimal(0);
    ft.set_charset(charset);
    ft.set_collate(collate);
    ft.add_flag(flag);
    Arc::new(ColumnInfo {
        id,
        name: CIStr::new(name),
        offset: (id - 1) as isize,
        field_type: ft,
        state: StatePublic,
        ..Default::default()
    })
}

/// The InfoSchema of the module doc's two tables in `test`.
fn join_tables_info_schema() -> Arc<tidb_infoschema::InfoSchemaV2> {
    let sbtest1 = TableInfo {
        id: SBTEST1_ID,
        dbid: 2,
        name: CIStr::new("sbtest1"),
        columns: Some(vec![
            column(
                1,
                "id",
                TypeLonglong,
                20,
                PriKeyFlag | NotNullFlag | NoDefaultValueFlag,
                "binary",
                "binary",
            ),
            column(2, "c", TypeString, 120, 0, "utf8mb4", "utf8mb4_bin"),
        ]),
        pk_is_handle: true,
        state: StatePublic,
        version: 5,
        max_column_id: 2,
        ..Default::default()
    };
    let t2 = TableInfo {
        id: T2_ID,
        dbid: 2,
        name: CIStr::new("t2"),
        columns: Some(vec![
            column(1, "a", TypeLong, 11, MultipleKeyFlag, "binary", "binary"),
            column(2, "b", TypeLong, 11, 0, "binary", "binary"),
        ]),
        indices: Some(vec![Arc::new(IndexInfo {
            id: 1,
            name: CIStr::new("idx_a"),
            table: CIStr::new("t2"),
            columns: Some(vec![IndexColumn {
                name: CIStr::new("a"),
                offset: 0,
                length: UnspecifiedLength,
                ..Default::default()
            }]),
            state: StatePublic,
            ..Default::default()
        })]),
        state: StatePublic,
        version: 5,
        max_column_id: 2,
        max_index_id: 1,
        ..Default::default()
    };
    let mut db = DBInfo {
        id: 2,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![Arc::new(sbtest1), Arc::new(t2)]);
    let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    block_on(b.init_with_db_infos(vec![db], vec![], vec![], 1)).unwrap();
    Arc::new(block_on(b.build(1)))
}

fn int_or_null(v: Option<i64>) -> Datum {
    v.map_or_else(Datum::default, new_int_datum)
}

/// Puts the rows of both tables (and the `idx_a` entries of `t2`) into a fresh mock store.
fn join_tables_store() -> Arc<MockStore> {
    let store = MockStore::new(10);
    for id in 1..=10 {
        put_row(&store, SBTEST1_ID, id, 2, &format!("c{id:02}"));
    }
    for (handle, a, b) in T2_ROWS {
        let mut enc = tidb_tablecodec::rowcodec::Encoder::default();
        enc.enable = true;
        let val = tidb_tablecodec::encode_row(
            None,
            &[int_or_null(a), int_or_null(b)],
            &[1, 2],
            None,
            Some(&mut enc),
        )
        .unwrap();
        let key = tidb_tablecodec::encode_row_key_with_handle(
            T2_ID,
            &tidb_kv::Handle::Int(tidb_kv::key::IntHandle(handle)),
        );
        let mut idx_val = Vec::new();
        tidb_codec::codec::encode_key(
            &tidb_base::gostd::time::utc(),
            &mut idx_val,
            &[int_or_null(a), new_int_datum(handle)],
        )
        .unwrap();
        let idx_key = tidb_tablecodec::encode_index_seek_key(T2_ID, 1, &idx_val);
        let mut rows = store.rows.lock();
        rows.insert(key.0, val);
        rows.insert(idx_key.0, vec![b'0']);
    }
    store
}

/// A session over [`join_tables_store`] with [`join_tables_info_schema`].
fn join_tables_session(store: &Arc<MockStore>) -> Session {
    tidb_sessionctx::variable::tidb_vars::EnableMDL.store(true, SeqCst);
    let mut s = session(store);
    s.set_domain_info_schema(join_tables_info_schema());
    s.vars_mut().current_db = "test".to_owned();
    s
}

/// The executors of a join run workers on the runtime.
fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

/// A column of a table in the result (Go's `colNames2ResultFields` of a column reference).
fn table_col(name: &str, table: &str, org_table: &str, ft: (u8, isize, usize, &str)) -> Col {
    Col {
        name: name.to_owned(),
        org_name: name.to_owned(),
        table: table.to_owned(),
        org_table: org_table.to_owned(),
        schema: "test".to_owned(),
        tp: ft.0,
        flen: ft.1,
        decimal: 0,
        flag: ft.2 as u32,
        charset: ft.3.to_owned(),
    }
}

/// `sbtest1.c`: `CHAR(120)`, utf8mb4, nullable.
const C: (u8, isize, usize, &str) = (TypeString, 120, 0, "utf8mb4");
/// `sbtest1.id`: `BIGINT NOT NULL PRIMARY KEY` (flags 4099).
const ID: (u8, isize, usize, &str) = (
    TypeLonglong,
    20,
    PriKeyFlag | NotNullFlag | NoDefaultValueFlag,
    "binary",
);
/// `sbtest1.id` on the inner side of an outer join: the NOT NULL flag is reset (flags 4098).
const ID_NULLABLE: (u8, isize, usize, &str) =
    (TypeLonglong, 20, PriKeyFlag | NoDefaultValueFlag, "binary");
/// `t2.a`: `INT`, the first column of `idx_a` (flags 8).
const A: (u8, isize, usize, &str) = (TypeLong, 11, MultipleKeyFlag, "binary");
/// `t2.b`: `INT` (flags 0).
const B: (u8, isize, usize, &str) = (TypeLong, 11, 0, "binary");

/// Runs `sql` and returns its columns and its rows sorted.
fn run_sorted(s: &mut Session, sql: &str) -> Ran {
    let (cols, mut rows) = run_text(s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    rows.sort();
    (cols, rows)
}

fn sorted(rows: &[&[&str]]) -> Vec<Vec<String>> {
    let mut v = texts(rows);
    v.sort();
    v
}

/// Inner, left outer and right outer joins of each physical join kind (merge join, hash
/// join, index hash join, index join) and a batch point get: the rows and the result columns
/// of Go v8.5.8. Each statement runs on the new stack (no fallback) and leaves the session
/// idle.
#[test]
fn joins_return_go_rows_and_columns() {
    let rt = runtime();
    let _enter = rt.enter();
    let store = join_tables_store();
    let mut s = join_tables_session(&store);
    let c = |t: &str| table_col("c", t, "sbtest1", C);
    // (statement, result columns, rows sorted)
    type Case<'a> = (&'a str, Vec<Col>, Vec<Vec<String>>);
    let cases: Vec<Case<'_>> = vec![
        // MergeJoin (inner) on the primary key.
        (
            "SELECT s1.c, s2.c FROM sbtest1 s1 JOIN sbtest1 s2 ON s1.id = s2.id",
            vec![c("s1"), c("s2")],
            sorted(&[
                &["c01", "c01"],
                &["c02", "c02"],
                &["c03", "c03"],
                &["c04", "c04"],
                &["c05", "c05"],
                &["c06", "c06"],
                &["c07", "c07"],
                &["c08", "c08"],
                &["c09", "c09"],
                &["c10", "c10"],
            ]),
        ),
        // HashJoin (left outer) on an expression of the inner side: the inner `id` loses NOT NULL.
        (
            "SELECT s1.id, s1.c, s2.id, s2.c FROM sbtest1 s1 LEFT JOIN sbtest1 s2 ON s1.id = s2.id + 0",
            vec![
                table_col("id", "s1", "sbtest1", ID),
                c("s1"),
                table_col("id", "s2", "sbtest1", ID_NULLABLE),
                c("s2"),
            ],
            sorted(&[
                &["1", "c01", "1", "c01"],
                &["2", "c02", "2", "c02"],
                &["3", "c03", "3", "c03"],
                &["4", "c04", "4", "c04"],
                &["5", "c05", "5", "c05"],
                &["6", "c06", "6", "c06"],
                &["7", "c07", "7", "c07"],
                &["8", "c08", "8", "c08"],
                &["9", "c09", "9", "c09"],
                &["10", "c10", "10", "c10"],
            ]),
        ),
        // HashJoin (inner): NULL `b` matches nothing.
        (
            "SELECT x.a, y.b FROM t2 x JOIN t2 y ON x.b = y.b",
            vec![table_col("a", "x", "t2", A), table_col("b", "y", "t2", B)],
            sorted(&[
                &["1", "2"],
                &["1", "5"],
                &["2", "3"],
                &["NULL", "7"],
                &["1", "20"],
                &["3", "9"],
            ]),
        ),
        // HashJoin (left outer) with a condition on the inner side.
        (
            "SELECT x.a, y.a FROM t2 x LEFT JOIN t2 y ON x.b = y.b AND y.a > 1",
            vec![table_col("a", "x", "t2", A), table_col("a", "y", "t2", A)],
            sorted(&[
                &["1", "NULL"],
                &["1", "NULL"],
                &["2", "2"],
                &["3", "NULL"],
                &["NULL", "NULL"],
                &["1", "NULL"],
                &["3", "3"],
            ]),
        ),
        // HashJoin (right outer).
        (
            "SELECT x.a, y.a FROM t2 x RIGHT JOIN t2 y ON x.b = y.b",
            vec![table_col("a", "x", "t2", A), table_col("a", "y", "t2", A)],
            sorted(&[
                &["1", "1"],
                &["1", "1"],
                &["2", "2"],
                &["NULL", "3"],
                &["NULL", "NULL"],
                &["1", "1"],
                &["3", "3"],
            ]),
        ),
        // HashJoin (CARTESIAN inner) of two point gets.
        (
            "SELECT s1.c, s2.c FROM sbtest1 s1 JOIN sbtest1 s2 WHERE s1.id = 1 AND s2.id = 2",
            vec![c("s1"), c("s2")],
            sorted(&[&["c01", "c02"]]),
        ),
        // IndexHashJoin (inner): the outer side an index lookup on idx_a, the inner the table
        // by its handle.
        (
            "SELECT t2.a, sbtest1.c FROM t2 JOIN sbtest1 ON t2.b = sbtest1.id WHERE t2.a = 1",
            vec![table_col("a", "t2", "t2", A), c("sbtest1")],
            sorted(&[&["1", "c02"], &["1", "c05"]]),
        ),
        // IndexHashJoin (left outer): b = 20 has no sbtest1 row.
        (
            "SELECT t2.b, sbtest1.c FROM t2 LEFT JOIN sbtest1 ON t2.b = sbtest1.id WHERE t2.a = 1",
            vec![table_col("b", "t2", "t2", B), c("sbtest1")],
            sorted(&[&["2", "c02"], &["5", "c05"], &["20", "NULL"]]),
        ),
        // IndexHashJoin (inner): the inner side an index lookup on idx_a.
        (
            "SELECT sbtest1.c, t2.b FROM sbtest1 JOIN t2 ON sbtest1.id = t2.a WHERE sbtest1.c = 'c03'",
            vec![c("sbtest1"), table_col("b", "t2", "t2", B)],
            sorted(&[&["c03", "NULL"], &["c03", "9"]]),
        ),
        // IndexJoin (inner) on an expression of the outer side.
        (
            "SELECT s1.c, s2.c FROM sbtest1 s1 JOIN sbtest1 s2 ON s1.id + 1 = s2.id WHERE s1.c = 'c03'",
            vec![c("s1"), c("s2")],
            sorted(&[&["c03", "c04"]]),
        ),
    ];
    for (sql, want_cols, want_rows) in cases {
        let (cols, rows) = run_sorted(&mut s, sql);
        assert_eq!(cols, want_cols, "{sql}");
        assert_eq!(rows, want_rows, "{sql}");
    }

    // Batch_Point_Get: the handles deduplicated, in the order of the IN list (keep order false).
    let sql = "SELECT id, c FROM sbtest1 WHERE id IN (3, 1, 9, 3)";
    let (cols, rows) = run_text(&mut s, sql).unwrap();
    assert_eq!(
        cols,
        vec![
            table_col("id", "sbtest1", "sbtest1", ID),
            table_col("c", "sbtest1", "sbtest1", C)
        ],
        "{sql}"
    );
    assert_eq!(
        rows,
        texts(&[&["3", "c03"], &["1", "c01"], &["9", "c09"]]),
        "{sql}"
    );
}

/// The EXPLAIN columns: `id`, `estRows`, `task`, `access object`, `operator info`.
fn explain_rows(s: &mut Session, sql: &str) -> Vec<Vec<String>> {
    let (cols, rows) = run_text(s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let names: Vec<_> = cols.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(
        names,
        ["id", "estRows", "task", "access object", "operator info"],
        "{sql}"
    );
    rows
}

/// EXPLAIN and EXPLAIN FORMAT = 'brief' of each join kind and of a batch point get: the
/// whole text of every row is Go's (govec explain records, source `sys/session_join_plan`).
#[test]
fn explain_of_joins_is_go_text() {
    let rt = runtime();
    let _enter = rt.enter();
    let store = join_tables_store();
    let mut s = join_tables_session(&store);
    // (statement, [EXPLAIN rows], [EXPLAIN FORMAT = 'brief' rows])
    type Rows<'a> = &'a [&'a [&'a str]];
    let cases: &[(&str, Rows<'_>, Rows<'_>)] = &[
        (
            "SELECT s1.c, s2.c FROM sbtest1 s1 JOIN sbtest1 s2 ON s1.id = s2.id",
            &[
                &[
                    "MergeJoin_10",
                    "12500.00",
                    "root",
                    "",
                    "inner join, left key:test.sbtest1.id, right key:test.sbtest1.id",
                ],
                &[
                    "├─TableReader_32(Build)",
                    "10000.00",
                    "root",
                    "",
                    "data:TableFullScan_31",
                ],
                &[
                    "│ └─TableFullScan_31",
                    "10000.00",
                    "cop[tikv]",
                    "table:s2",
                    "keep order:true, stats:pseudo",
                ],
                &[
                    "└─TableReader_30(Probe)",
                    "10000.00",
                    "root",
                    "",
                    "data:TableFullScan_29",
                ],
                &[
                    "  └─TableFullScan_29",
                    "10000.00",
                    "cop[tikv]",
                    "table:s1",
                    "keep order:true, stats:pseudo",
                ],
            ],
            &[
                &[
                    "MergeJoin",
                    "12500.00",
                    "root",
                    "",
                    "inner join, left key:test.sbtest1.id, right key:test.sbtest1.id",
                ],
                &[
                    "├─TableReader(Build)",
                    "10000.00",
                    "root",
                    "",
                    "data:TableFullScan",
                ],
                &[
                    "│ └─TableFullScan",
                    "10000.00",
                    "cop[tikv]",
                    "table:s2",
                    "keep order:true, stats:pseudo",
                ],
                &[
                    "└─TableReader(Probe)",
                    "10000.00",
                    "root",
                    "",
                    "data:TableFullScan",
                ],
                &[
                    "  └─TableFullScan",
                    "10000.00",
                    "cop[tikv]",
                    "table:s1",
                    "keep order:true, stats:pseudo",
                ],
            ],
        ),
        (
            "SELECT s1.c, s2.c FROM sbtest1 s1 LEFT JOIN sbtest1 s2 ON s1.id = s2.id",
            &[
                &[
                    "MergeJoin_9",
                    "12500.00",
                    "root",
                    "",
                    "left outer join, left key:test.sbtest1.id, right key:test.sbtest1.id",
                ],
                &[
                    "├─TableReader_22(Build)",
                    "10000.00",
                    "root",
                    "",
                    "data:TableFullScan_21",
                ],
                &[
                    "│ └─TableFullScan_21",
                    "10000.00",
                    "cop[tikv]",
                    "table:s2",
                    "keep order:true, stats:pseudo",
                ],
                &[
                    "└─TableReader_20(Probe)",
                    "10000.00",
                    "root",
                    "",
                    "data:TableFullScan_19",
                ],
                &[
                    "  └─TableFullScan_19",
                    "10000.00",
                    "cop[tikv]",
                    "table:s1",
                    "keep order:true, stats:pseudo",
                ],
            ],
            &[
                &[
                    "MergeJoin",
                    "12500.00",
                    "root",
                    "",
                    "left outer join, left key:test.sbtest1.id, right key:test.sbtest1.id",
                ],
                &[
                    "├─TableReader(Build)",
                    "10000.00",
                    "root",
                    "",
                    "data:TableFullScan",
                ],
                &[
                    "│ └─TableFullScan",
                    "10000.00",
                    "cop[tikv]",
                    "table:s2",
                    "keep order:true, stats:pseudo",
                ],
                &[
                    "└─TableReader(Probe)",
                    "10000.00",
                    "root",
                    "",
                    "data:TableFullScan",
                ],
                &[
                    "  └─TableFullScan",
                    "10000.00",
                    "cop[tikv]",
                    "table:s1",
                    "keep order:true, stats:pseudo",
                ],
            ],
        ),
        (
            "SELECT x.a, y.b FROM t2 x JOIN t2 y ON x.b = y.b",
            &[
                &[
                    "HashJoin_8",
                    "12487.50",
                    "root",
                    "",
                    "inner join, equal:[eq(test.t2.b, test.t2.b)]",
                ],
                &[
                    "├─TableReader_15(Build)",
                    "9990.00",
                    "root",
                    "",
                    "data:Selection_14",
                ],
                &[
                    "│ └─Selection_14",
                    "9990.00",
                    "cop[tikv]",
                    "",
                    "not(isnull(test.t2.b))",
                ],
                &[
                    "│   └─TableFullScan_13",
                    "10000.00",
                    "cop[tikv]",
                    "table:y",
                    "keep order:false, stats:pseudo",
                ],
                &[
                    "└─TableReader_12(Probe)",
                    "9990.00",
                    "root",
                    "",
                    "data:Selection_11",
                ],
                &[
                    "  └─Selection_11",
                    "9990.00",
                    "cop[tikv]",
                    "",
                    "not(isnull(test.t2.b))",
                ],
                &[
                    "    └─TableFullScan_10",
                    "10000.00",
                    "cop[tikv]",
                    "table:x",
                    "keep order:false, stats:pseudo",
                ],
            ],
            &[
                &[
                    "HashJoin",
                    "12487.50",
                    "root",
                    "",
                    "inner join, equal:[eq(test.t2.b, test.t2.b)]",
                ],
                &[
                    "├─TableReader(Build)",
                    "9990.00",
                    "root",
                    "",
                    "data:Selection",
                ],
                &[
                    "│ └─Selection",
                    "9990.00",
                    "cop[tikv]",
                    "",
                    "not(isnull(test.t2.b))",
                ],
                &[
                    "│   └─TableFullScan",
                    "10000.00",
                    "cop[tikv]",
                    "table:y",
                    "keep order:false, stats:pseudo",
                ],
                &[
                    "└─TableReader(Probe)",
                    "9990.00",
                    "root",
                    "",
                    "data:Selection",
                ],
                &[
                    "  └─Selection",
                    "9990.00",
                    "cop[tikv]",
                    "",
                    "not(isnull(test.t2.b))",
                ],
                &[
                    "    └─TableFullScan",
                    "10000.00",
                    "cop[tikv]",
                    "table:x",
                    "keep order:false, stats:pseudo",
                ],
            ],
        ),
        (
            "SELECT x.a, y.a FROM t2 x LEFT JOIN t2 y ON x.b = y.b AND y.a > 1",
            &[
                &[
                    "HashJoin_7",
                    "10000.00",
                    "root",
                    "",
                    "left outer join, equal:[eq(test.t2.b, test.t2.b)]",
                ],
                &[
                    "├─TableReader_13(Build)",
                    "3330.00",
                    "root",
                    "",
                    "data:Selection_12",
                ],
                &[
                    "│ └─Selection_12",
                    "3330.00",
                    "cop[tikv]",
                    "",
                    "gt(test.t2.a, 1), not(isnull(test.t2.b))",
                ],
                &[
                    "│   └─TableFullScan_11",
                    "10000.00",
                    "cop[tikv]",
                    "table:y",
                    "keep order:false, stats:pseudo",
                ],
                &[
                    "└─TableReader_10(Probe)",
                    "10000.00",
                    "root",
                    "",
                    "data:TableFullScan_9",
                ],
                &[
                    "  └─TableFullScan_9",
                    "10000.00",
                    "cop[tikv]",
                    "table:x",
                    "keep order:false, stats:pseudo",
                ],
            ],
            &[
                &[
                    "HashJoin",
                    "10000.00",
                    "root",
                    "",
                    "left outer join, equal:[eq(test.t2.b, test.t2.b)]",
                ],
                &[
                    "├─TableReader(Build)",
                    "3330.00",
                    "root",
                    "",
                    "data:Selection",
                ],
                &[
                    "│ └─Selection",
                    "3330.00",
                    "cop[tikv]",
                    "",
                    "gt(test.t2.a, 1), not(isnull(test.t2.b))",
                ],
                &[
                    "│   └─TableFullScan",
                    "10000.00",
                    "cop[tikv]",
                    "table:y",
                    "keep order:false, stats:pseudo",
                ],
                &[
                    "└─TableReader(Probe)",
                    "10000.00",
                    "root",
                    "",
                    "data:TableFullScan",
                ],
                &[
                    "  └─TableFullScan",
                    "10000.00",
                    "cop[tikv]",
                    "table:x",
                    "keep order:false, stats:pseudo",
                ],
            ],
        ),
        (
            "SELECT x.a, y.a FROM t2 x RIGHT JOIN t2 y ON x.b = y.b",
            &[
                &[
                    "HashJoin_8",
                    "12487.50",
                    "root",
                    "",
                    "right outer join, equal:[eq(test.t2.b, test.t2.b)]",
                ],
                &[
                    "├─TableReader_11(Build)",
                    "9990.00",
                    "root",
                    "",
                    "data:Selection_10",
                ],
                &[
                    "│ └─Selection_10",
                    "9990.00",
                    "cop[tikv]",
                    "",
                    "not(isnull(test.t2.b))",
                ],
                &[
                    "│   └─TableFullScan_9",
                    "10000.00",
                    "cop[tikv]",
                    "table:x",
                    "keep order:false, stats:pseudo",
                ],
                &[
                    "└─TableReader_13(Probe)",
                    "10000.00",
                    "root",
                    "",
                    "data:TableFullScan_12",
                ],
                &[
                    "  └─TableFullScan_12",
                    "10000.00",
                    "cop[tikv]",
                    "table:y",
                    "keep order:false, stats:pseudo",
                ],
            ],
            &[
                &[
                    "HashJoin",
                    "12487.50",
                    "root",
                    "",
                    "right outer join, equal:[eq(test.t2.b, test.t2.b)]",
                ],
                &[
                    "├─TableReader(Build)",
                    "9990.00",
                    "root",
                    "",
                    "data:Selection",
                ],
                &[
                    "│ └─Selection",
                    "9990.00",
                    "cop[tikv]",
                    "",
                    "not(isnull(test.t2.b))",
                ],
                &[
                    "│   └─TableFullScan",
                    "10000.00",
                    "cop[tikv]",
                    "table:x",
                    "keep order:false, stats:pseudo",
                ],
                &[
                    "└─TableReader(Probe)",
                    "10000.00",
                    "root",
                    "",
                    "data:TableFullScan",
                ],
                &[
                    "  └─TableFullScan",
                    "10000.00",
                    "cop[tikv]",
                    "table:y",
                    "keep order:false, stats:pseudo",
                ],
            ],
        ),
        (
            "SELECT s1.c, s2.c FROM sbtest1 s1 JOIN sbtest1 s2 WHERE s1.id = 1 AND s2.id = 2",
            &[
                &["HashJoin_9", "1.00", "root", "", "CARTESIAN inner join"],
                &[
                    "├─Point_Get_12(Build)",
                    "1.00",
                    "root",
                    "table:sbtest1",
                    "handle:2",
                ],
                &[
                    "└─Point_Get_11(Probe)",
                    "1.00",
                    "root",
                    "table:sbtest1",
                    "handle:1",
                ],
            ],
            &[
                &["HashJoin", "1.00", "root", "", "CARTESIAN inner join"],
                &[
                    "├─Point_Get(Build)",
                    "1.00",
                    "root",
                    "table:sbtest1",
                    "handle:2",
                ],
                &[
                    "└─Point_Get(Probe)",
                    "1.00",
                    "root",
                    "table:sbtest1",
                    "handle:1",
                ],
            ],
        ),
        (
            "SELECT t2.a, sbtest1.c FROM t2 JOIN sbtest1 ON t2.b = sbtest1.id WHERE t2.a = 1",
            &[
                &[
                    "IndexHashJoin_17",
                    "12.49",
                    "root",
                    "",
                    "inner join, inner:TableReader_12, outer key:test.t2.b, inner key:test.sbtest1.id, equal cond:eq(test.t2.b, test.sbtest1.id)",
                ],
                &["├─IndexLookUp_23(Build)", "9.99", "root", "", ""],
                &[
                    "│ ├─IndexRangeScan_20(Build)",
                    "10.00",
                    "cop[tikv]",
                    "table:t2, index:idx_a(a)",
                    "range:[1,1], keep order:false, stats:pseudo",
                ],
                &[
                    "│ └─Selection_22(Probe)",
                    "9.99",
                    "cop[tikv]",
                    "",
                    "not(isnull(test.t2.b))",
                ],
                &[
                    "│   └─TableRowIDScan_21",
                    "10.00",
                    "cop[tikv]",
                    "table:t2",
                    "keep order:false, stats:pseudo",
                ],
                &[
                    "└─TableReader_12(Probe)",
                    "9.99",
                    "root",
                    "",
                    "data:TableRangeScan_11",
                ],
                &[
                    "  └─TableRangeScan_11",
                    "9.99",
                    "cop[tikv]",
                    "table:sbtest1",
                    "range: decided by [test.t2.b], keep order:false, stats:pseudo",
                ],
            ],
            &[
                &[
                    "IndexHashJoin",
                    "12.49",
                    "root",
                    "",
                    "inner join, inner:TableReader, outer key:test.t2.b, inner key:test.sbtest1.id, equal cond:eq(test.t2.b, test.sbtest1.id)",
                ],
                &["├─IndexLookUp(Build)", "9.99", "root", "", ""],
                &[
                    "│ ├─IndexRangeScan(Build)",
                    "10.00",
                    "cop[tikv]",
                    "table:t2, index:idx_a(a)",
                    "range:[1,1], keep order:false, stats:pseudo",
                ],
                &[
                    "│ └─Selection(Probe)",
                    "9.99",
                    "cop[tikv]",
                    "",
                    "not(isnull(test.t2.b))",
                ],
                &[
                    "│   └─TableRowIDScan",
                    "10.00",
                    "cop[tikv]",
                    "table:t2",
                    "keep order:false, stats:pseudo",
                ],
                &[
                    "└─TableReader(Probe)",
                    "9.99",
                    "root",
                    "",
                    "data:TableRangeScan",
                ],
                &[
                    "  └─TableRangeScan",
                    "9.99",
                    "cop[tikv]",
                    "table:sbtest1",
                    "range: decided by [test.t2.b], keep order:false, stats:pseudo",
                ],
            ],
        ),
        (
            "SELECT t2.b, sbtest1.c FROM t2 LEFT JOIN sbtest1 ON t2.b = sbtest1.id WHERE t2.a = 1",
            &[
                &[
                    "IndexHashJoin_16",
                    "12.50",
                    "root",
                    "",
                    "left outer join, inner:TableReader_11, outer key:test.t2.b, inner key:test.sbtest1.id, equal cond:eq(test.t2.b, test.sbtest1.id)",
                ],
                &["├─IndexLookUp_21(Build)", "10.00", "root", "", ""],
                &[
                    "│ ├─IndexRangeScan_19(Build)",
                    "10.00",
                    "cop[tikv]",
                    "table:t2, index:idx_a(a)",
                    "range:[1,1], keep order:false, stats:pseudo",
                ],
                &[
                    "│ └─TableRowIDScan_20(Probe)",
                    "10.00",
                    "cop[tikv]",
                    "table:t2",
                    "keep order:false, stats:pseudo",
                ],
                &[
                    "└─TableReader_11(Probe)",
                    "10.00",
                    "root",
                    "",
                    "data:TableRangeScan_10",
                ],
                &[
                    "  └─TableRangeScan_10",
                    "10.00",
                    "cop[tikv]",
                    "table:sbtest1",
                    "range: decided by [test.t2.b], keep order:false, stats:pseudo",
                ],
            ],
            &[
                &[
                    "IndexHashJoin",
                    "12.50",
                    "root",
                    "",
                    "left outer join, inner:TableReader, outer key:test.t2.b, inner key:test.sbtest1.id, equal cond:eq(test.t2.b, test.sbtest1.id)",
                ],
                &["├─IndexLookUp(Build)", "10.00", "root", "", ""],
                &[
                    "│ ├─IndexRangeScan(Build)",
                    "10.00",
                    "cop[tikv]",
                    "table:t2, index:idx_a(a)",
                    "range:[1,1], keep order:false, stats:pseudo",
                ],
                &[
                    "│ └─TableRowIDScan(Probe)",
                    "10.00",
                    "cop[tikv]",
                    "table:t2",
                    "keep order:false, stats:pseudo",
                ],
                &[
                    "└─TableReader(Probe)",
                    "10.00",
                    "root",
                    "",
                    "data:TableRangeScan",
                ],
                &[
                    "  └─TableRangeScan",
                    "10.00",
                    "cop[tikv]",
                    "table:sbtest1",
                    "range: decided by [test.t2.b], keep order:false, stats:pseudo",
                ],
            ],
        ),
        (
            "SELECT sbtest1.c, t2.b FROM sbtest1 JOIN t2 ON sbtest1.id = t2.a WHERE sbtest1.c = 'c03'",
            &[
                &[
                    "IndexHashJoin_18",
                    "12.50",
                    "root",
                    "",
                    "inner join, inner:IndexLookUp_15, outer key:test.sbtest1.id, inner key:test.t2.a, equal cond:eq(test.sbtest1.id, test.t2.a)",
                ],
                &[
                    "├─TableReader_46(Build)",
                    "10.00",
                    "root",
                    "",
                    "data:Selection_45",
                ],
                &[
                    "│ └─Selection_45",
                    "10.00",
                    "cop[tikv]",
                    "",
                    "eq(test.sbtest1.c, \"c03\")",
                ],
                &[
                    "│   └─TableFullScan_44",
                    "10000.00",
                    "cop[tikv]",
                    "table:sbtest1",
                    "keep order:false, stats:pseudo",
                ],
                &["└─IndexLookUp_15(Probe)", "12.50", "root", "", ""],
                &[
                    "  ├─Selection_14(Build)",
                    "12.50",
                    "cop[tikv]",
                    "",
                    "not(isnull(test.t2.a))",
                ],
                &[
                    "  │ └─IndexRangeScan_12",
                    "12.51",
                    "cop[tikv]",
                    "table:t2, index:idx_a(a)",
                    "range: decided by [eq(test.t2.a, test.sbtest1.id)], keep order:false, stats:pseudo",
                ],
                &[
                    "  └─TableRowIDScan_13(Probe)",
                    "12.50",
                    "cop[tikv]",
                    "table:t2",
                    "keep order:false, stats:pseudo",
                ],
            ],
            &[
                &[
                    "IndexHashJoin",
                    "12.50",
                    "root",
                    "",
                    "inner join, inner:IndexLookUp, outer key:test.sbtest1.id, inner key:test.t2.a, equal cond:eq(test.sbtest1.id, test.t2.a)",
                ],
                &[
                    "├─TableReader(Build)",
                    "10.00",
                    "root",
                    "",
                    "data:Selection",
                ],
                &[
                    "│ └─Selection",
                    "10.00",
                    "cop[tikv]",
                    "",
                    "eq(test.sbtest1.c, \"c03\")",
                ],
                &[
                    "│   └─TableFullScan",
                    "10000.00",
                    "cop[tikv]",
                    "table:sbtest1",
                    "keep order:false, stats:pseudo",
                ],
                &["└─IndexLookUp(Probe)", "12.50", "root", "", ""],
                &[
                    "  ├─Selection(Build)",
                    "12.50",
                    "cop[tikv]",
                    "",
                    "not(isnull(test.t2.a))",
                ],
                &[
                    "  │ └─IndexRangeScan",
                    "12.51",
                    "cop[tikv]",
                    "table:t2, index:idx_a(a)",
                    "range: decided by [eq(test.t2.a, test.sbtest1.id)], keep order:false, stats:pseudo",
                ],
                &[
                    "  └─TableRowIDScan(Probe)",
                    "12.50",
                    "cop[tikv]",
                    "table:t2",
                    "keep order:false, stats:pseudo",
                ],
            ],
        ),
        (
            "SELECT id, c FROM sbtest1 WHERE id IN (3, 1, 9, 3)",
            &[&[
                "Batch_Point_Get_1",
                "4.00",
                "root",
                "table:sbtest1",
                "handle:[3 1 9 3], keep order:false, desc:false",
            ]],
            &[&[
                "Batch_Point_Get",
                "4.00",
                "root",
                "table:sbtest1",
                "handle:[3 1 9 3], keep order:false, desc:false",
            ]],
        ),
        (
            "SELECT s1.c, s2.c FROM sbtest1 s1 JOIN sbtest1 s2 ON s1.id + 1 = s2.id WHERE s1.c = 'c03'",
            &[
                &[
                    "IndexJoin_18",
                    "12.50",
                    "root",
                    "",
                    "inner join, inner:TableReader_15, outer key:Column#5, inner key:test.sbtest1.id, equal cond:eq(Column#5, test.sbtest1.id)",
                ],
                &[
                    "├─Projection_23(Build)",
                    "10.00",
                    "root",
                    "",
                    "test.sbtest1.c, plus(test.sbtest1.id, 1)->Column#5",
                ],
                &[
                    "│ └─TableReader_26",
                    "10.00",
                    "root",
                    "",
                    "data:Selection_25",
                ],
                &[
                    "│   └─Selection_25",
                    "10.00",
                    "cop[tikv]",
                    "",
                    "eq(test.sbtest1.c, \"c03\")",
                ],
                &[
                    "│     └─TableFullScan_24",
                    "10000.00",
                    "cop[tikv]",
                    "table:s1",
                    "keep order:false, stats:pseudo",
                ],
                &[
                    "└─TableReader_15(Probe)",
                    "10.00",
                    "root",
                    "",
                    "data:TableRangeScan_14",
                ],
                &[
                    "  └─TableRangeScan_14",
                    "10.00",
                    "cop[tikv]",
                    "table:s2",
                    "range: decided by [Column#5], keep order:false, stats:pseudo",
                ],
            ],
            &[
                &[
                    "IndexJoin",
                    "12.50",
                    "root",
                    "",
                    "inner join, inner:TableReader, outer key:Column#5, inner key:test.sbtest1.id, equal cond:eq(Column#5, test.sbtest1.id)",
                ],
                &[
                    "├─Projection(Build)",
                    "10.00",
                    "root",
                    "",
                    "test.sbtest1.c, plus(test.sbtest1.id, 1)->Column#5",
                ],
                &["│ └─TableReader", "10.00", "root", "", "data:Selection"],
                &[
                    "│   └─Selection",
                    "10.00",
                    "cop[tikv]",
                    "",
                    "eq(test.sbtest1.c, \"c03\")",
                ],
                &[
                    "│     └─TableFullScan",
                    "10000.00",
                    "cop[tikv]",
                    "table:s1",
                    "keep order:false, stats:pseudo",
                ],
                &[
                    "└─TableReader(Probe)",
                    "10.00",
                    "root",
                    "",
                    "data:TableRangeScan",
                ],
                &[
                    "  └─TableRangeScan",
                    "10.00",
                    "cop[tikv]",
                    "table:s2",
                    "range: decided by [Column#5], keep order:false, stats:pseudo",
                ],
            ],
        ),
        (
            "SELECT s1.id, s1.c, s2.id, s2.c FROM sbtest1 s1 LEFT JOIN sbtest1 s2 ON s1.id = s2.id + 0",
            &[
                &[
                    "HashJoin_10",
                    "12500.00",
                    "root",
                    "",
                    "left outer join, equal:[eq(test.sbtest1.id, Column#5)]",
                ],
                &[
                    "├─Projection_14(Build)",
                    "10000.00",
                    "root",
                    "",
                    "test.sbtest1.id, test.sbtest1.c, plus(test.sbtest1.id, 0)->Column#5",
                ],
                &[
                    "│ └─TableReader_16",
                    "10000.00",
                    "root",
                    "",
                    "data:TableFullScan_15",
                ],
                &[
                    "│   └─TableFullScan_15",
                    "10000.00",
                    "cop[tikv]",
                    "table:s2",
                    "keep order:false, stats:pseudo",
                ],
                &[
                    "└─TableReader_13(Probe)",
                    "10000.00",
                    "root",
                    "",
                    "data:TableFullScan_12",
                ],
                &[
                    "  └─TableFullScan_12",
                    "10000.00",
                    "cop[tikv]",
                    "table:s1",
                    "keep order:false, stats:pseudo",
                ],
            ],
            &[
                &[
                    "HashJoin",
                    "12500.00",
                    "root",
                    "",
                    "left outer join, equal:[eq(test.sbtest1.id, Column#5)]",
                ],
                &[
                    "├─Projection(Build)",
                    "10000.00",
                    "root",
                    "",
                    "test.sbtest1.id, test.sbtest1.c, plus(test.sbtest1.id, 0)->Column#5",
                ],
                &[
                    "│ └─TableReader",
                    "10000.00",
                    "root",
                    "",
                    "data:TableFullScan",
                ],
                &[
                    "│   └─TableFullScan",
                    "10000.00",
                    "cop[tikv]",
                    "table:s2",
                    "keep order:false, stats:pseudo",
                ],
                &[
                    "└─TableReader(Probe)",
                    "10000.00",
                    "root",
                    "",
                    "data:TableFullScan",
                ],
                &[
                    "  └─TableFullScan",
                    "10000.00",
                    "cop[tikv]",
                    "table:s1",
                    "keep order:false, stats:pseudo",
                ],
            ],
        ),
    ];
    for (sql, row_format, brief) in cases {
        let explain = format!("EXPLAIN {sql}");
        assert_eq!(
            explain_rows(&mut s, &explain),
            texts(row_format),
            "{explain}"
        );
        let explain = format!("EXPLAIN FORMAT = 'brief' {sql}");
        assert_eq!(explain_rows(&mut s, &explain), texts(brief), "{explain}");
    }
}
