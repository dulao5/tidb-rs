//! Joins and the batch point get run through the session on the new stack: the rows, the
//! result columns and the EXPLAIN text of each statement are what Go v8.5.8 returns.
//!
//! The tables are Go's after
//! `CREATE TABLE sbtest1 (id BIGINT NOT NULL PRIMARY KEY, c CHAR(120))` and
//! `CREATE TABLE t2 (a INT, b INT, KEY idx_a (a))` (no primary key: `t2` has
//! `_tidb_rowid`). `sbtest1` holds `id` 1..=10 with `c` = "c01".."c10"; `t2` holds the rows of
//! [`T2_ROWS`]. The third table is Go's after
//! `CREATE TABLE k (id INT PRIMARY KEY, i INT, u BIGINT UNSIGNED, b BIGINT, dc DECIMAL(10,3),
//! f FLOAT, d DOUBLE, s VARCHAR(20) COLLATE utf8mb4_bin, sg VARCHAR(20) COLLATE
//! utf8mb4_general_ci, sb VARBINARY(20))` (table ID 112, as Go gave it) and holds [`K_ROWS`].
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
    BinaryFlag, MultipleKeyFlag, NoDefaultValueFlag, NotNullFlag, PriKeyFlag, TypeDouble,
    TypeFloat, TypeLong, TypeLonglong, TypeNewDecimal, TypeString, TypeVarchar, UnsignedFlag,
};
use tidb_model::{ColumnInfo, DBInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::{FieldType, UnspecifiedLength};
use tidb_types::datum::{
    Datum, new_bytes_datum, new_decimal_datum, new_float32_datum, new_float64_datum, new_int_datum,
    new_uint_datum,
};

const SBTEST1_ID: i64 = 110;
const T2_ID: i64 = 111;
const K_ID: i64 = 112;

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

/// A row of `k`: `(id, i, u, b, dc, f, d, s, sg, sb)`.
type KRow = (
    i64,
    Option<i64>,
    Option<u64>,
    Option<i64>,
    Option<&'static str>,
    Option<f32>,
    Option<f64>,
    Option<&'static str>,
    Option<&'static str>,
    Option<&'static str>,
);

/// The rows of `k`: case and trailing-space variants of the strings in each collation, the
/// unsigned values above `i64::MAX`, the extreme `BIGINT`s and a row of NULLs.
const K_ROWS: [KRow; 7] = [
    (
        1,
        Some(1),
        Some(1),
        Some(-1),
        Some("1.500"),
        Some(0.5),
        Some(0.5),
        Some("abc"),
        Some("abc"),
        Some("abc"),
    ),
    (
        2,
        Some(2),
        Some(u64::MAX),
        Some(i64::MAX),
        Some("-2.250"),
        Some(1.5),
        Some(2.5),
        Some("ABC"),
        Some("ABC"),
        Some("ABC"),
    ),
    (3, None, None, None, None, None, None, None, None, None),
    (
        4,
        Some(-5),
        Some(0),
        Some(i64::MIN),
        Some("0.000"),
        Some(2.5),
        Some(1.5),
        Some("abc "),
        Some("abc "),
        Some("abc "),
    ),
    (
        5,
        Some(5),
        Some(5),
        Some(5),
        Some("5.000"),
        Some(-1.5),
        Some(-1.5),
        Some("a"),
        Some("A"),
        Some("a"),
    ),
    (
        6,
        Some(6),
        Some(1 << 63),
        Some(-1),
        Some("99.999"),
        Some(0.0),
        Some(0.5),
        Some(""),
        Some(""),
        Some(""),
    ),
    (
        7,
        Some(7),
        Some(7),
        Some(7),
        Some("7.000"),
        Some(2.5),
        Some(2.5),
        Some("b "),
        Some("B"),
        Some("b"),
    ),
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
    column_with_decimal(id, name, tp, flen, 0, flag, charset, collate)
}

/// [`column`] with the decimal of its field type.
#[allow(clippy::too_many_arguments)]
fn column_with_decimal(
    id: i64,
    name: &str,
    tp: u8,
    flen: isize,
    decimal: isize,
    flag: usize,
    charset: &str,
    collate: &str,
) -> Arc<ColumnInfo> {
    let mut ft = FieldType::new(tp);
    ft.set_flen(flen);
    ft.set_decimal(decimal);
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

/// The InfoSchema of the module doc's three tables in `test`.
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
    let k = TableInfo {
        id: K_ID,
        dbid: 2,
        name: CIStr::new("k"),
        columns: Some(vec![
            column(
                1,
                "id",
                TypeLong,
                11,
                PriKeyFlag | NotNullFlag | NoDefaultValueFlag,
                "binary",
                "binary",
            ),
            column(2, "i", TypeLong, 11, 0, "binary", "binary"),
            column(3, "u", TypeLonglong, 20, UnsignedFlag, "binary", "binary"),
            column(4, "b", TypeLonglong, 20, 0, "binary", "binary"),
            column_with_decimal(5, "dc", TypeNewDecimal, 10, 3, 0, "binary", "binary"),
            column_with_decimal(6, "f", TypeFloat, 12, -1, 0, "binary", "binary"),
            column_with_decimal(7, "d", TypeDouble, 22, -1, 0, "binary", "binary"),
            column(8, "s", TypeVarchar, 20, 0, "utf8mb4", "utf8mb4_bin"),
            column(9, "sg", TypeVarchar, 20, 0, "utf8mb4", "utf8mb4_general_ci"),
            column(10, "sb", TypeVarchar, 20, BinaryFlag, "binary", "binary"),
        ]),
        pk_is_handle: true,
        state: StatePublic,
        version: 5,
        max_column_id: 10,
        ..Default::default()
    };
    let mut db = DBInfo {
        id: 2,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![Arc::new(sbtest1), Arc::new(t2), Arc::new(k)]);
    let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    block_on(b.init_with_db_infos(vec![db], vec![], vec![], 1)).unwrap();
    Arc::new(block_on(b.build(1)))
}

fn int_or_null(v: Option<i64>) -> Datum {
    v.map_or_else(Datum::default, new_int_datum)
}

/// Puts the rows of the three tables (and the `idx_a` entries of `t2`) into a fresh mock store.
pub(super) fn join_tables_store() -> Arc<MockStore> {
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
    for (id, i, u, b, dc, f, d, s, sg, sb) in K_ROWS {
        let decimal = |v: &str| {
            let mut dec = tidb_types::MyDecimal::default();
            dec.from_string(v.as_bytes()).unwrap();
            let mut d = new_decimal_datum(dec);
            d.set_length(10);
            d.set_frac(3);
            d
        };
        let string = |v: &str, collation: &str| {
            let mut d = Datum::default();
            d.set_string(v.as_bytes().to_vec(), collation.to_owned());
            d
        };
        let datums = [
            int_or_null(i),
            u.map_or_else(Datum::default, new_uint_datum),
            int_or_null(b),
            dc.map_or_else(Datum::default, decimal),
            f.map_or_else(Datum::default, new_float32_datum),
            d.map_or_else(Datum::default, new_float64_datum),
            s.map_or_else(Datum::default, |v| string(v, "utf8mb4_bin")),
            sg.map_or_else(Datum::default, |v| string(v, "utf8mb4_general_ci")),
            sb.map_or_else(Datum::default, |v| new_bytes_datum(v.as_bytes().to_vec())),
        ];
        let mut enc = tidb_tablecodec::rowcodec::Encoder::default();
        enc.enable = true;
        let val = tidb_tablecodec::encode_row(
            None,
            &datums,
            &[2, 3, 4, 5, 6, 7, 8, 9, 10],
            None,
            Some(&mut enc),
        )
        .unwrap();
        let key = tidb_tablecodec::encode_row_key_with_handle(
            K_ID,
            &tidb_kv::Handle::Int(tidb_kv::key::IntHandle(id)),
        );
        store.rows.lock().insert(key.0, val);
    }
    store
}

/// A session over [`join_tables_store`] with [`join_tables_info_schema`].
pub(super) fn join_tables_session(store: &Arc<MockStore>) -> Session {
    tidb_sessionctx::variable::tidb_vars::EnableMDL.store(true, SeqCst);
    let mut s = session(store);
    s.set_domain_info_schema(join_tables_info_schema());
    s.vars_mut().current_db = "test".to_owned();
    s
}

/// The executors of a join run workers on the runtime.
pub(super) fn runtime() -> tokio::runtime::Runtime {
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
pub(super) fn explain_rows(s: &mut Session, sql: &str) -> Vec<Vec<String>> {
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
                "handle:[3 1 9], keep order:false, desc:false",
            ]],
            &[&[
                "Batch_Point_Get",
                "4.00",
                "root",
                "table:sbtest1",
                "handle:[3 1 9], keep order:false, desc:false",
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

/// A column of `k` in the result: `(type, flen, decimal, flag, charset)`.
type KFt = (u8, isize, isize, usize, &'static str);

fn k_col(name: &str, table: &str, ft: KFt) -> Col {
    Col {
        decimal: ft.2,
        ..table_col(name, table, "k", (ft.0, ft.1, ft.3, ft.4))
    }
}

/// `k.id`: `INT PRIMARY KEY` (flags 4099).
const K_ID_FT: KFt = (
    TypeLong,
    11,
    0,
    PriKeyFlag | NotNullFlag | NoDefaultValueFlag,
    "binary",
);
/// `k.id` on the inner side of an outer join: the NOT NULL flag is reset (flags 4098).
const K_ID_NULLABLE: KFt = (TypeLong, 11, 0, PriKeyFlag | NoDefaultValueFlag, "binary");
const K_U: KFt = (TypeLonglong, 20, 0, UnsignedFlag, "binary");
const K_DC: KFt = (TypeNewDecimal, 10, 3, 0, "binary");
const K_F: KFt = (TypeFloat, 12, -1, 0, "binary");
const K_D: KFt = (TypeDouble, 22, -1, 0, "binary");
const K_S: KFt = (TypeVarchar, 20, 0, 0, "utf8mb4");
const K_SB: KFt = (TypeVarchar, 20, 0, BinaryFlag, "binary");

/// Hash joins over the keys of `k` whose build side the plan fixes (the EXPLAIN is asserted
/// first, so each statement runs the intended path): the outer side building with a condition
/// on it (the outer filter goes with the build side), the right side building over keys whose
/// left and right types differ (`FLOAT` = `DOUBLE`: the key types go with their sides), and
/// string keys of different collations (the keys are hashed and compared in the equal
/// condition's collation, not their columns'). The EXPLAIN text, the result columns and the
/// rows are Go v8.5.8's (a playground over the same table; the EXPLAIN of the table empty, with
/// pseudo stats as here). `HASH_JOIN_BUILD` is not used: the hint grammar is not ported yet
/// (the parser's hints, D02.2), so the build side comes from the pseudo-stats costs.
#[test]
fn hash_join_build_side_and_key_types_give_go_rows() {
    let rt = runtime();
    let _enter = rt.enter();
    let store = join_tables_store();
    let mut s = join_tables_session(&store);
    type Rows<'a> = &'a [&'a [&'a str]];
    // (statement, EXPLAIN rows, result columns, rows sorted)
    type Case<'a> = (&'a str, Rows<'a>, Vec<Col>, Vec<Vec<String>>);
    let cases: Vec<Case<'_>> = vec![
        // The left (outer) side builds (the smaller side by the range on `x.id`): `x.b > 0` filters
        // the build rows (left outer join).
        (
            "SELECT x.id, x.u, y.id, y.dc FROM k x LEFT JOIN k y ON x.i = y.i AND x.b > 0 WHERE x.id < 8",
            &[
                &[
                    "HashJoin_9",
                    "10.00",
                    "root",
                    "",
                    "left outer join, equal:[eq(test.k.i, test.k.i)], left cond:[gt(test.k.b, 0)]",
                ],
                &[
                    "├─TableReader_11(Build)",
                    "3333.33",
                    "root",
                    "",
                    "data:TableRangeScan_10",
                ],
                &[
                    "│ └─TableRangeScan_10",
                    "3333.33",
                    "cop[tikv]",
                    "table:x",
                    "range:[-inf,8), keep order:false, stats:pseudo",
                ],
                &[
                    "└─TableReader_14(Probe)",
                    "9990.00",
                    "root",
                    "",
                    "data:Selection_13",
                ],
                &[
                    "  └─Selection_13",
                    "9990.00",
                    "cop[tikv]",
                    "",
                    "not(isnull(test.k.i))",
                ],
                &[
                    "    └─TableFullScan_12",
                    "10000.00",
                    "cop[tikv]",
                    "table:y",
                    "keep order:false, stats:pseudo",
                ],
            ],
            vec![
                k_col("id", "x", K_ID_FT),
                k_col("u", "x", K_U),
                k_col("id", "y", K_ID_NULLABLE),
                k_col("dc", "y", K_DC),
            ],
            sorted(&[
                &["2", "18446744073709551615", "2", "-2.250"],
                &["5", "5", "5", "5.000"],
                &["7", "7", "7", "7.000"],
                &["1", "1", "NULL", "NULL"],
                &["3", "NULL", "NULL", "NULL"],
                &["4", "0", "NULL", "NULL"],
                &["6", "9223372036854775808", "NULL", "NULL"],
            ]),
        ),
        // The right (outer) side builds: `y.b > 0` filters the build rows (right outer join).
        (
            "SELECT x.id, x.dc, y.id, y.u FROM k x RIGHT JOIN k y ON x.i = y.i AND y.b > 0 WHERE y.id < 8",
            &[
                &[
                    "HashJoin_8",
                    "10.00",
                    "root",
                    "",
                    "right outer join, equal:[eq(test.k.i, test.k.i)], right cond:gt(test.k.b, 0)",
                ],
                &[
                    "├─TableReader_14(Build)",
                    "3333.33",
                    "root",
                    "",
                    "data:TableRangeScan_13",
                ],
                &[
                    "│ └─TableRangeScan_13",
                    "3333.33",
                    "cop[tikv]",
                    "table:y",
                    "range:[-inf,8), keep order:false, stats:pseudo",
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
                    "not(isnull(test.k.i))",
                ],
                &[
                    "    └─TableFullScan_10",
                    "10000.00",
                    "cop[tikv]",
                    "table:x",
                    "keep order:false, stats:pseudo",
                ],
            ],
            vec![
                k_col("id", "x", K_ID_NULLABLE),
                k_col("dc", "x", K_DC),
                k_col("id", "y", K_ID_FT),
                k_col("u", "y", K_U),
            ],
            sorted(&[
                &["2", "-2.250", "2", "18446744073709551615"],
                &["5", "5.000", "5", "5"],
                &["7", "7.000", "7", "7"],
                &["NULL", "NULL", "1", "1"],
                &["NULL", "NULL", "3", "NULL"],
                &["NULL", "NULL", "4", "0"],
                &["NULL", "NULL", "6", "9223372036854775808"],
            ]),
        ),
        // The right side builds over a DOUBLE key on the left and a FLOAT key on the right (inner
        // join).
        (
            "SELECT x.id, x.d, y.id, y.f FROM k x JOIN k y ON x.d = y.f",
            &[
                &[
                    "HashJoin_8",
                    "12487.50",
                    "root",
                    "",
                    "inner join, equal:[eq(test.k.d, test.k.f)]",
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
                    "not(isnull(test.k.f))",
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
                    "not(isnull(test.k.d))",
                ],
                &[
                    "    └─TableFullScan_10",
                    "10000.00",
                    "cop[tikv]",
                    "table:x",
                    "keep order:false, stats:pseudo",
                ],
            ],
            vec![
                k_col("id", "x", K_ID_FT),
                k_col("d", "x", K_D),
                k_col("id", "y", K_ID_FT),
                k_col("f", "y", K_F),
            ],
            sorted(&[
                &["1", "0.5", "1", "0.5"],
                &["2", "2.5", "7", "2.5"],
                &["2", "2.5", "4", "2.5"],
                &["4", "1.5", "2", "1.5"],
                &["5", "-1.5", "5", "-1.5"],
                &["6", "0.5", "1", "0.5"],
                &["7", "2.5", "7", "2.5"],
                &["7", "2.5", "4", "2.5"],
            ]),
        ),
        // The right (inner) side builds over a FLOAT key on the left and a DOUBLE key on the right
        // (left outer join).
        (
            "SELECT x.id, x.f, y.id, y.d FROM k x LEFT JOIN k y ON x.f = y.d AND y.id < 8",
            &[
                &[
                    "HashJoin_7",
                    "10000.00",
                    "root",
                    "",
                    "left outer join, equal:[eq(test.k.f, test.k.d)]",
                ],
                &[
                    "├─TableReader_13(Build)",
                    "7.99",
                    "root",
                    "",
                    "data:Selection_12",
                ],
                &[
                    "│ └─Selection_12",
                    "7.99",
                    "cop[tikv]",
                    "",
                    "not(isnull(test.k.d))",
                ],
                &[
                    "│   └─TableRangeScan_11",
                    "3333.33",
                    "cop[tikv]",
                    "table:y",
                    "range:[-inf,8), keep order:false, stats:pseudo",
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
            vec![
                k_col("id", "x", K_ID_FT),
                k_col("f", "x", K_F),
                k_col("id", "y", K_ID_NULLABLE),
                k_col("d", "y", K_D),
            ],
            sorted(&[
                &["1", "0.5", "6", "0.5"],
                &["1", "0.5", "1", "0.5"],
                &["2", "1.5", "4", "1.5"],
                &["3", "NULL", "NULL", "NULL"],
                &["4", "2.5", "7", "2.5"],
                &["4", "2.5", "2", "2.5"],
                &["5", "-1.5", "5", "-1.5"],
                &["6", "0", "NULL", "NULL"],
                &["7", "2.5", "7", "2.5"],
                &["7", "2.5", "2", "2.5"],
            ]),
        ),
        // VARBINARY = utf8mb4_bin compares in binary: "abc" does not match "abc ", nor "b" "b ".
        (
            "SELECT x.id, x.sb, y.id, y.s FROM k x JOIN k y ON x.sb = y.s",
            &[
                &[
                    "HashJoin_8",
                    "12487.50",
                    "root",
                    "",
                    "inner join, equal:[eq(test.k.sb, test.k.s)]",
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
                    "not(isnull(test.k.s))",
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
                    "not(isnull(test.k.sb))",
                ],
                &[
                    "    └─TableFullScan_10",
                    "10000.00",
                    "cop[tikv]",
                    "table:x",
                    "keep order:false, stats:pseudo",
                ],
            ],
            vec![
                k_col("id", "x", K_ID_FT),
                k_col("sb", "x", K_SB),
                k_col("id", "y", K_ID_FT),
                k_col("s", "y", K_S),
            ],
            sorted(&[
                &["1", "abc", "1", "abc"],
                &["2", "ABC", "2", "ABC"],
                &["4", "abc ", "4", "abc "],
                &["5", "a", "5", "a"],
                &["6", "", "6", ""],
            ]),
        ),
        // utf8mb4_general_ci = VARBINARY compares in binary: "A" does not match "a".
        (
            "SELECT x.id, x.sg, y.id, y.sb FROM k x JOIN k y ON x.sg = y.sb",
            &[
                &[
                    "HashJoin_8",
                    "12487.50",
                    "root",
                    "",
                    "inner join, equal:[eq(test.k.sg, test.k.sb)]",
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
                    "not(isnull(test.k.sb))",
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
                    "not(isnull(test.k.sg))",
                ],
                &[
                    "    └─TableFullScan_10",
                    "10000.00",
                    "cop[tikv]",
                    "table:x",
                    "keep order:false, stats:pseudo",
                ],
            ],
            vec![
                k_col("id", "x", K_ID_FT),
                k_col("sg", "x", K_S),
                k_col("id", "y", K_ID_FT),
                k_col("sb", "y", K_SB),
            ],
            sorted(&[
                &["1", "abc", "1", "abc"],
                &["2", "ABC", "2", "ABC"],
                &["4", "abc ", "4", "abc "],
                &["6", "", "6", ""],
            ]),
        ),
        // utf8mb4_general_ci = utf8mb4_bin compares in utf8mb4_bin: trailing spaces are padding,
        // case is not ignored.
        (
            "SELECT x.id, x.sg, y.id, y.s FROM k x JOIN k y ON x.sg = y.s",
            &[
                &[
                    "HashJoin_8",
                    "12487.50",
                    "root",
                    "",
                    "inner join, equal:[eq(test.k.sg, test.k.s)]",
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
                    "not(isnull(test.k.s))",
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
                    "not(isnull(test.k.sg))",
                ],
                &[
                    "    └─TableFullScan_10",
                    "10000.00",
                    "cop[tikv]",
                    "table:x",
                    "keep order:false, stats:pseudo",
                ],
            ],
            vec![
                k_col("id", "x", K_ID_FT),
                k_col("sg", "x", K_S),
                k_col("id", "y", K_ID_FT),
                k_col("s", "y", K_S),
            ],
            sorted(&[
                &["1", "abc", "4", "abc "],
                &["1", "abc", "1", "abc"],
                &["2", "ABC", "2", "ABC"],
                &["4", "abc ", "4", "abc "],
                &["4", "abc ", "1", "abc"],
                &["6", "", "6", ""],
            ]),
        ),
    ];
    for (sql, want_explain, want_cols, want_rows) in cases {
        assert_eq!(
            explain_rows(&mut s, &format!("EXPLAIN {sql}")),
            texts(want_explain),
            "EXPLAIN {sql}"
        );
        let (cols, rows) = run_sorted(&mut s, sql);
        assert_eq!(cols, want_cols, "{sql}");
        assert_eq!(rows, want_rows, "{sql}");
    }
}

/// `@@last_sql_use_alloc` after a join is 1 when the connection lends its chunk allocator to
/// the session (`clientConn.handleQuery` calls `SetAlloc`, `clientConn.Run` calls
/// `ClearAlloc` after the command), as on Go v8.5.8 (`executor/chunk_reuse`): the join's
/// executors allocate their chunks through the session's allocator, whose hook marks the
/// statement. Without the allocator, or with `tidb_enable_reuse_chunk = OFF`, it is 0.
#[test]
fn last_sql_use_alloc_after_join() {
    let rt = runtime();
    let _enter = rt.enter();
    let store = join_tables_store();
    let mut s = join_tables_session(&store);
    let conn_alloc = tidb_chunk::alloc::new_allocator();
    // One COM_QUERY of a connection: SetAlloc, the statement, ClearAlloc.
    let query = |s: &mut Session, sql: &str, lend: bool| -> Vec<Vec<String>> {
        if lend {
            s.vars_mut().set_alloc(Some(Arc::clone(&conn_alloc)));
        }
        let (_, rows) = run_text(s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        s.vars_mut().clear_alloc(None, false);
        rows
    };
    let joins = [
        // MergeJoin over two table readers.
        "SELECT s1.c, s2.c FROM sbtest1 s1 JOIN sbtest1 s2 ON s1.id = s2.id",
        // HashJoin: its build side fetches through ChunkAllocPool.
        "SELECT x.a, y.b FROM t2 x JOIN t2 y ON x.b = y.b",
        // IndexJoin.
        "SELECT t2.a, sbtest1.c FROM t2 JOIN sbtest1 ON t2.b = sbtest1.id WHERE t2.a = 1",
    ];
    for sql in joins {
        query(&mut s, sql, true);
        assert_eq!(
            query(&mut s, "SELECT @@last_sql_use_alloc", true),
            texts(&[&["1"]]),
            "{sql}"
        );
        // The connection did not lend its allocator.
        query(&mut s, sql, false);
        assert_eq!(
            query(&mut s, "SELECT @@last_sql_use_alloc", true),
            texts(&[&["0"]]),
            "{sql} without SetAlloc"
        );
    }
    // SET tidb_enable_reuse_chunk = OFF (the SET statement itself is not on the new stack in
    // this test session).
    s.vars_mut()
        .set_system_var("tidb_enable_reuse_chunk", "OFF")
        .unwrap();
    assert!(!s.vars().enable_reuse_chunk);
    query(&mut s, joins[1], true);
    assert_eq!(
        query(&mut s, "SELECT @@last_sql_use_alloc", true),
        texts(&[&["0"]]),
        "tidb_enable_reuse_chunk = OFF"
    );
}

/// EXPLAIN ANALYZE (D12.12, the statement and its output) spec §9.2 item 11: the executors that
/// zero and detach their memory / disk trackers at `Close` (projection, sort, hash join, index
/// join, index hash join; Go leaves them attached) still show their max consumed bytes in the
/// `memory` / `disk` columns, rendered after the target has closed. Go: a value, not `N/A`
/// (`getRuntimeInfo` finds the attached tracker; specs/D12.12-explain-analyze/go-output/).
#[test]
fn explain_analyze_shows_memory_of_executors_closed_before_render() {
    let rt = runtime();
    let _enter = rt.enter();
    let store = join_tables_store();
    let mut s = join_tables_session(&store);
    // (statement, operator, disk column of the operator in Go)
    let cases = [
        (
            "SELECT id + 1, c FROM sbtest1 WHERE id < 5",
            "Projection_",
            None,
        ),
        (
            "SELECT c FROM sbtest1 WHERE id BETWEEN 1 AND 12 ORDER BY c",
            "Sort_",
            Some("0 Bytes"),
        ),
        (
            "SELECT x.a, y.b FROM t2 x JOIN t2 y ON x.b = y.b",
            "HashJoin_",
            Some("0 Bytes"),
        ),
        (
            "SELECT t2.a, sbtest1.c FROM t2 JOIN sbtest1 ON t2.b = sbtest1.id WHERE t2.a = 1",
            "IndexHashJoin_",
            None,
        ),
        (
            "SELECT s1.c, s2.c FROM sbtest1 s1 JOIN sbtest1 s2 ON s1.id + 1 = s2.id WHERE s1.c = 'c03'",
            "IndexJoin_",
            None,
        ),
    ];
    for (sql, op, disk) in cases {
        let sql = format!("EXPLAIN ANALYZE {sql}");
        let (cols, rows) = run_text(&mut s, &sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(cols[7].name, "memory", "{sql}");
        let row = rows
            .iter()
            .find(|r| {
                r[0].trim_start_matches(['└', '─', ' ', '│', '├'])
                    .starts_with(op)
            })
            .unwrap_or_else(|| panic!("{sql}: no {op} row in {rows:?}"));
        let memory = &row[7];
        assert!(
            memory.ends_with(" Bytes") || memory.ends_with(" KB") || memory.ends_with(" MB"),
            "{sql}: memory of {row:?}"
        );
        assert_eq!(row[8], disk.unwrap_or("N/A"), "{sql}: disk of {row:?}");
    }
}

/// A select field naming the redundant column of a USING / NATURAL join below a LATERAL
/// derived table (#1203): Go v8.5.8 panics on it (`findColFromNaturalUsingJoin` has no
/// `LogicalApply` case, `pkg/planner/core/logical_plan_builder.go:1660-1671`, so
/// `buildProjectionFieldNameFromColumns` dereferences a nil name); tidb-rs (CONSTITUTION
/// art. 9.3, ruling R95) returns the rows and result columns of the same statement without
/// the LATERAL table, which yields exactly one row per outer row.
#[test]
fn lateral_over_a_using_join_returns_the_rows_without_lateral() {
    let rt = runtime();
    let _enter = rt.enter();
    let store = join_tables_store();
    let mut s = join_tables_session(&store);
    for (lateral, plain) in [
        (
            "SELECT s2.id, s2.c FROM sbtest1 s1 JOIN sbtest1 s2 USING (id), LATERAL (SELECT s2.id + 1 AS x) d",
            "SELECT s2.id, s2.c FROM sbtest1 s1 JOIN sbtest1 s2 USING (id)",
        ),
        (
            "SELECT y.a, y.b FROM t2 x NATURAL JOIN t2 y, LATERAL (SELECT y.a + 1 AS z) d",
            "SELECT y.a, y.b FROM t2 x NATURAL JOIN t2 y",
        ),
    ] {
        let got = run_sorted(&mut s, lateral);
        let want = run_sorted(&mut s, plain);
        assert!(!want.1.is_empty(), "{plain}");
        assert_eq!(got, want, "{lateral}");
    }
    // The LATERAL column itself sees the redundant column's value.
    let (_, rows) = run_sorted(
        &mut s,
        "SELECT s2.id, d.x FROM sbtest1 s1 JOIN sbtest1 s2 USING (id), LATERAL (SELECT s2.id + 1 AS x) d",
    );
    let mut want: Vec<Vec<String>> = (1..=10)
        .map(|i| vec![i.to_string(), (i + 1).to_string()])
        .collect();
    want.sort();
    assert_eq!(rows, want);
}

/// With `tidb_hash_join_version = optimized` Go v8.5.8 runs a hash join on v2 only when
/// `PhysicalHashJoin.CanUseHashJoinV2()` holds (an inner / left outer / right outer join with
/// an equal key, no null-aware key, no `<=>`; `IsHashJoinV2Supported()` is always true). Every
/// other hash join (semi, anti semi, the null-aware anti semi join of `NOT IN`, the left outer
/// semi joins of `EXISTS` / `IN` in the select list, a `<=>` join, a cross join) runs on v1
/// and returns the rows and columns it returns with `legacy`; a join Go runs on v2 stops at
/// the not yet ported v2 executor (D12.6) before any executor opens. The variable is set by
/// the `SET_VAR` hint, the path that reaches the executor builder in strict mode.
#[test]
fn optimized_hash_join_version_runs_go_v1_joins_on_v1() {
    let rt = runtime();
    let _enter = rt.enter();
    let store = join_tables_store();
    let mut s = join_tables_session(&store);
    let optimized = |sql: &str| {
        sql.replacen(
            "SELECT ",
            "SELECT /*+ SET_VAR(tidb_hash_join_version=optimized) */ ",
            1,
        )
    };
    // (statement, the operator info of its HashJoin in EXPLAIN)
    let v1: &[(&str, &str)] = &[
        (
            "SELECT a FROM t2 WHERE EXISTS (SELECT 1 FROM sbtest1 WHERE sbtest1.id = t2.b)",
            "semi join",
        ),
        (
            "SELECT a, EXISTS (SELECT 1 FROM sbtest1 WHERE sbtest1.id = t2.b) FROM t2",
            "left outer semi join",
        ),
        (
            "SELECT a FROM t2 WHERE NOT EXISTS (SELECT 1 FROM sbtest1 WHERE sbtest1.id = t2.b)",
            "anti semi join",
        ),
        (
            "SELECT a FROM t2 WHERE b NOT IN (SELECT id FROM sbtest1)",
            "Null-aware anti semi join",
        ),
        (
            "SELECT a, b IN (SELECT id FROM sbtest1) FROM t2",
            "CARTESIAN left outer semi join",
        ),
        (
            "SELECT x.a, y.b FROM t2 x JOIN t2 y ON x.b <=> y.b",
            "inner join",
        ),
        (
            "SELECT s1.c, s2.c FROM sbtest1 s1 JOIN sbtest1 s2 WHERE s1.id = 1 AND s2.id = 2",
            "CARTESIAN inner join",
        ),
    ];
    let mut legacy = Vec::new();
    for (sql, info) in v1 {
        let plan = explain_rows(&mut s, &format!("EXPLAIN {sql}"));
        assert!(
            plan.iter()
                .any(|r| r[0].starts_with("HashJoin") && r[4].starts_with(info)),
            "{sql}: {plan:?}"
        );
        legacy.push(run_sorted(&mut s, sql));
    }
    let v2 = [
        "SELECT x.a, y.b FROM t2 x JOIN t2 y ON x.b = y.b",
        "SELECT x.a, y.a FROM t2 x LEFT JOIN t2 y ON x.b = y.b AND y.a > 1",
        "SELECT x.a, y.a FROM t2 x RIGHT JOIN t2 y ON x.b = y.b",
    ];
    let v2_legacy: Vec<Ran> = v2.iter().map(|sql| run_sorted(&mut s, sql)).collect();

    for ((sql, _), want) in v1.iter().zip(&legacy) {
        let hinted = optimized(sql);
        assert_eq!(&run_sorted(&mut s, &hinted), want, "{hinted}");
    }
    for (sql, want) in v2.iter().zip(&v2_legacy) {
        let hinted = optimized(sql);
        assert_eq!(&run_sorted(&mut s, &hinted), want, "{hinted}");
        assert!(s.is_idle(), "{hinted}");
        // Concurrency=1 bypasses the S3/S4 spill gate and runs directly on HashJoinV2Exec.
        let hinted_c1 = sql.replacen(
            "SELECT ",
            "SELECT /*+ SET_VAR(tidb_hash_join_version=optimized) SET_VAR(tidb_executor_concurrency=1) */ ",
            1,
        );
        assert_eq!(&run_sorted(&mut s, &hinted_c1), want, "{hinted_c1}");
        assert!(s.is_idle(), "{hinted_c1}");
    }
    // The hint lasts one statement: the same joins run on v1 again.
    for (sql, want) in v2.iter().zip(&v2_legacy) {
        assert_eq!(&run_sorted(&mut s, sql), want, "{sql}");
    }
}

/// D12.7 close-out: `IndexLookUpMergeJoin` runs end-to-end when `tidb_enable_index_merge_join = ON`
/// (both via cost selection and when other join methods are excluded by `NO_*` hints), producing
/// `IndexMergeJoin_*` in `EXPLAIN` and identical rows/columns to the baseline join across inner,
/// left outer, outer filter + other condition + DESC order, secondary index with duplicates/NULLs,
/// semi (`EXISTS`), and anti-semi (`NOT EXISTS`).
#[test]
fn index_merge_join_runs_with_sysvar_and_hint_matching_index_join() {
    let rt = runtime();
    let _enter = rt.enter();
    let store = join_tables_store();
    let mut s = join_tables_session(&store);

    let queries = [
        // Inner join on PK expression (ordered inner PK scan).
        (
            "SELECT s1.c, s2.c FROM sbtest1 s1 JOIN sbtest1 s2 ON s1.id + 1 = s2.id WHERE s1.c = 'c03'",
            "SELECT /*+ SET_VAR(tidb_enable_index_merge_join=ON) NO_HASH_JOIN(s1, s2) NO_MERGE_JOIN(s1, s2) NO_INDEX_JOIN(s1, s2) NO_INDEX_HASH_JOIN(s1, s2) */ s1.c, s2.c FROM sbtest1 s1 JOIN sbtest1 s2 ON s1.id + 1 = s2.id WHERE s1.c = 'c03'",
        ),
        // Left outer join on expression key (unmatched outer rows get NULL inner columns).
        (
            "SELECT s1.id, s2.id, s2.c FROM sbtest1 s1 LEFT JOIN sbtest1 s2 ON s1.id + 1 = s2.id",
            "SELECT /*+ SET_VAR(tidb_enable_index_merge_join=ON) NO_HASH_JOIN(s1, s2) NO_MERGE_JOIN(s1, s2) NO_INDEX_JOIN(s1, s2) NO_INDEX_HASH_JOIN(s1, s2) */ s1.id, s2.id, s2.c FROM sbtest1 s1 LEFT JOIN sbtest1 s2 ON s1.id + 1 = s2.id",
        ),
        // Left outer join with outer filter + other condition + DESC order on PK join key.
        (
            "SELECT s1.id, s2.id FROM sbtest1 s1 LEFT JOIN sbtest1 s2 ON s1.id = s2.id AND s1.id > 3 AND s2.c >= 'c05' ORDER BY s1.id DESC",
            "SELECT /*+ SET_VAR(tidb_enable_index_merge_join=ON) NO_HASH_JOIN(s1, s2) NO_MERGE_JOIN(s1, s2) NO_INDEX_JOIN(s1, s2) NO_INDEX_HASH_JOIN(s1, s2) */ s1.id, s2.id FROM sbtest1 s1 LEFT JOIN sbtest1 s2 ON s1.id = s2.id AND s1.id > 3 AND s2.c >= 'c05' ORDER BY s1.id DESC",
        ),
        // Join on secondary index `idx_a (a)` of `t2` (duplicate keys + NULLs).
        (
            "SELECT x.a, x.b, y.b FROM t2 x LEFT JOIN t2 y ON x.a = y.a ORDER BY x.a",
            "SELECT /*+ SET_VAR(tidb_enable_index_merge_join=ON) NO_HASH_JOIN(x, y) NO_MERGE_JOIN(x, y) NO_INDEX_JOIN(x, y) NO_INDEX_HASH_JOIN(x, y) */ x.a, x.b, y.b FROM t2 x LEFT JOIN t2 y ON x.a = y.a ORDER BY x.a",
        ),
        // Semi join via EXISTS.
        (
            "SELECT s1.id, s1.c FROM sbtest1 s1 WHERE EXISTS (SELECT 1 FROM sbtest1 s2 WHERE s1.id + 1 = s2.id)",
            "SELECT /*+ SET_VAR(tidb_enable_index_merge_join=ON) NO_HASH_JOIN(s1, s2) NO_MERGE_JOIN(s1, s2) NO_INDEX_JOIN(s1, s2) NO_INDEX_HASH_JOIN(s1, s2) */ s1.id, s1.c FROM sbtest1 s1 WHERE EXISTS (SELECT 1 FROM sbtest1 s2 WHERE s1.id + 1 = s2.id)",
        ),
        // Anti-semi join via NOT EXISTS.
        (
            "SELECT s1.id, s1.c FROM sbtest1 s1 WHERE NOT EXISTS (SELECT 1 FROM sbtest1 s2 WHERE s1.id + 1 = s2.id)",
            "SELECT /*+ SET_VAR(tidb_enable_index_merge_join=ON) NO_HASH_JOIN(s1, s2) NO_MERGE_JOIN(s1, s2) NO_INDEX_JOIN(s1, s2) NO_INDEX_HASH_JOIN(s1, s2) */ s1.id, s1.c FROM sbtest1 s1 WHERE NOT EXISTS (SELECT 1 FROM sbtest1 s2 WHERE s1.id + 1 = s2.id)",
        ),
    ];

    // 1. Capture baseline results with default `tidb_enable_index_merge_join = OFF`.
    let baselines: Vec<Ran> = queries
        .iter()
        .map(|(sql, _)| run_sorted(&mut s, sql))
        .collect();

    // 2. Verify `SET_VAR(tidb_enable_index_merge_join=ON)` + `NO_*` hints plans `IndexMergeJoin_*`
    // and matches baseline rows and result columns.
    for ((_, hinted), want) in queries.iter().zip(&baselines) {
        let plan = explain_rows(&mut s, &format!("EXPLAIN {hinted}"));
        assert!(
            plan.iter().any(|r| r[0].contains("IndexMergeJoin_")),
            "expected IndexMergeJoin_ for `{hinted}`, got:\n{plan:?}"
        );
        assert_eq!(&run_sorted(&mut s, hinted), want, "{hinted}");
        assert!(s.is_idle(), "{hinted}");
    }

    // 3. Verify session `tidb_enable_index_merge_join = ON` enables `IndexMergeJoin_*` without
    // `SET_VAR` (when `OFF` and all other join methods are excluded, no physical plan exists).
    let sysvar_sql = "SELECT /*+ NO_HASH_JOIN(s1, s2) NO_MERGE_JOIN(s1, s2) NO_INDEX_JOIN(s1, s2) NO_INDEX_HASH_JOIN(s1, s2) */ s1.c, s2.c FROM sbtest1 s1 JOIN sbtest1 s2 ON s1.id + 1 = s2.id WHERE s1.c = 'c03'";
    assert!(
        run_text(&mut s, &format!("EXPLAIN {sysvar_sql}")).is_err(),
        "expected no join plan when sysvar=OFF and all other join methods are excluded"
    );
    assert!(s.is_idle(), "sysvar=OFF");
    s.vars_mut()
        .set_system_var("tidb_enable_index_merge_join", "ON")
        .unwrap();
    let plan_on = explain_rows(&mut s, &format!("EXPLAIN {sysvar_sql}"));
    assert!(
        plan_on.iter().any(|r| r[0].contains("IndexMergeJoin_")),
        "expected IndexMergeJoin_ with sysvar=ON for `{sysvar_sql}`, got:\n{plan_on:?}"
    );
    assert_eq!(&run_sorted(&mut s, sysvar_sql), &baselines[0], "sysvar=ON");
    assert!(s.is_idle(), "sysvar=ON");

    // 4. Verify `EXPLAIN ANALYZE` execution info matches Go's `IndexLookUpMergeJoin.Close`
    // (`defer RuntimeStatsColl.RegisterStats(e.ID(), e.RuntimeStats())`):
    // - when `IndexMergeJoin` is root: `time:<d>, loops:<n>, Concurrency:<c>, RU:<r>, time:<d>, loops:<n>`
    // - when `IndexMergeJoin` is non-root (under `Projection`): `time:<d>, loops:<n>, Concurrency:<c>, time:<d>, loops:<n>`
    let (analyze_cols, analyze_rows) =
        run_text(&mut s, &format!("EXPLAIN ANALYZE {sysvar_sql}")).unwrap();
    assert_eq!(analyze_cols[5].name, "execution info");
    let imj_row = analyze_rows
        .iter()
        .find(|r| r[0].contains("IndexMergeJoin_"))
        .unwrap_or_else(|| panic!("expected IndexMergeJoin_ in EXPLAIN ANALYZE: {analyze_rows:?}"));
    let exec_info = &imj_row[5];
    let parts: Vec<&str> = exec_info.split(", ").collect();
    assert_eq!(
        parts.len(),
        6,
        "expected `time:..., loops:N, Concurrency:C, RU:..., time:..., loops:N`, got `{exec_info}`"
    );
    assert!(
        parts[0].starts_with("time:")
            && parts[1].starts_with("loops:")
            && parts[2].starts_with("Concurrency:")
            && parts[3].starts_with("RU:"),
        "unexpected root IndexMergeJoin execution info `{exec_info}`"
    );
    assert_eq!(
        (parts[4], parts[5]),
        (parts[0], parts[1]),
        "expected trailing re-registered basic stats to match leading stats in `{exec_info}`"
    );
    assert!(s.is_idle(), "EXPLAIN ANALYZE (root)");

    let non_root_sql = "SELECT /*+ NO_HASH_JOIN(s1, s2) NO_MERGE_JOIN(s1, s2) NO_INDEX_JOIN(s1, s2) NO_INDEX_HASH_JOIN(s1, s2) */ s1.id + 10, s2.c FROM sbtest1 s1 JOIN sbtest1 s2 ON s1.id + 1 = s2.id WHERE s1.c = 'c03'";
    let (_, non_root_rows) = run_text(&mut s, &format!("EXPLAIN ANALYZE {non_root_sql}")).unwrap();
    let imj_non_root = non_root_rows
        .iter()
        .find(|r| r[0].contains("IndexMergeJoin_"))
        .unwrap_or_else(|| {
            panic!("expected IndexMergeJoin_ in EXPLAIN ANALYZE: {non_root_rows:?}")
        });
    let non_root_info = &imj_non_root[5];
    let nr_parts: Vec<&str> = non_root_info.split(", ").collect();
    assert_eq!(
        nr_parts.len(),
        5,
        "expected `time:..., loops:N, Concurrency:C, time:..., loops:N`, got `{non_root_info}`"
    );
    assert!(
        nr_parts[0].starts_with("time:")
            && nr_parts[1].starts_with("loops:")
            && nr_parts[2].starts_with("Concurrency:"),
        "unexpected non-root IndexMergeJoin execution info `{non_root_info}`"
    );
    assert_eq!(
        (nr_parts[3], nr_parts[4]),
        (nr_parts[0], nr_parts[1]),
        "expected trailing re-registered basic stats to match leading stats in `{non_root_info}`"
    );
    assert!(s.is_idle(), "EXPLAIN ANALYZE (non-root)");
}
