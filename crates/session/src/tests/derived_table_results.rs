//! Derived tables (`FROM (SELECT ...) AS d`) run through the session on the new stack: the
//! rows, the result columns and the EXPLAIN text of each statement are what Go v8.5.8 returns.
//!
//! The tables and their rows are those of [`super::join_results`] (`sbtest1`, `t2`). The
//! expected values were taken from Go v8.5.8 (a `tiup playground v8.5.8` with the same
//! `CREATE TABLE` statements): the EXPLAIN and EXPLAIN FORMAT = 'brief' rows over tables
//! without rows (pseudo statistics, as the mock store's; the statements added last ran over
//! an empty copy of the tables in a second database, whose name was replaced by `test`), the
//! result columns (`ColumnDefinition41` of each column: the type length on the wire is the
//! field type's `flen` times 4 for a utf8mb4 string, plus 1 for a `DECIMAL`'s sign; decimals
//! 31 is an unspecified decimal, -1) and the rows after the rows of the module doc of
//! [`super::join_results`] were inserted. A derived table's
//! column reports the derived table's alias as its table, the base table as its original
//! table (none for an expression), and the current database. Without a top-level ORDER BY
//! the output order is not fixed, so those rows are compared sorted.

use super::join_results::{explain_rows, join_tables_session, join_tables_store, runtime};
use super::sbtest_results::{Col, run_text, texts};

use tidb_base::mysql::{TypeLong, TypeLonglong, TypeNewDecimal, TypeString, TypeVarString};

/// A result column: name, original name, table alias, original table, database; type,
/// flen, decimal, flag and charset of its field type.
#[allow(clippy::too_many_arguments)]
fn col(
    name: &str,
    org_name: &str,
    table: &str,
    org_table: &str,
    schema: &str,
    tp: u8,
    flen: isize,
    decimal: isize,
    flag: u32,
    charset: &str,
) -> Col {
    Col {
        name: name.to_owned(),
        org_name: org_name.to_owned(),
        table: table.to_owned(),
        org_table: org_table.to_owned(),
        schema: schema.to_owned(),
        tp,
        flen,
        decimal,
        flag,
        charset: charset.to_owned(),
    }
}

/// Derived tables alone, with column aliases and expressions, `SELECT *`, without a FROM,
/// joined with a base table (inner and left outer, also as the inner side of an index join)
/// or with each other, nested, with aggregation, DISTINCT, ORDER BY, LIMIT or a join inside,
/// and filtered, grouped and ordered outside: the rows and the result columns of Go v8.5.8.
/// Each statement runs on the new stack (no fallback) and leaves the session idle.
#[test]
fn derived_tables_return_go_rows_and_columns() {
    let rt = runtime();
    let _enter = rt.enter();
    let store = join_tables_store();
    let mut s = join_tables_session(&store);
    // (statement, result columns, rows in Go's order)
    type Case<'a> = (&'a str, Vec<Col>, Vec<Vec<String>>);
    let cases: Vec<Case<'_>> = vec![
        (
            "SELECT d.c FROM (SELECT id, c FROM sbtest1 WHERE id > 7) d",
            vec![col(
                "c", "c", "d", "sbtest1", "test", TypeString, 120, 0, 0, "utf8mb4",
            )],
            texts(&[&["c08"], &["c09"], &["c10"]]),
        ),
        (
            "SELECT d.x, d.y FROM (SELECT id AS x, c AS y FROM sbtest1 WHERE id < 3) AS d",
            vec![
                col(
                    "x",
                    "id",
                    "d",
                    "sbtest1",
                    "test",
                    TypeLonglong,
                    20,
                    0,
                    4099,
                    "binary",
                ),
                col(
                    "y", "c", "d", "sbtest1", "test", TypeString, 120, 0, 0, "utf8mb4",
                ),
            ],
            texts(&[&["1", "c01"], &["2", "c02"]]),
        ),
        (
            "SELECT d.s, d.a FROM (SELECT a + b AS s, a FROM t2) d",
            vec![
                col("s", "", "d", "", "test", TypeLonglong, 20, 0, 128, "binary"),
                col("a", "a", "d", "t2", "test", TypeLong, 11, 0, 8, "binary"),
            ],
            texts(&[
                &["3", "1"],
                &["6", "1"],
                &["5", "2"],
                &["NULL", "3"],
                &["NULL", "NULL"],
                &["21", "1"],
                &["12", "3"],
            ]),
        ),
        (
            "SELECT * FROM (SELECT a, b FROM t2 WHERE b > 5) d",
            vec![
                col("a", "a", "d", "t2", "test", TypeLong, 11, 0, 8, "binary"),
                col("b", "b", "d", "t2", "test", TypeLong, 11, 0, 0, "binary"),
            ],
            texts(&[&["NULL", "7"], &["1", "20"], &["3", "9"]]),
        ),
        (
            "SELECT t2.a, d.c FROM t2 JOIN (SELECT id, c FROM sbtest1) d ON t2.b = d.id",
            vec![
                col("a", "a", "t2", "t2", "test", TypeLong, 11, 0, 8, "binary"),
                col(
                    "c", "c", "d", "sbtest1", "test", TypeString, 120, 0, 0, "utf8mb4",
                ),
            ],
            texts(&[
                &["1", "c02"],
                &["2", "c03"],
                &["1", "c05"],
                &["NULL", "c07"],
                &["3", "c09"],
            ]),
        ),
        (
            "SELECT e.c FROM (SELECT d.c, d.id FROM (SELECT id, c FROM sbtest1 WHERE id <= 5) d WHERE d.id >= 2) e",
            vec![col(
                "c", "c", "e", "sbtest1", "test", TypeString, 120, 0, 0, "utf8mb4",
            )],
            texts(&[&["c02"], &["c03"], &["c04"], &["c05"]]),
        ),
        (
            "SELECT d.a, d.n, d.s FROM (SELECT a, COUNT(*) AS n, SUM(b) AS s FROM t2 GROUP BY a) d",
            vec![
                col("a", "a", "d", "t2", "test", TypeLong, 11, 0, 8, "binary"),
                col("n", "", "d", "", "test", TypeLonglong, 21, 0, 129, "binary"),
                col(
                    "s",
                    "",
                    "d",
                    "",
                    "test",
                    TypeNewDecimal,
                    32,
                    0,
                    128,
                    "binary",
                ),
            ],
            texts(&[
                &["1", "3", "27"],
                &["3", "2", "9"],
                &["NULL", "1", "7"],
                &["2", "1", "3"],
            ]),
        ),
        (
            "SELECT d.id, d.c FROM (SELECT id, c FROM sbtest1 ORDER BY id DESC LIMIT 3) d",
            vec![
                col(
                    "id",
                    "id",
                    "d",
                    "sbtest1",
                    "test",
                    TypeLonglong,
                    20,
                    0,
                    4099,
                    "binary",
                ),
                col(
                    "c", "c", "d", "sbtest1", "test", TypeString, 120, 0, 0, "utf8mb4",
                ),
            ],
            texts(&[&["10", "c10"], &["9", "c09"], &["8", "c08"]]),
        ),
        (
            "SELECT d.a, d.b FROM (SELECT a, b FROM t2 ORDER BY b LIMIT 2, 3) d",
            vec![
                col("a", "a", "d", "t2", "test", TypeLong, 11, 0, 8, "binary"),
                col("b", "b", "d", "t2", "test", TypeLong, 11, 0, 0, "binary"),
            ],
            texts(&[&["2", "3"], &["1", "5"], &["NULL", "7"]]),
        ),
        (
            "SELECT s.c, d.n FROM sbtest1 s JOIN (SELECT b, COUNT(*) AS n FROM t2 GROUP BY b) d ON s.id = d.b",
            vec![
                col(
                    "c", "c", "s", "sbtest1", "test", TypeString, 120, 0, 0, "utf8mb4",
                ),
                col("n", "", "d", "", "test", TypeLonglong, 21, 0, 129, "binary"),
            ],
            texts(&[
                &["c02", "1"],
                &["c03", "1"],
                &["c05", "1"],
                &["c07", "1"],
                &["c09", "1"],
            ]),
        ),
        (
            "SELECT s.id, d.a FROM sbtest1 s LEFT JOIN (SELECT a FROM t2 WHERE a > 1) d ON s.id = d.a WHERE s.id <= 4",
            vec![
                col(
                    "id",
                    "id",
                    "s",
                    "sbtest1",
                    "test",
                    TypeLonglong,
                    20,
                    0,
                    4099,
                    "binary",
                ),
                col("a", "a", "d", "t2", "test", TypeLong, 11, 0, 8, "binary"),
            ],
            texts(&[
                &["1", "NULL"],
                &["2", "2"],
                &["3", "3"],
                &["3", "3"],
                &["4", "NULL"],
            ]),
        ),
        (
            "SELECT d.a FROM (SELECT DISTINCT a FROM t2) d",
            vec![col(
                "a", "a", "d", "t2", "test", TypeLong, 11, 0, 8, "binary",
            )],
            texts(&[&["NULL"], &["1"], &["2"], &["3"]]),
        ),
        (
            "SELECT d.m FROM (SELECT MAX(id) AS m FROM sbtest1) d",
            vec![col(
                "m",
                "",
                "d",
                "",
                "test",
                TypeLonglong,
                20,
                0,
                4098,
                "binary",
            )],
            texts(&[&["10"]]),
        ),
        (
            "SELECT d.a, COUNT(*) FROM (SELECT a FROM t2 WHERE b IS NOT NULL) d GROUP BY d.a ORDER BY d.a",
            vec![
                col("a", "a", "d", "t2", "test", TypeLong, 11, 0, 8, "binary"),
                col(
                    "COUNT(*)",
                    "",
                    "",
                    "",
                    "",
                    TypeLonglong,
                    21,
                    0,
                    129,
                    "binary",
                ),
            ],
            texts(&[&["NULL", "1"], &["1", "3"], &["2", "1"], &["3", "1"]]),
        ),
        (
            "SELECT * FROM (SELECT a, COUNT(*) AS n FROM t2 GROUP BY a) d WHERE d.n > 1",
            vec![
                col("a", "a", "d", "t2", "test", TypeLong, 11, 0, 8, "binary"),
                col("n", "", "d", "", "test", TypeLonglong, 21, 0, 129, "binary"),
            ],
            texts(&[&["1", "3"], &["3", "2"]]),
        ),
        (
            "SELECT * FROM (SELECT 1 AS x, 'a' AS y) d",
            vec![
                col("x", "", "d", "", "test", TypeLonglong, 1, 0, 129, "binary"),
                col("y", "", "d", "", "test", TypeVarString, 1, -1, 1, "utf8mb4"),
            ],
            texts(&[&["1", "a"]]),
        ),
        (
            "SELECT x.id, y.a FROM (SELECT id FROM sbtest1 WHERE id < 4) x JOIN (SELECT a FROM t2) y ON x.id = y.a",
            vec![
                col(
                    "id",
                    "id",
                    "x",
                    "sbtest1",
                    "test",
                    TypeLonglong,
                    20,
                    0,
                    4099,
                    "binary",
                ),
                col("a", "a", "y", "t2", "test", TypeLong, 11, 0, 8, "binary"),
            ],
            texts(&[
                &["1", "1"],
                &["1", "1"],
                &["1", "1"],
                &["2", "2"],
                &["3", "3"],
                &["3", "3"],
            ]),
        ),
        (
            "SELECT d.id FROM (SELECT id FROM sbtest1) d WHERE d.id = 3",
            vec![col(
                "id",
                "id",
                "d",
                "sbtest1",
                "test",
                TypeLonglong,
                20,
                0,
                4099,
                "binary",
            )],
            texts(&[&["3"]]),
        ),
        (
            "SELECT * FROM sbtest1 s JOIN (SELECT a, COUNT(*) n FROM t2 GROUP BY a) d ON s.id = d.a WHERE s.c = 'c03'",
            vec![
                col(
                    "id",
                    "id",
                    "s",
                    "sbtest1",
                    "test",
                    TypeLonglong,
                    20,
                    0,
                    4099,
                    "binary",
                ),
                col(
                    "c", "c", "s", "sbtest1", "test", TypeString, 120, 0, 0, "utf8mb4",
                ),
                col("a", "a", "d", "t2", "test", TypeLong, 11, 0, 8, "binary"),
                col("n", "", "d", "", "test", TypeLonglong, 21, 0, 129, "binary"),
            ],
            texts(&[&["3", "c03", "3", "2"]]),
        ),
        (
            "SELECT * FROM sbtest1 s JOIN (SELECT a, b FROM t2 WHERE b > 1) d ON s.id = d.a WHERE s.c = 'c03'",
            vec![
                col(
                    "id",
                    "id",
                    "s",
                    "sbtest1",
                    "test",
                    TypeLonglong,
                    20,
                    0,
                    4099,
                    "binary",
                ),
                col(
                    "c", "c", "s", "sbtest1", "test", TypeString, 120, 0, 0, "utf8mb4",
                ),
                col("a", "a", "d", "t2", "test", TypeLong, 11, 0, 8, "binary"),
                col("b", "b", "d", "t2", "test", TypeLong, 11, 0, 0, "binary"),
            ],
            texts(&[&["3", "c03", "3", "9"]]),
        ),
        (
            "SELECT * FROM sbtest1 s JOIN (SELECT a, b + 1 AS x FROM t2) d ON s.id = d.a WHERE s.c = 'c03'",
            vec![
                col(
                    "id",
                    "id",
                    "s",
                    "sbtest1",
                    "test",
                    TypeLonglong,
                    20,
                    0,
                    4099,
                    "binary",
                ),
                col(
                    "c", "c", "s", "sbtest1", "test", TypeString, 120, 0, 0, "utf8mb4",
                ),
                col("a", "a", "d", "t2", "test", TypeLong, 11, 0, 8, "binary"),
                col("x", "", "d", "", "test", TypeLonglong, 20, 0, 128, "binary"),
            ],
            texts(&[&["3", "c03", "3", "NULL"], &["3", "c03", "3", "10"]]),
        ),
        (
            "SELECT * FROM (SELECT a, b FROM t2 ORDER BY a) d",
            vec![
                col("a", "a", "d", "t2", "test", TypeLong, 11, 0, 8, "binary"),
                col("b", "b", "d", "t2", "test", TypeLong, 11, 0, 0, "binary"),
            ],
            texts(&[
                &["1", "2"],
                &["1", "5"],
                &["2", "3"],
                &["3", "NULL"],
                &["NULL", "7"],
                &["1", "20"],
                &["3", "9"],
            ]),
        ),
        (
            "SELECT * FROM (SELECT a, b FROM t2 LIMIT 100) d JOIN sbtest1 s ON s.id = d.b",
            vec![
                col("a", "a", "d", "t2", "test", TypeLong, 11, 0, 8, "binary"),
                col("b", "b", "d", "t2", "test", TypeLong, 11, 0, 0, "binary"),
                col(
                    "id",
                    "id",
                    "s",
                    "sbtest1",
                    "test",
                    TypeLonglong,
                    20,
                    0,
                    4099,
                    "binary",
                ),
                col(
                    "c", "c", "s", "sbtest1", "test", TypeString, 120, 0, 0, "utf8mb4",
                ),
            ],
            texts(&[
                &["1", "2", "2", "c02"],
                &["2", "3", "3", "c03"],
                &["1", "5", "5", "c05"],
                &["NULL", "7", "7", "c07"],
                &["3", "9", "9", "c09"],
            ]),
        ),
        (
            "SELECT * FROM (SELECT DISTINCT b FROM t2) d JOIN sbtest1 s ON s.id = d.b WHERE s.c = 'c02'",
            vec![
                col("b", "b", "d", "t2", "test", TypeLong, 11, 0, 0, "binary"),
                col(
                    "id",
                    "id",
                    "s",
                    "sbtest1",
                    "test",
                    TypeLonglong,
                    20,
                    0,
                    4099,
                    "binary",
                ),
                col(
                    "c", "c", "s", "sbtest1", "test", TypeString, 120, 0, 0, "utf8mb4",
                ),
            ],
            texts(&[&["2", "2", "c02"]]),
        ),
        (
            "SELECT d.* FROM (SELECT s1.id, s2.c FROM sbtest1 s1 JOIN sbtest1 s2 ON s1.id = s2.id) d",
            vec![
                col(
                    "id",
                    "id",
                    "d",
                    "sbtest1",
                    "test",
                    TypeLonglong,
                    20,
                    0,
                    4099,
                    "binary",
                ),
                col(
                    "c", "c", "d", "sbtest1", "test", TypeString, 120, 0, 0, "utf8mb4",
                ),
            ],
            texts(&[
                &["1", "c01"],
                &["2", "c02"],
                &["3", "c03"],
                &["4", "c04"],
                &["5", "c05"],
                &["6", "c06"],
                &["7", "c07"],
                &["8", "c08"],
                &["9", "c09"],
                &["10", "c10"],
            ]),
        ),
        (
            "SELECT * FROM (SELECT GROUP_CONCAT(c ORDER BY c) g FROM sbtest1) d",
            vec![col(
                "g",
                "",
                "d",
                "",
                "test",
                TypeVarString,
                16777216,
                0,
                0,
                "utf8mb4",
            )],
            texts(&[&["c01,c02,c03,c04,c05,c06,c07,c08,c09,c10"]]),
        ),
        (
            "SELECT COUNT(*) FROM (SELECT a, SUM(b) s FROM t2 GROUP BY a) d",
            vec![col(
                "COUNT(*)",
                "",
                "",
                "",
                "",
                TypeLonglong,
                21,
                0,
                129,
                "binary",
            )],
            texts(&[&["4"]]),
        ),
    ];
    for (sql, want_cols, want_rows) in cases {
        let (cols, rows) = run_text(&mut s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(cols, want_cols, "{sql}");
        if sql.contains(") d GROUP BY d.a ORDER BY d.a") {
            // A top-level ORDER BY: Go's order.
            assert_eq!(rows, want_rows, "{sql}");
        } else {
            let (mut rows, mut want_rows) = (rows, want_rows);
            rows.sort();
            want_rows.sort();
            assert_eq!(rows, want_rows, "{sql}");
        }
    }

    // Two columns of one name in a derived table: Go's 1060 from buildResultSetNode, and the
    // session is idle again.
    let sql = "SELECT * FROM (SELECT a, a FROM t2) d";
    let e = run_text(&mut s, sql).unwrap_err();
    assert_eq!(e.code(), 1060, "{e}");
    assert_eq!(
        e.to_string(),
        "[planner:1060]Duplicate column name 'a'",
        "{e}"
    );
    assert!(s.is_idle(), "{}", s.state_snapshot());
}

/// EXPLAIN and EXPLAIN FORMAT = 'brief' of the same statements: the whole text of every row
/// is Go's. The derived table leaves no operator of its own: its projection is eliminated or
/// merged, its selection pushed down to the scan, its aggregation pushed to the coprocessor,
/// its LIMIT / ORDER BY kept as a Limit / TopN (an ORDER BY without LIMIT dropped), and as
/// the inner side of an index join its aggregation or projection stays above the inner
/// reader.
#[test]
fn explain_of_derived_tables_is_go_text() {
    let rt = runtime();
    let _enter = rt.enter();
    let store = join_tables_store();
    let mut s = join_tables_session(&store);
    // (statement, [EXPLAIN rows], [EXPLAIN FORMAT = 'brief' rows])
    type Rows<'a> = &'a [&'a [&'a str]];
    let cases: &[(&str, Rows<'_>, Rows<'_>)] = &[
        (
            "SELECT d.c FROM (SELECT id, c FROM sbtest1 WHERE id > 7) d",
            &[
                &["TableReader_10", "3333.33", "root", "", "data:Projection_6"],
                &[
                    "└─Projection_6",
                    "3333.33",
                    "cop[tikv]",
                    "",
                    "test.sbtest1.c",
                ],
                &[
                    "  └─TableRangeScan_9",
                    "3333.33",
                    "cop[tikv]",
                    "table:sbtest1",
                    "range:(7,+inf], keep order:false, stats:pseudo",
                ],
            ],
            &[
                &["TableReader", "3333.33", "root", "", "data:Projection"],
                &["└─Projection", "3333.33", "cop[tikv]", "", "test.sbtest1.c"],
                &[
                    "  └─TableRangeScan",
                    "3333.33",
                    "cop[tikv]",
                    "table:sbtest1",
                    "range:(7,+inf], keep order:false, stats:pseudo",
                ],
            ],
        ),
        (
            "SELECT d.x, d.y FROM (SELECT id AS x, c AS y FROM sbtest1 WHERE id < 3) AS d",
            &[
                &[
                    "TableReader_7",
                    "3333.33",
                    "root",
                    "",
                    "data:TableRangeScan_6",
                ],
                &[
                    "└─TableRangeScan_6",
                    "3333.33",
                    "cop[tikv]",
                    "table:sbtest1",
                    "range:[-inf,3), keep order:false, stats:pseudo",
                ],
            ],
            &[
                &["TableReader", "3333.33", "root", "", "data:TableRangeScan"],
                &[
                    "└─TableRangeScan",
                    "3333.33",
                    "cop[tikv]",
                    "table:sbtest1",
                    "range:[-inf,3), keep order:false, stats:pseudo",
                ],
            ],
        ),
        (
            "SELECT d.s, d.a FROM (SELECT a + b AS s, a FROM t2) d",
            &[
                &[
                    "Projection_4",
                    "10000.00",
                    "root",
                    "",
                    "plus(test.t2.a, test.t2.b)->Column#4, test.t2.a",
                ],
                &[
                    "└─TableReader_6",
                    "10000.00",
                    "root",
                    "",
                    "data:TableFullScan_5",
                ],
                &[
                    "  └─TableFullScan_5",
                    "10000.00",
                    "cop[tikv]",
                    "table:t2",
                    "keep order:false, stats:pseudo",
                ],
            ],
            &[
                &[
                    "Projection",
                    "10000.00",
                    "root",
                    "",
                    "plus(test.t2.a, test.t2.b)->Column#4, test.t2.a",
                ],
                &[
                    "└─TableReader",
                    "10000.00",
                    "root",
                    "",
                    "data:TableFullScan",
                ],
                &[
                    "  └─TableFullScan",
                    "10000.00",
                    "cop[tikv]",
                    "table:t2",
                    "keep order:false, stats:pseudo",
                ],
            ],
        ),
        (
            "SELECT * FROM (SELECT a, b FROM t2 WHERE b > 5) d",
            &[
                &["TableReader_8", "3333.33", "root", "", "data:Selection_7"],
                &[
                    "└─Selection_7",
                    "3333.33",
                    "cop[tikv]",
                    "",
                    "gt(test.t2.b, 5)",
                ],
                &[
                    "  └─TableFullScan_6",
                    "10000.00",
                    "cop[tikv]",
                    "table:t2",
                    "keep order:false, stats:pseudo",
                ],
            ],
            &[
                &["TableReader", "3333.33", "root", "", "data:Selection"],
                &[
                    "└─Selection",
                    "3333.33",
                    "cop[tikv]",
                    "",
                    "gt(test.t2.b, 5)",
                ],
                &[
                    "  └─TableFullScan",
                    "10000.00",
                    "cop[tikv]",
                    "table:t2",
                    "keep order:false, stats:pseudo",
                ],
            ],
        ),
        (
            "SELECT t2.a, d.c FROM t2 JOIN (SELECT id, c FROM sbtest1) d ON t2.b = d.id",
            &[
                &[
                    "HashJoin_10",
                    "12487.50",
                    "root",
                    "",
                    "inner join, equal:[eq(test.t2.b, test.sbtest1.id)]",
                ],
                &[
                    "├─TableReader_22(Build)",
                    "9990.00",
                    "root",
                    "",
                    "data:Selection_21",
                ],
                &[
                    "│ └─Selection_21",
                    "9990.00",
                    "cop[tikv]",
                    "",
                    "not(isnull(test.t2.b))",
                ],
                &[
                    "│   └─TableFullScan_20",
                    "10000.00",
                    "cop[tikv]",
                    "table:t2",
                    "keep order:false, stats:pseudo",
                ],
                &[
                    "└─TableReader_24(Probe)",
                    "10000.00",
                    "root",
                    "",
                    "data:TableFullScan_23",
                ],
                &[
                    "  └─TableFullScan_23",
                    "10000.00",
                    "cop[tikv]",
                    "table:sbtest1",
                    "keep order:false, stats:pseudo",
                ],
            ],
            &[
                &[
                    "HashJoin",
                    "12487.50",
                    "root",
                    "",
                    "inner join, equal:[eq(test.t2.b, test.sbtest1.id)]",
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
                    "table:t2",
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
                    "table:sbtest1",
                    "keep order:false, stats:pseudo",
                ],
            ],
        ),
        (
            "SELECT e.c FROM (SELECT d.c, d.id FROM (SELECT id, c FROM sbtest1 WHERE id <= 5) d WHERE d.id >= 2) e",
            &[
                &["TableReader_12", "3.00", "root", "", "data:Projection_8"],
                &["└─Projection_8", "3.00", "cop[tikv]", "", "test.sbtest1.c"],
                &[
                    "  └─TableRangeScan_11",
                    "3.00",
                    "cop[tikv]",
                    "table:sbtest1",
                    "range:[2,5], keep order:false, stats:pseudo",
                ],
            ],
            &[
                &["TableReader", "3.00", "root", "", "data:Projection"],
                &["└─Projection", "3.00", "cop[tikv]", "", "test.sbtest1.c"],
                &[
                    "  └─TableRangeScan",
                    "3.00",
                    "cop[tikv]",
                    "table:sbtest1",
                    "range:[2,5], keep order:false, stats:pseudo",
                ],
            ],
        ),
        (
            "SELECT d.a, d.n, d.s FROM (SELECT a, COUNT(*) AS n, SUM(b) AS s FROM t2 GROUP BY a) d",
            &[
                &[
                    "Projection_5",
                    "8000.00",
                    "root",
                    "",
                    "test.t2.a, Column#4, Column#5",
                ],
                &[
                    "└─HashAgg_12",
                    "8000.00",
                    "root",
                    "",
                    "group by:test.t2.a, funcs:count(Column#6)->Column#4, funcs:sum(Column#7)->Column#5, funcs:firstrow(test.t2.a)->test.t2.a",
                ],
                &[
                    "  └─TableReader_13",
                    "8000.00",
                    "root",
                    "",
                    "data:HashAgg_6",
                ],
                &[
                    "    └─HashAgg_6",
                    "8000.00",
                    "cop[tikv]",
                    "",
                    "group by:test.t2.a, funcs:count(1)->Column#6, funcs:sum(test.t2.b)->Column#7",
                ],
                &[
                    "      └─TableFullScan_11",
                    "10000.00",
                    "cop[tikv]",
                    "table:t2",
                    "keep order:false, stats:pseudo",
                ],
            ],
            &[
                &[
                    "Projection",
                    "8000.00",
                    "root",
                    "",
                    "test.t2.a, Column#4, Column#5",
                ],
                &[
                    "└─HashAgg",
                    "8000.00",
                    "root",
                    "",
                    "group by:test.t2.a, funcs:count(Column#6)->Column#4, funcs:sum(Column#7)->Column#5, funcs:firstrow(test.t2.a)->test.t2.a",
                ],
                &["  └─TableReader", "8000.00", "root", "", "data:HashAgg"],
                &[
                    "    └─HashAgg",
                    "8000.00",
                    "cop[tikv]",
                    "",
                    "group by:test.t2.a, funcs:count(1)->Column#6, funcs:sum(test.t2.b)->Column#7",
                ],
                &[
                    "      └─TableFullScan",
                    "10000.00",
                    "cop[tikv]",
                    "table:t2",
                    "keep order:false, stats:pseudo",
                ],
            ],
        ),
        (
            "SELECT d.id, d.c FROM (SELECT id, c FROM sbtest1 ORDER BY id DESC LIMIT 3) d",
            &[
                &["Limit_12", "3.00", "root", "", "offset:0, count:3"],
                &["└─TableReader_19", "3.00", "root", "", "data:Limit_18"],
                &["  └─Limit_18", "3.00", "cop[tikv]", "", "offset:0, count:3"],
                &[
                    "    └─TableFullScan_17",
                    "3.00",
                    "cop[tikv]",
                    "table:sbtest1",
                    "keep order:true, desc, stats:pseudo",
                ],
            ],
            &[
                &["Limit", "3.00", "root", "", "offset:0, count:3"],
                &["└─TableReader", "3.00", "root", "", "data:Limit"],
                &["  └─Limit", "3.00", "cop[tikv]", "", "offset:0, count:3"],
                &[
                    "    └─TableFullScan",
                    "3.00",
                    "cop[tikv]",
                    "table:sbtest1",
                    "keep order:true, desc, stats:pseudo",
                ],
            ],
        ),
        (
            "SELECT d.a, d.b FROM (SELECT a, b FROM t2 ORDER BY b LIMIT 2, 3) d",
            &[
                &["TopN_8", "3.00", "root", "", "test.t2.b, offset:2, count:3"],
                &["└─TableReader_16", "5.00", "root", "", "data:TopN_15"],
                &[
                    "  └─TopN_15",
                    "5.00",
                    "cop[tikv]",
                    "",
                    "test.t2.b, offset:0, count:5",
                ],
                &[
                    "    └─TableFullScan_14",
                    "10000.00",
                    "cop[tikv]",
                    "table:t2",
                    "keep order:false, stats:pseudo",
                ],
            ],
            &[
                &["TopN", "3.00", "root", "", "test.t2.b, offset:2, count:3"],
                &["└─TableReader", "5.00", "root", "", "data:TopN"],
                &[
                    "  └─TopN",
                    "5.00",
                    "cop[tikv]",
                    "",
                    "test.t2.b, offset:0, count:5",
                ],
                &[
                    "    └─TableFullScan",
                    "10000.00",
                    "cop[tikv]",
                    "table:t2",
                    "keep order:false, stats:pseudo",
                ],
            ],
        ),
        (
            "SELECT s.c, d.n FROM sbtest1 s JOIN (SELECT b, COUNT(*) AS n FROM t2 GROUP BY b) d ON s.id = d.b",
            &[
                &[
                    "HashJoin_10",
                    "9990.00",
                    "root",
                    "",
                    "inner join, equal:[eq(test.sbtest1.id, test.t2.b)]",
                ],
                &[
                    "├─HashAgg_26(Build)",
                    "7992.00",
                    "root",
                    "",
                    "group by:test.t2.b, funcs:count(Column#7)->Column#6, funcs:firstrow(test.t2.b)->test.t2.b",
                ],
                &[
                    "│ └─TableReader_27",
                    "7992.00",
                    "root",
                    "",
                    "data:HashAgg_21",
                ],
                &[
                    "│   └─HashAgg_21",
                    "7992.00",
                    "cop[tikv]",
                    "",
                    "group by:test.t2.b, funcs:count(1)->Column#7",
                ],
                &[
                    "│     └─Selection_25",
                    "9990.00",
                    "cop[tikv]",
                    "",
                    "not(isnull(test.t2.b))",
                ],
                &[
                    "│       └─TableFullScan_24",
                    "10000.00",
                    "cop[tikv]",
                    "table:t2",
                    "keep order:false, stats:pseudo",
                ],
                &[
                    "└─TableReader_32(Probe)",
                    "10000.00",
                    "root",
                    "",
                    "data:TableFullScan_31",
                ],
                &[
                    "  └─TableFullScan_31",
                    "10000.00",
                    "cop[tikv]",
                    "table:s",
                    "keep order:false, stats:pseudo",
                ],
            ],
            &[
                &[
                    "HashJoin",
                    "9990.00",
                    "root",
                    "",
                    "inner join, equal:[eq(test.sbtest1.id, test.t2.b)]",
                ],
                &[
                    "├─HashAgg(Build)",
                    "7992.00",
                    "root",
                    "",
                    "group by:test.t2.b, funcs:count(Column#7)->Column#6, funcs:firstrow(test.t2.b)->test.t2.b",
                ],
                &["│ └─TableReader", "7992.00", "root", "", "data:HashAgg"],
                &[
                    "│   └─HashAgg",
                    "7992.00",
                    "cop[tikv]",
                    "",
                    "group by:test.t2.b, funcs:count(1)->Column#7",
                ],
                &[
                    "│     └─Selection",
                    "9990.00",
                    "cop[tikv]",
                    "",
                    "not(isnull(test.t2.b))",
                ],
                &[
                    "│       └─TableFullScan",
                    "10000.00",
                    "cop[tikv]",
                    "table:t2",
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
                    "table:s",
                    "keep order:false, stats:pseudo",
                ],
            ],
        ),
        (
            "SELECT s.id, d.a FROM sbtest1 s LEFT JOIN (SELECT a FROM t2 WHERE a > 1) d ON s.id = d.a WHERE s.id <= 4",
            &[
                &[
                    "MergeJoin_12",
                    "5.00",
                    "root",
                    "",
                    "left outer join, left key:test.sbtest1.id, right key:test.t2.a",
                ],
                &[
                    "├─IndexReader_27(Build)",
                    "3333.33",
                    "root",
                    "",
                    "index:IndexRangeScan_26",
                ],
                &[
                    "│ └─IndexRangeScan_26",
                    "3333.33",
                    "cop[tikv]",
                    "table:t2, index:idx_a(a)",
                    "range:(1,+inf], keep order:true, stats:pseudo",
                ],
                &[
                    "└─TableReader_25(Probe)",
                    "3333.33",
                    "root",
                    "",
                    "data:TableRangeScan_24",
                ],
                &[
                    "  └─TableRangeScan_24",
                    "3333.33",
                    "cop[tikv]",
                    "table:s",
                    "range:[-inf,4], keep order:true, stats:pseudo",
                ],
            ],
            &[
                &[
                    "MergeJoin",
                    "5.00",
                    "root",
                    "",
                    "left outer join, left key:test.sbtest1.id, right key:test.t2.a",
                ],
                &[
                    "├─IndexReader(Build)",
                    "3333.33",
                    "root",
                    "",
                    "index:IndexRangeScan",
                ],
                &[
                    "│ └─IndexRangeScan",
                    "3333.33",
                    "cop[tikv]",
                    "table:t2, index:idx_a(a)",
                    "range:(1,+inf], keep order:true, stats:pseudo",
                ],
                &[
                    "└─TableReader(Probe)",
                    "3333.33",
                    "root",
                    "",
                    "data:TableRangeScan",
                ],
                &[
                    "  └─TableRangeScan",
                    "3333.33",
                    "cop[tikv]",
                    "table:s",
                    "range:[-inf,4], keep order:true, stats:pseudo",
                ],
            ],
        ),
        (
            "SELECT d.a FROM (SELECT DISTINCT a FROM t2) d",
            &[
                &[
                    "StreamAgg_20",
                    "8000.00",
                    "root",
                    "",
                    "group by:test.t2.a, funcs:firstrow(test.t2.a)->test.t2.a",
                ],
                &[
                    "└─IndexReader_21",
                    "8000.00",
                    "root",
                    "",
                    "index:StreamAgg_9",
                ],
                &[
                    "  └─StreamAgg_9",
                    "8000.00",
                    "cop[tikv]",
                    "",
                    "group by:test.t2.a, ",
                ],
                &[
                    "    └─IndexFullScan_19",
                    "10000.00",
                    "cop[tikv]",
                    "table:t2, index:idx_a(a)",
                    "keep order:true, stats:pseudo",
                ],
            ],
            &[
                &[
                    "StreamAgg",
                    "8000.00",
                    "root",
                    "",
                    "group by:test.t2.a, funcs:firstrow(test.t2.a)->test.t2.a",
                ],
                &["└─IndexReader", "8000.00", "root", "", "index:StreamAgg"],
                &[
                    "  └─StreamAgg",
                    "8000.00",
                    "cop[tikv]",
                    "",
                    "group by:test.t2.a, ",
                ],
                &[
                    "    └─IndexFullScan",
                    "10000.00",
                    "cop[tikv]",
                    "table:t2, index:idx_a(a)",
                    "keep order:true, stats:pseudo",
                ],
            ],
        ),
        (
            "SELECT d.m FROM (SELECT MAX(id) AS m FROM sbtest1) d",
            &[
                &[
                    "StreamAgg_10",
                    "1.00",
                    "root",
                    "",
                    "funcs:max(test.sbtest1.id)->Column#3",
                ],
                &["└─Limit_15", "1.00", "root", "", "offset:0, count:1"],
                &["  └─TableReader_22", "1.00", "root", "", "data:Limit_21"],
                &[
                    "    └─Limit_21",
                    "1.00",
                    "cop[tikv]",
                    "",
                    "offset:0, count:1",
                ],
                &[
                    "      └─TableFullScan_20",
                    "1.00",
                    "cop[tikv]",
                    "table:sbtest1",
                    "keep order:true, desc, stats:pseudo",
                ],
            ],
            &[
                &[
                    "StreamAgg",
                    "1.00",
                    "root",
                    "",
                    "funcs:max(test.sbtest1.id)->Column#3",
                ],
                &["└─Limit", "1.00", "root", "", "offset:0, count:1"],
                &["  └─TableReader", "1.00", "root", "", "data:Limit"],
                &["    └─Limit", "1.00", "cop[tikv]", "", "offset:0, count:1"],
                &[
                    "      └─TableFullScan",
                    "1.00",
                    "cop[tikv]",
                    "table:sbtest1",
                    "keep order:true, desc, stats:pseudo",
                ],
            ],
        ),
        (
            "SELECT d.a, COUNT(*) FROM (SELECT a FROM t2 WHERE b IS NOT NULL) d GROUP BY d.a ORDER BY d.a",
            &[
                &["Sort_7", "7992.00", "root", "", "test.t2.a"],
                &[
                    "└─Projection_9",
                    "7992.00",
                    "root",
                    "",
                    "test.t2.a, Column#4",
                ],
                &[
                    "  └─HashAgg_17",
                    "7992.00",
                    "root",
                    "",
                    "group by:test.t2.a, funcs:count(Column#5)->Column#4, funcs:firstrow(test.t2.a)->test.t2.a",
                ],
                &[
                    "    └─TableReader_18",
                    "7992.00",
                    "root",
                    "",
                    "data:HashAgg_10",
                ],
                &[
                    "      └─HashAgg_10",
                    "7992.00",
                    "cop[tikv]",
                    "",
                    "group by:test.t2.a, funcs:count(1)->Column#5",
                ],
                &[
                    "        └─Selection_16",
                    "9990.00",
                    "cop[tikv]",
                    "",
                    "not(isnull(test.t2.b))",
                ],
                &[
                    "          └─TableFullScan_15",
                    "10000.00",
                    "cop[tikv]",
                    "table:t2",
                    "keep order:false, stats:pseudo",
                ],
            ],
            &[
                &["Sort", "7992.00", "root", "", "test.t2.a"],
                &["└─Projection", "7992.00", "root", "", "test.t2.a, Column#4"],
                &[
                    "  └─HashAgg",
                    "7992.00",
                    "root",
                    "",
                    "group by:test.t2.a, funcs:count(Column#5)->Column#4, funcs:firstrow(test.t2.a)->test.t2.a",
                ],
                &["    └─TableReader", "7992.00", "root", "", "data:HashAgg"],
                &[
                    "      └─HashAgg",
                    "7992.00",
                    "cop[tikv]",
                    "",
                    "group by:test.t2.a, funcs:count(1)->Column#5",
                ],
                &[
                    "        └─Selection",
                    "9990.00",
                    "cop[tikv]",
                    "",
                    "not(isnull(test.t2.b))",
                ],
                &[
                    "          └─TableFullScan",
                    "10000.00",
                    "cop[tikv]",
                    "table:t2",
                    "keep order:false, stats:pseudo",
                ],
            ],
        ),
        (
            "SELECT * FROM (SELECT a, COUNT(*) AS n FROM t2 GROUP BY a) d WHERE d.n > 1",
            &[
                &["Projection_6", "6400.00", "root", "", "test.t2.a, Column#4"],
                &["└─Selection_7", "6400.00", "root", "", "gt(Column#4, 1)"],
                &[
                    "  └─HashAgg_15",
                    "8000.00",
                    "root",
                    "",
                    "group by:test.t2.a, funcs:count(Column#5)->Column#4, funcs:firstrow(test.t2.a)->test.t2.a",
                ],
                &[
                    "    └─IndexReader_16",
                    "8000.00",
                    "root",
                    "",
                    "index:HashAgg_8",
                ],
                &[
                    "      └─HashAgg_8",
                    "8000.00",
                    "cop[tikv]",
                    "",
                    "group by:test.t2.a, funcs:count(1)->Column#5",
                ],
                &[
                    "        └─IndexFullScan_14",
                    "10000.00",
                    "cop[tikv]",
                    "table:t2, index:idx_a(a)",
                    "keep order:false, stats:pseudo",
                ],
            ],
            &[
                &["Projection", "6400.00", "root", "", "test.t2.a, Column#4"],
                &["└─Selection", "6400.00", "root", "", "gt(Column#4, 1)"],
                &[
                    "  └─HashAgg",
                    "8000.00",
                    "root",
                    "",
                    "group by:test.t2.a, funcs:count(Column#5)->Column#4, funcs:firstrow(test.t2.a)->test.t2.a",
                ],
                &["    └─IndexReader", "8000.00", "root", "", "index:HashAgg"],
                &[
                    "      └─HashAgg",
                    "8000.00",
                    "cop[tikv]",
                    "",
                    "group by:test.t2.a, funcs:count(1)->Column#5",
                ],
                &[
                    "        └─IndexFullScan",
                    "10000.00",
                    "cop[tikv]",
                    "table:t2, index:idx_a(a)",
                    "keep order:false, stats:pseudo",
                ],
            ],
        ),
        (
            "SELECT * FROM (SELECT 1 AS x, 'a' AS y) d",
            &[
                &[
                    "Projection_4",
                    "1.00",
                    "root",
                    "",
                    "1->Column#1, a->Column#2",
                ],
                &["└─TableDual_5", "1.00", "root", "", "rows:1"],
            ],
            &[
                &["Projection", "1.00", "root", "", "1->Column#1, a->Column#2"],
                &["└─TableDual", "1.00", "root", "", "rows:1"],
            ],
        ),
        (
            "SELECT x.id, y.a FROM (SELECT id FROM sbtest1 WHERE id < 4) x JOIN (SELECT a FROM t2) y ON x.id = y.a",
            &[
                &[
                    "MergeJoin_14",
                    "5.00",
                    "root",
                    "",
                    "inner join, left key:test.sbtest1.id, right key:test.t2.a",
                ],
                &[
                    "├─IndexReader_40(Build)",
                    "9990.00",
                    "root",
                    "",
                    "index:IndexFullScan_39",
                ],
                &[
                    "│ └─IndexFullScan_39",
                    "9990.00",
                    "cop[tikv]",
                    "table:t2, index:idx_a(a)",
                    "keep order:true, stats:pseudo",
                ],
                &[
                    "└─TableReader_38(Probe)",
                    "3333.33",
                    "root",
                    "",
                    "data:TableRangeScan_37",
                ],
                &[
                    "  └─TableRangeScan_37",
                    "3333.33",
                    "cop[tikv]",
                    "table:sbtest1",
                    "range:[-inf,4), keep order:true, stats:pseudo",
                ],
            ],
            &[
                &[
                    "MergeJoin",
                    "5.00",
                    "root",
                    "",
                    "inner join, left key:test.sbtest1.id, right key:test.t2.a",
                ],
                &[
                    "├─IndexReader(Build)",
                    "9990.00",
                    "root",
                    "",
                    "index:IndexFullScan",
                ],
                &[
                    "│ └─IndexFullScan",
                    "9990.00",
                    "cop[tikv]",
                    "table:t2, index:idx_a(a)",
                    "keep order:true, stats:pseudo",
                ],
                &[
                    "└─TableReader(Probe)",
                    "3333.33",
                    "root",
                    "",
                    "data:TableRangeScan",
                ],
                &[
                    "  └─TableRangeScan",
                    "3333.33",
                    "cop[tikv]",
                    "table:sbtest1",
                    "range:[-inf,4), keep order:true, stats:pseudo",
                ],
            ],
        ),
        (
            "SELECT d.id FROM (SELECT id FROM sbtest1) d WHERE d.id = 3",
            &[&["Point_Get_6", "1.00", "root", "table:sbtest1", "handle:3"]],
            &[&["Point_Get", "1.00", "root", "table:sbtest1", "handle:3"]],
        ),
        (
            "SELECT * FROM sbtest1 s JOIN (SELECT a, COUNT(*) n FROM t2 GROUP BY a) d ON s.id = d.a WHERE s.c = 'c03'",
            &[
                &[
                    "Projection_10",
                    "10.00",
                    "root",
                    "",
                    "test.sbtest1.id, test.sbtest1.c, test.t2.a, Column#6",
                ],
                &[
                    "└─IndexJoin_19",
                    "10.00",
                    "root",
                    "",
                    "inner join, inner:HashAgg_17, outer key:test.sbtest1.id, inner key:test.t2.a, equal cond:eq(test.sbtest1.id, test.t2.a)",
                ],
                &[
                    "  ├─TableReader_52(Build)",
                    "10.00",
                    "root",
                    "",
                    "data:Selection_51",
                ],
                &[
                    "  │ └─Selection_51",
                    "10.00",
                    "cop[tikv]",
                    "",
                    "eq(test.sbtest1.c, \"c03\")",
                ],
                &[
                    "  │   └─TableFullScan_50",
                    "10000.00",
                    "cop[tikv]",
                    "table:s",
                    "keep order:false, stats:pseudo",
                ],
                &[
                    "  └─HashAgg_17(Probe)",
                    "10.00",
                    "root",
                    "",
                    "group by:test.t2.a, funcs:count(Column#7)->Column#6, funcs:firstrow(test.t2.a)->test.t2.a",
                ],
                &[
                    "    └─IndexReader_18",
                    "10.00",
                    "root",
                    "",
                    "index:HashAgg_16",
                ],
                &[
                    "      └─HashAgg_16",
                    "10.00",
                    "cop[tikv]",
                    "",
                    "group by:test.t2.a, funcs:count(1)->Column#7",
                ],
                &[
                    "        └─Selection_15",
                    "10.00",
                    "cop[tikv]",
                    "",
                    "not(isnull(test.t2.a))",
                ],
                &[
                    "          └─IndexRangeScan_14",
                    "10.01",
                    "cop[tikv]",
                    "table:t2, index:idx_a(a)",
                    "range: decided by [eq(test.t2.a, test.sbtest1.id)], keep order:false, stats:pseudo",
                ],
            ],
            &[
                &[
                    "Projection",
                    "10.00",
                    "root",
                    "",
                    "test.sbtest1.id, test.sbtest1.c, test.t2.a, Column#6",
                ],
                &[
                    "└─IndexJoin",
                    "10.00",
                    "root",
                    "",
                    "inner join, inner:HashAgg, outer key:test.sbtest1.id, inner key:test.t2.a, equal cond:eq(test.sbtest1.id, test.t2.a)",
                ],
                &[
                    "  ├─TableReader(Build)",
                    "10.00",
                    "root",
                    "",
                    "data:Selection",
                ],
                &[
                    "  │ └─Selection",
                    "10.00",
                    "cop[tikv]",
                    "",
                    "eq(test.sbtest1.c, \"c03\")",
                ],
                &[
                    "  │   └─TableFullScan",
                    "10000.00",
                    "cop[tikv]",
                    "table:s",
                    "keep order:false, stats:pseudo",
                ],
                &[
                    "  └─HashAgg(Probe)",
                    "10.00",
                    "root",
                    "",
                    "group by:test.t2.a, funcs:count(Column#7)->Column#6, funcs:firstrow(test.t2.a)->test.t2.a",
                ],
                &["    └─IndexReader", "10.00", "root", "", "index:HashAgg"],
                &[
                    "      └─HashAgg",
                    "10.00",
                    "cop[tikv]",
                    "",
                    "group by:test.t2.a, funcs:count(1)->Column#7",
                ],
                &[
                    "        └─Selection",
                    "10.00",
                    "cop[tikv]",
                    "",
                    "not(isnull(test.t2.a))",
                ],
                &[
                    "          └─IndexRangeScan",
                    "10.01",
                    "cop[tikv]",
                    "table:t2, index:idx_a(a)",
                    "range: decided by [eq(test.t2.a, test.sbtest1.id)], keep order:false, stats:pseudo",
                ],
            ],
        ),
        (
            "SELECT * FROM sbtest1 s JOIN (SELECT a, b FROM t2 WHERE b > 1) d ON s.id = d.a WHERE s.c = 'c03'",
            &[
                &[
                    "IndexHashJoin_22",
                    "12.50",
                    "root",
                    "",
                    "inner join, inner:IndexLookUp_19, outer key:test.sbtest1.id, inner key:test.t2.a, equal cond:eq(test.sbtest1.id, test.t2.a)",
                ],
                &[
                    "├─TableReader_52(Build)",
                    "10.00",
                    "root",
                    "",
                    "data:Selection_51",
                ],
                &[
                    "│ └─Selection_51",
                    "10.00",
                    "cop[tikv]",
                    "",
                    "eq(test.sbtest1.c, \"c03\")",
                ],
                &[
                    "│   └─TableFullScan_50",
                    "10000.00",
                    "cop[tikv]",
                    "table:s",
                    "keep order:false, stats:pseudo",
                ],
                &["└─IndexLookUp_19(Probe)", "12.50", "root", "", ""],
                &[
                    "  ├─Selection_17(Build)",
                    "37.50",
                    "cop[tikv]",
                    "",
                    "not(isnull(test.t2.a))",
                ],
                &[
                    "  │ └─IndexRangeScan_15",
                    "37.54",
                    "cop[tikv]",
                    "table:t2, index:idx_a(a)",
                    "range: decided by [eq(test.t2.a, test.sbtest1.id)], keep order:false, stats:pseudo",
                ],
                &[
                    "  └─Selection_18(Probe)",
                    "12.50",
                    "cop[tikv]",
                    "",
                    "gt(test.t2.b, 1)",
                ],
                &[
                    "    └─TableRowIDScan_16",
                    "37.50",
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
                    "table:s",
                    "keep order:false, stats:pseudo",
                ],
                &["└─IndexLookUp(Probe)", "12.50", "root", "", ""],
                &[
                    "  ├─Selection(Build)",
                    "37.50",
                    "cop[tikv]",
                    "",
                    "not(isnull(test.t2.a))",
                ],
                &[
                    "  │ └─IndexRangeScan",
                    "37.54",
                    "cop[tikv]",
                    "table:t2, index:idx_a(a)",
                    "range: decided by [eq(test.t2.a, test.sbtest1.id)], keep order:false, stats:pseudo",
                ],
                &[
                    "  └─Selection(Probe)",
                    "12.50",
                    "cop[tikv]",
                    "",
                    "gt(test.t2.b, 1)",
                ],
                &[
                    "    └─TableRowIDScan",
                    "37.50",
                    "cop[tikv]",
                    "table:t2",
                    "keep order:false, stats:pseudo",
                ],
            ],
        ),
        (
            "SELECT * FROM sbtest1 s JOIN (SELECT a, b + 1 AS x FROM t2) d ON s.id = d.a WHERE s.c = 'c03'",
            &[
                &[
                    "IndexHashJoin_20",
                    "12.50",
                    "root",
                    "",
                    "inner join, inner:Projection_17, outer key:test.sbtest1.id, inner key:test.t2.a, equal cond:eq(test.sbtest1.id, test.t2.a)",
                ],
                &[
                    "├─TableReader_50(Build)",
                    "10.00",
                    "root",
                    "",
                    "data:Selection_49",
                ],
                &[
                    "│ └─Selection_49",
                    "10.00",
                    "cop[tikv]",
                    "",
                    "eq(test.sbtest1.c, \"c03\")",
                ],
                &[
                    "│   └─TableFullScan_48",
                    "10000.00",
                    "cop[tikv]",
                    "table:s",
                    "keep order:false, stats:pseudo",
                ],
                &[
                    "└─Projection_17(Probe)",
                    "99900.00",
                    "root",
                    "",
                    "test.t2.a, plus(test.t2.b, 1)->Column#6",
                ],
                &["  └─IndexLookUp_16", "12.50", "root", "", ""],
                &[
                    "    ├─Selection_15(Build)",
                    "12.50",
                    "cop[tikv]",
                    "",
                    "not(isnull(test.t2.a))",
                ],
                &[
                    "    │ └─IndexRangeScan_13",
                    "12.51",
                    "cop[tikv]",
                    "table:t2, index:idx_a(a)",
                    "range: decided by [eq(test.t2.a, test.sbtest1.id)], keep order:false, stats:pseudo",
                ],
                &[
                    "    └─TableRowIDScan_14(Probe)",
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
                    "inner join, inner:Projection, outer key:test.sbtest1.id, inner key:test.t2.a, equal cond:eq(test.sbtest1.id, test.t2.a)",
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
                    "table:s",
                    "keep order:false, stats:pseudo",
                ],
                &[
                    "└─Projection(Probe)",
                    "99900.00",
                    "root",
                    "",
                    "test.t2.a, plus(test.t2.b, 1)->Column#6",
                ],
                &["  └─IndexLookUp", "12.50", "root", "", ""],
                &[
                    "    ├─Selection(Build)",
                    "12.50",
                    "cop[tikv]",
                    "",
                    "not(isnull(test.t2.a))",
                ],
                &[
                    "    │ └─IndexRangeScan",
                    "12.51",
                    "cop[tikv]",
                    "table:t2, index:idx_a(a)",
                    "range: decided by [eq(test.t2.a, test.sbtest1.id)], keep order:false, stats:pseudo",
                ],
                &[
                    "    └─TableRowIDScan(Probe)",
                    "12.50",
                    "cop[tikv]",
                    "table:t2",
                    "keep order:false, stats:pseudo",
                ],
            ],
        ),
        (
            "SELECT * FROM (SELECT a, b FROM t2 ORDER BY a) d",
            &[
                &[
                    "TableReader_6",
                    "10000.00",
                    "root",
                    "",
                    "data:TableFullScan_5",
                ],
                &[
                    "└─TableFullScan_5",
                    "10000.00",
                    "cop[tikv]",
                    "table:t2",
                    "keep order:false, stats:pseudo",
                ],
            ],
            &[
                &["TableReader", "10000.00", "root", "", "data:TableFullScan"],
                &[
                    "└─TableFullScan",
                    "10000.00",
                    "cop[tikv]",
                    "table:t2",
                    "keep order:false, stats:pseudo",
                ],
            ],
        ),
        (
            "SELECT * FROM (SELECT a, b FROM t2 LIMIT 100) d JOIN sbtest1 s ON s.id = d.b",
            &[
                &[
                    "Projection_14",
                    "100.00",
                    "root",
                    "",
                    "test.t2.a, test.t2.b, test.sbtest1.id, test.sbtest1.c",
                ],
                &[
                    "└─IndexHashJoin_23",
                    "100.00",
                    "root",
                    "",
                    "inner join, inner:TableReader_18, outer key:test.t2.b, inner key:test.sbtest1.id, equal cond:eq(test.t2.b, test.sbtest1.id)",
                ],
                &[
                    "  ├─Selection_26(Build)",
                    "80.00",
                    "root",
                    "",
                    "not(isnull(test.t2.b))",
                ],
                &[
                    "  │ └─Limit_27",
                    "100.00",
                    "root",
                    "",
                    "offset:0, count:100",
                ],
                &[
                    "  │   └─TableReader_31",
                    "100.00",
                    "root",
                    "",
                    "data:Limit_30",
                ],
                &[
                    "  │     └─Limit_30",
                    "100.00",
                    "cop[tikv]",
                    "",
                    "offset:0, count:100",
                ],
                &[
                    "  │       └─TableFullScan_29",
                    "100.00",
                    "cop[tikv]",
                    "table:t2",
                    "keep order:false, stats:pseudo",
                ],
                &[
                    "  └─TableReader_18(Probe)",
                    "80.00",
                    "root",
                    "",
                    "data:TableRangeScan_17",
                ],
                &[
                    "    └─TableRangeScan_17",
                    "80.00",
                    "cop[tikv]",
                    "table:s",
                    "range: decided by [test.t2.b], keep order:false, stats:pseudo",
                ],
            ],
            &[
                &[
                    "Projection",
                    "100.00",
                    "root",
                    "",
                    "test.t2.a, test.t2.b, test.sbtest1.id, test.sbtest1.c",
                ],
                &[
                    "└─IndexHashJoin",
                    "100.00",
                    "root",
                    "",
                    "inner join, inner:TableReader, outer key:test.t2.b, inner key:test.sbtest1.id, equal cond:eq(test.t2.b, test.sbtest1.id)",
                ],
                &[
                    "  ├─Selection(Build)",
                    "80.00",
                    "root",
                    "",
                    "not(isnull(test.t2.b))",
                ],
                &["  │ └─Limit", "100.00", "root", "", "offset:0, count:100"],
                &["  │   └─TableReader", "100.00", "root", "", "data:Limit"],
                &[
                    "  │     └─Limit",
                    "100.00",
                    "cop[tikv]",
                    "",
                    "offset:0, count:100",
                ],
                &[
                    "  │       └─TableFullScan",
                    "100.00",
                    "cop[tikv]",
                    "table:t2",
                    "keep order:false, stats:pseudo",
                ],
                &[
                    "  └─TableReader(Probe)",
                    "80.00",
                    "root",
                    "",
                    "data:TableRangeScan",
                ],
                &[
                    "    └─TableRangeScan",
                    "80.00",
                    "cop[tikv]",
                    "table:s",
                    "range: decided by [test.t2.b], keep order:false, stats:pseudo",
                ],
            ],
        ),
        (
            "SELECT * FROM (SELECT DISTINCT b FROM t2) d JOIN sbtest1 s ON s.id = d.b WHERE s.c = 'c02'",
            &[
                &[
                    "Projection_12",
                    "10.00",
                    "root",
                    "",
                    "test.t2.b, test.sbtest1.id, test.sbtest1.c",
                ],
                &[
                    "└─HashJoin_14",
                    "10.00",
                    "root",
                    "",
                    "inner join, equal:[eq(test.sbtest1.id, test.t2.b)]",
                ],
                &[
                    "  ├─TableReader_38(Build)",
                    "10.00",
                    "root",
                    "",
                    "data:Selection_37",
                ],
                &[
                    "  │ └─Selection_37",
                    "10.00",
                    "cop[tikv]",
                    "",
                    "eq(test.sbtest1.c, \"c02\")",
                ],
                &[
                    "  │   └─TableFullScan_36",
                    "10000.00",
                    "cop[tikv]",
                    "table:s",
                    "keep order:false, stats:pseudo",
                ],
                &[
                    "  └─HashAgg_31(Probe)",
                    "7992.00",
                    "root",
                    "",
                    "group by:test.t2.b, funcs:firstrow(test.t2.b)->test.t2.b",
                ],
                &[
                    "    └─TableReader_32",
                    "7992.00",
                    "root",
                    "",
                    "data:HashAgg_26",
                ],
                &[
                    "      └─HashAgg_26",
                    "7992.00",
                    "cop[tikv]",
                    "",
                    "group by:test.t2.b, ",
                ],
                &[
                    "        └─Selection_30",
                    "9990.00",
                    "cop[tikv]",
                    "",
                    "not(isnull(test.t2.b))",
                ],
                &[
                    "          └─TableFullScan_29",
                    "10000.00",
                    "cop[tikv]",
                    "table:t2",
                    "keep order:false, stats:pseudo",
                ],
            ],
            &[
                &[
                    "Projection",
                    "10.00",
                    "root",
                    "",
                    "test.t2.b, test.sbtest1.id, test.sbtest1.c",
                ],
                &[
                    "└─HashJoin",
                    "10.00",
                    "root",
                    "",
                    "inner join, equal:[eq(test.sbtest1.id, test.t2.b)]",
                ],
                &[
                    "  ├─TableReader(Build)",
                    "10.00",
                    "root",
                    "",
                    "data:Selection",
                ],
                &[
                    "  │ └─Selection",
                    "10.00",
                    "cop[tikv]",
                    "",
                    "eq(test.sbtest1.c, \"c02\")",
                ],
                &[
                    "  │   └─TableFullScan",
                    "10000.00",
                    "cop[tikv]",
                    "table:s",
                    "keep order:false, stats:pseudo",
                ],
                &[
                    "  └─HashAgg(Probe)",
                    "7992.00",
                    "root",
                    "",
                    "group by:test.t2.b, funcs:firstrow(test.t2.b)->test.t2.b",
                ],
                &["    └─TableReader", "7992.00", "root", "", "data:HashAgg"],
                &[
                    "      └─HashAgg",
                    "7992.00",
                    "cop[tikv]",
                    "",
                    "group by:test.t2.b, ",
                ],
                &[
                    "        └─Selection",
                    "9990.00",
                    "cop[tikv]",
                    "",
                    "not(isnull(test.t2.b))",
                ],
                &[
                    "          └─TableFullScan",
                    "10000.00",
                    "cop[tikv]",
                    "table:t2",
                    "keep order:false, stats:pseudo",
                ],
            ],
        ),
        (
            "SELECT d.* FROM (SELECT s1.id, s2.c FROM sbtest1 s1 JOIN sbtest1 s2 ON s1.id = s2.id) d",
            &[
                &[
                    "MergeJoin_11",
                    "12500.00",
                    "root",
                    "",
                    "inner join, left key:test.sbtest1.id, right key:test.sbtest1.id",
                ],
                &[
                    "├─TableReader_33(Build)",
                    "10000.00",
                    "root",
                    "",
                    "data:TableFullScan_32",
                ],
                &[
                    "│ └─TableFullScan_32",
                    "10000.00",
                    "cop[tikv]",
                    "table:s2",
                    "keep order:true, stats:pseudo",
                ],
                &[
                    "└─TableReader_31(Probe)",
                    "10000.00",
                    "root",
                    "",
                    "data:TableFullScan_30",
                ],
                &[
                    "  └─TableFullScan_30",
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
            "SELECT * FROM (SELECT GROUP_CONCAT(c ORDER BY c) g FROM sbtest1) d",
            &[
                &[
                    "HashAgg_6",
                    "1.00",
                    "root",
                    "",
                    "funcs:group_concat(test.sbtest1.c order by test.sbtest1.c separator \",\")->Column#3",
                ],
                &[
                    "└─TableReader_12",
                    "10000.00",
                    "root",
                    "",
                    "data:TableFullScan_11",
                ],
                &[
                    "  └─TableFullScan_11",
                    "10000.00",
                    "cop[tikv]",
                    "table:sbtest1",
                    "keep order:false, stats:pseudo",
                ],
            ],
            &[
                &[
                    "HashAgg",
                    "1.00",
                    "root",
                    "",
                    "funcs:group_concat(test.sbtest1.c order by test.sbtest1.c separator \",\")->Column#3",
                ],
                &[
                    "└─TableReader",
                    "10000.00",
                    "root",
                    "",
                    "data:TableFullScan",
                ],
                &[
                    "  └─TableFullScan",
                    "10000.00",
                    "cop[tikv]",
                    "table:sbtest1",
                    "keep order:false, stats:pseudo",
                ],
            ],
        ),
        (
            "SELECT COUNT(*) FROM (SELECT a, SUM(b) s FROM t2 GROUP BY a) d",
            &[
                &["HashAgg_7", "1.00", "root", "", "funcs:count(1)->Column#5"],
                &[
                    "└─HashAgg_16",
                    "8000.00",
                    "root",
                    "",
                    "group by:test.t2.a, funcs:count(Column#8)->Column#7",
                ],
                &[
                    "  └─IndexReader_17",
                    "8000.00",
                    "root",
                    "",
                    "index:HashAgg_9",
                ],
                &[
                    "    └─HashAgg_9",
                    "8000.00",
                    "cop[tikv]",
                    "",
                    "group by:test.t2.a, funcs:count(1)->Column#8",
                ],
                &[
                    "      └─IndexFullScan_15",
                    "10000.00",
                    "cop[tikv]",
                    "table:t2, index:idx_a(a)",
                    "keep order:false, stats:pseudo",
                ],
            ],
            &[
                &["HashAgg", "1.00", "root", "", "funcs:count(1)->Column#5"],
                &[
                    "└─HashAgg",
                    "8000.00",
                    "root",
                    "",
                    "group by:test.t2.a, funcs:count(Column#8)->Column#7",
                ],
                &["  └─IndexReader", "8000.00", "root", "", "index:HashAgg"],
                &[
                    "    └─HashAgg",
                    "8000.00",
                    "cop[tikv]",
                    "",
                    "group by:test.t2.a, funcs:count(1)->Column#8",
                ],
                &[
                    "      └─IndexFullScan",
                    "10000.00",
                    "cop[tikv]",
                    "table:t2, index:idx_a(a)",
                    "keep order:false, stats:pseudo",
                ],
            ],
        ),
    ];
    for (sql, want, want_brief) in cases {
        for (explain, want) in [("EXPLAIN", want), ("EXPLAIN FORMAT = 'brief'", want_brief)] {
            let stmt = format!("{explain} {sql}");
            assert_eq!(explain_rows(&mut s, &stmt), texts(want), "{stmt}");
        }
    }
}
