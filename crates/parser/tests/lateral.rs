//! LATERAL derived tables: the cases of Go v8.5.8 `pkg/parser/lateral_test.go`
//! (`TestLateralParsing`). Each statement parses, restores with the LATERAL keyword and the
//! column alias list, and the restored text parses again with the same flags.

use tidb_parser::ast::{ResultSetNode, Stmt, TableSource};
use tidb_parser::{ParseOptions, parse};

fn parse_select(sql: &str) -> Result<Stmt, String> {
    let mut out = parse(sql, &ParseOptions::default()).map_err(|e| format!("{e:?}"))?;
    assert_eq!(out.stmts.len(), 1, "{sql}");
    Ok(out.stmts.remove(0))
}

/// Port of `findLateralTableSource`: the first LATERAL TableSource, depth first.
fn find_lateral(node: &ResultSetNode) -> Option<&TableSource> {
    match node {
        ResultSetNode::TableSource(ts) => {
            if ts.lateral {
                Some(ts)
            } else {
                find_lateral(&ts.source)
            }
        }
        ResultSetNode::Join(j) => j
            .left
            .as_ref()
            .and_then(find_lateral)
            .or_else(|| j.right.as_ref().and_then(find_lateral)),
        _ => None,
    }
}

fn lateral_of(stmt: &Stmt) -> Option<&TableSource> {
    let Stmt::Select(sel) = stmt else {
        panic!("not a SELECT: {stmt:?}")
    };
    let refs = &sel.from.as_ref().expect("FROM clause").table_refs;
    refs.left
        .as_ref()
        .and_then(find_lateral)
        .or_else(|| refs.right.as_ref().and_then(find_lateral))
}

#[test]
fn lateral_parsing() {
    // (sql, expect_error, check_lateral, column_names)
    let cases: &[(&str, bool, bool, &[&str])] = &[
        (
            "SELECT * FROM t1, LATERAL (SELECT t1.a) AS dt",
            false,
            true,
            &[],
        ),
        (
            "SELECT * FROM t1 LEFT JOIN LATERAL (SELECT t1.b) AS dt ON true",
            false,
            true,
            &[],
        ),
        (
            "SELECT * FROM t1 CROSS JOIN LATERAL (SELECT t1.c) AS dt",
            false,
            true,
            &[],
        ),
        (
            "SELECT * FROM t1 RIGHT JOIN LATERAL (SELECT t1.d) AS dt ON true",
            false,
            true,
            &[],
        ),
        (
            "SELECT * FROM t1 JOIN LATERAL (SELECT t1.e) AS dt ON true",
            false,
            true,
            &[],
        ),
        (
            "SELECT * FROM t1, LATERAL (SELECT t1.a, COUNT(*) FROM t2 WHERE t2.x = t1.x GROUP BY t1.a) AS dt",
            false,
            true,
            &[],
        ),
        (
            "SELECT * FROM t1, LATERAL (SELECT * FROM (SELECT t1.a) AS inner_dt) AS dt",
            false,
            true,
            &[],
        ),
        (
            "SELECT * FROM t1, LATERAL (SELECT t1.a) AS dt1, LATERAL (SELECT t1.b) AS dt2",
            false,
            true,
            &[],
        ),
        (
            "SELECT * FROM t1, (SELECT a FROM t2) AS dt",
            false,
            false,
            &[],
        ),
        (
            "SELECT * FROM t1, LATERAL (SELECT * FROM t2 WHERE t2.x = t1.x) AS dt WHERE dt.y > 10",
            false,
            true,
            &[],
        ),
        (
            "SELECT * FROM t1, LATERAL (SELECT t1.a, t1.b) AS dt(c1, c2)",
            false,
            true,
            &["c1", "c2"],
        ),
        (
            "SELECT * FROM t1, LATERAL (SELECT t1.a) dt(col1)",
            false,
            true,
            &["col1"],
        ),
        (
            "SELECT * FROM t1 LEFT JOIN LATERAL (SELECT t1.a, t1.b, t1.c) AS dt(x, y, z) ON true",
            false,
            true,
            &["x", "y", "z"],
        ),
        ("SELECT * FROM t1, LATERAL (SELECT t1.a)", true, false, &[]),
    ];
    for &(sql, expect_error, check_lateral, column_names) in cases {
        let parsed = parse_select(sql);
        if expect_error {
            assert!(parsed.is_err(), "expected a parse error for: {sql}");
            continue;
        }
        let stmt = parsed.unwrap_or_else(|e| panic!("failed to parse {sql}: {e}"));
        let mut restored = String::new();
        stmt.restore(&mut restored)
            .unwrap_or_else(|e| panic!("failed to restore {sql}: {e}"));
        if check_lateral {
            assert!(
                restored.contains("LATERAL"),
                "LATERAL missing in {restored}"
            );
        }
        let stmt2 = parse_select(&restored)
            .unwrap_or_else(|e| panic!("failed to parse restored {restored}: {e}"));
        for (label, s) in [("original", &stmt), ("round-trip", &stmt2)] {
            let ts = lateral_of(s);
            if check_lateral {
                let ts = ts.unwrap_or_else(|| panic!("[{label}] no LATERAL source: {sql}"));
                if !column_names.is_empty() {
                    let got: Vec<String> = ts.column_names.iter().map(|c| c.l()).collect();
                    assert_eq!(got, column_names, "[{label}] {sql}");
                }
            } else {
                assert!(ts.is_none(), "[{label}] unexpected LATERAL: {sql}");
            }
        }
    }
}

#[test]
fn lateral_restore_text() {
    let stmt = parse_select("select * from t1, lateral (select t1.a, t1.b) as dt(c1, C2)").unwrap();
    let mut restored = String::new();
    stmt.restore(&mut restored).unwrap();
    assert_eq!(
        restored,
        "SELECT * FROM (`t1`) JOIN LATERAL (SELECT `t1`.`a`,`t1`.`b`) AS `dt`(`c1`, `C2`)"
    );
}
