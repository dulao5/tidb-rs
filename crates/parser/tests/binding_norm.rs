//! Unit tests for SQL-binding normalization (`NormalizeDigestForBinding`), binding AST
//! restore (`RestoreWithDefaultDB`, `RestoreWithoutDB`), and table-name collection.

use tidb_parser::{
    ParseOptions, collect_table_names, normalize_digest_for_binding, normalize_for_binding,
    normalize_stmt_for_binding, parse,
};

fn parse_one(sql: &str) -> tidb_parser::ast::Stmt {
    let mut out = parse(sql, &ParseOptions::default())
        .unwrap_or_else(|e| panic!("failed to parse `{sql}`: {e}"));
    assert_eq!(out.stmts.len(), 1, "expected 1 stmt for `{sql}`");
    out.stmts.pop().unwrap()
}

#[test]
fn normalize_digest_for_binding_in_list_and_row_list() {
    let (n1, d1) = normalize_digest_for_binding("SELECT * FROM `test`.`t` WHERE `a` IN (1)");
    let (n2, d2) = normalize_digest_for_binding("SELECT * FROM `test`.`t` WHERE `a` IN (1, 2, 3)");
    assert_eq!(n1, "select * from `test` . `t` where `a` in ( ... )");
    assert_eq!(n1, n2);
    assert_eq!(d1, d2);

    let (nr1, dr1) =
        normalize_digest_for_binding("SELECT * FROM `test`.`t` WHERE (`a`, `b`) IN (ROW(1, 2))");
    let (nr2, dr2) = normalize_digest_for_binding(
        "SELECT * FROM `test`.`t` WHERE (`a`, `b`) IN (ROW(1, 2), ROW(3, 4))",
    );
    assert_eq!(
        nr1,
        "select * from `test` . `t` where ( `a` , `b` ) in ( ... )"
    );
    assert_eq!(nr1, nr2);
    assert_eq!(dr1, dr2);

    // Hints stripped when keep_hint = false, preserved when keep_hint = true.
    let stripped = normalize_for_binding(
        "SELECT /*+ USE_INDEX(t, idx_a) */ * FROM `test`.`t` WHERE `a` IN (1)",
        false,
    );
    assert_eq!(stripped, "select * from `test` . `t` where `a` in ( ... )");
    let kept = normalize_for_binding(
        "SELECT /*+ USE_INDEX(t, idx_a) */ * FROM `test`.`t` WHERE `a` IN (1)",
        true,
    );
    assert!(kept.contains("/*+ use_index(t, idx_a) */"), "got: {kept}");
}

#[test]
fn restore_with_default_db_and_without_db_handles_cte_strings_binary_ops_and_hints() {
    // 1. Default DB qualifies unqualified table, skips charset prefix on string literal,
    //    adds spaces around binary ops (preventing `a - -1` -> `a--1`), and skips hints.
    let stmt =
        parse_one("SELECT /*+ USE_INDEX(t, idx_a) */ * FROM t WHERE s = 'hello' AND a - -1 = 2");
    let with_db = stmt.restore_with_default_db("test").unwrap();
    assert!(with_db.contains("`test`.`t`"), "got: {with_db}");
    assert!(!with_db.contains("_utf8mb4"), "got: {with_db}");
    assert!(!with_db.contains("--"), "got: {with_db}");

    let without_db = stmt.restore_without_db().unwrap();
    assert!(!without_db.contains("`test`."), "got: {without_db}");
    assert!(without_db.contains("`t`"), "got: {without_db}");

    // 2. CTE names must NOT be prefixed with default_db.
    let cte_stmt = parse_one("WITH c AS (SELECT * FROM t) SELECT * FROM c");
    let cte_with_db = cte_stmt.restore_with_default_db("mydb").unwrap();
    assert!(cte_with_db.contains("`mydb`.`t`"), "got: {cte_with_db}");
    assert!(
        !cte_with_db.contains("`mydb`.`c`"),
        "CTE name must not get default_db prefix: {cte_with_db}"
    );
}

#[test]
fn normalize_stmt_for_binding_matches_qualified_unqualified_explain_and_wildcard() {
    let unqualified = parse_one("SELECT * FROM t WHERE a = 99");
    let qualified = parse_one("SELECT * FROM test.t WHERE a = 1");
    let explain = parse_one("EXPLAIN SELECT * FROM t WHERE a = 7");
    let other_db = parse_one("SELECT * FROM t WHERE a = 99");

    let (nu, du) = normalize_stmt_for_binding(&unqualified, "test", false).unwrap();
    let (nq, dq) = normalize_stmt_for_binding(&qualified, "", false).unwrap();
    let (ne, de) = normalize_stmt_for_binding(&explain, "test", false).unwrap();
    let (_, d_other) = normalize_stmt_for_binding(&other_db, "other_db", false).unwrap();

    assert_eq!(nu, "select * from `test` . `t` where `a` = ?");
    assert_eq!(nu, nq);
    assert_eq!(du, dq);
    assert_eq!(ne, nu);
    assert_eq!(de, du);
    assert_ne!(du, d_other);

    // Fuzzy digest strips schema name so `test.t`, `t`, and `*`.`t` share one fuzzy digest.
    let wildcard_bind = parse_one("SELECT /*+ USE_INDEX(t, idx_a) */ * FROM `*`.`t` WHERE a = 1");
    let (_, fu) = normalize_stmt_for_binding(&unqualified, "test", true).unwrap();
    let (_, fq) = normalize_stmt_for_binding(&qualified, "", true).unwrap();
    let (_, fw) = normalize_stmt_for_binding(&wildcard_bind, "", true).unwrap();
    assert_eq!(fu, fq);
    assert_eq!(fu, fw);
    assert_eq!(
        collect_table_names(&wildcard_bind),
        vec![("*".to_owned(), "t".to_owned())]
    );
    assert_eq!(
        collect_table_names(&unqualified),
        vec![(String::new(), "t".to_owned())]
    );
    assert_eq!(
        collect_table_names(&qualified),
        vec![("test".to_owned(), "t".to_owned())]
    );

    // EXPLAIN SetOpr matches SetOpr.
    let union_stmt = parse_one("SELECT * FROM t1 UNION SELECT * FROM t2");
    let explain_union = parse_one("EXPLAIN SELECT * FROM t1 UNION SELECT * FROM t2");
    let (_, d_union) = normalize_stmt_for_binding(&union_stmt, "test", false).unwrap();
    let (_, d_ex_union) = normalize_stmt_for_binding(&explain_union, "test", false).unwrap();
    assert_eq!(d_union, d_ex_union);

    // Non-DML statements return None.
    assert!(normalize_stmt_for_binding(&parse_one("SHOW TABLES"), "test", false).is_none());
    assert!(normalize_stmt_for_binding(&parse_one("USE test"), "test", false).is_none());
}
