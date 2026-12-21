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

#[test]
fn d132_s5_binding_ddl_and_admin_parse_restore_roundtrip() {
    use tidb_parser::ast::{AdminStmtType, BindingStatusType, Stmt};

    let cases: &[(&str, &str)] = &[
        (
            "create global binding for select * from t using select /*+ use_index(t, idx) */ * from t",
            "CREATE GLOBAL BINDING FOR SELECT * FROM `t` USING SELECT /*+ USE_INDEX(`t` `idx`)*/ * FROM `t`",
        ),
        (
            "create session binding for select * from t using select * from t",
            "CREATE SESSION BINDING FOR SELECT * FROM `t` USING SELECT * FROM `t`",
        ),
        (
            "create binding using select * from t",
            "CREATE SESSION BINDING FOR SELECT * FROM `t` USING SELECT * FROM `t`",
        ),
        (
            "create global binding from history using plan digest 'abc', @p",
            "CREATE GLOBAL BINDING FROM HISTORY USING PLAN DIGEST 'abc', @`p`",
        ),
        (
            "drop global binding for select * from t",
            "DROP GLOBAL BINDING FOR SELECT * FROM `t`",
        ),
        (
            "drop session binding for select * from t using select * from t",
            "DROP SESSION BINDING FOR SELECT * FROM `t` USING SELECT * FROM `t`",
        ),
        (
            "drop global binding for sql digest 'd1', @d2",
            "DROP GLOBAL BINDING FOR SQL DIGEST 'd1', @`d2`",
        ),
        (
            "set binding enabled for select * from t",
            "SET BINDING ENABLED FOR SELECT * FROM `t`",
        ),
        (
            "set binding disabled for select * from t using select * from t",
            "SET BINDING DISABLED FOR SELECT * FROM `t` USING SELECT * FROM `t`",
        ),
        (
            "set binding disabled for sql digest 'deadbeef'",
            "SET BINDING DISABLED FOR SQL DIGEST 'deadbeef'",
        ),
        ("admin flush bindings", "ADMIN FLUSH BINDINGS"),
        ("admin capture bindings", "ADMIN CAPTURE BINDINGS"),
        ("admin evolve bindings", "ADMIN EVOLVE BINDINGS"),
        ("admin reload bindings", "ADMIN RELOAD BINDINGS"),
    ];

    for (sql, want_restore) in cases {
        let stmt = parse_one(sql);
        assert!(
            !matches!(stmt, Stmt::Unported(_)),
            "expected typed AST for `{sql}`, got {stmt:?}"
        );
        let mut out = String::new();
        stmt.restore(&mut out)
            .unwrap_or_else(|e| panic!("restore `{sql}` failed: {e}"));
        assert_eq!(out, *want_restore, "restore mismatch for `{sql}`");
        let reparsed = parse_one(&out);
        let mut out2 = String::new();
        reparsed.restore(&mut out2).unwrap();
        assert_eq!(out2, out, "round-trip mismatch for `{sql}`");
    }

    // Spot-check typed fields on each binding statement family and ADMIN binding ops.
    let Stmt::CreateBinding(cb) = parse_one("create binding using select 1") else {
        panic!("expected CreateBinding");
    };
    assert!(!cb.global_scope);
    assert!(cb.origin_node.is_none());
    assert!(cb.effective_origin().is_some());
    assert_eq!(cb.effective_origin_text(), "select 1");

    let Stmt::DropBinding(db) = parse_one("drop global binding for sql digest 'd1', @v1") else {
        panic!("expected DropBinding");
    };
    assert!(db.global_scope);
    assert_eq!(db.sql_digests.len(), 2);
    assert_eq!(db.sql_digests[0].string_lit, "d1");
    assert_eq!(db.sql_digests[1].user_var.as_ref().unwrap().name, "v1");

    let Stmt::SetBinding(sb) = parse_one("set binding disabled for sql digest 'deadbeef'") else {
        panic!("expected SetBinding");
    };
    assert_eq!(sb.binding_status_type, BindingStatusType::Disabled);
    assert_eq!(sb.sql_digest, "deadbeef");

    for (sql, want_tp) in [
        ("admin flush bindings", AdminStmtType::AdminFlushBindings),
        (
            "admin capture bindings",
            AdminStmtType::AdminCaptureBindings,
        ),
        ("admin evolve bindings", AdminStmtType::AdminEvolveBindings),
        ("admin reload bindings", AdminStmtType::AdminReloadBindings),
    ] {
        let Stmt::Admin(a) = parse_one(sql) else {
            panic!("expected AdminStmt for `{sql}`");
        };
        assert_eq!(a.tp, want_tp, "wrong AdminStmtType for `{sql}`");
    }
}
