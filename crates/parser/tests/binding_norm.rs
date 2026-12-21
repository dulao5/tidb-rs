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

/// Regression test for `#1407` B2: `restore_with_default_db` mirrors Go's
/// `util/parser.RestoreWithDefaultDB` (`defaultRestoreFlag`, which omits
/// `RestoreKeyWordUppercase`), so hint names, function/aggregate/window names,
/// `not`, and `for update`/`for share` lock clauses keep their Go case byte-for-byte
/// across 39 `CREATE BINDING` statement forms.
#[test]
fn d132_s5_bind_sql_restore_matches_go_39_forms() {
    let cases: &[(&str, &str, &str)] = &[
        // 1. Exact mixed-case hint + aggregate + scalar func + CAST example from #1407 review.
        (
            "bt",
            "select /*+ Use_Index(t, ia) HASH_AGG() */ a, Count(*), SUM(b), IfNull(a,'x'), CAST(a as char) from t where b > 10 group by a",
            "SELECT /*+ Use_Index(`t` `ia`) HASH_AGG()*/ `a`,Count(1),SUM(`b`),IfNull(`a`, 'x'),CAST(`a` AS CHAR) FROM `bt`.`t` WHERE `b` > 10 GROUP BY `a`",
        ),
        // 2. Lower-case use_index hint and simple equality predicate.
        (
            "bt",
            "select /*+ use_index(t, ia) */ * from t where a = 1",
            "SELECT /*+ use_index(`t` `ia`)*/ * FROM `bt`.`t` WHERE `a` = 1",
        ),
        // 3. Lower-case force_index + ignore_index hints.
        (
            "bt",
            "select /*+ force_index(t, ia) ignore_index(t, ib) */ a from t where a = 1",
            "SELECT /*+ force_index(`t` `ia`) ignore_index(`t` `ib`)*/ `a` FROM `bt`.`t` WHERE `a` = 1",
        ),
        // 4. IN list with multiple literals.
        (
            "bt",
            "select /*+ use_index(t, ia) */ a from t where a in (1, 2, 3)",
            "SELECT /*+ use_index(`t` `ia`)*/ `a` FROM `bt`.`t` WHERE `a` IN (1,2,3)",
        ),
        // 5. Row IN list.
        (
            "bt",
            "select /*+ use_index(t, ia) */ * from t where (a, b) in ((1, 2), (3, 4))",
            "SELECT /*+ use_index(`t` `ia`)*/ * FROM `bt`.`t` WHERE ROW(`a`,`b`) IN (ROW(1,2),ROW(3,4))",
        ),
        // 6. Inner join with lower-case hash_join hint.
        (
            "bt",
            "select /*+ hash_join(t1, t2) */ t1.a from t1 join t2 on t1.a = t2.a",
            "SELECT /*+ hash_join(`t1`, `t2`)*/ `t1`.`a` FROM `bt`.`t1` JOIN `bt`.`t2` ON `t1`.`a` = `t2`.`a`",
        ),
        // 7. Left join with mixed-case Inl_Join + Merge_Join hints.
        (
            "bt",
            "select /*+ Inl_Join(t2) */ t1.a, t2.b from t1 left join t2 on t1.a = t2.a",
            "SELECT /*+ Inl_Join(`t2`)*/ `t1`.`a`,`t2`.`b` FROM `bt`.`t1` LEFT JOIN `bt`.`t2` ON `t1`.`a` = `t2`.`a`",
        ),
        // 8. Scalar subquery in SELECT list.
        (
            "bt",
            "select (select /*+ stream_agg() */ max(b) from t2 where t2.a = t1.a) from t1",
            "SELECT (SELECT /*+ stream_agg()*/ max(`b`) FROM `bt`.`t2` WHERE `t2`.`a` = `t1`.`a`) FROM `bt`.`t1`",
        ),
        // 9. IN subquery.
        (
            "bt",
            "select /*+ semi_join_rewrite() */ a from t1 where a in (select a from t2 where b = 1)",
            "SELECT /*+ semi_join_rewrite()*/ `a` FROM `bt`.`t1` WHERE `a` IN (SELECT `a` FROM `bt`.`t2` WHERE `b` = 1)",
        ),
        // 10. EXISTS subquery.
        (
            "bt",
            "select a from t1 where exists (select /*+ use_index(t2, ia) */ 1 from t2 where t2.a = t1.a)",
            "SELECT `a` FROM `bt`.`t1` WHERE EXISTS (SELECT /*+ use_index(`t2` `ia`)*/ 1 FROM `bt`.`t2` WHERE `t2`.`a` = `t1`.`a`)",
        ),
        // 11. Derived table with alias.
        (
            "bt",
            "select d.a from (select /*+ hash_agg() */ a, sum(b) as sb from t group by a) as d where d.sb > 5",
            "SELECT `d`.`a` FROM (SELECT /*+ hash_agg()*/ `a`,sum(`b`) AS `sb` FROM `bt`.`t` GROUP BY `a`) AS `d` WHERE `d`.`sb` > 5",
        ),
        // 12. CTE (CTE name must NOT get default_db prefix).
        (
            "bt",
            "with c as (select /*+ use_index(t, ia) */ a from t where b = 1) select a from c",
            "WITH `c` AS (SELECT /*+ use_index(`t` `ia`)*/ `a` FROM `bt`.`t` WHERE `b` = 1) SELECT `a` FROM `c`",
        ),
        // 13. UNION and UNION ALL.
        (
            "bt",
            "select /*+ use_index(t1, ia) */ a from t1 union all select /*+ use_index(t2, ia) */ a from t2",
            "SELECT /*+ use_index(`t1` `ia`)*/ `a` FROM `bt`.`t1` UNION ALL SELECT /*+ use_index(`t2` `ia`)*/ `a` FROM `bt`.`t2`",
        ),
        // 14. Cross-DB wildcard `*.t`.
        (
            "bt",
            "select /*+ use_index(t, ia) */ * from `*`.t where a = 1",
            "SELECT /*+ use_index(`t` `ia`)*/ * FROM `*`.`t` WHERE `a` = 1",
        ),
        // 15. Explicit schema (must preserve explicit schema instead of default_db).
        (
            "mysql",
            "select /*+ use_index(t, ia) */ * from bt.t where a = 1",
            "SELECT /*+ use_index(`t` `ia`)*/ * FROM `bt`.`t` WHERE `a` = 1",
        ),
        // 16. Param markers `?`.
        (
            "bt",
            "select /*+ use_index(t, ia) */ * from t where a = ? and b > ?",
            "SELECT /*+ use_index(`t` `ia`)*/ * FROM `bt`.`t` WHERE `a` = ? AND `b` > ?",
        ),
        // 17. Table and column aliases.
        (
            "bt",
            "select /*+ use_index(x, ia) */ x.a as col_a from t as x where x.b = 1",
            "SELECT /*+ use_index(`x` `ia`)*/ `x`.`a` AS `col_a` FROM `bt`.`t` AS `x` WHERE `x`.`b` = 1",
        ),
        // 18. ORDER BY + LIMIT OFFSET.
        (
            "bt",
            "select /*+ use_index(t, ia) */ a, b from t where a > 0 order by b desc, a asc limit 10 offset 5",
            "SELECT /*+ use_index(`t` `ia`)*/ `a`,`b` FROM `bt`.`t` WHERE `a` > 0 ORDER BY `b` DESC,`a` LIMIT 5,10",
        ),
        // 19. COLLATE expression.
        (
            "bt",
            "select a from t where s = 'abc' collate utf8mb4_bin",
            "SELECT `a` FROM `bt`.`t` WHERE `s` = 'abc' COLLATE utf8mb4_bin",
        ),
        // 20. Query-block `@sel_1` hint + `qb_name`.
        (
            "bt",
            "select /*+ qb_name(main) use_index(@main t, ia) */ a from t where a = 1",
            "SELECT /*+ qb_name(`main`) use_index(@`main` `t` `ia`)*/ `a` FROM `bt`.`t` WHERE `a` = 1",
        ),
        // 21. SET_VAR hint (lower-case hint name).
        (
            "bt",
            "select /*+ set_var(max_execution_time=1000) */ * from t where a = 1",
            "SELECT /*+ set_var(max_execution_time = '1000')*/ * FROM `bt`.`t` WHERE `a` = 1",
        ),
        // 22. Unary NOT (Go opcode.Not literal is lowercase `"not "`).
        (
            "bt",
            "select * from t where not a = 1",
            "SELECT * FROM `bt`.`t` WHERE not `a` = 1",
        ),
        // 23. SELECT ... FOR UPDATE (Go writes lowercase `for update`).
        (
            "bt",
            "select /*+ use_index(t, ia) */ * from t where a = 1 for update",
            "SELECT /*+ use_index(`t` `ia`)*/ * FROM `bt`.`t` WHERE `a` = 1 for update",
        ),
        // 24. SELECT ... FOR UPDATE OF t NOWAIT.
        (
            "bt",
            "select * from t where a = 1 for update of t nowait",
            "SELECT * FROM `bt`.`t` WHERE `a` = 1 for update OF `bt`.`t` nowait",
        ),
        // 25. SELECT ... FOR UPDATE WAIT 5.
        (
            "bt",
            "select * from t where a = 1 for update wait 5",
            "SELECT * FROM `bt`.`t` WHERE `a` = 1 for update wait 5",
        ),
        // 26. SELECT ... FOR SHARE SKIP LOCKED.
        (
            "bt",
            "select * from t where a = 1 for share skip locked",
            "SELECT * FROM `bt`.`t` WHERE `a` = 1 for share skip locked",
        ),
        // 27. SELECT ... LOCK IN SHARE MODE (normalizes to `for share` in Go).
        (
            "bt",
            "select * from t where a = 1 lock in share mode",
            "SELECT * FROM `bt`.`t` WHERE `a` = 1 for share",
        ),
        // 28. Window function preserving original mixed case.
        (
            "bt",
            "select a, Row_Number() over (partition by a order by b) as rn from t",
            "SELECT `a`,Row_Number() OVER (PARTITION BY `a` ORDER BY `b`) AS `rn` FROM `bt`.`t`",
        ),
        // 29. Mixed-case aggregate functions (`Count`, `Sum`, `Avg`, `Min`, `Max`, `Group_Concat`).
        (
            "bt",
            "select Count(distinct a), Avg(b), Min(a), Max(b), Group_Concat(a order by b separator ',') from t",
            "SELECT Count(DISTINCT `a`),Avg(`b`),Min(`a`),Max(`b`),Group_Concat(`a` ORDER BY `b` SEPARATOR ',') FROM `bt`.`t`",
        ),
        // 30. CASE WHEN / BETWEEN / LIKE / REGEXP / IS NULL / IS TRUE.
        (
            "bt",
            "select case when a between 1 and 5 then 'lo' else 'hi' end from t where s like 'a%' and s regexp '^[a-z]' and b is not null and a is true",
            "SELECT CASE WHEN `a` BETWEEN 1 AND 5 THEN 'lo' ELSE 'hi' END FROM `bt`.`t` WHERE `s` LIKE 'a%' AND `s` REGEXP '^[a-z]' AND `b` IS NOT NULL AND `a` IS TRUE",
        ),
        // 31. Special SQL syntax functions preserving as-typed case (`Extract`, `Trim`, `Date_Add`).
        (
            "bt",
            "select Extract(year from d), Trim(leading 'x' from s), Date_Add(d, interval 1 day) from t",
            "SELECT Extract(YEAR FROM `d`),Trim(LEADING 'x' FROM `s`),Date_Add(`d`, INTERVAL 1 DAY) FROM `bt`.`t`",
        ),
        // 32. `read_from_storage` hint preserving both hint name and storage engine case.
        (
            "bt",
            "select /*+ read_from_storage(tikv[t]) */ * from t where a = 1",
            "SELECT /*+ read_from_storage(tikv[`t`])*/ * FROM `bt`.`t` WHERE `a` = 1",
        ),
        // 33. `query_type` hint preserving hint name and value case.
        (
            "bt",
            "select /*+ query_type(oltp) */ * from t where a = 1",
            "SELECT /*+ query_type(oltp)*/ * FROM `bt`.`t` WHERE `a` = 1",
        ),
        // 34. `leading` join-order hint.
        (
            "bt",
            "select /*+ leading(t2, t1) */ t1.a from t1 join t2 on t1.a = t2.a",
            "SELECT /*+ leading(`t2`, `t1`)*/ `t1`.`a` FROM `bt`.`t1` JOIN `bt`.`t2` ON `t1`.`a` = `t2`.`a`",
        ),
        // 35. `use_toja` + `memory_quota` + `max_execution_time` hints.
        (
            "bt",
            "select /*+ use_toja(true) memory_quota(64 MB) max_execution_time(2000) */ * from t",
            "SELECT /*+ use_toja(TRUE) memory_quota(64 MB) max_execution_time(2000)*/ * FROM `bt`.`t`",
        ),
        // 36. `nth_plan` + `ignore_plan_cache` hints.
        (
            "bt",
            "select /*+ nth_plan(2) ignore_plan_cache() */ * from t where a = 1",
            "SELECT /*+ nth_plan(2) ignore_plan_cache()*/ * FROM `bt`.`t` WHERE `a` = 1",
        ),
        // 37. `time_range` + `resource_group` hints.
        (
            "bt",
            "select /*+ time_range('2020-01-01 00:00:00', '2020-01-02 00:00:00') resource_group(rg1) */ * from t",
            "SELECT /*+ time_range('2020-01-01 00:00:00', '2020-01-02 00:00:00') resource_group(`rg1`)*/ * FROM `bt`.`t`",
        ),
        // 38. Table-level `USE INDEX` syntax (distinct from optimizer comment hint).
        (
            "bt",
            "select /*+ agg_to_cop() */ count(*) from t use index (ia) where a > 1",
            "SELECT /*+ agg_to_cop()*/ count(1) FROM `bt`.`t` USE INDEX (`ia`) WHERE `a` > 1",
        ),
        // 39. Spaces around binary ops (`a - -1`) + string literal without charset prefix + mixed-case `Lower`/`Upper`.
        (
            "bt",
            "select /*+ stream_agg() */ Lower(s), Upper(s) from t where a - -1 = 2 and s = 'hi'",
            "SELECT /*+ stream_agg()*/ Lower(`s`),Upper(`s`) FROM `bt`.`t` WHERE `a` - -1 = 2 AND `s` = 'hi'",
        ),
    ];
    assert_eq!(cases.len(), 39);
    for (idx, (db, sql, want)) in cases.iter().enumerate() {
        let stmt = parse_one(sql);
        let got = stmt
            .restore_with_default_db(db)
            .unwrap_or_else(|e| panic!("case #{}: restore `{sql}` failed: {e}", idx + 1));
        assert_eq!(
            got,
            *want,
            "case #{} bind_sql mismatch for `{sql}`",
            idx + 1
        );
    }

    // Confirm DefaultRestoreFlags (`Stmt::restore`) still upper-cases hint & function names.
    let mixed = parse_one(
        "select /*+ Use_Index(t, ia) HASH_AGG() */ a, Count(*), IfNull(a,'x') from t where not b > 10 for update",
    );
    let mut default_out = String::new();
    mixed.restore(&mut default_out).unwrap();
    assert!(
        default_out.contains("USE_INDEX(`t` `ia`)")
            && default_out.contains("COUNT(1)")
            && default_out.contains("IFNULL(`a`, _UTF8MB4'x')")
            && default_out.contains("NOT `b`>10")
            && default_out.ends_with(" FOR UPDATE"),
        "DefaultRestoreFlags must still upper-case keywords: {default_out}"
    );
}
