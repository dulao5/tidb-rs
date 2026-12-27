//! Queries over values: set operations, common table expressions, null-aware anti joins, functions.

use tidb_base::mysql;
use tidb_parser::auth::{RoleIdentity, UserIdentity};

use crate::client::{Client, Param, Reply, Setup};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn set_operations() {
    let mut c = Client::new().await;
    let cases: &[(&str, &[&str])] = &[
        // DISTINCT overrides the ALL to its left.
        (
            "SELECT 1 AS a UNION ALL SELECT 1 UNION SELECT 2 UNION ALL SELECT 1 ORDER BY a",
            &["1", "1", "2"],
        ),
        // NULL equals NULL.
        (
            "SELECT a FROM (SELECT 1 AS a UNION ALL SELECT 2 UNION ALL SELECT NULL) l \
             INTERSECT SELECT a FROM (SELECT 2 AS a UNION ALL SELECT NULL UNION ALL SELECT 3) r \
             ORDER BY a",
            &["NULL", "2"],
        ),
        (
            "SELECT a FROM (SELECT 1 AS a UNION ALL SELECT 2 UNION ALL SELECT 1 UNION ALL \
             SELECT NULL) l EXCEPT SELECT a FROM (SELECT 2 AS a UNION ALL SELECT 3) r ORDER BY a",
            &["NULL", "1"],
        ),
        // INTERSECT binds tighter than UNION.
        (
            "SELECT 1 AS a UNION SELECT 2 INTERSECT SELECT 3 ORDER BY a",
            &["1"],
        ),
        // A number and a string: sorted as strings.
        (
            "SELECT 1 AS a UNION ALL SELECT '2' UNION ALL SELECT 10 ORDER BY a LIMIT 2",
            &["1", "10"],
        ),
        (
            "(SELECT a FROM (SELECT 3 AS a UNION ALL SELECT 1 UNION ALL SELECT 2) x \
             ORDER BY a LIMIT 1) UNION ALL \
             (SELECT a FROM (SELECT 9 AS a UNION ALL SELECT 7) y ORDER BY a DESC LIMIT 1) \
             ORDER BY a",
            &["1", "9"],
        ),
        (
            "SELECT u.a FROM (SELECT 1 AS a, 'x' AS b UNION ALL SELECT 5, 'y' UNION ALL \
             SELECT 2, 'z') u WHERE u.a >= 2 ORDER BY u.a",
            &["2", "5"],
        ),
        (
            "SELECT t.a FROM (SELECT 1 AS a UNION ALL SELECT 2 UNION ALL SELECT 3) t \
             WHERE t.a IN (SELECT 1 UNION SELECT 3) ORDER BY t.a",
            &["1", "3"],
        ),
    ];
    for (sql, want) in cases {
        let rows = c.rows(sql).await.concat();
        assert_eq!(rows, *want, "{sql}");
    }

    let p = c
        .prepare("SELECT ? AS a UNION ALL SELECT ? ORDER BY a")
        .await
        .unwrap();
    assert_eq!((p.params, p.columns.len()), (2, 1));
    let r = c
        .execute(p.id, &[Param::Int(20), Param::Int(10)])
        .await
        .unwrap();
    assert_eq!(r.text(), [["10"], ["20"]]);
}

/// `NOT IN` and `!= ALL` with NULL on either side, as a condition and as a value.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn null_aware_anti_joins() {
    let mut c = Client::new().await;
    // `MAX(n)` is a column that may be NULL and that the planner cannot fold.
    const SEMI: &str = "Null-aware anti semi join";
    const OUTER: &str = "Null-aware anti left outer semi join";
    const NULL: &str = "CAST(NULL AS SIGNED)";
    let one = |left: &str, right: &str, value: bool| {
        if value {
            format!("SELECT x.a NOT IN (SELECT y.a FROM {right}) FROM (SELECT {left} AS a) x")
        } else {
            format!(
                "SELECT x.a FROM (SELECT {left} AS a) x WHERE x.a NOT IN (SELECT y.a FROM {right})"
            )
        }
    };
    let row = |a: &str| format!("(SELECT {a} AS a) y");
    let none = "(SELECT MAX(1) AS a) y WHERE 0".to_owned();
    let cases: Vec<(String, &[&[&str]], &str)> = vec![
        (one("MAX(1)", &row(NULL), false), &[], SEMI),
        (one("MAX(1)", &row("MAX(2)"), false), &[&["1"]], SEMI),
        (one(NULL, &none, false), &[&["NULL"]], SEMI),
        (one("MAX(1)", &row(NULL), true), &[&["NULL"]], OUTER),
        (one("MAX(1)", &row("MAX(1)"), true), &[&["0"]], OUTER),
        (one(NULL, &row("MAX(1)"), true), &[&["NULL"]], OUTER),
        (one(NULL, &none, true), &[&["1"]], OUTER),
        // Two columns: a difference in the first decides, whatever the NULL is.
        (
            format!(
                "SELECT (x.a, x.b) != ALL (SELECT y.a, y.b FROM (SELECT MAX(2) AS a, {NULL} AS b) \
                 y) FROM (SELECT MAX(1) AS a, MAX(1) AS b) x"
            ),
            &[&["1"]],
            OUTER,
        ),
        (
            format!(
                "SELECT (x.a, x.b) != ALL (SELECT y.a, y.b FROM (SELECT MAX(1) AS a, {NULL} AS b) \
                 y) FROM (SELECT MAX(1) AS a, MAX(1) AS b) x"
            ),
            &[&["NULL"]],
            OUTER,
        ),
        (
            format!(
                "SELECT x.a, x.b FROM (SELECT MAX(1) AS a, {NULL} AS b) x WHERE (x.a, x.b) NOT IN \
                 (SELECT y.a, y.b FROM (SELECT MAX(2) AS a, MAX(2) AS b) y)"
            ),
            &[&["1", "NULL"]],
            SEMI,
        ),
        (
            format!(
                "SELECT x.a, x.b FROM (SELECT MAX(1) AS a, {NULL} AS b) x WHERE (x.a, x.b) NOT IN \
                 (SELECT y.a, y.b FROM (SELECT MAX(1) AS a, MAX(2) AS b) y)"
            ),
            &[],
            SEMI,
        ),
    ];
    for (sql, want, join) in cases {
        assert_eq!(c.rows(&sql).await, want, "{sql}");
        let plan = c.rows(&format!("EXPLAIN FORMAT = 'brief' {sql}")).await;
        assert!(
            plan.iter()
                .any(|r| r[0].contains("HashJoin") && r[4].contains(join)),
            "{sql}: {plan:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn common_table_expressions() {
    let mut c = Client::new().await;
    // Read twice, so it is not inlined.
    assert_eq!(
        c.rows(
            "WITH c(a) AS (SELECT 1 UNION ALL SELECT 2) \
             SELECT c1.a, c2.a FROM c c1 JOIN c c2 ON c1.a = c2.a ORDER BY c1.a"
        )
        .await,
        [["1", "1"], ["2", "2"]]
    );
    for (sql, want) in [
        (
            "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 5) \
             SELECT n FROM t",
            5,
        ),
        // DISTINCT ends the cycle.
        (
            "WITH RECURSIVE t(n) AS (SELECT 1 UNION SELECT (n % 3) + 1 FROM t) \
             SELECT n FROM t ORDER BY n",
            3,
        ),
        // The LIMIT inside ends a recursion that has no other end.
        (
            "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t LIMIT 4) \
             SELECT n FROM t",
            4,
        ),
        (
            "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 10) \
             SELECT n FROM t LIMIT 3",
            3,
        ),
    ] {
        let want: Vec<String> = (1..=want).map(|n| n.to_string()).collect();
        assert_eq!(c.rows(sql).await.concat(), want, "{sql}");
    }

    let p = c
        .prepare("WITH c(a) AS (SELECT ? UNION ALL SELECT ?) SELECT a FROM c ORDER BY a")
        .await
        .unwrap();
    let r = c
        .execute(p.id, &[Param::Int(30), Param::Int(10)])
        .await
        .unwrap();
    assert_eq!(r.text(), [["10"], ["30"]]);

    c.run("SET cte_max_recursion_depth = 3").await;
    assert_eq!(
        c.fail("WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t) SELECT n FROM t")
            .await
            .brief(),
        (
            3636,
            "Recursive query aborted after 4 iterations. Try increasing @@cte_max_recursion_depth \
             to a larger value"
        )
    );
    // The depth is checked before the LIMIT.
    c.run("SET cte_max_recursion_depth = 0").await;
    assert_eq!(
        c.fail(
            "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t LIMIT 1) \
             SELECT n FROM t"
        )
        .await
        .brief(),
        (
            3636,
            "Recursive query aborted after 1 iterations. Try increasing @@cte_max_recursion_depth \
             to a larger value"
        )
    );
}

/// The rows of a CTE that exceed `tidb_mem_quota_query` go to disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_common_table_expression_spills_to_disk() {
    let mut c = Client::new().await;
    c.run("SET tidb_mem_quota_query = 1048576, cte_max_recursion_depth = 10000")
        .await;
    let sql = format!(
        "WITH RECURSIVE r(n, s) AS (SELECT 1, '{}' UNION ALL SELECT n + 1, s FROM r \
         WHERE n < 4000) SELECT COUNT(*) FROM r",
        "a".repeat(1024)
    );
    assert_eq!(c.rows(&sql).await, [["4000"]]);
    let r = c.run(&format!("EXPLAIN ANALYZE {sql}")).await;
    let disk = r.names().iter().position(|n| *n == "disk").unwrap();
    let used: Vec<&str> = r.text().iter().map(|row| row[disk]).collect();
    assert!(
        used.iter().any(|d| d.ends_with("MB")),
        "the disk that each operator used: {used:?}"
    );
}

/// The row of a CTE's definition shows the cost of the CTE in every format of EXPLAIN that has a
/// cost.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explain_shows_the_cost_of_a_common_table_expression() {
    let mut c = Client::new().await;
    const ONE: &str = "WITH RECURSIVE c AS (SELECT 1 a UNION ALL SELECT a + 1 FROM c WHERE a < 5) \
                       SELECT * FROM c";
    const TWO: &str = "WITH RECURSIVE d AS (SELECT 2 b UNION ALL SELECT b + 1 FROM d WHERE b < 4), \
                       c AS (SELECT 1 a UNION ALL SELECT b FROM c, d WHERE a < b) \
                       SELECT * FROM c, d";
    let formula = |rows: &str| format!("cpu({rows}*filters(0.01)*tidb_cpu_factor(49.9))");
    // (EXPLAIN, statement, name of the definition, its cost, its formula)
    for (explain, sql, cte, cost, formula) in [
        ("EXPLAIN FORMAT = 'verbose'", ONE, "CTE_0", "0.90", None),
        (
            "EXPLAIN FORMAT = 'cost_trace'",
            ONE,
            "CTE_0",
            "0.90",
            Some(formula("1.8")),
        ),
        (
            "EXPLAIN ANALYZE FORMAT = 'verbose'",
            ONE,
            "CTE_0",
            "0.90",
            None,
        ),
        // Computed again from the rows the CTE returned.
        (
            "EXPLAIN ANALYZE FORMAT = 'true_card_cost'",
            ONE,
            "CTE_0",
            "2.50",
            Some(formula("5")),
        ),
        (
            "EXPLAIN ANALYZE FORMAT = 'true_card_cost'",
            TWO,
            "CTE_0",
            "1.50",
            Some(formula("3")),
        ),
        (
            "EXPLAIN ANALYZE FORMAT = 'true_card_cost'",
            TWO,
            "CTE_1",
            "3.99",
            Some(formula("8")),
        ),
    ] {
        let r = c.run(&format!("{explain} {sql}")).await;
        let (names, rows) = (r.names(), r.text());
        let column = |row: &[&str], name: &str| {
            let i = names.iter().position(|n| *n == name).unwrap();
            row[i].to_owned()
        };
        let row = rows.iter().find(|row| row[0] == cte).unwrap();
        let shown_formula = formula.is_some().then(|| column(row, "costFormula"));
        let shown = (column(row, "estCost"), shown_formula);
        assert_eq!(
            shown,
            (cost.to_owned(), formula),
            "{explain} {sql}: {rows:?}"
        );
    }
}

#[tokio::test]
async fn functions() {
    let mut c = Client::new().await;
    assert_eq!(
        c.rows("SELECT nullif(3.14, 3.14), nullif(3.14, 3.15), coalesce(nullif(2, 2), 9)")
            .await,
        [["NULL", "3.14", "9"]]
    );
    for (sql, function) in [
        ("SELECT uuid_version('abc')", "uuid_version"),
        ("SELECT UUID_TIMESTAMP('abc')", "uuid_timestamp"),
        ("SELECT no_such_function()", "no_such_function"),
        // A schema makes it a stored function.
        ("SELECT test.database()", "database"),
    ] {
        let want = format!("FUNCTION test.{function} does not exist");
        assert_eq!(c.fail(sql).await.brief(), (1305, &*want), "{sql}");
        assert_eq!(c.prepare(sql).await.unwrap_err().message, want, "{sql}");
    }
    let mut c = Client::connect(Setup {
        db: "",
        ..Default::default()
    })
    .await;
    assert_eq!(
        c.fail("SELECT uuid_version('abc')").await.full(),
        (1046, "3D000", "No database selected")
    );
}

/// The value of a subquery has the coercibility of the subquery's column: it does not impose its
/// collation on the other side of a comparison as an explicit `COLLATE` does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_collation_of_a_subquery_value() {
    let mut c = Client::new().await;
    let bin = "(SELECT 'abc' COLLATE utf8mb4_bin AS a UNION ALL SELECT 'ABC') t";
    let general =
        "(SELECT 'ABC' COLLATE utf8mb4_general_ci AS b, 1 AS n UNION ALL SELECT 'ABC', 1) u";
    let unicode = "(SELECT 'ABC' COLLATE utf8mb4_unicode_ci AS b UNION ALL SELECT 'ABC') v";
    for (sql, want) in [
        (
            format!(
                "SELECT coercibility((SELECT b FROM {general} LIMIT 1)), \
                 coercibility((SELECT n FROM {general} LIMIT 1))"
            ),
            vec!["2", "5"],
        ),
        // utf8mb4_bin wins between two columns.
        (
            format!("SELECT a FROM {bin} WHERE a = (SELECT b FROM {general} LIMIT 1)"),
            vec!["ABC"],
        ),
        (
            format!("SELECT a FROM {bin} WHERE (a, 1) = (SELECT b, n FROM {general} LIMIT 1)"),
            vec!["ABC"],
        ),
        // A number does not make the result binary.
        (
            format!(
                "SELECT collation(concat(b, (SELECT n FROM {general} LIMIT 1))) FROM {unicode}"
            ),
            vec!["utf8mb4_unicode_ci", "utf8mb4_unicode_ci"],
        ),
    ] {
        assert_eq!(c.rows(&sql).await.concat(), want, "{sql}");
    }
    let sql = format!("SELECT count(*) FROM {unicode} WHERE b = (SELECT b FROM {general} LIMIT 1)");
    let want = "Illegal mix of collations (utf8mb4_unicode_ci,IMPLICIT) and \
                (utf8mb4_general_ci,IMPLICIT) for operation '='";
    for sql in [format!("EXPLAIN {sql}"), sql] {
        assert_eq!(c.fail(&sql).await.brief(), (1267, want), "{sql}");
    }
}

/// The column of a VECTOR value is a LONGBLOB without the binary flag, from `COM_QUERY` and from
/// `COM_STMT_PREPARE` alike.
#[tokio::test]
async fn the_column_of_a_vector() {
    let mut c = Client::new().await;
    for sql in [
        "SELECT CAST('[1,2,3]' AS VECTOR(3))",
        "SELECT CAST('[1,2,3]' AS VECTOR<FLOAT>(3))",
        "SELECT CAST('[1,2,3]' AS VECTOR)",
    ] {
        let r = c.run(sql).await;
        let column = &r.columns[0];
        assert_eq!(
            (column.tp, column.charset, column.length),
            (
                mysql::TypeLongBlob,
                mysql::DefaultCollationID as u16,
                mysql::MaxLongBlobWidth as u32
            ),
            "{sql}"
        );
        assert_eq!(column.flag & mysql::BinaryFlag as u16, 0, "{sql}");
        assert_eq!(c.prepare(sql).await.unwrap().columns, r.columns, "{sql}");
    }
}

/// The user and the roles are known also when no privileges are loaded.
#[tokio::test]
async fn current_user_and_role() {
    let sql = "SELECT CURRENT_USER(), USER(), CURRENT_ROLE()";
    assert_eq!(
        Client::new().await.rows(sql).await,
        [["root@%", "root@127.0.0.1", "NONE"]]
    );
    let role = |name: &str, host: &str| RoleIdentity {
        username: name.to_owned(),
        hostname: host.to_owned(),
    };
    let roles = vec![role("r_b", "%"), role("r_a", "localhost")];
    let mut c = Client::connect(Setup {
        user: UserIdentity {
            username: "bob".to_owned(),
            hostname: "localhost".to_owned(),
            auth_username: "bob".to_owned(),
            auth_hostname: "%".to_owned(),
            ..Default::default()
        },
        session: Box::new(|s| s.vars_mut().active_roles = roles),
        ..Default::default()
    })
    .await;
    assert_eq!(
        c.rows(sql).await,
        [["bob@%", "bob@localhost", "`r_a`@`localhost`,`r_b`@`%`"]]
    );
}

/// The name of a column is the text of its expression, also in a later statement of a packet and
/// after a line break.
#[tokio::test]
async fn several_statements_in_one_packet() {
    let mut c = Client::new().await;
    c.run("SET tidb_multi_statement_mode = ON").await;
    let replies = c.run_all("SELECT 1; SELECT 1+1;\nSELECT 1=1").await;
    let names: Vec<_> = replies.iter().map(Reply::names).collect();
    assert_eq!(names, [["1"], ["1+1"], ["1=1"]]);
    let rows: Vec<_> = replies.iter().map(Reply::text).collect();
    assert_eq!(rows, [[["1"]], [["2"]], [["1"]]]);
    assert_eq!(c.run("\nSELECT 1+1").await.names(), ["1+1"]);
}
