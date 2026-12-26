//! The parser reads the session's `sql_mode`; a prepared statement keeps the mode of its PREPARE.

use tidb_base::mysql::{TypeDouble, TypeFloat, TypeVarString};

use crate::client::{Client, Param};

/// The rows of one value.
async fn value(c: &mut Client, sql: &str) -> String {
    let rows = c.rows(sql).await;
    assert_eq!((rows.len(), rows[0].len()), (1, 1), "{sql}: {rows:?}");
    rows[0][0].clone()
}

#[tokio::test]
async fn each_mode_changes_how_a_query_is_parsed() {
    let mut c = Client::new().await;
    // (the mode, the query, its value without the mode, its value with the mode)
    for (mode, sql, without, with) in [
        (
            "PIPES_AS_CONCAT",
            "SELECT 'hello' || 'world'",
            "0",
            "helloworld",
        ),
        (
            "high_not_precedence",
            "SELECT NOT 1 BETWEEN -5 AND 5",
            "0",
            "1",
        ),
        ("NO_BACKSLASH_ESCAPES", r"SELECT '\n'", "\n", r"\n"),
    ] {
        c.run("SET sql_mode = DEFAULT").await;
        assert_eq!(value(&mut c, sql).await, without, "{sql}");
        c.run(&format!("SET sql_mode = '{mode}'")).await;
        assert_eq!(value(&mut c, sql).await, with, "{mode}: {sql}");
        c.run("SET @@sql_mode = DEFAULT").await;
        assert_eq!(value(&mut c, sql).await, without, "{sql}");
    }

    c.run("SET sql_mode = 'NO_BACKSLASH_ESCAPES'").await;
    assert_eq!(c.fail(r"SELECT '\'hello'").await.code, 1064);

    c.run("SET sql_mode = DEFAULT").await;
    assert_eq!(value(&mut c, r#"SELECT "x""#).await, "x");
    c.run("SET sql_mode = 'ANSI_QUOTES'").await;
    assert_eq!(
        c.fail(r#"SELECT "x""#).await.brief(),
        (1054, "Unknown column 'x' in 'field list'")
    );
    let r = c.run(r#"SELECT "c" FROM e2e WHERE "id" = 1"#).await;
    assert_eq!((r.names(), r.rows.len()), (vec!["c"], 0));

    // A space before the parenthesis: a function of the user, or the built-in function.
    c.run("SET sql_mode = DEFAULT").await;
    assert_eq!(c.fail("SELECT CAST (1 AS CHAR)").await.code, 1064);
    assert_eq!(
        c.fail("SELECT COUNT (id) FROM e2e").await.brief(),
        (1305, "FUNCTION test.count does not exist")
    );
    c.run("SET sql_mode = 'IGNORE_SPACE'").await;
    assert_eq!(value(&mut c, "SELECT CAST (1 AS CHAR)").await, "1");
    assert_eq!(value(&mut c, "SELECT COUNT (1)").await, "1");

    c.run("SET sql_mode = DEFAULT").await;
    let real = "SELECT CAST(1.25 AS REAL)";
    assert_eq!(c.run(real).await.types(), [TypeDouble]);
    c.run("SET sql_mode = 'REAL_AS_FLOAT'").await;
    assert_eq!(c.run(real).await.types(), [TypeFloat]);

    // `ANSI` is REAL_AS_FLOAT, PIPES_AS_CONCAT, ANSI_QUOTES and IGNORE_SPACE.
    c.run("SET sql_mode = 'ANSI'").await;
    assert_eq!(
        c.run("SELECT CAST (1.25 AS REAL)").await.types(),
        [TypeFloat]
    );
    assert_eq!(c.fail(r#"SELECT "x""#).await.code, 1054);
    assert_eq!(value(&mut c, "SELECT 'a' || 'b'").await, "ab");
}

/// `(NOT id) BETWEEN 2 AND 3` and `NOT (id BETWEEN 2 AND 3)` read different rows.
#[tokio::test]
async fn high_not_precedence_in_a_condition() {
    let mut c = Client::new().await;
    let sql = "SELECT id FROM (SELECT 0 id UNION ALL SELECT 2) t WHERE NOT id BETWEEN 1 AND 3";
    assert_eq!(c.rows(sql).await, [["0"]]);
    c.run("SET sql_mode = 'high_not_precedence'").await;
    assert_eq!(c.rows(sql).await, [["0"]]);
    let sql = "SELECT id FROM (SELECT 0 id UNION ALL SELECT 2) t WHERE NOT id BETWEEN 0 AND 0";
    assert_eq!(c.rows(sql).await, [["2"]]);
}

#[tokio::test]
async fn a_prepared_statement_keeps_the_mode_of_its_prepare() {
    let mut c = Client::new().await;
    c.run("SET sql_mode = 'ANSI_QUOTES'").await;
    let quoted = c
        .prepare(r#"SELECT "c" FROM e2e WHERE "id" = ?"#)
        .await
        .unwrap();
    assert_eq!(quoted.columns[0].name, "c");
    c.run("SET sql_mode = 'REAL_AS_FLOAT'").await;
    let float = c.prepare("SELECT CAST(? AS REAL)").await.unwrap();
    assert_eq!(float.columns[0].tp, TypeFloat);
    c.run("SET sql_mode = 'PIPES_AS_CONCAT'").await;
    let concat = c.prepare("SELECT 'hello' || 'world'").await.unwrap();
    assert_eq!(concat.columns[0].tp, TypeVarString);

    c.run("SET sql_mode = DEFAULT").await;
    let r = c.execute(quoted.id, &[Param::Int(1)]).await.unwrap();
    assert_eq!((r.names(), r.rows.len()), (vec!["c"], 0));
    let r = c.execute(float.id, &[Param::Double(1.25)]).await.unwrap();
    assert_eq!((r.types(), r.text()), (vec![TypeFloat], vec![vec!["1.25"]]));
    let r = c.execute(concat.id, &[]).await.unwrap();
    assert_eq!(r.text(), [["helloworld"]]);
    let double = c.prepare("SELECT CAST(? AS REAL)").await.unwrap();
    assert_eq!(double.columns[0].tp, TypeDouble);
}

/// The plan cache does not give the plan of one mode to a statement prepared in another: the same
/// text is executed under its mode, executed again under the new mode, closed, and prepared again.
#[tokio::test]
async fn the_plan_cache_keeps_the_modes_apart() {
    let mut c = Client::new().await;
    c.run("SET tidb_enable_prepared_plan_cache = ON").await;
    for (mode, sql, with, without) in [
        (
            "NO_BACKSLASH_ESCAPES",
            r"SELECT '\n', id FROM (SELECT ? id) t",
            r"\n",
            "\n",
        ),
        (
            "PIPES_AS_CONCAT",
            "SELECT 'a' || 'b', id FROM (SELECT ? id) t",
            "ab",
            "0",
        ),
    ] {
        c.run(&format!("SET sql_mode = '{mode}'")).await;
        let old = c.prepare(sql).await.unwrap();
        for _ in 0..2 {
            let r = c.execute(old.id, &[Param::Int(1)]).await.unwrap();
            assert_eq!(r.text(), [[with, "1"]], "{mode}");
        }
        c.run("SET sql_mode = ''").await;
        let r = c.execute(old.id, &[Param::Int(1)]).await.unwrap();
        assert_eq!(r.text(), [[with, "1"]], "{mode}: the mode of the PREPARE");
        c.close(old.id).await;
        let new = c.prepare(sql).await.unwrap();
        for _ in 0..2 {
            let r = c.execute(new.id, &[Param::Int(1)]).await.unwrap();
            assert_eq!(r.text(), [[without, "1"]], "{mode}: prepared again");
        }
    }
}
