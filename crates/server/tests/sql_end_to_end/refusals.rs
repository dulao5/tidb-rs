//! What tidb-rs refuses and Go does not: the statement gets an error, and the connection and its
//! transaction go on. These run on tidb-rs only.

use tidb_model::TableInfo;

use crate::client::{Client, Param, Setup, SqlErr, e2e_table};

/// A refusal is an 1105 or 1235 whose text says what is refused.
#[track_caller]
fn assert_refused(e: &SqlErr, code: u16, what: &str) {
    assert!(e.code == code && e.message.contains(what), "{what}: {e:?}");
}

/// While the cluster runs a DDL that tidb-rs does not know, every way to run a statement is
/// refused; afterwards the same connection goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cluster_with_an_unknown_ddl() {
    let (mut c, domain) = Client::connect_with_domain(Setup::default()).await;
    let sql = "SELECT * FROM e2e WHERE id = ?";
    let p = c.prepare(sql).await.unwrap();
    c.run(&format!("PREPARE s FROM '{sql}'")).await;
    c.run("SET @a = 1").await;

    domain.upgrade_guard().trigger_diff_refusal(250, 42);
    for e in [
        c.fail("SELECT * FROM e2e").await,
        c.fail("EXECUTE s USING @a").await,
        c.prepare(sql).await.unwrap_err(),
        c.execute(p.id, &[Param::Int(1)]).await.unwrap_err(),
    ] {
        assert_refused(&e, 1105, "250");
    }

    domain.upgrade_guard().clear_diff_refusal();
    c.run("EXECUTE s USING @a").await;
    c.execute(p.id, &[Param::Int(1)]).await.unwrap();
}

/// A table of a newer format is refused; the other tables are not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_of_a_newer_format() {
    let mut c = Client::connect(Setup {
        tables: vec![
            e2e_table(),
            TableInfo {
                id: 111,
                name: tidb_parser::model::CIStr::new("newer"),
                version: 6,
                ..e2e_table()
            },
        ],
        ..Default::default()
    })
    .await;
    let sql = "SELECT * FROM newer WHERE id = 1";
    let queried = c.fail(sql).await;
    assert_refused(&queried, 1105, "newer");
    assert_eq!(c.prepare(sql).await.unwrap_err(), queried);
    c.run("SELECT * FROM e2e WHERE id = 1").await;
}

/// What is not ported yet, in each kind of statement, by text and prepared.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_is_not_ported() {
    let nextval = "the built-in function nextval";
    let mut c = Client::connect(Setup::default()).await;
    for begin in ["DO 1", "BEGIN"] {
        let in_txn = c.run(begin).await.in_txn();
        for (sql, what) in [
            ("SELECT `nextval`()", nextval),
            ("SELECT collation(lower(`nextval`()))", nextval),
            ("SELECT nullif(`nextval`(), 1)", nextval),
            ("EXPLAIN SELECT coercibility(`nextval`())", nextval),
            ("SET @v = coercibility(`nextval`())", nextval),
            ("SHOW TABLES WHERE coercibility(`nextval`()) = 1", nextval),
            ("SELECT VALUES(c) FROM e2e", "blocked-by:D09.15"),
            (
                "ADMIN SHOW DDL JOBS WHERE JOB_ID = (SELECT @@tidb_current_ts)",
                "@@tidb_current_ts or TIDB_CURRENT_TSO() together with a subquery on tidb-rs",
            ),
            (
                "SHOW TABLES WHERE Tables_in_test IN (SELECT sleep(0))",
                "SLEEP() inside a subquery on tidb-rs",
            ),
        ] {
            assert_refused(&c.fail(sql).await, 1235, what);
            assert_refused(&c.prepare(sql).await.unwrap_err(), 1235, what);
            let prepare = format!("PREPARE s FROM '{sql}'");
            assert_refused(&c.fail(&prepare).await, 1235, what);
            assert_eq!(c.run("DO 1").await.in_txn(), in_txn, "{begin}: {sql}");
        }
        // Not refused by PREPARE: only running it encodes the plan.
        let sql = "EXPLAIN FORMAT='binary' SELECT 1";
        assert_refused(&c.fail(sql).await, 1235, "blocked-by:D10.9");
        c.run(&format!("PREPARE s FROM \"{sql}\"")).await;
        assert_refused(&c.fail("EXECUTE s").await, 1235, "blocked-by:D10.9");
        assert_eq!(c.run("DO 1").await.in_txn(), in_txn, "{begin}: {sql}");
    }
}

/// The fences of the read-only node (`specs/exceptions/fences.md`): writes, DDL and the other
/// statements that Go TiDB runs for the cluster answer 1235, by text and prepared.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn writes_and_ddl() {
    let mut c = Client::connect(Setup::default()).await;
    for (sql, what) in [
        (
            "INSERT INTO e2e VALUES (1, 'c')",
            "INSERT INTO (blocked-by:D09.15)",
        ),
        (
            "REPLACE INTO e2e VALUES (1, 'c')",
            "REPLACE INTO (blocked-by:D09.15)",
        ),
        ("UPDATE e2e SET c = 'c'", "UPDATE (blocked-by:D09.15)"),
        ("DELETE FROM e2e", "DELETE (blocked-by:D09.15)"),
        (
            "CREATE TABLE t2 (a INT)",
            "CREATE TABLE (blocked-by:D09.15)",
        ),
        ("DROP TABLE e2e", "DROP TABLE (blocked-by:D09.15)"),
        (
            "ALTER TABLE e2e ADD COLUMN b INT",
            "ALTER TABLE (blocked-by:D09.15)",
        ),
        (
            "CREATE INDEX i ON e2e (c)",
            "a CreateIndex statement (blocked-by:X)",
        ),
        (
            "DROP INDEX i ON e2e",
            "a DropIndex statement (blocked-by:X)",
        ),
        ("TRUNCATE TABLE e2e", "TRUNCATE TABLE (blocked-by:D09.15)"),
        ("CREATE DATABASE d", "CREATE DATABASE (blocked-by:D09.15)"),
        ("RENAME TABLE e2e TO u", "RENAME TABLE (blocked-by:D09.15)"),
        ("ANALYZE TABLE e2e", "ANALYZE TABLE (blocked-by:D09.15)"),
        (
            "LOAD DATA INFILE 'f' INTO TABLE e2e",
            "LOAD DATA (blocked-by:D09.15)",
        ),
        (
            "IMPORT INTO e2e FROM 'f'",
            "IMPORT INTO (blocked-by:D09.15)",
        ),
        (
            "BACKUP DATABASE * TO 'local:///tmp'",
            "BACKUP / RESTORE (blocked-by:D09.15)",
        ),
        (
            "SPLIT TABLE e2e BETWEEN (0) AND (10) REGIONS 2",
            "SPLIT REGION (blocked-by:D09.15)",
        ),
        ("ADMIN CHECK TABLE e2e", "ADMIN (blocked-by:D09.15)"),
        ("GRANT SELECT ON *.* TO u", "GRANT (blocked-by:D09.15)"),
        ("CREATE USER u", "CREATE USER (blocked-by:D09.15)"),
        ("LOCK TABLES e2e READ", "LOCK TABLES (blocked-by:D09.15)"),
        ("SAVEPOINT s", "SAVEPOINT (blocked-by:D09.15)"),
        (
            "ROLLBACK TO SAVEPOINT s",
            "ROLLBACK TO SAVEPOINT (blocked-by:X)",
        ),
    ] {
        let refused = SqlErr {
            code: 1235,
            state: "42000".to_owned(),
            message: format!("This version of TiDB doesn't yet support '{what}'"),
        };
        assert_eq!(c.fail(sql).await, refused, "{sql}");
        // PREPARE accepts DML: only running it is refused.
        match c.prepare(sql).await {
            Ok(p) => {
                let err = c.execute(p.id, &[]).await.unwrap_err();
                assert_refused(&err, 1235, "blocked-by:");
            }
            Err(e) => assert_refused(&e, 1235, "blocked-by:"),
        }
    }
}

/// The old cost model is refused where a plan is chosen, not for SHOW VARIABLES.
#[tokio::test]
async fn the_old_cost_model() {
    let mut c = Client::connect(Setup::default()).await;
    c.run("SET tidb_cost_model_version = 1").await;
    assert_eq!(
        c.rows("SHOW VARIABLES LIKE 'tidb_cost_model_version'")
            .await,
        [["tidb_cost_model_version", "1"]]
    );
    for sql in ["SELECT 1", "EXPLAIN SELECT 1"] {
        assert_refused(&c.fail(sql).await, 1235, "blocked-by:EXC.B");
    }
    c.run("SET tidb_cost_model_version = DEFAULT").await;
    c.run("SELECT 1").await;
}

/// Whatever the answer to these statements is, and however they are run, the connection answers
/// and a transaction stays open.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_transaction_outlives_a_refused_statement() {
    const STATEMENTS: &[&str] = &[
        "SHOW TABLES",
        "SHOW WARNINGS LIMIT 1",
        "SET @@global.tidb_opt_agg_push_down = 1",
        "SET @@tidb_snapshot = '2026-01-01 00:00:00'",
        "EXPLAIN INSERT INTO e2e VALUES (1, 'c')",
        "EXPLAIN SELECT * FROM e2e FOR UPDATE",
        "TRACE INSERT INTO e2e VALUES (1, 'c')",
        "SAVEPOINT s",
        "ROLLBACK TO s",
        "RELEASE SAVEPOINT s",
        "SELECT nextval(seq)",
        "SELECT ?",
        "SELECT @@tidb_current_ts, (SELECT 1)",
        "SELECT (SELECT GET_LOCK('l', 0))",
        "SELECT * FROM e2e WHERE id = (SELECT @v := 1)",
        "TABLE e2e",
        "VALUES ROW(1, 2)",
        "INSERT INTO e2e VALUES (1, 'c')",
        "UPDATE e2e SET c = 1",
        "DELETE FROM e2e",
        "CREATE TABLE t2 (a INT)",
        "DROP TABLE e2e",
        "SELECT * FROM e2e FOR UPDATE",
    ];
    let mut c = Client::connect(Setup::default()).await;
    c.run("BEGIN").await;
    for sql in STATEMENTS {
        let _ = c.query(sql).await;
        assert!(c.run("DO 1").await.in_txn(), "{sql}");
        if let Ok(p) = c.prepare(sql).await {
            let params = vec![Param::Int(1); usize::from(p.params)];
            let _ = c.execute(p.id, &params).await;
            assert!(c.run("DO 1").await.in_txn(), "prepared {sql}");
        }
    }
}
