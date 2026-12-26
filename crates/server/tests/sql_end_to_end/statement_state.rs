//! What a statement leaves for the next one: warnings, errors, counts, `@@last_...`.

use tidb_base::mysql;

use crate::client::{Client, Param, Setup};

const DIVISION: [&str; 3] = ["Warning", "1365", "Division by 0"];

/// A text that does not parse adds its error to the warnings of the statement before it; the next
/// statement that runs starts with none.
#[tokio::test]
async fn parse_errors_add_up() {
    let mut c = Client::new().await;
    let double = [
        "Error",
        "1367",
        "Illegal double '1e500' value found during parsing",
    ];
    let collation = ["Error", "1273", "Unknown collation: 'no_such_collation'"];
    let charset = ["Error", "1115", "Unknown character set: 'nosuch'"];
    let steps: [(&str, Vec<[&str; 3]>); 9] = [
        ("select 1", vec![]),
        ("select 1e500", vec![double]),
        ("select -1e500", vec![double, double]),
        (
            "select 'a' collate no_such_collation",
            vec![double, double, collation],
        ),
        ("set names nosuch", vec![double, double, collation, charset]),
        // This one parses.
        (
            "select _nosuch'a'",
            vec![["Error", "1054", "Unknown column '_nosuch' in 'field list'"]],
        ),
        ("select 1/0", vec![DIVISION]),
        (
            "select 1.7976931348623157e309",
            vec![
                DIVISION,
                [
                    "Error",
                    "1367",
                    "Illegal double '1.7976931348623157e309' value found during parsing",
                ],
            ],
        ),
        ("select 1", vec![]),
    ];
    for (sql, want) in steps {
        let _ = c.query(sql).await;
        assert_eq!(c.warnings().await, want, "after {sql}");
        let errors = want.iter().filter(|w| w[0] == "Error").count();
        assert_eq!(c.rows("SHOW ERRORS").await.len(), errors, "after {sql}");
    }
    // Reading the counts is a statement that runs, so this comes last.
    c.run("select 1/0").await;
    c.fail("select 1e500").await;
    assert_eq!(c.counts().await, ("2".to_owned(), "1".to_owned()));
}

/// `ROW_COUNT()` after a query is -1, also after a text that does not parse, and 0 after SHOW.
#[tokio::test]
async fn row_count() {
    let mut c = Client::new().await;
    c.run("SELECT 1").await;
    assert_eq!(c.rows("SELECT ROW_COUNT()").await, [["-1"]]);
    c.fail("SELEKT 1").await;
    assert_eq!(c.rows("SELECT ROW_COUNT()").await, [["-1"]]);
    let r = c.run("SHOW WARNINGS").await;
    assert_eq!(r.warnings, 0, "SHOW WARNINGS reports none of its own");
    assert_eq!(c.rows("SELECT ROW_COUNT()").await, [["0"]]);
}

/// A statement that fails leaves its error as the only warning, whatever command ran it.
#[tokio::test]
async fn a_failed_statement_leaves_its_error() {
    let mut c = Client::new().await;
    for (sql, code, state, message) in [
        (
            "USE no_such_db",
            1049,
            "42000",
            "Unknown database 'no_such_db'",
        ),
        (
            "SELECT * FROM nosuch",
            1146,
            "42S02",
            "Table 'test.nosuch' doesn't exist",
        ),
        (
            "SET @@session.nosuch = 1",
            1193,
            "HY000",
            "Unknown system variable 'nosuch'",
        ),
        (
            "ADMIN FLUSH GLOBAL PLAN_CACHE",
            1105,
            "HY000",
            "Do not support the 'admin flush global scope.'",
        ),
        ("SELECT *", 1051, "42S02", "Unknown table ''"),
    ] {
        c.run("SELECT 1/0").await;
        assert_eq!(c.fail(sql).await.full(), (code, state, message), "{sql}");
        let want = [["Error", &*code.to_string(), message]];
        assert_eq!(c.warnings().await, want, "{sql}");
        assert_eq!(c.rows("SHOW ERRORS").await, want, "{sql}");
        assert_eq!(c.counts().await, ("1".to_owned(), "1".to_owned()), "{sql}");
    }

    c.run("SELECT 1/0").await;
    let e = c
        .command(mysql::ComInitDB, b"no_such_db")
        .await
        .unwrap_err();
    assert_eq!(e.brief(), (1049, "Unknown database 'no_such_db'"));
    assert_eq!(c.warnings().await, [["Error", "1049", &e.message]]);
    // A name that the server cannot even parse in its USE.
    c.run("SELECT 1/0").await;
    let e = c.command(mysql::ComInitDB, b"bad`db").await.unwrap_err();
    assert_eq!(e.code, 1064);
    assert_eq!(c.counts().await, ("2".to_owned(), "1".to_owned()));
}

/// `COM_STMT_PREPARE` of a text that is not one statement fails before it touches the state;
/// `PREPARE ... FROM` is a statement and leaves its error.
#[tokio::test]
async fn preparing_a_bad_text() {
    let mut c = Client::new().await;
    for (sql, code) in [("select 1e500", 1367), ("select 1 from", 1064)] {
        c.run("select 1/0").await;
        let binary = c.prepare(sql).await.unwrap_err();
        assert_eq!(binary.code, code);
        assert_eq!(c.warnings().await, [DIVISION], "COM_STMT_PREPARE {sql}");

        let text = c.fail(&format!("prepare s from '{sql}'")).await;
        assert_eq!(text, binary);
        assert_eq!(
            c.warnings().await,
            [["Error", &*code.to_string(), &text.message]],
            "PREPARE {sql}"
        );
    }

    c.run("SELECT 1/0").await;
    for sql in ["", "   \t\n  ", ";", "/* c */", "SELECT 1; SELECT 2", "\0"] {
        assert_eq!(
            c.prepare(sql).await.unwrap_err().full(),
            (8115, "HY000", "Can not prepare multiple statements"),
            "{sql:?}"
        );
        assert_eq!(c.warnings().await, [DIVISION], "{sql:?}");
    }
    // One statement: prepared, or refused for what it says, it starts with no warnings.
    c.prepare("SELECT 1;").await.unwrap();
    assert!(c.warnings().await.is_empty());
    c.run("SELECT 1/0").await;
    assert_eq!(
        c.prepare("SELECT * FROM nosuch").await.unwrap_err().code,
        1146
    );
    assert!(c.warnings().await.is_empty());
}

/// A command with the number of a statement that does not exist, or was closed. Go sends 1105 with
/// `ERROR 1243 (HY000): ` in the text; the plain 1243 is a known difference (see
/// `tests/protocol_error_parity.rs`), so this runs on tidb-rs only.
#[tokio::test]
async fn an_unknown_prepared_statement() {
    let mut c = Client::connect(Setup::default()).await;
    let closed = c.prepare("SELECT 1").await.unwrap().id;
    c.close(closed).await;
    for id in [999, closed] {
        let id_bytes = id.to_le_bytes();
        for (command, name, body) in [
            (mysql::ComStmtExecute, "stmt_execute", &[0, 1, 0, 0, 0][..]),
            (mysql::ComStmtReset, "stmt_reset", &[]),
            (
                mysql::ComStmtSendLongData,
                "stmt_send_longdata",
                &[0, 0, b'a'],
            ),
            (mysql::ComStmtFetch, "stmt_fetch", &[1, 0, 0, 0]),
        ] {
            c.run("SELECT 1/0").await;
            let e = c
                .command(command, &[&id_bytes, body].concat())
                .await
                .unwrap_err();
            let want = format!("Unknown prepared statement handler {id} given to {name}");
            assert_eq!(e.full(), (1243, "HY000", &*want));
            // Only the fetch starts a new statement state.
            let kept = usize::from(command != mysql::ComStmtFetch);
            assert_eq!(c.warnings().await, vec![DIVISION; kept], "{name}");
        }
    }
}

/// A prepared SHOW WARNINGS shows the list of the statement before it. Every EXECUTE of it first
/// adds the warning that it is not cached.
#[tokio::test]
async fn a_prepared_show_warnings() {
    let mut c = Client::new().await;
    c.run("SET tidb_enable_prepared_plan_cache = ON").await;
    let error = ["Error", "1146", "Table 'test.nosuch' doesn't exist"];
    let skip = [
        "Warning",
        "1105",
        "skip prepared plan-cache: not a SELECT/UPDATE/INSERT/DELETE/SET statement",
    ];
    for (name, sql) in [("w", "SHOW WARNINGS"), ("e", "SHOW ERRORS")] {
        let p = c.prepare(sql).await.unwrap();
        c.run(&format!("PREPARE {name} FROM '{sql}'")).await;
        for binary in [false, true] {
            c.fail("SELECT * FROM nosuch").await;
            for n in 1..=2 {
                let r = if binary {
                    c.execute(p.id, &[]).await.unwrap()
                } else {
                    c.run(&format!("EXECUTE {name}")).await
                };
                let skips = if name == "w" { n } else { 0 };
                let want = [vec![error], vec![skip; skips]].concat();
                assert_eq!(r.text(), want, "{sql} binary={binary}");
            }
            assert_eq!(c.warnings().await, [error, skip, skip]);
        }
    }
}

/// The length of the column `Message` is that of its longest value, and at least 64 characters.
#[tokio::test]
async fn the_columns_of_show_warnings() {
    let mut c = Client::new().await;
    // A name of `n` characters makes a message of `n + 26`.
    let unknown = |n: usize| format!("SET @@{} = 1", "x".repeat(n));
    let flen = |r: crate::client::Reply| r.columns[2].length / 4;
    c.run("SELECT 1").await;
    let r = c.run("SHOW WARNINGS").await;
    let columns: Vec<_> = r
        .columns
        .iter()
        .map(|c| (&*c.name, c.tp, c.length, c.flag))
        .collect();
    let unsigned = mysql::UnsignedFlag as u16;
    assert_eq!(
        columns,
        [
            ("Level", mysql::TypeVarString, 256, 0),
            ("Code", mysql::TypeLong, 19, unsigned),
            ("Message", mysql::TypeVarString, 256, 0),
        ]
    );
    for sql in ["SHOW WARNINGS", "SHOW ERRORS"] {
        for n in [1, 60] {
            let e = c.fail(&unknown(n)).await;
            let want = e.message.len().max(64);
            assert_eq!(flen(c.run(sql).await), want as u32, "{sql}: {e:?}");
        }
    }
}

/// `SHOW WARNINGS` and `SHOW ERRORS` are statements without a plan from the cache and without a
/// timestamp of their own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn last_plan_and_last_query_after_show_warnings() {
    let mut c = Client::new().await;
    c.run("SET tidb_enable_prepared_plan_cache = ON, @a = 1")
        .await;
    c.run("PREPARE z FROM 'SELECT id FROM e2e WHERE id > ?'")
        .await;
    c.run("EXECUTE z USING @a").await;
    c.run("EXECUTE z USING @a").await;
    assert_eq!(c.rows("SELECT @@last_plan_from_cache").await, [["1"]]);
    let read = "SELECT @@last_plan_from_cache, @@tidb_last_query_info";
    let none = r#"{"txn_scope":"global","start_ts":0,"for_update_ts":0,"ru_consumption":0}"#;
    for show in ["SHOW WARNINGS", "SHOW ERRORS"] {
        c.run("EXECUTE z USING @a").await;
        c.run(show).await;
        assert_eq!(c.rows(read).await, [["0", none]], "{show}");
    }
    // In a transaction the timestamp is that of the transaction.
    c.run("BEGIN").await;
    c.run("EXECUTE z USING @a").await;
    let ts = c.rows("SELECT @@tidb_current_ts").await.concat().concat();
    assert_ne!(ts, "0");
    c.run("SHOW WARNINGS").await;
    let info = c.rows(read).await[0][1].clone();
    assert!(info.contains(&format!(r#""start_ts":{ts}"#)), "{info}");
    c.run("COMMIT").await;
}

/// A SET_VAR hint sets the variable for its statement only. Setting it and setting it back both
/// warn, and the next statement (SHOW WARNINGS too) begins with the setting back.
#[tokio::test]
async fn the_hint_set_var() {
    const STATIC: &str =
        "static prune mode is deprecated and will be removed in the future release.";
    const CONCURRENCY: &str = "'tidb_index_merge_intersection_concurrency' is deprecated and will \
                               be removed in a future release. Please use tidb_executor_concurrency \
                               instead";
    let prune = [
        STATIC,
        STATIC,
        "Please analyze all partition tables again for consistency between partition and global \
         stats",
        "Please avoid setting partition prune mode to dynamic at session level and set partition \
         prune mode to dynamic at global level",
    ];
    let mut c = Client::new().await;
    let hinted = "select /*+ set_var(tidb_partition_prune_mode=static) */ \
                  @@tidb_partition_prune_mode";
    for (sql, value, want) in [
        (hinted, "static", &prune[..]),
        (
            "select /*+ set_var(tidb_index_merge_intersection_concurrency=2) */ \
             @@tidb_index_merge_intersection_concurrency",
            "2",
            &[CONCURRENCY; 3],
        ),
    ] {
        let r = c.run(sql).await;
        assert_eq!((r.text(), r.warnings), (vec![vec![value]], 2), "{sql}");
        for _ in 0..2 {
            let r = c.run("SHOW WARNINGS").await;
            let shown: Vec<&str> = r.text().iter().map(|r| r[2]).collect();
            assert_eq!(shown, want, "{sql}");
        }
    }

    let read = "SELECT @@tidb_partition_prune_mode";
    for (next, value) in [
        ("SHOW WARNINGS", "dynamic"),
        ("SELECT ?", "dynamic"),
        ("SELECT * FROM nosuch", "dynamic"),
        // The value of a SET is not lost.
        ("SET tidb_partition_prune_mode = 'static'", "static"),
    ] {
        c.run(hinted).await;
        let _ = c.query(next).await;
        assert_eq!(c.rows(read).await, [[value]], "after {next}");
    }
}

/// A parameter that is cut warns, in the binary protocol too.
#[tokio::test]
async fn a_parameter_that_is_cut() {
    let mut c = Client::new().await;
    let p = c.prepare("SELECT ? + 1").await.unwrap();
    let r = c.execute(p.id, &[Param::Str("12abc")]).await.unwrap();
    // Go evaluates it three times, twice of them while it plans.
    let cut = [
        "Warning",
        "1292",
        "Truncated incorrect DOUBLE value: '12abc'",
    ];
    let skip = [
        "Warning",
        "1105",
        "skip prepared plan-cache: get a TableDual plan",
    ];
    assert_eq!((r.text(), r.warnings), (vec![vec!["13"]], 4));
    assert_eq!(c.warnings().await, [cut, cut, skip, cut]);
}
