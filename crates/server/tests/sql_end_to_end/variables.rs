//! System variables and user variables: SET, SELECT @@v, SHOW VARIABLES, and what they do.

use std::collections::HashMap;

use tidb_base::mysql;

use crate::client::{Client, Param, Setup, cluster_variables};

async fn get(c: &mut Client, name: &str) -> String {
    c.rows(&format!("SELECT @@{name}")).await.concat().concat()
}

/// A session starts with the values of `mysql.global_variables`, `SET v = DEFAULT` goes back to
/// them, and `@@global.v` keeps them.
#[tokio::test]
async fn the_values_of_the_cluster() {
    let mut c = Client::connect(Setup {
        globals: cluster_variables(&[
            ("sql_mode", "ANSI_QUOTES"),
            ("time_zone", "+02:00"),
            ("div_precision_increment", "7"),
            ("group_concat_max_len", "4096"),
            ("max_execution_time", "1500"),
            ("tidb_enable_noop_functions", "ON"),
            ("tidb_skip_isolation_level_check", "ON"),
            ("default_storage_engine", "somethingweird"),
        ]),
        mysql_tidb: HashMap::from([("tikv_gc_life_time".to_owned(), "24h0m0s".to_owned())]),
        ..Default::default()
    })
    .await;
    assert_eq!(
        c.rows(
            "SELECT @@global.sql_mode, @@session.sql_mode, @@time_zone, @@div_precision_increment, \
             @@group_concat_max_len, @@max_execution_time, @@tidb_enable_noop_functions, \
             @@tidb_skip_isolation_level_check, @@tidb_gc_life_time, @@max_allowed_packet"
        )
        .await,
        [[
            "ANSI_QUOTES",
            "ANSI_QUOTES",
            "+02:00",
            "7",
            "4096",
            "1500",
            "ON",
            "1",
            "24h0m0s",
            "67108864"
        ]]
    );
    // The parser reads the cluster's mode, then the session's, then the cluster's again.
    assert_eq!(c.fail(r#"SELECT "x""#).await.code, 1054);
    c.run("SET sql_mode = ''").await;
    assert_eq!(c.rows(r#"SELECT "x""#).await, [["x"]]);
    assert_eq!(get(&mut c, "global.sql_mode").await, "ANSI_QUOTES");
    c.run("SET sql_mode = DEFAULT").await;
    assert_eq!(c.fail(r#"SELECT "x""#).await.code, 1054);

    c.run(
        "SET div_precision_increment = 9, max_execution_time = 2500, time_zone = '+08:00', \
         transaction_isolation = 'SERIALIZABLE', default_storage_engine = 'MyISAM'",
    )
    .await;
    let read = "SELECT @@div_precision_increment, @@max_execution_time, @@time_zone, \
                @@transaction_isolation, @@tx_isolation, @@default_storage_engine";
    assert_eq!(
        c.rows(read).await,
        [[
            "9",
            "2500",
            "+08:00",
            "SERIALIZABLE",
            "SERIALIZABLE",
            "MyISAM"
        ]]
    );
    c.run(
        "SET div_precision_increment = DEFAULT, max_execution_time = DEFAULT, \
         time_zone = DEFAULT, tx_isolation = DEFAULT, default_storage_engine = DEFAULT",
    )
    .await;
    assert_eq!(
        c.rows(read).await,
        [[
            "7",
            "1500",
            "+02:00",
            "REPEATABLE-READ",
            "REPEATABLE-READ",
            "somethingweird"
        ]]
    );
}

/// `@@global.v` of a variable that Go keeps in a process global: a server that only reads the
/// cluster's variables has its value in the cache, not in the process. The secrets are masked.
#[tokio::test]
async fn global_values_that_go_reads_from_the_process() {
    let rows = [
        ("tidb_enable_dist_task", "OFF"),
        ("tidb_ddl_enable_fast_reorg", "OFF"),
        ("tidb_enable_instance_plan_cache", "OFF"),
        ("tidb_enable_resource_control", "OFF"),
        ("tidb_server_memory_limit", "4GiB"),
        ("tidb_server_memory_limit_gc_trigger", "0.5"),
        ("authentication_ldap_sasl_server_port", "636"),
        ("authentication_ldap_sasl_bind_root_pwd", "secret"),
        ("authentication_ldap_simple_bind_root_pwd", "secret"),
        (
            "tidb_cloud_storage_uri",
            "s3://bucket/prefix?access-key=AKIAEXAMPLE&secret-access-key=secret",
        ),
    ];
    let mut c = Client::with_globals(&rows).await;
    for (name, value) in rows {
        let want = match name {
            "tidb_cloud_storage_uri" => {
                "s3://bucket/prefix?access-key=xxxxxx&secret-access-key=xxxxxx"
            }
            _ if value == "secret" => "******",
            _ => value,
        };
        let shown = c
            .rows(&format!("SHOW GLOBAL VARIABLES LIKE '{name}'"))
            .await;
        assert_eq!(shown, [[name, want]]);
    }
    let r = c
        .rows("SELECT @@global.tidb_server_memory_limit, @@tidb_enable_dist_task")
        .await;
    assert_eq!(r, [["4GiB", "0"]]);
}

/// What the drivers send when they connect.
#[tokio::test]
async fn the_statements_of_connecting_drivers() {
    let mut c = Client::new().await;
    for sql in [
        "SET NAMES utf8mb4",
        "SET NAMES utf8mb4 COLLATE utf8mb4_general_ci",
        "SET NAMES utf8 COLLATE utf8_general_ci",
        "SET character_set_results = NULL",
        "SET SQL_SELECT_LIMIT=DEFAULT",
        "SET autocommit=1, sql_mode='STRICT_TRANS_TABLES'",
        "SET sql_mode = 'NO_BACKSLASH_ESCAPES,ANSI_QUOTES'",
        "SET time_zone = '+00:00'",
        "SET transaction_isolation = 'REPEATABLE-READ'",
        "SET max_execution_time = 0",
        "SET sql_safe_updates = 0, unique_checks = 0",
        // A removed variable is ignored.
        "SET tidb_enable_streaming = 1",
        "SET GLOBAL tidb_enable_streaming = 1",
    ] {
        assert_eq!(c.run(sql).await.warnings, 0, "{sql}");
    }
    c.run(
        "SET group_concat_max_len = 1048576, foreign_key_checks = 0, \
         innodb_lock_wait_timeout = 100, sql_select_limit = DEFAULT",
    )
    .await;
    let r = c
        .run(
            "SELECT @@group_concat_max_len, @@foreign_key_checks, @@innodb_lock_wait_timeout, \
             @@sql_select_limit, @@sql_safe_updates",
        )
        .await;
    assert_eq!(
        r.text(),
        [["1048576", "0", "100", "18446744073709551615", "0"]]
    );
    let r = c.run("SELECT @@version_comment LIMIT 1").await;
    assert_eq!((r.names(), r.rows.len()), (vec!["@@version_comment"], 1));
}

#[tokio::test]
async fn errors() {
    let mut c = Client::new().await;
    let read_only = |v| {
        (
            1238,
            "HY000",
            format!("Variable '{v}' is a read only variable"),
        )
    };
    let global = |v| {
        let message =
            format!("Variable '{v}' is a GLOBAL variable and should be set with SET GLOBAL");
        (1229, "HY000", message)
    };
    let session = |v| {
        let message =
            format!("Variable '{v}' is a SESSION variable and can't be used with SET GLOBAL");
        (1228, "HY000", message)
    };
    let value = |v, value| {
        let message = format!("Variable '{v}' can't be set to the value of '{value}'");
        (1231, "42000", message)
    };
    let argument = |v| {
        let message = format!("Incorrect argument type to variable '{v}'");
        (1232, "42000", message)
    };
    let unknown = |v| (1193, "HY000", format!("Unknown system variable '{v}'"));
    let mode = |m| {
        // Go sends this error of the parser package with its text and as an unknown error.
        let message =
            format!("ERROR 1231 (42000): Variable 'sql_mode' can't be set to the value of '{m}'");
        (1105, "HY000", message)
    };
    let collation = (1273, "HY000", "Unknown collation: 'nosuch'".to_owned());
    let charset = (1115, "42000", "Unknown character set: 'nosuch'".to_owned());
    for (sql, want) in [
        ("SET port = 4001", read_only("port")),
        ("SET GLOBAL port = 4001", read_only("port")),
        ("SET port = 'bad'", read_only("port")),
        (
            "SET GLOBAL version_comment = 'x'",
            read_only("version_comment"),
        ),
        ("SET tidb_gc_life_time = '20m'", global("tidb_gc_life_time")),
        (
            "SET tidb_gc_life_time = DEFAULT",
            global("tidb_gc_life_time"),
        ),
        (
            "SET tidb_mem_oom_action = 'CANCEL'",
            global("tidb_mem_oom_action"),
        ),
        ("SET GLOBAL timestamp = 1", session("timestamp")),
        ("SET GLOBAL rand_seed1 = 1", session("rand_seed1")),
        (
            "SET GLOBAL max_execution_time = 'bad'",
            argument("max_execution_time"),
        ),
        (
            "SET max_execution_time = 1.5",
            argument("max_execution_time"),
        ),
        (
            "SET max_execution_time = 99999999999999999999",
            argument("max_execution_time"),
        ),
        ("SET rand_seed1 = 'abc'", argument("rand_seed1")),
        ("SET rand_seed1 = ''", argument("rand_seed1")),
        (
            "SET tidb_general_log = 'bad'",
            value("tidb_general_log", "bad"),
        ),
        ("SET autocommit = 'abc'", value("autocommit", "abc")),
        ("SET autocommit = 2", value("autocommit", "2")),
        ("SET autocommit = NULL", value("autocommit", "")),
        (
            "SET tidb_multi_statement_mode = 3",
            value("tidb_multi_statement_mode", "3"),
        ),
        (
            "SET tidb_opt_partial_ordered_index_for_topn = 'BAD'",
            value("tidb_opt_partial_ordered_index_for_topn", "BAD"),
        ),
        ("SET nosuch = 1", unknown("nosuch")),
        ("SET GLOBAL nosuch = 1", unknown("nosuch")),
        ("SELECT @@nosuch", unknown("nosuch")),
        ("SET sql_mode = 'NOSUCHMODE'", mode("NOSUCHMODE")),
        (
            "SET sql_mode = 'strict_trans_tables,nosuchmode'",
            mode("NOSUCHMODE"),
        ),
        (
            "SELECT @@global.warning_count",
            (
                1238,
                "HY000",
                "Variable 'warning_count' is a SESSION variable".to_owned(),
            ),
        ),
        (
            "SELECT @@session.tidb_gc_life_time",
            (
                1238,
                "HY000",
                "Variable 'tidb_gc_life_time' is a GLOBAL variable".to_owned(),
            ),
        ),
        (
            "SELECT @@tidb_enable_streaming",
            (
                8136,
                "HY000",
                "option 'tidb_enable_streaming' is no longer supported. Reason: streaming is no \
                 longer supported"
                    .to_owned(),
            ),
        ),
        (
            "SET character_set_client = 'nosuch'",
            (1105, "HY000", "Unknown charset nosuch".to_owned()),
        ),
        ("SET collation_connection = 'nosuch'", collation.clone()),
        ("SET NAMES utf8mb4 COLLATE nosuch", collation.clone()),
        ("SELECT 'a' COLLATE nosuch", collation),
        ("SET NAMES nosuch", charset.clone()),
        ("SET CHARACTER SET nosuch", charset),
        (
            "SET NAMES utf8mb4 COLLATE latin1_bin",
            (
                1253,
                "42000",
                "COLLATION 'latin1_bin' is not valid for CHARACTER SET 'utf8mb4'".to_owned(),
            ),
        ),
        (
            "SET @x = ?",
            (1149, "42000", "syntax error, unexpected '?'".to_owned()),
        ),
    ] {
        let e = c.fail(sql).await;
        assert_eq!(e.full(), (want.0, want.1, &*want.2), "{sql}");
    }
}

/// The assignments before the one that fails stay; the ones after it do not run.
#[tokio::test]
async fn a_set_that_fails_in_the_middle() {
    let mut c = Client::new().await;
    let e = c
        .fail("SET NAMES latin1, autocommit = 'abc', NAMES ascii")
        .await;
    assert_eq!(e.code, 1231);
    assert_eq!(
        c.rows(
            "SELECT @@character_set_client, @@character_set_connection, @@character_set_results, \
             @@collation_connection"
        )
        .await,
        [["latin1", "latin1", "latin1", "latin1_bin"]]
    );
    c.fail("SET autocommit = 'abc', NAMES ascii").await;
    assert_eq!(get(&mut c, "character_set_client").await, "latin1");
    c.fail("SET time_zone = '+01:00', max_execution_time = 'abc'")
        .await;
    assert_eq!(get(&mut c, "time_zone").await, "+01:00");
}

#[tokio::test]
async fn values_are_normalized() {
    let mut c = Client::new().await;
    for (name, value, want) in [
        ("autocommit", "0", "OFF"),
        ("autocommit", "OFF", "OFF"),
        ("autocommit", "'on'", "ON"),
        ("autocommit", "TRUE", "ON"),
        ("autocommit", "DEFAULT", "ON"),
        ("tidb_multi_statement_mode", "on", "ON"),
        ("tidb_multi_statement_mode", "0", "OFF"),
        ("tidb_multi_statement_mode", "'2'", "WARN"),
        ("tidb_multi_statement_mode", "true", "ON"),
        ("tidb_multi_statement_mode", "default", "OFF"),
        ("tidb_multi_statement_mode", "warn", "WARN"),
        ("tidb_opt_partial_ordered_index_for_topn", "'COST'", "COST"),
    ] {
        c.run(&format!("SET {name} = {value}")).await;
        let shown = c.rows(&format!("SHOW VARIABLES LIKE '{name}'")).await;
        assert_eq!(shown, [[name, want]], "{value}");
    }
}

/// Turning `autocommit` on ends the transaction, also when a later assignment fails.
#[tokio::test]
async fn autocommit_and_the_transaction() {
    let mut c = Client::new().await;
    for (sql, in_txn) in [
        ("SET autocommit = 0", false),
        ("SELECT * FROM e2e WHERE id > 1", true),
        ("SET autocommit = 0", true),
        ("SET autocommit = 'abc'", true),
        ("SET autocommit = 1", false),
        ("BEGIN", true),
        ("SET autocommit = 1", true),
        ("SET autocommit = 0, autocommit = 1, autocommit = 0", false),
        ("SELECT * FROM e2e WHERE id > 1", true),
        ("SET autocommit = ON, group_concat_max_len = 'abc'", false),
    ] {
        let _ = c.query(sql).await;
        assert_eq!(c.run("DO 1").await.in_txn(), in_txn, "after {sql}");
    }
}

/// `SET TRANSACTION` is for the next transaction, so it is refused inside one.
#[tokio::test]
async fn set_transaction_in_a_transaction() {
    let mut c = Client::new().await;
    c.run("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .await;
    c.run("BEGIN").await;
    for sql in [
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
        "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
        "SET SESSION tx_read_ts = '2026-12-04 00:00:00'",
    ] {
        assert_eq!(
            c.fail(sql).await.full(),
            (
                1568,
                "25001",
                "Transaction characteristics can't be changed while a transaction is in progress"
            ),
            "{sql}"
        );
    }
    assert!(c.run("SET time_zone = 'UTC'").await.in_txn());
    assert_eq!(c.run("SELECT * FROM e2e WHERE id = 1").await.rows.len(), 0);
    assert!(!c.run("COMMIT").await.in_txn());
    c.run("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sql_select_limit() {
    let mut c = Client::new().await;
    let union = "select 1 union all select 2 union all select 3 order by 1";
    c.run("SET sql_select_limit = 1").await;
    assert_eq!(c.rows(union).await, [["1"]]);
    // A LIMIT of the statement wins.
    let limited = format!("{union} limit 2");
    assert_eq!(c.rows(&limited).await, [["1"], ["2"]]);

    // SHOW WARNINGS is limited, SHOW ERRORS is not.
    assert_eq!(c.run("SELECT 1/0, 2/0").await.warnings, 2);
    assert_eq!(c.warnings().await, [["Warning", "1365", "Division by 0"]]);
    c.run("SET sql_select_limit = 0").await;
    c.fail("SELECT * FROM nosuch").await;
    for _ in 0..2 {
        assert!(c.warnings().await.is_empty());
        let r = c.run("SHOW ERRORS").await;
        assert_eq!(r.names(), ["Level", "Code", "Message"]);
        assert_eq!(
            r.text(),
            [["Error", "1146", "Table 'test.nosuch' doesn't exist"]]
        );
    }

    let r = c.run("select @@sql_select_limit").await;
    assert_eq!(r.names(), ["@@sql_select_limit"]);
    assert_eq!(r.types(), [mysql::TypeLonglong]);
    assert!(r.rows.is_empty());
    assert_eq!(c.rows("select @@sql_select_limit limit 1").await, [["0"]]);

    for all in ["18446744073709551615", "DEFAULT"] {
        c.run("SET sql_select_limit = 2").await;
        c.run(&format!("SET sql_select_limit = {all}")).await;
        assert_eq!(c.rows(union).await, [["1"], ["2"], ["3"]]);
        assert_eq!(
            get(&mut c, "sql_select_limit").await,
            "18446744073709551615"
        );
    }
}

/// `rand_seed1` and `rand_seed2` start the sequence of `RAND()`, and read as 0.
#[tokio::test]
async fn rand_seeds() {
    // The generator of MySQL: two numbers below 0x3FFFFFFF.
    let first = |mut seed1: u64, seed2: u64| {
        seed1 = (seed1 * 3 + seed2) % 0x3FFF_FFFF;
        (seed1 as f64 / f64::from(0x3FFF_FFFF)).to_string()
    };
    let mut c = Client::new().await;
    c.run("SET rand_seed1 = 10000000, rand_seed2 = 1000000")
        .await;
    assert_eq!(
        c.rows("SELECT @@rand_seed1, @@rand_seed2, rand()").await,
        [["0", "0", &*first(10_000_000, 1_000_000)]]
    );
    // One seed is replaced, the other stays.
    c.run("SET rand_seed1 = 7, rand_seed2 = 11, rand_seed1 = 19")
        .await;
    assert_eq!(c.rows("SELECT rand()").await, [[first(19, 11)]]);
    // A value out of range is clamped.
    let r = c.run("SET rand_seed1 = -1, rand_seed2 = 2147483648").await;
    assert_eq!(r.warnings, 2);
    assert_eq!(
        c.warnings().await,
        [
            [
                "Warning",
                "1292",
                "Truncated incorrect rand_seed1 value: '-1'"
            ],
            [
                "Warning",
                "1292",
                "Truncated incorrect rand_seed2 value: '2147483648'"
            ],
        ]
    );
    assert_eq!(c.rows("SELECT rand()").await, [[first(0, 2_147_483_647)]]);
}

/// With the window functions off, their names are not keywords.
#[tokio::test]
async fn window_functions_off() {
    let mut c = Client::new().await;
    c.run("SET tidb_enable_window_function = OFF").await;
    assert_eq!(c.run("SELECT 1 AS rank").await.names(), ["rank"]);
    assert_eq!(c.fail("SELECT ROW_NUMBER() OVER ()").await.code, 1064);
    c.prepare("SELECT 1 AS rank").await.unwrap();
    c.run("SET tidb_enable_window_function = ON").await;
    assert_eq!(c.fail("SELECT 1 AS rank").await.code, 1064);
}

/// `SET timestamp` stops the clock, and `DEFAULT` starts it.
#[tokio::test]
async fn timestamp() {
    let mut c = Client::new().await;
    c.run("SET time_zone = 'UTC', timestamp = 1700000000").await;
    assert_eq!(
        c.rows("SELECT @@timestamp, now()").await,
        [["1700000000", "2023-11-14 22:13:20"]]
    );
    c.run("SET timestamp = DEFAULT").await;
    let now: f64 = get(&mut c, "timestamp").await.parse().unwrap();
    assert!(now > 1_700_000_000.0, "{now}");
}

#[tokio::test]
async fn show_variables() {
    let mut c = Client::new().await;
    c.run("SET tidb_max_chunk_size = 64, sql_mode = 'PAD_CHAR_TO_FULL_LENGTH'")
        .await;
    for (sql, want) in [
        (
            "SHOW VARIABLES LIKE 'tidb_max_chunk_size'",
            ["tidb_max_chunk_size", "64"],
        ),
        (
            "SHOW GLOBAL VARIABLES LIKE 'tidb_max_chunk_size'",
            ["tidb_max_chunk_size", "1024"],
        ),
        (
            "SHOW SESSION VARIABLES WHERE Variable_name = 'sql_mode'",
            ["sql_mode", "PAD_CHAR_TO_FULL_LENGTH"],
        ),
    ] {
        assert_eq!(c.rows(sql).await, [want], "{sql}");
    }
}

#[tokio::test]
async fn user_variables() {
    let mut c = Client::new().await;
    // `@b` reads the `@a` of the same SET; its type comes from the `@a` before the statement.
    c.run("SET @a = 1, @b = @a + 5").await;
    c.run("SET @c = @a + 5").await;
    let r = c.run("SELECT @a, @b, @c").await;
    assert_eq!(r.names(), ["@a", "@b", "@c"]);
    assert_eq!(
        r.types(),
        [mysql::TypeLonglong, mysql::TypeDouble, mysql::TypeLonglong]
    );
    assert_eq!(r.text(), [["1", "6", "6"]]);

    c.run("SET @a = NULL").await;
    let r = c.run("SELECT @a").await;
    assert_eq!(
        (r.names(), r.types(), r.text()),
        (vec!["@a"], vec![mysql::TypeVarString], vec![vec!["NULL"]])
    );

    c.run("SET @MixedCase = 42, @hex = 0x6162, @word = bare_word, @keep = 'keep', @n = 10")
        .await;
    assert_eq!(
        c.rows("SELECT @mixedcase, @MIXEDCASE, @hex + 0, @word")
            .await,
        [["42", "42", "24930", "bare_word"]]
    );
    c.run("SET @mode = @@time_zone").await;
    assert_eq!(c.rows("SELECT @mode = @@time_zone").await, [["1"]]);
    // Assigning NULL in an expression keeps the old value.
    assert_eq!(c.rows("SELECT @keep := NULL").await, [["NULL"]]);
    assert_eq!(c.rows("SELECT @keep").await, [["keep"]]);
    assert_eq!(c.rows("SELECT @n := @n + 5").await, [["15"]]);
    assert_eq!(c.rows("SELECT @n").await, [["15"]]);
}

#[tokio::test]
async fn a_prepared_set_of_user_variables() {
    let mut c = Client::new().await;
    let p = c.prepare("SET @v = ?").await.unwrap();
    assert_eq!((p.params, p.columns.len()), (1, 0));
    c.execute(p.id, &[Param::Str("abc")]).await.unwrap();
    let r = c.run("SELECT @v").await;
    assert_eq!(
        (r.columns[0].tp, r.columns[0].charset, r.text()),
        (
            mysql::TypeVarString,
            mysql::DefaultCollationID as u16,
            vec![vec!["abc"]]
        )
    );
    let p = c.prepare("SET @i = ?, @j = ? + 1").await.unwrap();
    assert_eq!((p.params, p.columns.len()), (2, 0));
    c.execute(p.id, &[Param::Int(10), Param::Int(20)])
        .await
        .unwrap();
    assert_eq!(c.rows("SELECT @i, @j").await, [["10", "21"]]);
}

/// With `tidb_enable_noop_variables` off on the cluster, SHOW leaves out the variables that do
/// nothing, and reading one warns.
///
/// This changes a value of the whole process: it must stay the only test here that writes
/// `tidb_enable_noop_variables`.
#[tokio::test]
async fn noop_variables() {
    use tidb_sessionctx::variable::session::sync_readonly_memory_globals;
    const NAME: &str = "tidb_enable_noop_variables";
    for (value, shown) in [("OFF", 0), ("ON", 1)] {
        // The server does this every time it reads the cluster's variables.
        sync_readonly_memory_globals(|name| (name == NAME).then(|| value.to_owned()));
        let mut c = Client::with_globals(&[(NAME, value)]).await;
        let rows = c.rows("SHOW VARIABLES LIKE 'query_cache_type'").await;
        assert_eq!(rows.len(), shown, "{value}");
        c.run("SELECT @@query_cache_type").await;
        let warning = [
            "Warning",
            "8145",
            "variable query_cache_type has no effect in TiDB",
        ];
        assert_eq!(c.warnings().await, vec![warning; 1 - shown], "{value}");
    }
}

/// Every variable that SHOW lists can be read with `@@`.
#[tokio::test]
async fn every_variable_can_be_read() {
    let mut c = Client::new().await;
    for scope in ["GLOBAL", "SESSION"] {
        let variables = c.rows(&format!("SHOW {scope} VARIABLES")).await;
        // `noop_variables` hides some of them for a moment.
        assert!(variables.len() > 400, "{scope}: {}", variables.len());
        for variable in variables {
            let name = &variable[0];
            assert_eq!(c.run(&format!("SELECT @@{name}")).await.rows.len(), 1);
        }
    }
}
