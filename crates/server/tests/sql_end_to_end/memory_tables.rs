//! The tables of `information_schema`, `performance_schema` and `metrics_schema`.

use std::fmt::Write as _;

use crate::client::{Client, Setup};

/// `text` without its `'2026-12-27 02:07:50.961'`.
fn without_times(text: &str) -> String {
    let parts: Vec<&str> = text
        .split('\'')
        .map(|p| if p.starts_with("20") { "" } else { p })
        .collect();
    parts.join("'")
}

/// Reads every memory table on a server without PD, TiKV or peers, and compares what each
/// answers with the list in `memory_tables.txt`. A table that is added, or whose reader changes,
/// shows up as a difference. (Without the cluster this differs from a Go server, so it runs on
/// tidb-rs only.) The clock is paused, which skips the waits between the attempts to reach a
/// Prometheus.
#[tokio::test(start_paused = true)]
async fn every_table_answers() {
    let mut c = Client::connect(Setup::default()).await;
    let mut got = String::new();
    let mut metrics = 0;
    for db in ["information_schema", "performance_schema", "metrics_schema"] {
        let mut tables = c.rows(&format!("SHOW TABLES FROM {db}")).await.concat();
        tables.sort();
        for table in tables {
            let name = table.to_lowercase();
            c.run(&format!("EXPLAIN SELECT * FROM {db}.{name}")).await;
            // The metrics need a Prometheus; without rows only the columns are read.
            let limit = if db == "metrics_schema" {
                " LIMIT 0"
            } else {
                ""
            };
            let answer = match c.query(&format!("SELECT * FROM {db}.{name}{limit}")).await {
                Ok(r) => {
                    let columns = c.rows(&format!("SHOW COLUMNS FROM {db}.{name}")).await;
                    let declared: Vec<&str> = columns.iter().map(|c| c[0].as_str()).collect();
                    assert_eq!(r.names(), declared, "{db}.{name}");
                    if r.rows.is_empty() { "empty" } else { "rows" }.to_owned()
                }
                Err(e) => format!("{} {}", e.code, without_times(&e.message)),
            };
            if db == "metrics_schema" {
                assert_eq!(answer, "empty", "{db}.{name}");
                metrics += 1;
            } else {
                writeln!(got, "{db}.{name}: {answer}").unwrap();
            }
        }
    }
    assert_eq!(metrics, 637);
    // `E2E_WRITE=1` writes the list.
    if std::env::var_os("E2E_WRITE").is_some() {
        std::fs::write(
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/sql_end_to_end/memory_tables.txt"
            ),
            &got,
        )
        .unwrap();
    }
    let want = include_str!("memory_tables.txt");
    for (got, want) in got.lines().zip(want.lines()) {
        assert_eq!(got, want);
    }
    assert_eq!(got.lines().count(), want.lines().count());
}

#[tokio::test]
async fn performance_schema() {
    let mut c = Client::new().await;
    assert_eq!(
        c.rows(
            "SELECT VARIABLE_NAME, VARIABLE_VALUE FROM performance_schema.session_variables \
             WHERE VARIABLE_NAME = 'autocommit'"
        )
        .await,
        [["autocommit", "ON"]]
    );
}

/// The conditions that the reader of an information_schema table takes.
#[tokio::test]
async fn conditions_are_pushed_into_the_reader() {
    let mut c = Client::new().await;
    let r = c
        .run(
            "EXPLAIN SELECT * FROM information_schema.tidb_index_usage \
             WHERE table_schema = 'test' AND index_name = 'idx_a'",
        )
        .await;
    let last = r.text().pop().unwrap();
    assert_eq!(
        last[3..],
        [
            "table:TIDB_INDEX_USAGE",
            r#"index_name:["idx_a"], table_schema:["test"]"#
        ]
    );
}
