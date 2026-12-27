//! `tidb_session_execute_duration_seconds` and `tidb_session_resource_group_query_total` count each
//! statement that runs once. A test binary of its own, because the metrics are global.

#[allow(dead_code)]
#[path = "sql_end_to_end/client.rs"]
mod client;
#[allow(dead_code)]
#[path = "sql_end_to_end/store.rs"]
mod store;

use client::Client;

/// (samples of the execute duration, statements of the default resource group)
fn counts() -> (u64, u64) {
    let series =
        "tidb_session_resource_group_query_total{name=\"default\",resource_group=\"default\"} ";
    let text = tidb_metrics::gather_text();
    let queries = text
        .lines()
        .find_map(|l| l.strip_prefix(series))
        .map_or(0, |v| v.parse().unwrap());
    let durations = tidb_metrics::execute_duration_observer(false).get_sample_count();
    (durations, queries)
}

#[tokio::test]
async fn each_executed_statement_is_counted_once() {
    let mut c = Client::new().await;
    c.run("SET tidb_multi_statement_mode = 'ON'").await;
    // (statement, how many times it runs in Go v8.5.8)
    for (sql, executed) in [
        ("SELECT 1 + 1", 1),
        ("SET @a = 1", 1),
        ("SELECT 1; SELECT 2; SELECT 3", 3),
        ("SELEC 1", 0),
        ("SELECT no_such_column", 0),
    ] {
        let before = counts();
        if executed == 0 {
            c.fail(sql).await;
        } else {
            c.run_all(sql).await;
        }
        let after = counts();
        assert_eq!(
            (after.0 - before.0, after.1 - before.1),
            (executed, executed),
            "{sql}"
        );
    }

    let seconds = || tidb_metrics::execute_duration_observer(false).get_sample_sum();
    let before = seconds();
    c.run("SELECT SLEEP(0.05)").await;
    let took = seconds() - before;
    assert!((0.05..5.0).contains(&took), "{took}");
}
