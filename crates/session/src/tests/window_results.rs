//! End-to-end window function and shuffle executor tests (`WindowExec`, `PipelinedWindowExec`,
//! `ShuffleExec`, `ShuffleReceiverExec`, and `EXPLAIN` / `EXPLAIN ANALYZE` `ShuffleReceiver`
//! rendering) over `join_tables_store()` (`t2` has 4 partitions including `NULL`, ties, and
//! `NULL` values).

use super::join_results::{explain_rows, join_tables_session, join_tables_store, runtime};
use super::sbtest_results::run_text;

/// Runs every window function and frame shape across all 4 execution modes:
/// - `WindowExec` direct (`pipelined=OFF, concurrency=1`)
/// - `PipelinedWindowExec` direct (`pipelined=ON, concurrency=1`)
/// - `ShuffleExec` + `WindowExec` (`pipelined=OFF, concurrency=4`)
/// - `ShuffleExec` + `PipelinedWindowExec` (`pipelined=ON, concurrency=4`)
///
/// Verifies identical rows across all 4 modes and exact match against Go TiDB v8.5.8.
#[test]
fn window_exec_all_four_modes_match_go() {
    let rt = runtime();
    let _enter = rt.enter();
    let store = join_tables_store();

    // `t2` rows: (a, b) = (1, 2), (1, 5), (2, 3), (3, NULL), (NULL, 7), (1, 20), (3, 9).
    let queries: &[(&str, Vec<Vec<&str>>)] = &[
        // Ranking functions with ties & NULL partitions.
        (
            "SELECT a, b, \
                ROW_NUMBER() OVER (PARTITION BY a ORDER BY b), \
                RANK() OVER (PARTITION BY a ORDER BY b), \
                DENSE_RANK() OVER (PARTITION BY a ORDER BY b), \
                NTILE(2) OVER (PARTITION BY a ORDER BY b), \
                PERCENT_RANK() OVER (PARTITION BY a ORDER BY b), \
                CUME_DIST() OVER (PARTITION BY a ORDER BY b) \
             FROM t2 ORDER BY a, b",
            vec![
                vec!["NULL", "7", "1", "1", "1", "1", "0", "1"],
                vec!["1", "2", "1", "1", "1", "1", "0", "0.3333333333333333"],
                vec!["1", "5", "2", "2", "2", "1", "0.5", "0.6666666666666666"],
                vec!["1", "20", "3", "3", "3", "2", "1", "1"],
                vec!["2", "3", "1", "1", "1", "1", "0", "1"],
                vec!["3", "NULL", "1", "1", "1", "1", "0", "0.5"],
                vec!["3", "9", "2", "2", "2", "2", "1", "1"],
            ],
        ),
        // Value functions (FIRST_VALUE / LAST_VALUE / NTH_VALUE / LEAD / LAG).
        (
            "SELECT a, b, \
                FIRST_VALUE(b) OVER (PARTITION BY a ORDER BY b), \
                LAST_VALUE(b) OVER (PARTITION BY a ORDER BY b ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), \
                NTH_VALUE(b, 2) OVER (PARTITION BY a ORDER BY b ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), \
                LEAD(b, 1, -1) OVER (PARTITION BY a ORDER BY b), \
                LAG(b, 1, -2) OVER (PARTITION BY a ORDER BY b) \
             FROM t2 ORDER BY a, b",
            vec![
                vec!["NULL", "7", "7", "7", "NULL", "-1", "-2"],
                vec!["1", "2", "2", "20", "5", "5", "-2"],
                vec!["1", "5", "2", "20", "5", "20", "2"],
                vec!["1", "20", "2", "20", "5", "-1", "5"],
                vec!["2", "3", "3", "3", "NULL", "-1", "-2"],
                vec!["3", "NULL", "NULL", "9", "9", "9", "-2"],
                vec!["3", "9", "NULL", "9", "9", "-1", "NULL"],
            ],
        ),
        // Whole-partition & unpartitioned aggregates.
        (
            "SELECT a, b, \
                SUM(b) OVER (), \
                COUNT(b) OVER (), \
                SUM(b) OVER (PARTITION BY a), \
                COUNT(b) OVER (PARTITION BY a), \
                MIN(b) OVER (PARTITION BY a), \
                MAX(b) OVER (PARTITION BY a) \
             FROM t2 ORDER BY a, b",
            vec![
                vec!["NULL", "7", "46", "6", "7", "1", "7", "7"],
                vec!["1", "2", "46", "6", "27", "3", "2", "20"],
                vec!["1", "5", "46", "6", "27", "3", "2", "20"],
                vec!["1", "20", "46", "6", "27", "3", "2", "20"],
                vec!["2", "3", "46", "6", "3", "1", "3", "3"],
                vec!["3", "NULL", "46", "6", "9", "1", "9", "9"],
                vec!["3", "9", "46", "6", "9", "1", "9", "9"],
            ],
        ),
        // ROWS sliding & empty frames.
        (
            "SELECT a, b, \
                SUM(b) OVER (PARTITION BY a ORDER BY b ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), \
                MIN(b) OVER (PARTITION BY a ORDER BY b ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), \
                MAX(b) OVER (PARTITION BY a ORDER BY b ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), \
                COUNT(b) OVER (PARTITION BY a ORDER BY b ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING), \
                SUM(b) OVER (PARTITION BY a ORDER BY b ROWS BETWEEN 3 PRECEDING AND 2 PRECEDING) \
             FROM t2 ORDER BY a, b",
            vec![
                vec!["NULL", "7", "7", "7", "7", "0", "NULL"],
                vec!["1", "2", "7", "2", "5", "1", "NULL"],
                vec!["1", "5", "27", "2", "20", "0", "NULL"],
                vec!["1", "20", "25", "5", "20", "0", "2"],
                vec!["2", "3", "3", "3", "3", "0", "NULL"],
                vec!["3", "NULL", "9", "9", "9", "0", "NULL"],
                vec!["3", "9", "9", "9", "9", "0", "NULL"],
            ],
        ),
        // RANGE frames: ASC, DESC, and empty range bounds.
        (
            "SELECT a, b, \
                SUM(b) OVER (PARTITION BY a ORDER BY b RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING), \
                SUM(b) OVER (PARTITION BY a ORDER BY b DESC RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING), \
                COUNT(b) OVER (PARTITION BY a ORDER BY b RANGE BETWEEN 10 FOLLOWING AND 20 FOLLOWING) \
             FROM t2 ORDER BY a, b",
            vec![
                vec!["NULL", "7", "7", "7", "0"],
                vec!["1", "2", "7", "7", "1"],
                vec!["1", "5", "7", "7", "1"],
                vec!["1", "20", "20", "20", "0"],
                vec!["2", "3", "3", "3", "0"],
                vec!["3", "NULL", "NULL", "NULL", "0"],
                vec!["3", "9", "9", "9", "0"],
            ],
        ),
        // LIMIT over ShuffleExec (verifies early Close does not deadlock).
        (
            "SELECT COUNT(*) FROM (SELECT SUM(b) OVER (PARTITION BY a) AS s FROM t2 LIMIT 3) d",
            vec![vec!["3"]],
        ),
    ];

    for (pipelined, concurrency) in [(false, 1), (true, 1), (false, 4), (true, 4)] {
        let mut s = join_tables_session(&store);
        s.vars_mut()
            .set_system_var(
                "tidb_enable_pipelined_window_function",
                if pipelined { "ON" } else { "OFF" },
            )
            .unwrap();
        s.vars_mut()
            .set_system_var("tidb_window_concurrency", &concurrency.to_string())
            .unwrap();

        for (sql, want) in queries {
            let (_cols, rows) = run_text(&mut s, sql).unwrap_or_else(|e| {
                panic!("pipelined={pipelined} concurrency={concurrency} `{sql}` failed: {e}")
            });
            let want_owned: Vec<Vec<String>> = want
                .iter()
                .map(|r| r.iter().map(|v| (*v).to_owned()).collect())
                .collect();
            assert_eq!(
                rows, want_owned,
                "pipelined={pipelined} concurrency={concurrency} `{sql}`"
            );
        }
    }
}

/// Verifies that both `EXPLAIN FORMAT='brief'` and `EXPLAIN ANALYZE` render `ShuffleReceiver`
/// under `Sort` inside `Shuffle` (matching Go `buildShuffle`'s stub insertion without mutating
/// shared plans), and that `EXPLAIN ANALYZE` records real `actRows` on `ShuffleReceiver` and
/// `ShuffleConcurrency:4` on `Shuffle`.
#[test]
fn window_explain_and_explain_analyze_shuffle_receiver() {
    let rt = runtime();
    let _enter = rt.enter();
    let store = join_tables_store();
    let mut s = join_tables_session(&store);
    s.vars_mut()
        .set_system_var("tidb_window_concurrency", "4")
        .unwrap();

    // 1. Plain EXPLAIN FORMAT='brief': Shuffle -> Window -> Sort -> ShuffleReceiver -> TableReader
    let explain = explain_rows(
        &mut s,
        "EXPLAIN FORMAT='brief' SELECT SUM(b) OVER (PARTITION BY a ORDER BY b) FROM t2",
    );
    let ops: Vec<&str> = explain.iter().map(|r| r[0].as_str()).collect();
    assert!(
        ops.iter()
            .any(|op| op.contains("Shuffle") && !op.contains("ShuffleReceiver")),
        "expected Shuffle in EXPLAIN: {ops:?}"
    );
    assert!(
        ops.iter().any(|op| op.contains("Window")),
        "expected Window in EXPLAIN: {ops:?}"
    );
    assert!(
        ops.iter().any(|op| op.contains("ShuffleReceiver")),
        "expected ShuffleReceiver in EXPLAIN: {ops:?}"
    );

    // 2. EXPLAIN ANALYZE: Shuffle reports ShuffleConcurrency:4 and ShuffleReceiver reports actRows=7.
    let (_cols, analyze) = run_text(
        &mut s,
        "EXPLAIN ANALYZE SELECT SUM(b) OVER (PARTITION BY a ORDER BY b) FROM t2",
    )
    .expect("EXPLAIN ANALYZE shuffled window");
    let shuffle_row = analyze
        .iter()
        .find(|r| r[0].contains("Shuffle_"))
        .unwrap_or_else(|| panic!("missing Shuffle row in EXPLAIN ANALYZE: {analyze:?}"));
    assert_eq!(shuffle_row[2], "7", "Shuffle actRows: {shuffle_row:?}");
    assert!(
        shuffle_row[5].contains("ShuffleConcurrency:4"),
        "expected ShuffleConcurrency:4 in Shuffle execution info: {shuffle_row:?}"
    );
    let receiver_row = analyze
        .iter()
        .find(|r| r[0].contains("ShuffleReceiver_"))
        .unwrap_or_else(|| panic!("missing ShuffleReceiver row in EXPLAIN ANALYZE: {analyze:?}"));
    assert_eq!(
        receiver_row[2], "7",
        "ShuffleReceiver actRows must match executed rows (matching stub ID in RuntimeStatsColl): {receiver_row:?}"
    );
}

/// R84 (#1149): Regression test for re-opening `WindowExec` on the inner side of an Apply
/// (correlated subquery) with `tidb_enable_pipelined_window_function = 0` at both
/// `tidb_window_concurrency = 1` (direct `WindowExec`) and `tidb_window_concurrency = 4`
/// (`ShuffleExec -> WindowExec`).
///
/// Go TiDB v8.5.8's `WindowExec` omits `Open()`, so `executed` stays `true` after the first outer
/// row and every subsequent outer row receives an empty inner result (`NULL` for `MAX(rn)`, `0`
/// for `COUNT(*)`) — or hangs indefinitely under `ShuffleExec`. Rust's `WindowExec::open` resets
/// per-execution state and returns the true per-outer-row values in both modes.
#[test]
fn r84_correlated_subquery_window_reopen_pipelined_off_conc_1_and_4() {
    let rt = runtime();
    let _enter = rt.enter();
    let store = join_tables_store();

    // `t2` rows: (a, b) = (1, 2), (1, 5), (2, 3), (3, NULL), (NULL, 7), (1, 20), (3, 9).
    // Counts per `a`: a=1 -> 3, a=2 -> 1, a=3 -> 2, a=NULL -> 0 (NULL for MAX, 0 for COUNT).
    // Ordered by `u.b` (NULL first):
    //   (3, NULL) -> (2, 2)
    //   (1, 2)    -> (3, 3)
    //   (2, 3)    -> (1, 1)
    //   (1, 5)    -> (3, 3)
    //   (NULL, 7) -> (NULL, 0)
    //   (3, 9)    -> (2, 2)
    //   (1, 20)   -> (3, 3)
    let expected: Vec<Vec<&str>> = vec![
        vec!["3", "NULL", "2", "2"],
        vec!["1", "2", "3", "3"],
        vec!["2", "3", "1", "1"],
        vec!["1", "5", "3", "3"],
        vec!["NULL", "7", "NULL", "0"],
        vec!["3", "9", "2", "2"],
        vec!["1", "20", "3", "3"],
    ];

    // Variant 1: ORDER BY only (matches #1149 repro shape); Variant 2: PARTITION BY + ORDER BY
    // (guaranteed to insert `Shuffle` under `Apply` at `tidb_window_concurrency = 4`).
    let sql_order_only = "\
        SELECT u.a, u.b, \
               (SELECT MAX(rn) FROM (SELECT ROW_NUMBER() OVER (ORDER BY b) rn FROM t2 WHERE t2.a = u.a) x), \
               (SELECT COUNT(*) FROM (SELECT ROW_NUMBER() OVER (ORDER BY b) rn FROM t2 WHERE t2.a = u.a) x) \
        FROM t2 u ORDER BY u.b";
    let sql_partitioned = "\
        SELECT u.a, u.b, \
               (SELECT MAX(rn) FROM (SELECT ROW_NUMBER() OVER (PARTITION BY a ORDER BY b) rn FROM t2 WHERE t2.a = u.a) x), \
               (SELECT COUNT(*) FROM (SELECT ROW_NUMBER() OVER (PARTITION BY a ORDER BY b) rn FROM t2 WHERE t2.a = u.a) x) \
        FROM t2 u ORDER BY u.b";

    for conc in ["1", "4"] {
        let mut s = join_tables_session(&store);
        s.vars_mut()
            .set_system_var("tidb_enable_pipelined_window_function", "0")
            .unwrap();
        s.vars_mut()
            .set_system_var("tidb_window_concurrency", conc)
            .unwrap();

        for (label, sql, expect_shuffle_at_4) in [
            ("order_only", sql_order_only, false),
            ("partitioned", sql_partitioned, true),
        ] {
            let explain = explain_rows(&mut s, &format!("EXPLAIN FORMAT='brief' {sql}"));
            let ops: Vec<&str> = explain.iter().map(|r| r[0].as_str()).collect();
            assert!(
                ops.iter().any(|op| op.contains("Apply")),
                "conc={conc} {label}: expected Apply in EXPLAIN: {ops:?}"
            );
            assert!(
                ops.iter().any(|op| op.contains("Window")),
                "conc={conc} {label}: expected Window in EXPLAIN: {ops:?}"
            );
            if conc == "4" && expect_shuffle_at_4 {
                assert!(
                    ops.iter()
                        .any(|op| op.contains("Shuffle") && !op.contains("ShuffleReceiver")),
                    "conc={conc} {label}: expected Shuffle under Apply in EXPLAIN: {ops:?}"
                );
            }

            let (_cols, rows) = run_text(&mut s, sql)
                .unwrap_or_else(|e| panic!("conc={conc} {label} failed: {e:?}"));
            let got: Vec<Vec<&str>> = rows
                .iter()
                .map(|r| r.iter().map(String::as_str).collect())
                .collect();
            assert_eq!(
                got, expected,
                "R84 mismatch at pipelined=0 conc={conc} ({label})"
            );
        }
    }
}
