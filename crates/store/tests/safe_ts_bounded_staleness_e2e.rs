//! Live playground E2E verification of `TiKVDriver::open_with_options` enabling background
//! `SafeTsCache` refresh (`set_safe_ts_refresh_enabled(true)`) and `TIDB_BOUNDED_STALENESS`
//! returning the upper bound / real cluster safe_ts against Go TiDB v8.5.8.
//!
//! Usage (against an isolated patched-TiKV playground):
//! ```sh
//! TIDB_RS_E2E_PD_ADDR=127.0.0.1:2379 \
//! TIDB_RS_E2E_GO_PORT=4000 \
//! TIDB_RS_E2E_RS_PORT=14000 \
//! cargo test --locked -p tidb-store --test safe_ts_bounded_staleness_e2e -- --ignored --nocapture
//! ```

use std::process::Command;
use std::time::{Duration, Instant};

use tidb_store::driver::TiKVDriver;

fn run_mysql(port: u16, sql: &str) -> String {
    let out = Command::new("mysql")
        .args([
            "-h",
            "127.0.0.1",
            "-P",
            &port.to_string(),
            "-u",
            "root",
            "-N",
            "-B",
            "-e",
            sql,
        ])
        .output()
        .expect("spawn mysql client");
    assert!(
        out.status.success(),
        "mysql -P {port} failed for `{sql}`:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

#[ignore = "requires a live TiKV/PD + Go TiDB v8.5.8 + tidb-rs playground"]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_safe_ts_refresh_and_bounded_staleness_upper_bound() {
    let go_port: u16 = std::env::var("TIDB_RS_E2E_GO_PORT")
        .unwrap_or_else(|_| "4000".to_owned())
        .parse()
        .expect("valid TIDB_RS_E2E_GO_PORT");
    let rs_port: u16 = std::env::var("TIDB_RS_E2E_RS_PORT")
        .unwrap_or_else(|_| "14000".to_owned())
        .parse()
        .expect("valid TIDB_RS_E2E_RS_PORT");
    let pd_addr =
        std::env::var("TIDB_RS_E2E_PD_ADDR").unwrap_or_else(|_| "127.0.0.1:2379".to_owned());

    let sql_upper = "SELECT TIDB_BOUNDED_STALENESS('2020-01-01','2020-01-02')";

    // Wait for the live cluster's resolved_ts / safe_ts to warm up on Go TiDB v8.5.8 first.
    let warmup_deadline = Instant::now() + Duration::from_secs(30);
    let mut go_upper = run_mysql(go_port, sql_upper);
    while go_upper != "2020-01-02 00:00:00.000" && Instant::now() < warmup_deadline {
        tokio::time::sleep(Duration::from_millis(500)).await;
        go_upper = run_mysql(go_port, sql_upper);
    }

    // Give tidb-rs up to 5s to observe the cluster's warmed-up safe_ts as well.
    let rs_deadline = Instant::now() + Duration::from_secs(5);
    let mut rs_upper = run_mysql(rs_port, sql_upper);
    while rs_upper != "2020-01-02 00:00:00.000" && Instant::now() < rs_deadline {
        tokio::time::sleep(Duration::from_millis(500)).await;
        rs_upper = run_mysql(rs_port, sql_upper);
    }

    println!("SQL: {sql_upper}");
    println!("  Go v8.5.8 (:{go_port}) = {go_upper}");
    println!("  tidb-rs   (:{rs_port}) = {rs_upper}");

    // 2. Sliding recent-window check: TIDB_BOUNDED_STALENESS(NOW() - 600s, NOW()) must not clamp
    //    to the lower bound (NOW() - 600s).
    let sql_window = "SELECT TIMESTAMPDIFF(SECOND, NOW() - INTERVAL 600 SECOND, TIDB_BOUNDED_STALENESS(NOW() - INTERVAL 600 SECOND, NOW()))";
    let go_delta: i64 = run_mysql(go_port, sql_window)
        .parse()
        .expect("go delta int");
    let rs_delta: i64 = run_mysql(rs_port, sql_window)
        .parse()
        .expect("rs delta int");
    println!("SQL: {sql_window}");
    println!("  Go v8.5.8 (:{go_port}) = {go_delta}s above lower bound");
    println!("  tidb-rs   (:{rs_port}) = {rs_delta}s above lower bound");

    // 3. Direct TiKVDriver::open_with_options check: opening a store must enable background
    //    safe_ts refresh, converge to a non-zero global min safe_ts, and stop cleanly on close().
    let storage = TiKVDriver::new()
        .open(&format!("tikv://{pd_addr}"))
        .await
        .expect("open TiKV store via TiKVDriver");
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut min_safe_ts = storage.get_min_safe_ts("global");
    while min_safe_ts == 0 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(200)).await;
        min_safe_ts = storage.get_min_safe_ts("global");
    }
    println!("driver.open(tikv://{pd_addr}) min_safe_ts(global) = {min_safe_ts}");
    let close_res = storage.close();
    assert!(close_res.is_ok(), "store.close() failed: {close_res:?}");

    assert_eq!(go_upper, "2020-01-02 00:00:00.000");
    assert_eq!(
        rs_upper, go_upper,
        "TIDB_BOUNDED_STALENESS must return upper bound matching Go v8.5.8"
    );
    assert!(
        rs_delta > 500,
        "expected TIDB_BOUNDED_STALENESS(NOW()-600s, NOW()) near NOW() (>500s above lower bound), got {rs_delta}s"
    );
    assert!(
        min_safe_ts > 0,
        "expected TiKVDriver::open_with_options to enable safe_ts refresh and populate min_safe_ts > 0, got 0"
    );
}
