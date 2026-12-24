//! Integration tests for `ToggleSimplifiedMode` (`tidb_simplified_metrics`), `SetConstLabels` /
//! `wrapper::new_*`, and eager registration of `PANIC_TOTAL` / `MEMORY_USAGE` /
//! `ONGOING_TXN_DURATION`.
//!
//! Kept in its own test binary so mutating the process-global Prometheus default registry and
//! `CONST_LABELS` never races with unit tests in `crates/metrics/src/tests.rs`.

use std::time::Duration;

use prometheus::Opts;
use tidb_metrics::{ServerFacts, gather_text, registry, wrapper};

#[test]
fn toggle_simplified_mode_filters_exact_go_unused_metrics() {
    tidb_metrics::init(&ServerFacts {
        version: "v8.5.8-tidb-rs-test".to_owned(),
        git_hash: "0123456".to_owned(),
        maxprocs: 4,
    });

    // Touch every Vec in the simplified list (and a retained Grafana metric) so all 5
    // simplified families have active series before toggling.
    tidb_metrics::memory_usage_set("session", "inuse", 1024.0);
    let _is_m = tidb_metrics::InfoSchemaMetrics::new();
    tidb_metrics::token_acquired(Duration::ZERO);
    tidb_metrics::token_released();
    tidb_metrics::read_from_table_cache_inc();
    tidb_metrics::observe_load_table_cache_duration(0.005);
    tidb_metrics::panicked(tidb_metrics::PANIC_SESSION);
    tidb_metrics::observe_ongoing_txn_duration(false, 120.0);

    let simplified_families = [
        "tidb_server_load_table_cache_seconds",
        "tidb_domain_infocache_counters",
        "tidb_server_read_from_tablecache_total",
        "tidb_server_memory_usage",
        "tidb_server_tokens",
    ];
    let kept_families = [
        "tidb_server_connections",
        "tidb_server_query_total",
        "tidb_server_panic_total",
        "tidb_executor_ongoing_txn_duration_seconds",
    ];

    let before = gather_text();
    for fam in simplified_families.iter().chain(kept_families.iter()) {
        assert!(
            before.contains(&format!("# TYPE {fam} ")),
            "expected {fam} before simplified mode\n{before}"
        );
    }
    // Verify startup eager zero-valued series (Go init() -> InitMetricsVars parity):
    for expected in [
        r#"tidb_server_rc_check_ts_conflict_total{type="read_check"} 0"#,
        r#"tidb_server_rc_check_ts_conflict_total{type="write_check"} 0"#,
        r#"tidb_session_txn_state_entering_count{type="idle"} 0"#,
        r#"tidb_session_txn_state_entering_count{type="executing_sql"} 0"#,
        r#"tidb_session_txn_state_entering_count{type="acquiring_lock"} 0"#,
        r#"tidb_session_txn_state_entering_count{type="committing"} 0"#,
        r#"tidb_session_txn_state_entering_count{type="rolling_back"} 0"#,
        r#"tidb_session_txn_state_seconds_count{has_lock="false",type="idle"} 0"#,
        r#"tidb_session_txn_state_seconds_count{has_lock="true",type="committing"} 0"#,
        r#"tidb_executor_phase_duration_seconds_count{internal="0",phase="unknown"} 0"#,
        r#"tidb_executor_phase_duration_seconds_count{internal="1",phase="write-response"} 0"#,
        r#"tidb_statistics_pseudo_estimation_total{type="nodata"} 0"#,
        r#"tidb_statistics_pseudo_estimation_total{type="outdate"} 0"#,
    ] {
        assert!(
            before.contains(expected),
            "expected eager startup series `{expected}` in /metrics\n{before}"
        );
    }
    let phase_series = before
        .lines()
        .filter(|l| l.starts_with("tidb_executor_phase_duration_seconds_count{"))
        .count();
    assert_eq!(phase_series, 32, "expected 16 phases * 2 internal labels");
    let txn_dur_series = before
        .lines()
        .filter(|l| l.starts_with("tidb_session_txn_state_seconds_count{"))
        .count();
    assert_eq!(txn_dur_series, 10, "expected 5 states * 2 has_lock labels");

    // Enable simplified mode: the exact 5 ported unusedMetricsByGrafana collectors vanish.
    tidb_metrics::toggle_simplified_mode(true);
    assert!(registry::is_simplified_mode());
    let simplified = gather_text();
    for fam in &simplified_families {
        assert!(
            !simplified.contains(&format!("# TYPE {fam} ")),
            "expected {fam} to be filtered in simplified mode\n{simplified}"
        );
    }
    for fam in &kept_families {
        assert!(
            simplified.contains(&format!("# TYPE {fam} ")),
            "expected Grafana metric {fam} to remain in simplified mode\n{simplified}"
        );
    }

    // Idempotent second enable.
    tidb_metrics::toggle_simplified_mode(true);
    assert!(registry::is_simplified_mode());

    // Disable simplified mode: all 5 collectors are re-registered.
    tidb_metrics::toggle_simplified_mode(false);
    assert!(!registry::is_simplified_mode());
    let restored = gather_text();
    for fam in simplified_families.iter().chain(kept_families.iter()) {
        assert!(
            restored.contains(&format!("# TYPE {fam} ")),
            "expected {fam} to return after disabling simplified mode\n{restored}"
        );
    }
}

#[test]
fn wrapper_const_labels_and_summary_vec() {
    wrapper::set_const_labels(&["Cluster", "test-cluster"]);
    let sv = wrapper::new_summary_vec(
        Opts::new("test_phase_seconds", "Test summary vec.")
            .namespace("tidb")
            .subsystem("executor"),
        &["phase", "internal"],
    );
    let _ = prometheus::register(Box::new(sv.clone()));
    let obs = sv.with_label_values(&["build:final", "0"]);
    obs.observe(0.25);
    obs.observe(0.75);
    assert_eq!(obs.get_sample_count(), 2);
    assert!((obs.get_sample_sum() - 1.0).abs() < 1e-12);

    let text = gather_text();
    assert!(
        text.contains("# TYPE tidb_executor_test_phase_seconds summary"),
        "missing summary TYPE:\n{text}"
    );
    assert!(
        text.contains(
            "tidb_executor_test_phase_seconds_sum{cluster=\"test-cluster\",internal=\"0\",phase=\"build:final\"} 1"
        ),
        "missing summary sum with const label:\n{text}"
    );
    assert!(
        text.contains(
            "tidb_executor_test_phase_seconds_count{cluster=\"test-cluster\",internal=\"0\",phase=\"build:final\"} 2"
        ),
        "missing summary count with const label:\n{text}"
    );

    wrapper::set_const_labels(&[]);
}
