//! go-file: pkg/metrics/topsql.go
//!
//! Top SQL Prometheus metrics (Go `pkg/metrics/topsql.go`).

use std::sync::LazyLock;

use prometheus::HistogramVec;
use prometheus::IntCounterVec;

use crate::counter_vec;
use crate::exp_buckets;
use crate::histogram_vec;

/// Go `metrics.LblOK`.
pub const LBL_OK: &str = "ok";
/// Go `metrics.LblError`.
pub const LBL_ERROR: &str = "error";

/// Go `metrics.TopSQLIgnoredCounter`.
static TOPSQL_IGNORED_COUNTER: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        ("tidb", "topsql", "ignored_total"),
        "Counter of ignored top-sql metrics (register-sql, register-plan, collect-data and report-data), normally it should be 0.",
        &["type"],
    )
});

/// Go `metrics.TopSQLReportDurationHistogram`.
static TOPSQL_REPORT_DURATION_HISTOGRAM: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        ("tidb", "topsql", "report_duration_seconds"),
        "Bucket histogram of reporting time (s) to the top-sql agent",
        exp_buckets(0.001, 2.0, 24), // 1ms ~ 2.3h
        &["type", "result"],
    )
});

/// Go `metrics.TopSQLReportDataHistogram`.
static TOPSQL_REPORT_DATA_HISTOGRAM: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        ("tidb", "topsql", "report_data_total"),
        "Bucket histogram of reporting records/sql/plan count to the top-sql agent.",
        exp_buckets(1.0, 2.0, 20), // 1 ~ 524288
        &["type"],
    )
});

/// Initializes top-sql metrics in the default Prometheus registry.
// go: pkg/metrics/topsql.go InitTopSQLMetrics L1
pub fn init_topsql_metrics() {
    LazyLock::force(&TOPSQL_IGNORED_COUNTER);
    LazyLock::force(&TOPSQL_REPORT_DURATION_HISTOGRAM);
    LazyLock::force(&TOPSQL_REPORT_DATA_HISTOGRAM);
}

/// Returns the registered `tidb_topsql_ignored_total` counter vector.
// glue: accessor for `tidb_observe::topsql::reporter::metrics`
pub fn ignored_counter() -> &'static IntCounterVec {
    &TOPSQL_IGNORED_COUNTER
}

/// Returns the registered `tidb_topsql_report_duration_seconds` histogram vector.
// glue: accessor for `tidb_observe::topsql::reporter::metrics`
pub fn report_duration_histogram() -> &'static HistogramVec {
    &TOPSQL_REPORT_DURATION_HISTOGRAM
}

/// Returns the registered `tidb_topsql_report_data_total` histogram vector.
// glue: accessor for `tidb_observe::topsql::reporter::metrics`
pub fn report_data_histogram() -> &'static HistogramVec {
    &TOPSQL_REPORT_DATA_HISTOGRAM
}
