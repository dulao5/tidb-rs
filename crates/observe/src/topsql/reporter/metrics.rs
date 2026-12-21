//! go-file: pkg/util/topsql/reporter/metrics/metrics.go
//!
//! Pre-resolved Prometheus metric handles for the Top SQL reporter.

use std::sync::LazyLock;

use prometheus::{Histogram, IntCounter};
use tidb_metrics::topsql::{
    LBL_ERROR, LBL_OK, ignored_counter, init_topsql_metrics, report_data_histogram,
    report_duration_histogram,
};

/// Pre-resolved child metrics for the Top SQL reporter.
pub struct ReporterMetrics {
    pub ignore_exceed_sql_counter: IntCounter,
    pub ignore_exceed_plan_counter: IntCounter,
    pub ignore_collect_channel_full_counter: IntCounter,
    pub ignore_collect_stmt_channel_full_counter: IntCounter,
    pub ignore_report_channel_full_counter: IntCounter,
    pub report_all_duration_succ_histogram: Histogram,
    pub report_all_duration_failed_histogram: Histogram,
    pub report_record_duration_succ_histogram: Histogram,
    pub report_record_duration_failed_histogram: Histogram,
    pub report_sql_duration_succ_histogram: Histogram,
    pub report_sql_duration_failed_histogram: Histogram,
    pub report_plan_duration_succ_histogram: Histogram,
    pub report_plan_duration_failed_histogram: Histogram,
    pub topsql_report_record_counter_histogram: Histogram,
    pub topsql_report_sql_count_histogram: Histogram,
    pub topsql_report_plan_count_histogram: Histogram,
}

static REPORTER_METRICS: LazyLock<ReporterMetrics> = LazyLock::new(build_metrics_vars);

// glue: constructs pre-resolved child counters/histograms on first access
fn build_metrics_vars() -> ReporterMetrics {
    init_topsql_metrics();
    let ignored = ignored_counter();
    let duration = report_duration_histogram();
    let data = report_data_histogram();
    ReporterMetrics {
        ignore_exceed_sql_counter: ignored.with_label_values(&["ignore_exceed_sql"]),
        ignore_exceed_plan_counter: ignored.with_label_values(&["ignore_exceed_plan"]),
        ignore_collect_channel_full_counter: ignored
            .with_label_values(&["ignore_collect_channel_full"]),
        ignore_collect_stmt_channel_full_counter: ignored
            .with_label_values(&["ignore_collect_stmt_channel_full"]),
        ignore_report_channel_full_counter: ignored
            .with_label_values(&["ignore_report_channel_full"]),
        report_all_duration_succ_histogram: duration.with_label_values(&["all", LBL_OK]),
        report_all_duration_failed_histogram: duration.with_label_values(&["all", LBL_ERROR]),
        report_record_duration_succ_histogram: duration.with_label_values(&["record", LBL_OK]),
        report_record_duration_failed_histogram: duration.with_label_values(&["record", LBL_ERROR]),
        report_sql_duration_succ_histogram: duration.with_label_values(&["sql", LBL_OK]),
        report_sql_duration_failed_histogram: duration.with_label_values(&["sql", LBL_ERROR]),
        report_plan_duration_succ_histogram: duration.with_label_values(&["plan", LBL_OK]),
        report_plan_duration_failed_histogram: duration.with_label_values(&["plan", LBL_ERROR]),
        topsql_report_record_counter_histogram: data.with_label_values(&["record"]),
        topsql_report_sql_count_histogram: data.with_label_values(&["sql"]),
        topsql_report_plan_count_histogram: data.with_label_values(&["plan"]),
    }
}

/// Package init equivalent: forces metric registration on demand (Rust uses `LazyLock`).
// go: init L2 (Rust initializes statics lazily via LazyLock instead of Go package init)
pub fn init() {
    init_metrics_vars();
}

/// InitMetricsVars initializes Top SQL reporter metric handles.
// go: InitMetricsVars L1
pub fn init_metrics_vars() {
    LazyLock::force(&REPORTER_METRICS);
}

/// Returns the pre-resolved Top SQL reporter metric handles.
// glue: global metrics accessor
pub fn reporter_metrics() -> &'static ReporterMetrics {
    &REPORTER_METRICS
}
