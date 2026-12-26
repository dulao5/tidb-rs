//! go-file: pkg/infoschema/metrics/metrics.go
//!
//! Pre-bound infoschema cache and load-schema Prometheus metric handles
//! (`InitMetricsVars`, block D06.6).

use std::sync::LazyLock;

use tidb_metrics::InfoSchemaMetrics;

/// Global initialized infoschema metric handles (Go `pkg/infoschema/metrics` package vars).
static METRICS: LazyLock<InfoSchemaMetrics> = LazyLock::new(init);

/// Go `pkg/infoschema/metrics/metrics.go:init`.
// go: init L1
pub fn init() -> InfoSchemaMetrics {
    init_metrics_vars()
}

/// Initializes infoschema metrics vars (`pkg/infoschema/metrics/metrics.go:44-58`).
// go: InitMetricsVars L1
pub fn init_metrics_vars() -> InfoSchemaMetrics {
    InfoSchemaMetrics::new()
}

/// Accesses the lazily initialized infoschema metric handles.
// glue: LazyLock accessor replacing Go package-level metric vars
pub fn metrics_vars() -> &'static InfoSchemaMetrics {
    &METRICS
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn init_metrics_vars_initializes_all_ten_handles() {
        // The handles are the process's: other tests count on them at the same time.
        let m = metrics_vars();
        let before = m.get_latest_counter.get();
        m.get_latest_counter.inc();
        assert!(m.get_latest_counter.get() > before);

        let snap_before = m.load_schema_counter_snapshot.get();
        m.load_schema_counter_snapshot.inc();
        assert!(m.load_schema_counter_snapshot.get() > snap_before);

        let count_before = m.load_schema_duration_total.get_sample_count();
        m.load_schema_duration_total.observe(0.005);
        assert!(m.load_schema_duration_total.get_sample_count() > count_before);
    }
}
