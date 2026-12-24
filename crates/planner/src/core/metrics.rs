//! go-file: pkg/planner/core/metrics/metrics.go
//!
//! Planner core Prometheus metric handles (pseudo estimation & plan cache hit/miss/instance gauges).

use std::sync::{Arc, LazyLock};

use tidb_metrics::{Gauge, IntCounter, StripedIntCounter};

/// Pre-resolved planner core metric handles (`pkg/planner/core/metrics/metrics.go:23-36`).
pub struct PlannerCoreMetricsVars {
    pub pseudo_estimation_not_available: IntCounter,
    pub pseudo_estimation_outdate: IntCounter,
    prepared_plan_cache_hit_counter: Arc<StripedIntCounter>,
    non_prepared_plan_cache_hit_counter: Arc<StripedIntCounter>,
    prepared_plan_cache_miss_counter: IntCounter,
    non_prepared_plan_cache_miss_counter: IntCounter,
    non_prepared_plan_cache_unsupported_counter: IntCounter,
    session_plan_cache_instance_plan_num_counter: Gauge,
    session_plan_cache_instance_memory_usage: Gauge,
    instance_plan_cache_instance_plan_num_counter: Gauge,
    instance_plan_cache_instance_memory_usage: Gauge,
    instance_plan_cache_instance_num_evict: Gauge,
}

static METRICS: LazyLock<PlannerCoreMetricsVars> = LazyLock::new(init);

// go: init L1
fn init() -> PlannerCoreMetricsVars {
    init_metrics_vars()
}

/// Initializes planner core metric vars (`pkg/planner/core/metrics/metrics.go:43`).
// go: InitMetricsVars L1
pub fn init_metrics_vars() -> PlannerCoreMetricsVars {
    PlannerCoreMetricsVars {
        pseudo_estimation_not_available: tidb_metrics::pseudo_estimation_counter("nodata"),
        pseudo_estimation_outdate: tidb_metrics::pseudo_estimation_counter("outdate"),
        prepared_plan_cache_hit_counter: tidb_metrics::plan_cache_hit_counter(false),
        non_prepared_plan_cache_hit_counter: tidb_metrics::plan_cache_hit_counter(true),
        prepared_plan_cache_miss_counter: tidb_metrics::plan_cache_miss_counter(false),
        non_prepared_plan_cache_miss_counter: tidb_metrics::plan_cache_miss_counter(true),
        non_prepared_plan_cache_unsupported_counter:
            tidb_metrics::non_prep_plan_cache_unsupported_counter(),
        session_plan_cache_instance_plan_num_counter: tidb_metrics::plan_cache_instance_num_gauge(
            false,
        ),
        session_plan_cache_instance_memory_usage: tidb_metrics::plan_cache_instance_memory_gauge(
            false,
        ),
        instance_plan_cache_instance_plan_num_counter: tidb_metrics::plan_cache_instance_num_gauge(
            true,
        ),
        instance_plan_cache_instance_memory_usage: tidb_metrics::plan_cache_instance_memory_gauge(
            true,
        ),
        instance_plan_cache_instance_num_evict: tidb_metrics::plan_cache_instance_evict_gauge(),
    }
}

/// Returns `PseudoEstimationNotAvailable` (`tidb_statistics_pseudo_estimation_total{type="nodata"}`).
// glue: accessor for PseudoEstimationNotAvailable
pub fn pseudo_estimation_not_available() -> &'static IntCounter {
    &METRICS.pseudo_estimation_not_available
}

/// Returns `PseudoEstimationOutdate` (`tidb_statistics_pseudo_estimation_total{type="outdate"}`).
// glue: accessor for PseudoEstimationOutdate
pub fn pseudo_estimation_outdate() -> &'static IntCounter {
    &METRICS.pseudo_estimation_outdate
}

/// Returns the prepared or non-prepared plan cache hit counter (`pkg/planner/core/metrics/metrics.go:60`).
// go: GetPlanCacheHitCounter L1
pub fn get_plan_cache_hit_counter(is_non_prepared: bool) -> &'static StripedIntCounter {
    if is_non_prepared {
        &METRICS.non_prepared_plan_cache_hit_counter
    } else {
        &METRICS.prepared_plan_cache_hit_counter
    }
}

/// Returns the prepared or non-prepared plan cache miss counter (`pkg/planner/core/metrics/metrics.go:68`).
// go: GetPlanCacheMissCounter L1
pub fn get_plan_cache_miss_counter(is_non_prepared: bool) -> &'static IntCounter {
    if is_non_prepared {
        &METRICS.non_prepared_plan_cache_miss_counter
    } else {
        &METRICS.prepared_plan_cache_miss_counter
    }
}

/// Returns the non-prepared plan cache unsupported counter (`pkg/planner/core/metrics/metrics.go:76`).
// go: GetNonPrepPlanCacheUnsupportedCounter L1
pub fn get_non_prep_plan_cache_unsupported_counter() -> &'static IntCounter {
    &METRICS.non_prepared_plan_cache_unsupported_counter
}

/// Returns the session or instance plan cache plan count gauge (`pkg/planner/core/metrics/metrics.go:81`).
// go: GetPlanCacheInstanceNumCounter L1
pub fn get_plan_cache_instance_num_counter(instance_plan_cache: bool) -> &'static Gauge {
    if instance_plan_cache {
        &METRICS.instance_plan_cache_instance_plan_num_counter
    } else {
        &METRICS.session_plan_cache_instance_plan_num_counter
    }
}

/// Returns the session or instance plan cache memory usage gauge (`pkg/planner/core/metrics/metrics.go:89`).
// go: GetPlanCacheInstanceMemoryUsage L1
pub fn get_plan_cache_instance_memory_usage(instance_plan_cache: bool) -> &'static Gauge {
    if instance_plan_cache {
        &METRICS.instance_plan_cache_instance_memory_usage
    } else {
        &METRICS.session_plan_cache_instance_memory_usage
    }
}

/// Returns the instance plan cache eviction gauge (`pkg/planner/core/metrics/metrics.go:97`).
// go: GetPlanCacheInstanceEvict L1
pub fn get_plan_cache_instance_evict() -> &'static Gauge {
    &METRICS.instance_plan_cache_instance_num_evict
}
