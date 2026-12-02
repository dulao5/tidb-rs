//! go-file: pkg/statistics/handle/cache/internal/metrics/metrics.go
//!
//! Statistics cache Prometheus counters and gauges.

// go: init L1
pub fn init() {
    init_metrics_vars();
}

// go: initMetricsVars L1
pub fn init_metrics_vars() {
    tidb_metrics::init_stats_metrics();
    for label in ["miss", "hit", "update", "del", "evict", "reject"] {
        let _ = tidb_metrics::stats_cache_op_total(label);
    }
    for label in ["track", "capacity"] {
        let cur = tidb_metrics::stats_cache_val(label);
        tidb_metrics::stats_cache_val_set(label, cur);
    }
}

// glue: MissCounter.Add(1)
pub fn inc_miss() {
    tidb_metrics::stats_cache_op_inc("miss");
}

// glue: HitCounter.Add(1)
pub fn inc_hit() {
    tidb_metrics::stats_cache_op_inc("hit");
}

// glue: UpdateCounter.Inc()
pub fn inc_update() {
    tidb_metrics::stats_cache_op_inc("update");
}

// glue: DelCounter.Inc()
pub fn inc_del() {
    tidb_metrics::stats_cache_op_inc("del");
}

// glue: EvictCounter.Inc()
pub fn inc_evict() {
    tidb_metrics::stats_cache_op_inc("evict");
}

// glue: RejectCounter.Inc()
pub fn inc_reject() {
    tidb_metrics::stats_cache_op_inc("reject");
}

// glue: CostGauge.Set(v)
pub fn set_cost(v: f64) {
    tidb_metrics::stats_cache_val_set("track", v);
}

// glue: CapacityGauge.Set(v)
pub fn set_capacity(v: f64) {
    tidb_metrics::stats_cache_val_set("capacity", v);
}
