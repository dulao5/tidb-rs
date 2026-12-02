//! go-file: pkg/statistics/handle/metrics/metrics.go
//!
//! Statistics handle Prometheus metrics (`StatsHealthyGauges`, `DumpHistoricalStats*`).

#![allow(non_upper_case_globals)]

pub const StatsHealthyBucket0To50: usize = 0;
pub const StatsHealthyBucket50To55: usize = 1;
pub const StatsHealthyBucket55To60: usize = 2;
pub const StatsHealthyBucket60To70: usize = 3;
pub const StatsHealthyBucket70To80: usize = 4;
pub const StatsHealthyBucket80To100: usize = 5;
pub const StatsHealthyBucket100To100: usize = 6;
pub const StatsHealthyBucketTotal: usize = 7;
pub const StatsHealthyBucketUnneededAnalyze: usize = 8;
pub const StatsHealthyBucketPseudo: usize = 9;
pub const StatsHealthyBucketCount: usize = 10;

/// HealthyBucketConfig describes a single stats healthy bucket. UpperBound is
/// exclusive; configs with UpperBound <= 0 are special categories.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HealthyBucketConfig {
    pub index: usize,
    pub upper_bound: i64,
    pub label: &'static str,
}

/// HealthyBucketConfigs is the list of all healthy bucket configs.
pub const HealthyBucketConfigs: [HealthyBucketConfig; StatsHealthyBucketCount] = [
    HealthyBucketConfig {
        index: StatsHealthyBucket0To50,
        upper_bound: 50,
        label: "[0,50)",
    },
    HealthyBucketConfig {
        index: StatsHealthyBucket50To55,
        upper_bound: 55,
        label: "[50,55)",
    },
    HealthyBucketConfig {
        index: StatsHealthyBucket55To60,
        upper_bound: 60,
        label: "[55,60)",
    },
    HealthyBucketConfig {
        index: StatsHealthyBucket60To70,
        upper_bound: 70,
        label: "[60,70)",
    },
    HealthyBucketConfig {
        index: StatsHealthyBucket70To80,
        upper_bound: 80,
        label: "[70,80)",
    },
    HealthyBucketConfig {
        index: StatsHealthyBucket80To100,
        upper_bound: 100,
        label: "[80,100)",
    },
    HealthyBucketConfig {
        index: StatsHealthyBucket100To100,
        upper_bound: 101,
        label: "[100,100]",
    },
    // Technically [0,100] should be called "total", but we keep this label to stay
    // compatible with earlier versions.
    HealthyBucketConfig {
        index: StatsHealthyBucketTotal,
        upper_bound: 0,
        label: "[0,100]",
    },
    HealthyBucketConfig {
        index: StatsHealthyBucketUnneededAnalyze,
        upper_bound: 0,
        label: "unneeded analyze",
    },
    HealthyBucketConfig {
        index: StatsHealthyBucketPseudo,
        upper_bound: 0,
        label: "pseudo",
    },
];

// go: init L1
pub fn init() {
    init_metrics_vars();
}

/// InitMetricsVars init statistics metrics vars.
// go: InitMetricsVars L1
pub fn init_metrics_vars() {
    assert_eq!(
        HealthyBucketConfigs.len(),
        StatsHealthyBucketCount,
        "HealthyBucketConfigs length mismatch"
    );
    tidb_metrics::init_stats_metrics();
    for cfg in &HealthyBucketConfigs {
        // Touch each series so the label exists in Prometheus registry.
        let cur = tidb_metrics::stats_healthy(cfg.label);
        tidb_metrics::stats_healthy_set(cfg.label, cur);
    }
}

/// Sets the gauge for bucket `idx`.
// glue: setter for StatsHealthyGauges[idx]
pub fn set_stats_healthy_gauge(idx: usize, val: f64) {
    if let Some(cfg) = HealthyBucketConfigs.get(idx) {
        tidb_metrics::stats_healthy_set(cfg.label, val);
    }
}

/// Increments `DumpHistoricalStatsSuccessCounter`.
// glue: counter helper for DumpHistoricalStatsSuccessCounter
pub fn inc_dump_historical_stats_success() {
    tidb_metrics::historical_stats_inc("dump", "success");
}

/// Increments `DumpHistoricalStatsFailedCounter`.
// glue: counter helper for DumpHistoricalStatsFailedCounter
pub fn inc_dump_historical_stats_failed() {
    tidb_metrics::historical_stats_inc("dump", "fail");
}
