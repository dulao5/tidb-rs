//! go-file: pkg/util/topsql/state/state.go
//!
//! Global Top SQL toggle and limit state (`D14.2 O-2`, TS-A + A1-strict).
//!
//! `tidb-rs` synchronizes `tidb_enable_top_sql` and `tidb_top_sql_max_*` from
//! `mysql.global_variables` into these atomics and attaches `ResourceGroupTag` to TiKV
//! requests; TiDB-side CPU profiling, statement-stats aggregation, and ng-monitoring gRPC
//! reporting live in `tidb_observe::topsql` (shipped in `D14.3`).

// Constants and statics keep Go names (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};

/// Go `topsqlstate.DefTiDBTopSQLEnable`.
pub const DefTiDBTopSQLEnable: bool = false;
/// Go `topsqlstate.DefTiDBTopSQLPrecisionSeconds`.
pub const DefTiDBTopSQLPrecisionSeconds: i64 = 1;
/// Go `topsqlstate.DefTiDBTopSQLMaxTimeSeriesCount`.
pub const DefTiDBTopSQLMaxTimeSeriesCount: i64 = 100;
/// Go `topsqlstate.DefTiDBTopSQLMaxMetaCount`.
pub const DefTiDBTopSQLMaxMetaCount: i64 = 5000;
/// Go `topsqlstate.DefTiDBTopSQLReportIntervalSeconds`.
pub const DefTiDBTopSQLReportIntervalSeconds: i64 = 60;
/// `tidb-rs` N9 (`#116`) default Top SQL sampling rate percentage (`0.0..=100.0`).
pub const DefTiDBTopSQLSampleRate: f64 = 100.0;

/// Go `topsqlstate.GlobalState.enable`.
pub static TopSQLEnable: AtomicBool = AtomicBool::new(DefTiDBTopSQLEnable);
/// Go `topsqlstate.GlobalState.PrecisionSeconds`.
pub static TopSQLPrecisionSeconds: AtomicI64 = AtomicI64::new(DefTiDBTopSQLPrecisionSeconds);
/// Go `topsqlstate.GlobalState.MaxStatementCount`.
pub static TopSQLMaxStatementCount: AtomicI64 = AtomicI64::new(DefTiDBTopSQLMaxTimeSeriesCount);
/// Go `topsqlstate.GlobalState.MaxCollect`.
pub static TopSQLMaxCollect: AtomicI64 = AtomicI64::new(DefTiDBTopSQLMaxMetaCount);
/// Go `topsqlstate.GlobalState.ReportIntervalSeconds`.
pub static TopSQLReportIntervalSeconds: AtomicI64 =
    AtomicI64::new(DefTiDBTopSQLReportIntervalSeconds);
/// `tidb-rs` N9 (`#116`) Top SQL sampling rate percentage stored as IEEE-754 `f64` bits.
static TopSQLSampleRateBits: AtomicU64 = AtomicU64::new(DefTiDBTopSQLSampleRate.to_bits());

/// EnableTopSQL enables the top SQL feature.
// go: EnableTopSQL L1
pub fn enable_top_sql() {
    TopSQLEnable.store(true, Ordering::SeqCst);
}

/// DisableTopSQL disables the top SQL feature.
// go: DisableTopSQL L1
pub fn disable_top_sql() {
    TopSQLEnable.store(false, Ordering::SeqCst);
}

/// TopSQLEnabled reports whether the top SQL feature is enabled.
// go: TopSQLEnabled L1
pub fn top_sql_enabled() -> bool {
    TopSQLEnable.load(Ordering::SeqCst)
}

/// Returns the configured `tidb_top_sql_sample_rate` percentage (`0.0..=100.0`, default `100.0`).
// glue: N9 (#116) Top SQL dynamic sample rate getter
pub fn top_sql_sample_rate() -> f64 {
    f64::from_bits(TopSQLSampleRateBits.load(Ordering::Relaxed))
}

/// Updates `tidb_top_sql_sample_rate`, clamping finite values into `0.0..=100.0`
/// (non-finite values are ignored).
// glue: N9 (#116) Top SQL dynamic sample rate setter
pub fn set_top_sql_sample_rate(rate: f64) {
    if !rate.is_finite() {
        return;
    }
    let clamped = rate.clamp(0.0, 100.0);
    TopSQLSampleRateBits.store(clamped.to_bits(), Ordering::Relaxed);
}

/// Effective Top SQL sampling rate: `0.0` whenever `tidb_enable_top_sql` is disabled
/// (spec §4.2, Lucky `#118`).
// glue: N9 (#116) effective Top SQL sample rate gated by TopSQLEnabled
pub fn effective_top_sql_sample_rate() -> f64 {
    if top_sql_enabled() {
        top_sql_sample_rate()
    } else {
        0.0
    }
}
