//! go-file: pkg/util/topsql/state/state.go
//!
//! Global Top SQL toggle and limit state (`D14.2 O-2`, TS-A + A1-strict).
//!
//! Under owner decision TS-A (`2026-12-20`), `tidb-rs` synchronizes `tidb_enable_top_sql`
//! and `tidb_top_sql_max_*` from `mysql.global_variables` into these atomics and attaches
//! `ResourceGroupTag` to TiKV requests; TiDB-side CPU profiling and ng-monitoring gRPC
//! reporting are deferred to `D14.3`.

// Constants and statics keep Go names (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};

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
