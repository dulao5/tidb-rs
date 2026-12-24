//! go-file: pkg/sessiontxn/isolation/metrics/metrics.go
//!
//! Isolation metrics vars (`RcReadCheckTSWriteConfilictCounter`, `RcWriteCheckTSWriteConfilictCounter`).

use std::sync::LazyLock;

use tidb_metrics::IntCounter;

/// Go `metrics.LblRCReadCheckTS` (`pkg/metrics/session.go:279`).
pub const LBL_RC_READ_CHECK_TS: &str = "read_check";
/// Go `metrics.LblRCWriteCheckTS` (`pkg/metrics/session.go:280`).
pub const LBL_RC_WRITE_CHECK_TS: &str = "write_check";

/// Pre-resolved isolation conflict counters (`pkg/sessiontxn/isolation/metrics/metrics.go:23-26`).
pub struct IsolationMetricsVars {
    pub rc_read_check_ts_write_conflict: IntCounter,
    pub rc_write_check_ts_write_conflict: IntCounter,
}

static METRICS: LazyLock<IsolationMetricsVars> = LazyLock::new(init);

// go: init L1
fn init() -> IsolationMetricsVars {
    init_metrics_vars()
}

/// Initializes isolation metrics vars (`pkg/sessiontxn/isolation/metrics/metrics.go:33`).
// go: InitMetricsVars L1
pub fn init_metrics_vars() -> IsolationMetricsVars {
    IsolationMetricsVars {
        rc_read_check_ts_write_conflict: tidb_metrics::rc_check_ts_conflict_counter(
            LBL_RC_READ_CHECK_TS,
        ),
        rc_write_check_ts_write_conflict: tidb_metrics::rc_check_ts_conflict_counter(
            LBL_RC_WRITE_CHECK_TS,
        ),
    }
}

/// Returns `RcReadCheckTSWriteConfilictCounter`.
// glue: accessor for RcReadCheckTSWriteConfilictCounter
pub fn rc_read_check_ts_write_conflict_counter() -> &'static IntCounter {
    &METRICS.rc_read_check_ts_write_conflict
}

/// Returns `RcWriteCheckTSWriteConfilictCounter`.
// glue: accessor for RcWriteCheckTSWriteConfilictCounter
pub fn rc_write_check_ts_write_conflict_counter() -> &'static IntCounter {
    &METRICS.rc_write_check_ts_write_conflict
}
