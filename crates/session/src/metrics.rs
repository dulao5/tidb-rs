//! go-file: pkg/session/metrics/metrics.go
//!
//! Startup metrics pre-registration for `tidb_session_*` vectors wired into `tidb-metrics`.

use std::sync::Once;

static INIT_ONCE: Once = Once::new();

/// Ensures session metrics variables are initialized once (Go `pkg/session/metrics` `init`).
// go: init L2 (explicit one-time init replacing Go package init)
pub fn init() {
    INIT_ONCE.call_once(init_metrics_vars);
}

/// InitMetricsVars pre-initializes session parse/compile/execute/transaction metric children
/// in `tidb-metrics`.
// go: InitMetricsVars L1
pub fn init_metrics_vars() {
    tidb_metrics::init_session_metrics_vars();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn init_metrics_vars_is_idempotent() {
        init();
        init_metrics_vars();
    }
}
