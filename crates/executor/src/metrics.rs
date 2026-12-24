//! go-file: pkg/executor/metrics/metrics.go
//!
//! The executor's Prometheus metric observers (`ExecPhaseDuration`, `SessionExecuteRunDuration`).

// Go identifiers for the constants and observers (M-GONAME).
#![allow(non_upper_case_globals)]

use std::collections::HashMap;
use std::sync::LazyLock;

use tidb_metrics::{Histogram, SummaryObserver};

pub const PhaseBuildLocking: &str = "build:locking";
pub const PhaseOpenLocking: &str = "open:locking";
pub const PhaseNextLocking: &str = "next:locking";
pub const PhaseLockLocking: &str = "lock:locking";
pub const PhaseBuildFinal: &str = "build:final";
pub const PhaseOpenFinal: &str = "open:final";
pub const PhaseNextFinal: &str = "next:final";
pub const PhaseLockFinal: &str = "lock:final";
pub const PhaseCommitPrewrite: &str = "commit:prewrite";
pub const PhaseCommitCommit: &str = "commit:commit";
pub const PhaseCommitWaitCommitTS: &str = "commit:wait:commit-ts";
pub const PhaseCommitWaitLatestTS: &str = "commit:wait:latest-ts";
pub const PhaseCommitWaitLatch: &str = "commit:wait:local-latch";
pub const PhaseCommitWaitBinlog: &str = "commit:wait:prewrite-binlog";
pub const PhaseWriteResponse: &str = "write-response";

#[derive(Clone, Debug)]
enum ObserverBackend {
    Histogram(Histogram),
    Summary(SummaryObserver),
}

/// A `prometheus.Observer` of one labelled series: `(metric, labels)`, backed by the real
/// Prometheus histogram or summary collector in `tidb-metrics`.
#[derive(Clone, Debug)]
pub struct Observer {
    pub metric: &'static str,
    pub labels: Vec<&'static str>,
    backend: ObserverBackend,
}

impl Observer {
    /// `SessionExecuteRunDuration.WithLabelValues(scope)`.
    // glue: SessionExecuteRunDuration child observer
    fn session_execute_run_duration(internal: bool) -> Observer {
        let label = if internal { "internal" } else { "general" };
        Observer {
            metric: "SessionExecuteRunDuration",
            labels: vec![label],
            backend: ObserverBackend::Histogram(tidb_metrics::execute_duration_observer(internal)),
        }
    }

    /// `ExecPhaseDuration.WithLabelValues(phase, internal)`.
    // glue: ExecPhaseDuration child observer
    fn exec_phase_duration(phase: &'static str, internal: bool) -> Observer {
        let int_lbl = if internal { "1" } else { "0" };
        Observer {
            metric: "ExecPhaseDuration",
            labels: vec![phase, int_lbl],
            backend: ObserverBackend::Summary(tidb_metrics::exec_phase_duration_observer(
                phase, internal,
            )),
        }
    }

    /// `Observe(v)`.
    // glue: prometheus.Observer.Observe dispatch
    pub fn observe(&self, v: f64) {
        match &self.backend {
            ObserverBackend::Histogram(h) => h.observe(v),
            ObserverBackend::Summary(s) => s.observe(v),
        }
    }

    /// Sample count observed on this series (tests).
    #[cfg(test)]
    pub(crate) fn sample_count(&self) -> u64 {
        match &self.backend {
            ObserverBackend::Histogram(h) => h.get_sample_count(),
            ObserverBackend::Summary(s) => s.get_sample_count(),
        }
    }
}

/// The observers `InitMetricsVars` binds that the ported code uses.
pub struct MetricsVars {
    pub session_execute_run_duration_internal: Observer,
    pub session_execute_run_duration_general: Observer,
    pub exec_unknown: Observer,
    pub exec_unknown_internal: Observer,
}

/// `init()`: the metric vars and the phase maps.
pub static METRICS: LazyLock<(MetricsVars, PhaseDurationObserverMaps)> = LazyLock::new(init);

// go: init L1
fn init() -> (MetricsVars, PhaseDurationObserverMaps) {
    let vars = init_metrics_vars();
    let maps = init_phase_duration_observer_map();
    (vars, maps)
}

/// InitMetricsVars init executor metrics vars.
///
/// Binds the observers called by ported executor code (`SessionExecuteRunDuration`,
/// `ExecPhaseDuration`).
// go: InitMetricsVars L2 (binds ported executor observers; IndexLookUp observers follow in D14.1 PR 2)
fn init_metrics_vars() -> MetricsVars {
    MetricsVars {
        session_execute_run_duration_internal: Observer::session_execute_run_duration(true),
        session_execute_run_duration_general: Observer::session_execute_run_duration(false),
        exec_unknown: Observer::exec_phase_duration("unknown", false),
        exec_unknown_internal: Observer::exec_phase_duration("unknown", true),
    }
}

/// `PhaseDurationObserverMap` / `PhaseDurationObserverMapInternal`.
pub struct PhaseDurationObserverMaps {
    pub general: HashMap<&'static str, Observer>,
    pub internal: HashMap<&'static str, Observer>,
}

/// InitPhaseDurationObserverMap init observer map
// go: InitPhaseDurationObserverMap L1
fn init_phase_duration_observer_map() -> PhaseDurationObserverMaps {
    let phases = [
        PhaseBuildLocking,
        PhaseOpenLocking,
        PhaseNextLocking,
        PhaseLockLocking,
        PhaseBuildFinal,
        PhaseOpenFinal,
        PhaseNextFinal,
        PhaseLockFinal,
        PhaseCommitPrewrite,
        PhaseCommitCommit,
        PhaseCommitWaitCommitTS,
        PhaseCommitWaitLatestTS,
        PhaseCommitWaitLatch,
        PhaseCommitWaitBinlog,
        PhaseWriteResponse,
    ];
    let general = phases
        .iter()
        .map(|p| (*p, Observer::exec_phase_duration(p, false)))
        .collect();
    let internal = phases
        .iter()
        .map(|p| (*p, Observer::exec_phase_duration(p, true)))
        .collect();
    PhaseDurationObserverMaps { general, internal }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn phase_maps_and_observe_record_metrics() {
        let (vars, maps) = &*METRICS;
        assert_eq!(maps.general.len(), 15);
        assert_eq!(
            maps.internal[PhaseOpenFinal].labels,
            vec!["open:final", "1"]
        );
        assert_eq!(vars.exec_unknown.labels, vec!["unknown", "0"]);

        let run_before = vars.session_execute_run_duration_general.sample_count();
        vars.session_execute_run_duration_general.observe(0.012);
        assert_eq!(
            vars.session_execute_run_duration_general.sample_count(),
            run_before + 1
        );

        let phase_before = maps.general[PhaseBuildFinal].sample_count();
        maps.general[PhaseBuildFinal].observe(0.005);
        assert_eq!(
            maps.general[PhaseBuildFinal].sample_count(),
            phase_before + 1
        );

        let text = tidb_metrics::gather_text();
        assert!(
            text.contains("# TYPE tidb_executor_phase_duration_seconds summary"),
            "missing summary type in /metrics"
        );
        assert!(
            text.contains(
                "tidb_executor_phase_duration_seconds_count{internal=\"0\",phase=\"build:final\"}"
            ),
            "missing phase count series in /metrics"
        );
    }
}
