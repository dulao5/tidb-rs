//! Top SQL CPU time collector interfaces and N9 D3 1s bucket collector (`D14.3`).

pub mod cpu;

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use tokio::runtime::Handle;

pub use cpu::{SqlCpuCollector, new_sql_cpu_collector};

/// ProcessCPUTimeUpdater updates per-connection / per-statement CPU time.
///
/// Mirrors Go `collector.ProcessCPUTimeUpdater`.
pub trait ProcessCpuTimeUpdater: Send + Sync {
    /// Records CPU time for `(conn_id, sql_id)`.
    // glue: ProcessCPUTimeUpdater trait method
    fn update_process_cpu_time(&self, conn_id: u64, sql_id: u64, cpu_time: Duration);
}

/// Collector consumes per-second aggregated SQL CPU time records.
///
/// Mirrors Go `collector.Collector`.
pub trait Collector: Send + Sync {
    /// Collects one 1-second batch of SQL CPU time records.
    // glue: Collector trait method
    fn collect(&self, stats: Vec<SqlCpuTimeRecord>);
}

/// SQLCPUTimeRecord represents how much CPU time a `(sql_digest, plan_digest)` pair consumed in
/// one second.
///
/// `plan_digest` may be empty when a statement has no plan (e.g., `COMMIT`) or is compiling.
/// Mirrors Go `collector.SQLCPUTimeRecord`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SqlCpuTimeRecord {
    pub sql_digest: Vec<u8>,
    pub plan_digest: Vec<u8>,
    pub cpu_time_ms: u32,
}

/// Lifecycle control interface for the 1s SQL CPU collector owned by [`super::reporter::RemoteTopSqlReporter`].
///
/// Allows Slice T-3's `RemoteTopSqlReporter` to drive `Start` / `Stop` / `SetProcessCPUUpdater`
/// cleanly while `SQLCPUCollector` itself lands in Slice T-4.
pub trait CpuCollectorController: Send + Sync {
    /// Starts the collector on the current Tokio runtime (`Handle::try_current`).
    // glue: CpuCollectorController start
    fn start(&self);

    /// Starts the collector on an explicit Tokio runtime handle (typically `ControlRuntime`).
    // glue: CpuCollectorController start_on
    fn start_on(&self, handle: &Handle);

    /// Stops the collector and waits for its loop to exit.
    // glue: CpuCollectorController stop
    fn stop(&self);

    /// Async counterpart to [`Self::stop`] that awaits full collector loop exit.
    // glue: CpuCollectorController async shutdown
    fn stop_async(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            self.stop();
        })
    }

    /// Binds a [`ProcessCpuTimeUpdater`].
    // glue: CpuCollectorController set_process_cpu_updater
    fn set_process_cpu_updater(&self, updater: Option<Arc<dyn ProcessCpuTimeUpdater>>);
}
