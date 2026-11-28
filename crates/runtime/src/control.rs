//! Dedicated control-plane Tokio runtime (`#474 R-5`, `#542 Part 4`, N3 §3.6).
//!
//! Data-plane SQL execution runs on [`crate::Runtime`] / [`crate::ExecPool`] (`Steal` or
//! `NoSteal`). Control-plane background services — etcd schema/privilege/sysvar sync and
//! `/tidb/server_id` leases, the HTTP `/status` + `/metrics` + gRPC port, 100 ms watchdogs
//! (`ExpensiveQueryHandle`, `ServerMemoryLimitHandle`), and `tikv-client`'s `StoreLiveness`
//! probes — run on [`ControlRuntime`] so data-plane CPU saturation cannot starve health
//! probes, cluster leases, or OOM / `KILL` / `max_execution_time` enforcement.
//!
//! No data-plane SQL execution may be scheduled on [`ControlRuntime`].

use std::future::Future;
use std::io;
use std::time::Duration;

use tokio::runtime::Handle;
use tokio::task::JoinHandle;

/// Default worker thread count for [`ControlRuntime`] (`runtime-control.md` §3.6, §7.1 #8).
pub const DEFAULT_CONTROL_WORKER_THREADS: usize = 2;

/// Thread name for [`ControlRuntime`] worker threads (`runtime-control.md` §3.6).
pub const DEFAULT_CONTROL_THREAD_NAME: &str = "tidb-rs-ctrl";

/// Dedicated multi-threaded Tokio runtime for control-plane tasks.
///
/// Always shut down via [`ControlRuntime::shutdown_timeout`] from outside any Tokio runtime
/// context (typically the process main thread after [`crate::Runtime::block_on`] returns).
pub struct ControlRuntime {
    rt: Option<tokio::runtime::Runtime>,
    worker_threads: usize,
}

impl ControlRuntime {
    /// Creates a [`ControlRuntime`] with [`DEFAULT_CONTROL_WORKER_THREADS`] (`2`) worker threads
    /// named [`DEFAULT_CONTROL_THREAD_NAME`] (`"tidb-rs-ctrl"`).
    // glue: N3 §3.6 control-plane runtime construction
    pub fn new() -> io::Result<Self> {
        Self::with_threads(DEFAULT_CONTROL_WORKER_THREADS)
    }

    /// Creates a [`ControlRuntime`] with `worker_threads` (at least `1`) worker threads named
    /// [`DEFAULT_CONTROL_THREAD_NAME`] (`"tidb-rs-ctrl"`).
    // glue: N3 §3.6 control-plane runtime construction
    pub fn with_threads(worker_threads: usize) -> io::Result<Self> {
        let n = worker_threads.max(1);
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(n)
            .thread_name(DEFAULT_CONTROL_THREAD_NAME)
            .on_thread_park(crate::local::flush_thread)
            .enable_all()
            .build()?;
        Ok(Self {
            rt: Some(rt),
            worker_threads: n,
        })
    }

    /// Returns the configured worker thread count.
    // glue: accessor
    pub fn worker_threads(&self) -> usize {
        self.worker_threads
    }

    /// Returns a cloneable Tokio [`Handle`] targeting this control-plane runtime.
    // glue: accessor
    pub fn handle(&self) -> Handle {
        self.rt
            .as_ref()
            .expect("ControlRuntime already shut down")
            .handle()
            .clone()
    }

    /// Spawns a control-plane task on this runtime.
    // glue: N3 §3.6 control-plane task spawn
    pub fn spawn<F>(&self, fut: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.rt
            .as_ref()
            .expect("ControlRuntime already shut down")
            .spawn(fut)
    }

    /// Runs `fut` to completion on this runtime from outside any Tokio runtime context.
    // glue: entry point
    pub fn block_on<F: Future>(&self, fut: F) -> F::Output {
        self.rt
            .as_ref()
            .expect("ControlRuntime already shut down")
            .block_on(fut)
    }

    /// Shuts down the control-plane runtime, waiting at most `duration` for in-flight tasks.
    ///
    /// If called from inside another Tokio runtime context, falls back to
    /// `shutdown_background` to avoid Tokio's nested-shutdown panic.
    // glue: shutdown
    pub fn shutdown_timeout(mut self, duration: Duration) {
        if let Some(rt) = self.rt.take() {
            if Handle::try_current().is_ok() {
                rt.shutdown_background();
            } else {
                rt.shutdown_timeout(duration);
            }
        }
    }
}

impl Drop for ControlRuntime {
    // glue: fallback shutdown on drop
    fn drop(&mut self) {
        if let Some(rt) = self.rt.take() {
            if Handle::try_current().is_ok() {
                rt.shutdown_background();
            } else {
                rt.shutdown_timeout(Duration::from_secs(5));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;
    use std::sync::Barrier;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    use super::*;
    use crate::{Runtime, RuntimeConfig, Topology};

    #[test]
    fn default_control_runtime_has_two_workers_named_tidb_rs_ctrl() {
        let ctrl = ControlRuntime::new().expect("ControlRuntime::new");
        assert_eq!(ctrl.worker_threads(), 2);

        // Hold both workers simultaneously on a barrier to prove there are 2 distinct OS
        // worker threads and every worker is named "tidb-rs-ctrl".
        let barrier = Arc::new(Barrier::new(2));
        let mut handles = Vec::new();
        for _ in 0..2 {
            let b = Arc::clone(&barrier);
            handles.push(ctrl.spawn(async move {
                let current = std::thread::current();
                let name = current.name().unwrap_or("").to_owned();
                let tid = current.id();
                b.wait();
                (tid, name)
            }));
        }

        let results = ctrl.block_on(async move {
            let mut out = Vec::new();
            for h in handles {
                out.push(h.await.expect("worker task joined"));
            }
            out
        });

        let tids: HashSet<_> = results.iter().map(|(tid, _)| *tid).collect();
        assert_eq!(tids.len(), 2, "expected 2 distinct worker threads");
        for (_, name) in &results {
            assert_eq!(name, DEFAULT_CONTROL_THREAD_NAME);
        }

        ctrl.shutdown_timeout(Duration::from_secs(2));
    }

    #[test]
    fn shutdown_timeout_exits_cleanly() {
        let ctrl = ControlRuntime::new().expect("ControlRuntime::new");
        ctrl.spawn(async {
            tokio::time::sleep(Duration::from_secs(60)).await;
        });
        let started = Instant::now();
        ctrl.shutdown_timeout(Duration::from_secs(2));
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "shutdown_timeout hung: {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn control_runtime_stays_responsive_when_data_runtime_is_cpu_blocked() {
        for topology in [Topology::Steal, Topology::NoSteal] {
            let data_rt = Runtime::new(RuntimeConfig {
                topology,
                worker_threads: 2,
                thread_name: "tidb-rs-worker".to_owned(),
                ..RuntimeConfig::default()
            })
            .expect("data Runtime::new");
            let ctrl = ControlRuntime::new().expect("ControlRuntime::new");

            // Warm up ControlRuntime worker threads before timing.
            let warm_name = ctrl.block_on(async {
                ctrl.spawn(async { std::thread::current().name().unwrap_or("").to_owned() })
                    .await
                    .unwrap()
            });
            assert_eq!(warm_name, DEFAULT_CONTROL_THREAD_NAME);

            // Saturate both data-plane worker threads 100% with synchronous spin loops.
            let stop_spin = Arc::new(AtomicBool::new(false));
            let spin_barrier = Arc::new(Barrier::new(3));
            let mut blockers = Vec::new();
            for _ in 0..2 {
                let stop = Arc::clone(&stop_spin);
                let b = Arc::clone(&spin_barrier);
                blockers.push(data_rt.pool().spawn_connection("cpu-hog", async move {
                    b.wait();
                    while !stop.load(Ordering::Relaxed) {
                        std::hint::spin_loop();
                    }
                }));
            }
            // Wait until both data-plane worker threads are actively spinning.
            spin_barrier.wait();

            let mut max_latency = Duration::ZERO;
            for _ in 0..20 {
                let t0 = Instant::now();
                let thread_name = ctrl.block_on(async {
                    ctrl.spawn(async { std::thread::current().name().unwrap_or("").to_owned() })
                        .await
                        .expect("control ping")
                });
                let elapsed = t0.elapsed();
                assert_eq!(thread_name, DEFAULT_CONTROL_THREAD_NAME);
                if elapsed > max_latency {
                    max_latency = elapsed;
                }
            }

            stop_spin.store(true, Ordering::Relaxed);
            for h in blockers {
                let _ = data_rt.block_on(h);
            }

            assert!(
                max_latency < Duration::from_millis(10),
                "topology={topology:?}: ControlRuntime ping exceeded 10ms under 100% CPU-blocked data runtime: max={max_latency:?}"
            );

            ctrl.shutdown_timeout(Duration::from_secs(2));
            drop(data_rt);
        }
    }
}
