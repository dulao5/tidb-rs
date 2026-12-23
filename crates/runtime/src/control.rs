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
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Condvar, Mutex};
    use std::time::{Duration, Instant};

    use super::*;
    use crate::{Runtime, RuntimeConfig, Topology};

    /// Bounded rendezvous for `parties` threads that releases all waiters once every party arrives
    /// or `timeout` elapses — preventing a Tokio work-stealing scheduling hazard (e.g. two tasks
    /// landing on the same worker's local queue) from deadlocking the test (#1467).
    struct BoundedRendezvous {
        parties: usize,
        state: Mutex<(usize, bool)>,
        cvar: Condvar,
    }

    impl BoundedRendezvous {
        fn new(parties: usize) -> Self {
            Self {
                parties,
                state: Mutex::new((0, false)),
                cvar: Condvar::new(),
            }
        }

        fn arrive(&self, timeout: Duration) -> bool {
            let deadline = Instant::now() + timeout;
            let mut guard = self.state.lock().expect("rendezvous lock poisoned");
            if guard.1 {
                return false;
            }
            guard.0 += 1;
            if guard.0 >= self.parties {
                self.cvar.notify_all();
                return true;
            }
            loop {
                if guard.0 >= self.parties {
                    return true;
                }
                if guard.1 {
                    return false;
                }
                let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
                    guard.1 = true;
                    self.cvar.notify_all();
                    return false;
                };
                if rem.is_zero() {
                    guard.1 = true;
                    self.cvar.notify_all();
                    return false;
                }
                #[expect(
                    clippy::disallowed_methods,
                    reason = "test-only bounded rendezvous preventing Barrier deadlock (#1467)"
                )]
                let (g, wait_res) = self
                    .cvar
                    .wait_timeout(guard, rem)
                    .expect("rendezvous lock poisoned");
                guard = g;
                if guard.0 >= self.parties {
                    return true;
                }
                if guard.1 || wait_res.timed_out() {
                    guard.1 = true;
                    self.cvar.notify_all();
                    return false;
                }
            }
        }

        fn cancel(&self) {
            if let Ok(mut guard) = self.state.lock() {
                guard.1 = true;
                self.cvar.notify_all();
            }
        }
    }

    #[test]
    fn bounded_rendezvous_times_out_instead_of_deadlocking() {
        let r = BoundedRendezvous::new(2);
        let started = Instant::now();
        assert!(!r.arrive(Duration::from_millis(20)));
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "bounded rendezvous did not time out promptly: {:?}",
            started.elapsed()
        );
        // Subsequent arrival after timeout also returns false immediately.
        assert!(!r.arrive(Duration::from_secs(5)));
    }

    #[test]
    fn default_control_runtime_has_two_workers_named_tidb_rs_ctrl() {
        const OVERALL_DEADLINE: Duration = Duration::from_secs(10);
        const ROUND_TIMEOUT: Duration = Duration::from_millis(50);

        let ctrl = ControlRuntime::new().expect("ControlRuntime::new");
        assert_eq!(ctrl.worker_threads(), 2);

        // Hold both workers simultaneously on a bounded rendezvous to prove there are 2 distinct
        // OS worker threads and every worker is named "tidb-rs-ctrl". Retrying short rounds with
        // an overall deadline prevents the Tokio same-worker LIFO/local-queue deadlock (#1467).
        let started = Instant::now();
        let deadline = started + OVERALL_DEADLINE;
        let mut seen_tids = HashSet::new();
        let mut observed_two_simultaneously = false;

        while Instant::now() < deadline {
            let rendezvous = Arc::new(BoundedRendezvous::new(2));
            let mut handles = Vec::with_capacity(2);
            for _ in 0..2 {
                let r = Arc::clone(&rendezvous);
                handles.push(ctrl.spawn(async move {
                    let current = std::thread::current();
                    let name = current.name().unwrap_or("").to_owned();
                    let tid = current.id();
                    let met = r.arrive(ROUND_TIMEOUT);
                    (tid, name, met)
                }));
            }

            let remaining = deadline.saturating_duration_since(Instant::now());
            let round_res = ctrl.block_on(async move {
                tokio::time::timeout(remaining, async move {
                    let mut out = Vec::with_capacity(handles.len());
                    for h in handles {
                        out.push(h.await.expect("worker task joined"));
                    }
                    out
                })
                .await
            });

            let Ok(results) = round_res else {
                rendezvous.cancel();
                break;
            };

            let mut round_tids = HashSet::new();
            let mut all_met = true;
            for (tid, name, met) in results {
                assert_eq!(name, DEFAULT_CONTROL_THREAD_NAME);
                seen_tids.insert(tid);
                round_tids.insert(tid);
                all_met &= met;
            }
            if all_met && round_tids.len() == 2 {
                observed_two_simultaneously = true;
                break;
            }
        }

        ctrl.shutdown_timeout(Duration::from_secs(2));
        assert!(
            observed_two_simultaneously,
            "timed out after {:?} waiting to observe 2 distinct '{}' workers simultaneously (distinct tids seen: {})",
            started.elapsed(),
            DEFAULT_CONTROL_THREAD_NAME,
            seen_tids.len()
        );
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
        const SPIN_SETUP_DEADLINE: Duration = Duration::from_secs(10);
        const SPIN_ROUND_TIMEOUT: Duration = Duration::from_millis(100);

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

            // Saturate both data-plane worker threads 100% with synchronous spin loops, using a
            // bounded rendezvous so Topology::Steal cannot deadlock if both tasks land on one
            // worker's local queue (#1467).
            let setup_started = Instant::now();
            let setup_deadline = setup_started + SPIN_SETUP_DEADLINE;
            let (stop_spin, blockers) = loop {
                assert!(
                    Instant::now() < setup_deadline,
                    "topology={topology:?}: timed out after {:?} saturating both data-plane workers",
                    setup_started.elapsed()
                );
                let stop_spin = Arc::new(AtomicBool::new(false));
                let spin_rendezvous = Arc::new(BoundedRendezvous::new(3));
                let mut blockers = Vec::with_capacity(2);
                for _ in 0..2 {
                    let stop = Arc::clone(&stop_spin);
                    let r = Arc::clone(&spin_rendezvous);
                    blockers.push(data_rt.pool().spawn_connection("cpu-hog", async move {
                        if !r.arrive(SPIN_ROUND_TIMEOUT) {
                            return;
                        }
                        while !stop.load(Ordering::Relaxed) {
                            std::hint::spin_loop();
                        }
                    }));
                }
                if spin_rendezvous.arrive(SPIN_ROUND_TIMEOUT) {
                    break (stop_spin, blockers);
                }
                stop_spin.store(true, Ordering::Relaxed);
                spin_rendezvous.cancel();
                for h in blockers {
                    let _ = data_rt.block_on(h);
                }
            };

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
