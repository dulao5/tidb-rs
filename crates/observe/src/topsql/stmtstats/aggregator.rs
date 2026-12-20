//! go-file: pkg/util/topsql/stmtstats/aggregator.go
//!
//! Background 1s aggregator that collects and merges per-session [`StatementStats`],
//! cleans up finished sessions, and forwards totals to registered [`Collector`]s while
//! Top SQL is enabled (draining unconditionally when disabled to prevent leaks).

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use parking_lot::Mutex;
use tidb_sessionctx::topsql_state;
use tokio::runtime::Handle;
use tokio::sync::watch;

use super::stmtstats::{StatementStats, StatementStatsMap};

/// Go `stmtstats.maxStmtStatsSize`.
pub const MAX_STMT_STATS_SIZE: u32 = 1_000_000;

/// Collector is used to collect aggregated `StatementStatsMap` snapshots once per second.
pub trait Collector: Send + Sync {
    /// CollectStmtStatsMap consumes one 1s aggregated snapshot.
    // glue: Collector trait method
    fn collect_stmt_stats_map(&self, data: StatementStatsMap);
}

static GLOBAL_AGGREGATOR: LazyLock<Arc<Aggregator>> = LazyLock::new(new_aggregator);

// glue: global aggregator accessor
pub(crate) fn global_aggregator() -> &'static Arc<Aggregator> {
    &GLOBAL_AGGREGATOR
}

struct RunnerHandle {
    stop_tx: watch::Sender<bool>,
    join: tokio::task::JoinHandle<()>,
}

/// Aggregator collects and aggregates data from all registered [`StatementStats`]
/// every `tick_interval` (default 1s) and unregisters finished ones.
pub struct Aggregator {
    running: AtomicBool,
    tick_interval: Duration,
    stats_set: Mutex<HashMap<usize, Arc<StatementStats>>>,
    stats_len: AtomicU32,
    collectors: Mutex<Vec<Arc<dyn Collector>>>,
    runner: Mutex<Option<RunnerHandle>>,
}

/// newAggregator creates an empty `Aggregator` with the default 1s interval.
// go: newAggregator L1
pub fn new_aggregator() -> Arc<Aggregator> {
    Aggregator::with_interval(Duration::from_secs(1))
}

impl Aggregator {
    /// Creates an `Aggregator` with a custom tick interval (tests).
    // glue: configurable interval constructor for fast unit tests
    pub fn with_interval(tick_interval: Duration) -> Arc<Self> {
        Arc::new(Self {
            running: AtomicBool::new(false),
            tick_interval,
            stats_set: Mutex::new(HashMap::new()),
            stats_len: AtomicU32::new(0),
            collectors: Mutex::new(Vec::new()),
            runner: Mutex::new(None),
        })
    }

    /// Starts the background aggregation loop on the current Tokio runtime (`Handle::try_current`).
    /// Production callers should prefer [`Self::start_on`] with `ControlRuntime`.
    // go: aggregator.start L2 (spawns async ticker on Tokio runtime handle instead of a Go goroutine)
    pub fn start(self: &Arc<Self>) {
        match Handle::try_current() {
            Ok(handle) => self.start_on(&handle),
            Err(_) => {
                // log-skip: Rust-only warning when start() is invoked outside a Tokio runtime
                tidb_base::log_warn!(
                    "topsql stmtstats aggregator start called without active tokio runtime; use setup_aggregator_on",
                    "category" => "top-sql",
                );
            }
        }
    }

    /// Starts the background aggregation loop on an explicit Tokio runtime handle (typically
    /// `ControlRuntime`).
    // glue: ControlRuntime handle injection for aggregator loop
    pub fn start_on(self: &Arc<Self>, handle: &Handle) {
        let mut runner_slot = self.runner.lock();
        if self.running.load(Ordering::SeqCst) {
            return;
        }
        self.running.store(true, Ordering::SeqCst);

        let (stop_tx, stop_rx) = watch::channel(false);
        let agg = Arc::clone(self);
        let join = handle.spawn(async move {
            agg.run(stop_rx).await;
        });
        *runner_slot = Some(RunnerHandle { stop_tx, join });
    }

    /// Async background ticker loop (Go `aggregator.run`).
    // go: aggregator.run L1
    async fn run(&self, mut stop_rx: watch::Receiver<bool>) {
        let mut tick = tokio::time::interval(self.tick_interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Consume the immediate first tick so the first aggregation fires after `tick_interval`,
        // matching Go `time.NewTicker(time.Second)`.
        tick.tick().await;
        loop {
            tokio::select! {
                _ = stop_rx.changed() => {
                    if *stop_rx.borrow() {
                        return;
                    }
                }
                _ = tick.tick() => {
                    self.aggregate();
                }
            }
        }
    }

    /// Aggregates data from all registered `StatementStats`, unregistering finished ones.
    /// Always drains buffers even when Top SQL is disabled so session buffers never grow unbounded.
    // go: aggregator.aggregate L1
    pub fn aggregate(&self) {
        let snapshot: Vec<Arc<StatementStats>> = {
            let set = self.stats_set.lock();
            set.values().cloned().collect()
        };

        let mut total = StatementStatsMap::new();
        for stats in snapshot {
            if stats.finished() {
                self.unregister(&stats);
            }
            total.merge(stats.take());
        }

        // If TopSQL is not enabled, just drop them (preventing memory leaks).
        if !total.is_empty() && topsql_state::top_sql_enabled() {
            let collectors = self.collectors.lock().clone();
            let last_idx = collectors.len().saturating_sub(1);
            let mut total_opt = Some(total);
            for (i, collector) in collectors.into_iter().enumerate() {
                let data = if i == last_idx {
                    total_opt.take().expect("last collector takes map")
                } else {
                    total_opt.as_ref().expect("map present").clone()
                };
                collector.collect_stmt_stats_map(data);
            }
        }
    }

    /// Binds a `StatementStats` to the aggregator (capped at `MAX_STMT_STATS_SIZE`).
    // go: aggregator.register L1
    pub fn register(&self, stats: Arc<StatementStats>) {
        if self.stats_len.load(Ordering::Relaxed) > MAX_STMT_STATS_SIZE {
            return;
        }
        let key = Arc::as_ptr(&stats) as usize;
        let mut set = self.stats_set.lock();
        if set.insert(key, stats).is_none() {
            self.stats_len.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Removes a `StatementStats` from the aggregator. Decrements `stats_len` only when the
    /// entry was actually present (preventing duplicate-unregister underflow).
    // go: aggregator.unregister L1
    pub fn unregister(&self, stats: &Arc<StatementStats>) {
        let key = Arc::as_ptr(stats) as usize;
        let mut set = self.stats_set.lock();
        if set.remove(&key).is_some() {
            self.stats_len.fetch_sub(1, Ordering::Relaxed);
        }
    }

    /// Binds a `Collector` to the aggregator (pointer-identity deduplicated).
    // go: aggregator.registerCollector L1
    pub fn register_collector(&self, collector: Arc<dyn Collector>) {
        let mut list = self.collectors.lock();
        if !list.iter().any(|c| Arc::ptr_eq(c, &collector)) {
            list.push(collector);
        }
    }

    /// Removes a `Collector` from the aggregator.
    // go: aggregator.unregisterCollector L1
    pub fn unregister_collector(&self, collector: &Arc<dyn Collector>) {
        let mut list = self.collectors.lock();
        list.retain(|c| !Arc::ptr_eq(c, collector));
    }

    /// Ends the execution of the aggregator by signaling cancellation and aborting the task.
    /// Call [`Self::close_async`] from async code when awaiting full loop exit.
    // go: aggregator.close L1
    pub fn close(&self) {
        let handle = {
            let mut slot = self.runner.lock();
            if !self.running.load(Ordering::SeqCst) {
                return;
            }
            self.running.store(false, Ordering::SeqCst);
            slot.take()
        };
        if let Some(runner) = handle {
            let _ = runner.stop_tx.send(true);
            runner.join.abort();
        }
    }

    /// Async counterpart to [`Self::close`] that awaits full loop exit.
    // glue: async shutdown helper for Tokio callers
    pub async fn close_async(&self) {
        let handle = {
            let mut slot = self.runner.lock();
            if !self.running.load(Ordering::SeqCst) {
                return;
            }
            self.running.store(false, Ordering::SeqCst);
            slot.take()
        };
        if let Some(runner) = handle {
            let _ = runner.stop_tx.send(true);
            let _ = runner.join.await;
        }
    }

    /// Returns whether the aggregator is currently stopped.
    // go: aggregator.closed L1
    pub fn closed(&self) -> bool {
        !self.running.load(Ordering::SeqCst)
    }

    /// Current number of registered `StatementStats` (tests / diagnostics).
    // glue: stats count accessor
    pub fn stats_len(&self) -> u32 {
        self.stats_len.load(Ordering::Relaxed)
    }

    /// Test-only helper to prime `stats_len` near [`MAX_STMT_STATS_SIZE`] without allocating a
    /// million sessions.
    // glue: test helper for maxStmtStatsSize cap boundary
    #[cfg(test)]
    pub(super) fn set_stats_len_for_test(&self, len: u32) {
        self.stats_len.store(len, Ordering::Relaxed);
    }
}

/// SetupAggregator initializes the global background aggregator loop.
// go: SetupAggregator L1
pub fn setup_aggregator() {
    global_aggregator().start();
}

/// Starts the global background aggregator loop on an explicit Tokio runtime handle
/// (typically `ControlRuntime`).
// glue: ControlRuntime entrypoint for SetupAggregator
pub fn setup_aggregator_on(handle: &Handle) {
    global_aggregator().start_on(handle);
}

/// CloseAggregator stops the global background aggregator loop.
// go: CloseAggregator L1
pub fn close_aggregator() {
    global_aggregator().close();
}

/// Async counterpart to [`close_aggregator`].
// glue: async global shutdown helper
pub async fn close_aggregator_async() {
    global_aggregator().close_async().await;
}

/// RegisterCollector binds a `Collector` to the global aggregator.
// go: RegisterCollector L1
pub fn register_collector(collector: Arc<dyn Collector>) {
    global_aggregator().register_collector(collector);
}

/// UnregisterCollector removes a `Collector` from the global aggregator.
// go: UnregisterCollector L1
pub fn unregister_collector(collector: &Arc<dyn Collector>) {
    global_aggregator().unregister_collector(collector);
}
