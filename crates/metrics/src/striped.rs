//! Cache-line-striped Prometheus integer counter for contention-free hot-path increments.
//!
//! Standard `prometheus::IntCounter::inc()` performs an atomic read-modify-write on a single
//! shared cache line, which caps multi-threaded read-hit throughput across all cores (~19-25M
//! ops/s at 8 threads on ARM64). [`StripedIntCounter`] distributes increments across 64
//! 128-byte-aligned stripes (one per thread slot modulo 64) and flushes them into the underlying
//! Prometheus `IntCounter` on scrape (`FlushingCollector::collect`) or direct read
//! (`StripedIntCounter::get`).
//!
//! External contract: registered metric names, help text, types, labels, and `/metrics` output
//! remain byte-for-byte identical to the underlying `IntCounter` / `IntCounterVec`, with zero
//! drift and monotonic reads.

use std::ops::Deref;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use prometheus::IntCounter;
use prometheus::IntCounterVec;
use prometheus::core::{Collector, Desc};
use prometheus::proto::MetricFamily;

/// Number of per-thread stripes. Must be a power of two.
const NUM_STRIPES: usize = 64;

static NEXT_THREAD_SLOT: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static THREAD_SLOT: usize =
        NEXT_THREAD_SLOT.fetch_add(1, Ordering::Relaxed) & (NUM_STRIPES - 1);
}

#[inline]
fn thread_slot() -> usize {
    THREAD_SLOT.with(|&slot| slot)
}

/// 128-byte-aligned atomic slot to prevent false sharing across both 64-byte (x86_64) and
/// 128-byte L2 spatial prefetcher (ARM64 / Apple Silicon) cache lines.
#[repr(align(128))]
struct PaddedAtomicU64 {
    value: AtomicU64,
}

impl PaddedAtomicU64 {
    const fn new() -> Self {
        Self {
            value: AtomicU64::new(0),
        }
    }
}

/// A 64-way cache-padded counter backed by an existing Prometheus [`IntCounter`].
///
/// - [`inc`](Self::inc) / [`inc_by`](Self::inc_by): a single relaxed atomic add on a thread-local
///   128-byte-aligned stripe, with zero lock acquisition and zero cross-core cache-line bouncing
///   for up to 64 concurrent threads.
/// - [`flush`](Self::flush): drains all non-zero stripes into the backing Prometheus `IntCounter`
///   under a cold `Mutex` so concurrent scrapes and reads never observe a transient dip or lost
///   increment.
/// - [`get`](Self::get): flushes and returns the exact monotonic total.
pub struct StripedIntCounter {
    stripes: Box<[PaddedAtomicU64; NUM_STRIPES]>,
    target: IntCounter,
    flush_lock: Mutex<()>,
}

impl StripedIntCounter {
    /// Wraps `target` so hot-path increments hit per-thread stripes and flush into `target`.
    pub fn new(target: IntCounter) -> Self {
        let stripes: Vec<PaddedAtomicU64> =
            (0..NUM_STRIPES).map(|_| PaddedAtomicU64::new()).collect();
        let stripes: Box<[PaddedAtomicU64; NUM_STRIPES]> = stripes
            .into_boxed_slice()
            .try_into()
            .unwrap_or_else(|_| unreachable!("stripe vec has exact length NUM_STRIPES"));
        Self {
            stripes,
            target,
            flush_lock: Mutex::new(()),
        }
    }

    /// Increment by 1 on the current thread's stripe.
    #[inline]
    pub fn inc(&self) {
        self.inc_by(1);
    }

    /// Increment by `v` on the current thread's stripe.
    #[inline]
    pub fn inc_by(&self, v: u64) {
        if v == 0 {
            return;
        }
        self.stripes[thread_slot()]
            .value
            .fetch_add(v, Ordering::Relaxed);
    }

    /// Drain all non-zero stripes into the backing Prometheus [`IntCounter`].
    pub fn flush(&self) {
        let _guard = self.flush_lock.lock().unwrap_or_else(|e| e.into_inner());
        self.flush_locked();
    }

    /// Flush all pending increments and return the exact monotonic total.
    pub fn get(&self) -> u64 {
        let _guard = self.flush_lock.lock().unwrap_or_else(|e| e.into_inner());
        self.flush_locked();
        self.target.get()
    }

    fn flush_locked(&self) {
        let mut delta: u64 = 0;
        for stripe in self.stripes.iter() {
            // Read-only skip keeps untouched stripes in Shared cache state during scrapes.
            if stripe.value.load(Ordering::Relaxed) != 0 {
                delta = delta.wrapping_add(stripe.value.swap(0, Ordering::Relaxed));
            }
        }
        if delta > 0 {
            self.target.inc_by(delta);
        }
    }
}

/// Prometheus [`Collector`] wrapper that flushes attached [`StripedIntCounter`]s right before
/// delegating to the wrapped collector (`IntCounter` or `IntCounterVec`).
///
/// Works identically for both [`crate::gather_text`] and direct `prometheus::gather()` callers.
#[derive(Clone)]
pub(crate) struct FlushingCollector<C> {
    inner: C,
    stripes: Arc<Mutex<Vec<Arc<StripedIntCounter>>>>,
}

impl<C> FlushingCollector<C> {
    pub(crate) fn new(inner: C) -> Self {
        Self {
            inner,
            stripes: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub(crate) fn attach(&self, counter: Arc<StripedIntCounter>) -> Arc<StripedIntCounter> {
        let mut guard = self.stripes.lock().unwrap_or_else(|e| e.into_inner());
        guard.push(Arc::clone(&counter));
        counter
    }
}

impl FlushingCollector<IntCounterVec> {
    /// Materializes the labeled child on the underlying `IntCounterVec`, wraps it in a
    /// [`StripedIntCounter`], attaches it for scrape-time flushing, and returns it.
    pub(crate) fn striped_child(&self, labels: &[&str]) -> Arc<StripedIntCounter> {
        let child = self.inner.with_label_values(labels);
        self.attach(Arc::new(StripedIntCounter::new(child)))
    }
}

impl FlushingCollector<IntCounter> {
    /// Wraps the underlying standalone `IntCounter` in a [`StripedIntCounter`], attaches it for
    /// scrape-time flushing, and returns it.
    pub(crate) fn striped(&self) -> Arc<StripedIntCounter> {
        self.attach(Arc::new(StripedIntCounter::new(self.inner.clone())))
    }
}

impl<C> Deref for FlushingCollector<C> {
    type Target = C;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl<C: Collector + Clone + Send + Sync + 'static> Collector for FlushingCollector<C> {
    fn desc(&self) -> Vec<&Desc> {
        self.inner.desc()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let attached: Vec<Arc<StripedIntCounter>> = {
            let guard = self.stripes.lock().unwrap_or_else(|e| e.into_inner());
            guard.iter().map(Arc::clone).collect()
        };
        for counter in attached {
            counter.flush();
        }
        self.inner.collect()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Barrier};
    use std::thread;

    use prometheus::{IntCounter, IntCounterVec, Opts, Registry};

    use super::*;

    #[test]
    fn striped_counter_zero_drift_under_concurrent_increments_and_scrapes() {
        let reg = Registry::new();
        let vec = FlushingCollector::new(
            IntCounterVec::new(
                Opts::new("test_striped_cache_op", "help")
                    .namespace("tidb")
                    .subsystem("test"),
                &["type"],
            )
            .unwrap(),
        );
        reg.register(Box::new(vec.clone())).unwrap();
        let hit = vec.striped_child(&["hit"]);
        let miss = vec.with_label_values(&["miss"]);

        const THREADS: usize = 8;
        const ITERS_PER_THREAD: u64 = 50_000;
        let barrier = Arc::new(Barrier::new(THREADS + 1));
        let done = Arc::new(AtomicBool::new(false));

        let mut handles = Vec::with_capacity(THREADS);
        for _ in 0..THREADS {
            let h = Arc::clone(&hit);
            let b = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                b.wait();
                for _ in 0..ITERS_PER_THREAD {
                    h.inc();
                }
            }));
        }

        // Concurrent scraper verifying strict monotonicity while writers are active.
        let scraper_done = Arc::clone(&done);
        let scraper_hit = Arc::clone(&hit);
        let scraper = thread::spawn(move || {
            let mut last_get = 0u64;
            let mut last_gather = 0u64;
            while !scraper_done.load(Ordering::Relaxed) {
                let g = scraper_hit.get();
                assert!(g >= last_get, "get() dipped: {g} < {last_get}");
                last_get = g;
                let mfs = reg.gather();
                let gathered = mfs
                    .iter()
                    .flat_map(|mf| mf.get_metric())
                    .find(|m| m.get_label().iter().any(|l| l.get_value() == "hit"))
                    .map_or(0, |m| m.get_counter().get_value() as u64);
                assert!(
                    gathered >= last_gather,
                    "gather() dipped: {gathered} < {last_gather}"
                );
                last_gather = gathered;
            }
            reg
        });

        miss.inc_by(7);
        barrier.wait();
        for handle in handles {
            handle.join().unwrap();
        }
        done.store(true, Ordering::Relaxed);
        let reg = scraper.join().unwrap();

        let expected = THREADS as u64 * ITERS_PER_THREAD;
        assert_eq!(hit.get(), expected);
        let mfs = reg.gather();
        assert_eq!(mfs.len(), 1);
        assert_eq!(mfs[0].get_name(), "tidb_test_test_striped_cache_op");
        assert_eq!(mfs[0].get_help(), "help");
        let mut by_type = std::collections::HashMap::new();
        for m in mfs[0].get_metric() {
            let label = m.get_label()[0].get_value().to_string();
            by_type.insert(label, m.get_counter().get_value() as u64);
        }
        assert_eq!(by_type.get("hit"), Some(&expected));
        assert_eq!(by_type.get("miss"), Some(&7));
    }

    #[test]
    fn striped_standalone_counter_byte_identical_prometheus_output() {
        let reg_plain = Registry::new();
        let plain = IntCounter::with_opts(
            Opts::new(
                "read_from_tablecache_total",
                "Counter of query read from table cache.",
            )
            .namespace("tidb")
            .subsystem("server"),
        )
        .unwrap();
        reg_plain.register(Box::new(plain.clone())).unwrap();
        plain.inc_by(42);

        let reg_striped = Registry::new();
        let collector = FlushingCollector::new(
            IntCounter::with_opts(
                Opts::new(
                    "read_from_tablecache_total",
                    "Counter of query read from table cache.",
                )
                .namespace("tidb")
                .subsystem("server"),
            )
            .unwrap(),
        );
        reg_striped.register(Box::new(collector.clone())).unwrap();
        let striped = collector.striped();
        striped.inc_by(40);
        striped.inc();
        striped.inc();

        let plain_text = crate::encode::encode_text(&reg_plain.gather());
        let striped_text = crate::encode::encode_text(&reg_striped.gather());
        assert_eq!(plain_text, striped_text);
        assert_eq!(striped.get(), 42);
    }

    #[test]
    #[ignore]
    fn bench_striped_vs_plain_counter_scaling() {
        use std::time::{Duration, Instant};

        const RUNS: usize = 3;
        const SECS: f64 = 1.0;
        const THREADS: [usize; 3] = [1, 4, 8];

        fn median(mut xs: Vec<f64>) -> f64 {
            xs.sort_by(|a, b| a.partial_cmp(b).unwrap());
            xs[xs.len() / 2]
        }

        fn run_mt<F>(name: &str, f: F)
        where
            F: Fn() + Send + Sync + Copy + 'static,
        {
            println!("\n--- {name} ---");
            let mut meds = Vec::new();
            for &t in &THREADS {
                let mut runs = Vec::with_capacity(RUNS);
                for _ in 0..RUNS {
                    let barrier = Arc::new(Barrier::new(t + 1));
                    let stop = Arc::new(AtomicBool::new(false));
                    let mut hs = Vec::with_capacity(t);
                    for _ in 0..t {
                        let b = Arc::clone(&barrier);
                        let st = Arc::clone(&stop);
                        hs.push(thread::spawn(move || {
                            b.wait();
                            let mut ops = 0u64;
                            while !st.load(Ordering::Relaxed) {
                                for _ in 0..512 {
                                    f();
                                    ops += 1;
                                }
                            }
                            ops
                        }));
                    }
                    barrier.wait();
                    let t0 = Instant::now();
                    // Synchronous OS-thread benchmark driver (not a Tokio worker); sleep for
                    // the measurement window without burning a CPU core.
                    #[allow(clippy::disallowed_methods)]
                    thread::sleep(Duration::from_secs_f64(SECS));
                    stop.store(true, Ordering::Relaxed);
                    let total: u64 = hs.into_iter().map(|h| h.join().unwrap()).sum();
                    runs.push(total as f64 / t0.elapsed().as_secs_f64());
                }
                let med = median(runs.clone());
                meds.push(med);
                println!(
                    "  t={t}: {:>10.1} kops/s (runs: {:.1}/{:.1}/{:.1})",
                    med / 1e3,
                    runs[0] / 1e3,
                    runs[1] / 1e3,
                    runs[2] / 1e3
                );
            }
            println!("  summary: t8/t1 = {:.2}x", meds[2] / meds[0]);
        }

        static PLAIN: std::sync::LazyLock<IntCounter> =
            std::sync::LazyLock::new(|| IntCounter::new("bench_plain_counter", "bench").unwrap());
        static STRIPED: std::sync::LazyLock<StripedIntCounter> = std::sync::LazyLock::new(|| {
            StripedIntCounter::new(IntCounter::new("bench_striped_counter", "bench").unwrap())
        });

        run_mt("plain prometheus::IntCounter::inc()", || PLAIN.inc());
        run_mt("StripedIntCounter::inc()", || STRIPED.inc());
        assert!(STRIPED.get() > 0);
    }
}
