//! Q3, the blocking pool (N3 3.6; mapping rule M-BLOCK; background tasks N3 3.7; D43).
//!
//! Executor and background code must not block a runtime thread. Genuinely blocking work goes
//! here: spill I/O, and other blocking calls (file I/O of background tasks, long loops that
//! cannot yield). Go simply runs them on a goroutine (the Go runtime parks the thread); here
//! they run on tokio's blocking threads, and the pool is **bounded per category**: each
//! [`BlockingKind`] has its own limit and queue, so one category cannot starve another (a
//! flood of one kind of work must not hold up spills, which are what bring memory back
//! down). Depth and wait time are exported per category.
//!
//! `SLEEP` and `GET_LOCK` are not blocking work here (D43): `SLEEP` waits on an async timer
//! and checks KILL as Go's sleep loop does, `GET_LOCK` is async; neither takes a Q3 slot.

use std::sync::Arc;
use std::time::Instant;

use tokio::runtime::Handle;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;
use tokio::task::JoinError;
use tokio::task::JoinHandle;

use crate::admission::Waiting;
use crate::local::ShardedGauge;
use crate::metrics::Queue;
use crate::metrics::QueueMetrics;

/// `tokio::task::block_in_place`, timed by call site: a synchronous wait on a runtime thread.
/// Tokio starts a replacement for the thread, which goes on with its other tasks.
///
/// Panics on a current-thread runtime, as tokio's function does: check the runtime flavor first.
#[expect(
    clippy::disallowed_methods,
    reason = "the one place that calls it, so that every such wait is counted"
)]
// glue: observability of synchronous waits (no Go counterpart: goroutines park)
pub fn block_in_place<R>(site: &'static str, f: impl FnOnce() -> R) -> R {
    let start = Instant::now();
    let r = tokio::task::block_in_place(f);
    crate::metrics::block_in_place(site, start.elapsed());
    r
}

/// Category of blocking work; each has its own limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockingKind {
    /// Spill to disk and reading spilled data back (A1's spill action).
    Spill,
    /// Any other genuinely blocking call.
    Other,
}

/// Per-category limits. Default: 256 each, 512 together (tokio's default
/// `max_blocking_threads` per runtime).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockingConfig {
    pub spill: usize,
    pub other: usize,
}

impl Default for BlockingConfig {
    // glue: N3 3.6 Q3 defaults
    fn default() -> BlockingConfig {
        BlockingConfig {
            spill: 256,
            other: 256,
        }
    }
}

/// A held slot: the permit and the `running` gauge, released together.
struct Slot {
    running: &'static ShardedGauge,
    _permit: OwnedSemaphorePermit,
}

impl Drop for Slot {
    // glue: queue metric guard
    fn drop(&mut self) {
        self.running.dec();
    }
}

struct Category {
    sem: Arc<Semaphore>,
    metrics: QueueMetrics,
}

impl Category {
    // glue: N3 3.6 Q3
    fn new(limit: usize, q: Queue) -> Category {
        Category {
            sem: Arc::new(Semaphore::new(limit.max(1))),
            metrics: QueueMetrics::new(q),
        }
    }
}

/// Q3: the server's blocking pool. Cheap to clone.
#[derive(Clone)]
pub struct BlockingPool {
    spill: Arc<Category>,
    other: Arc<Category>,
}

impl Default for BlockingPool {
    // glue: N3 3.6 Q3 default
    fn default() -> BlockingPool {
        BlockingPool::new(BlockingConfig::default())
    }
}

impl BlockingPool {
    // glue: N3 3.6 Q3
    pub fn new(cfg: BlockingConfig) -> BlockingPool {
        BlockingPool {
            spill: Arc::new(Category::new(cfg.spill, Queue::BlockingSpill)),
            other: Arc::new(Category::new(cfg.other, Queue::BlockingOther)),
        }
    }

    // glue: category lookup
    fn category(&self, kind: BlockingKind) -> &Category {
        match kind {
            BlockingKind::Spill => &self.spill,
            BlockingKind::Other => &self.other,
        }
    }

    /// Run blocking `f` on a blocking thread, after waiting for a slot of `kind`. The slot is
    /// held until `f` returns, even if the caller stops waiting (a started closure cannot be
    /// cancelled). A panic in `f` comes back as the `JoinError` and frees the slot.
    // glue: N3 3.6 Q3 (M-BLOCK)
    pub async fn spawn_blocking<F, R>(&self, kind: BlockingKind, f: F) -> Result<R, JoinError>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let c = self.category(kind);
        let start = Instant::now();
        let waiting = Waiting::new(c.metrics.waiting);
        let permit = c
            .sem
            .clone()
            .acquire_owned()
            .await
            .expect("the blocking-pool semaphore is never closed");
        drop(waiting);
        c.metrics.acquired(start);
        let slot = Slot {
            running: c.metrics.running,
            _permit: permit,
        };
        let topsql_tag = if crate::topsql_cpu::is_enabled() {
            crate::topsql_cpu::current_task_tag()
        } else {
            None
        };
        tokio::task::spawn_blocking(move || {
            // Released when `f` returns or unwinds.
            let _slot = slot;
            let _topsql_guard = topsql_tag.map(crate::topsql_cpu::BlockingCpuGuard::new);
            f()
        })
        .await
    }

    /// Try to run blocking `f` on a blocking thread without waiting for a slot of `kind`.
    ///
    /// Acquires a permit non-blockingly (`try_acquire_owned`); if all permits of `kind` are in
    /// use, returns `Err(f)` immediately without blocking the calling thread. Otherwise records
    /// queue metrics identically to [`Self::spawn_blocking`] and holds the [`Slot`] until `f`
    /// returns or unwinds.
    // glue: N3 3.6 Q3 non-blocking offload for synchronous OOM actions (D01.10 §3.4)
    pub fn try_spawn_blocking<F, R>(
        &self,
        handle: &Handle,
        kind: BlockingKind,
        f: F,
    ) -> Result<JoinHandle<R>, F>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let c = self.category(kind);
        let start = Instant::now();
        let Ok(permit) = c.sem.clone().try_acquire_owned() else {
            return Err(f);
        };
        c.metrics.acquired(start);
        let slot = Slot {
            running: c.metrics.running,
            _permit: permit,
        };
        let topsql_tag = if crate::topsql_cpu::is_enabled() {
            crate::topsql_cpu::current_task_tag()
        } else {
            None
        };
        Ok(handle.spawn_blocking(move || {
            // Released when `f` returns or unwinds.
            let _slot = slot;
            let _topsql_guard = topsql_tag.map(crate::topsql_cpu::BlockingCpuGuard::new);
            f()
        }))
    }

    /// Free slots of `kind`.
    // glue: accessor
    pub fn available(&self, kind: BlockingKind) -> usize {
        self.category(kind).sem.available_permits()
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "unit tests: blocking waits on the test thread are fine"
)]
#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::Condvar;
    use std::sync::Mutex;

    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn try_spawn_blocking_acquires_and_releases_on_return_and_panic() {
        let pool = BlockingPool::new(BlockingConfig { spill: 2, other: 1 });
        let handle = Handle::current();
        assert_eq!(pool.available(BlockingKind::Spill), 2);

        // Normal completion releases the permit.
        let jh = pool
            .try_spawn_blocking(&handle, BlockingKind::Spill, || 40 + 2)
            .ok()
            .expect("slot available");
        assert_eq!(jh.await.expect("task succeeded"), 42);
        assert_eq!(pool.available(BlockingKind::Spill), 2);

        // Panic unwind inside the blocking closure still drops Slot and releases the permit.
        let jh = pool
            .try_spawn_blocking(&handle, BlockingKind::Spill, || -> usize {
                panic!("boom inside spill task");
            })
            .ok()
            .expect("slot available");
        let err = jh.await.expect_err("panic returns JoinError");
        assert!(err.is_panic());
        assert_eq!(pool.available(BlockingKind::Spill), 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn try_spawn_blocking_returns_err_closure_immediately_when_full() {
        let pool = BlockingPool::default();
        let handle = Handle::current();
        let total = pool.available(BlockingKind::Spill);
        assert_eq!(total, 256);

        // Hold all 256 spill permits via a condvar gate so try_spawn_blocking hits full saturation.
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let mut handles = Vec::with_capacity(total);
        for i in 0..total {
            let g = Arc::clone(&gate);
            let jh = pool
                .try_spawn_blocking(&handle, BlockingKind::Spill, move || {
                    let (mu, cv) = &*g;
                    let mut open = mu.lock().expect("gate lock");
                    while !*open {
                        open = cv.wait(open).expect("gate wait");
                    }
                    i
                })
                .ok()
                .expect("permit available");
            handles.push(jh);
        }
        assert_eq!(pool.available(BlockingKind::Spill), 0);

        // Next try_spawn_blocking must return Err(f) synchronously without blocking, and `f`
        // remains intact for bounded inline fallback.
        let returned_f = pool
            .try_spawn_blocking(&handle, BlockingKind::Spill, || 99usize)
            .expect_err("all 256 spill permits are held");
        assert_eq!(returned_f(), 99);

        // Other category is isolated and still has all permits free.
        assert_eq!(pool.available(BlockingKind::Other), 256);

        // Release all 256 tasks and verify all permits return.
        {
            let (mu, cv) = &*gate;
            *mu.lock().expect("gate lock") = true;
            cv.notify_all();
        }
        for jh in handles {
            let _ = jh.await.expect("blocking task completed");
        }
        assert_eq!(pool.available(BlockingKind::Spill), 256);
    }
}
