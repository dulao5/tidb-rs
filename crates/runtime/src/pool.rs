//! The one runtime of the process and the [`ExecPool`] handle (N3 3.1 第 2、3 条, 3.2).
//!
//! - **One runtime, no hand-off.** Network, statement execution and the KV client all run on
//!   it. A connection task is also its statement task; a new task is spawned only where Go
//!   starts a goroutine (mapping rule M-GO).
//! - **Three topologies, same code** (D32). [`Topology::Steal`] is a tokio multi-thread
//!   (work-stealing) runtime, the default. [`Topology::NoSteal`] is N tokio current-thread
//!   runtimes, each on its own OS thread: a connection is placed on one of them
//!   ([`ExecPool::spawn_connection`], round robin) and the tasks it spawns stay on that thread
//!   (pingora-runtime's NoSteal, without the dependency). [`Topology::Pinned`] keeps each
//!   connection on one thread as well, so its state stays in that core's cache, but runs
//!   everything the connections spawn on a work-stealing pool. All code must be `Send` and must
//!   not rely on thread-local state, so that every topology stays possible; the runtime's tests
//!   run on all of them.
//! - **`spawn_with_recover`** is Go `util.WithRecovery(exec, recoverFn)` for a task:
//!   `on_exit` runs whether or not the task panicked, and a panic is turned into a
//!   [`PanicError`] at the task boundary (mapping rule M-PANIC); it never crosses into other
//!   tasks.
//!
//! Every task is instrumented ([`crate::slice`]): time-sliced checkpoints, CPU accounting,
//! poll-stall detection, and a live-task gauge by name.

use std::any::Any;
use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use parking_lot::Condvar;
use parking_lot::Mutex;
use tokio::runtime::Handle;
use tokio::task::AbortHandle;
use tokio::task::JoinHandle;

use crate::balance::Balancer;
use crate::blocking::BlockingPool;
use crate::metrics;
use crate::place::Movable;
use crate::place::Place;
use crate::slice;
use crate::slice::SliceConfig;

/// Thread topology of the runtime (N3 3.1 第 2 条).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Topology {
    /// tokio multi-thread runtime with work stealing. Default.
    #[default]
    Steal,
    /// One tokio current-thread runtime per worker thread; a connection and the tasks it
    /// spawns stay on one thread.
    NoSteal,
    /// One runtime of a single thread per worker for the connections, which stay on the thread
    /// they were placed on, and a work-stealing runtime of the same size for the tasks they
    /// spawn and for everything else.
    ///
    /// The connections' runtimes are multi-thread runtimes with one worker, not current-thread
    /// ones: `block_in_place` works there, so a synchronous wait hands the other connections of
    /// the thread to a replacement thread instead of stopping them.
    Pinned,
}

/// Runtime configuration.
#[derive(Debug, Clone)]
pub struct RuntimeConfig {
    pub topology: Topology,
    /// Worker threads. Default: the number of CPUs (Go GOMAXPROCS).
    pub worker_threads: usize,
    /// Thread name prefix.
    pub thread_name: String,
    pub slice: SliceConfig,
    /// `Pinned`, Linux only: the tasks that statements spawn and the commands that leave their
    /// connection's thread run on a third group of threads, in the kernel's idle scheduling
    /// class. They get the CPU time that connections and background work leave, so a short
    /// statement does not wait for a core behind a heavy one. The price: heavy statements are
    /// slower while short ones use all cores, and hardly progress while other processes of the
    /// same cgroup do.
    ///
    /// A thread started from one of those threads is in the idle class too, for good. So a
    /// statement must not call `spawn_blocking` on the handle of another runtime, for example one
    /// taken before it left its connection's thread: that may start a thread there. Use
    /// [`ExecPool::statement_runtime`], or spawn a task there that does it.
    ///
    /// Read-only statements are all there is today. One that writes must not run there: it would
    /// hold its row locks, and stop renewing them, for as long as it gets no CPU.
    pub idle_statements: bool,
}

impl Default for RuntimeConfig {
    // glue: N3 defaults
    fn default() -> RuntimeConfig {
        RuntimeConfig {
            topology: Topology::Steal,
            worker_threads: std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1),
            thread_name: "tidb-rs-exec".to_owned(),
            slice: SliceConfig::default(),
            idle_statements: false,
        }
    }
}

/// A recovered panic of a task (Go: the value passed to `recoverFn`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PanicError {
    /// The panic message (Go formats the recovered value with `%v`).
    pub message: String,
}

impl PanicError {
    // glue: panic payload → Go's `%v` of the recovered value
    fn from_payload(p: &(dyn Any + Send)) -> PanicError {
        let message = if let Some(s) = p.downcast_ref::<&'static str>() {
            (*s).to_owned()
        } else if let Some(s) = p.downcast_ref::<String>() {
            s.clone()
        } else if let Some(e) = p.downcast_ref::<tidb_base::Error>() {
            // Go `panic(err)` recovered and formatted with %v: the error text.
            e.to_string()
        } else {
            "<non-string panic payload>".to_owned()
        };
        PanicError { message }
    }
}

impl std::fmt::Display for PanicError {
    // glue: Display
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for PanicError {}

/// How a [`ExecPool::spawn_with_recover`] task ended (Go `recoverFn(r)`: `r == nil` is
/// `Completed`, a panic value is `Panicked`). `Cancelled` has no Go counterpart: a goroutine
/// cannot be stopped from outside, a task can (`abort`, runtime shutdown, the future dropped).
/// `on_exit` still runs then, so callers that `Done()` a wait group or close a channel in it
/// never leave a waiter hanging.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskExit {
    Completed,
    Panicked(PanicError),
    Cancelled,
}

/// Calls `on_exit` exactly once: with the outcome, or with `Cancelled` when dropped first.
struct ExitGuard<E: FnOnce(TaskExit)>(Option<E>);

impl<E: FnOnce(TaskExit)> ExitGuard<E> {
    // glue: N3 3.2 exit hook
    fn fire(mut self, e: TaskExit) {
        if let Some(f) = self.0.take() {
            f(e);
        }
    }
}

impl<E: FnOnce(TaskExit)> Drop for ExitGuard<E> {
    // glue: N3 3.2 exit hook on cancellation
    fn drop(&mut self) {
        if let Some(f) = self.0.take() {
            f(TaskExit::Cancelled);
        }
    }
}

/// Pool ids, to recognise a NoSteal worker thread of a given pool.
static NEXT_POOL_ID: AtomicUsize = AtomicUsize::new(1);

thread_local! {
    /// On a NoSteal worker thread: (pool id, runtime index). Runtime infrastructure only;
    /// executor code must not use thread-local state (N3 3.1 第 2 条).
    static NO_STEAL_THREAD: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
}

struct Inner {
    id: usize,
    /// Where the tasks of statements run.
    handles: Vec<Handle>,
    /// `idle_statements`: the work-stealing runtime for everything else, which is then not the
    /// one in `handles`.
    shared: Option<Handle>,
    /// `Pinned`: where the connections run; else empty (they run on `handles`).
    connection_handles: Arc<[Handle]>,
    connections: Arc<ConnectionTasks>,
    balancer: Arc<Balancer>,
    threads: Arc<crate::overflow::Threads>,
    next: AtomicUsize,
    slice: SliceConfig,
    topology: Topology,
    blocking: BlockingPool,
}

/// The connection tasks of a `Pinned` runtime that have not ended. They are stopped before any
/// runtime is: a task may hold timers and sockets of a runtime other than the one it runs on,
/// and polling those after their runtime has shut down panics.
#[derive(Default)]
struct ConnectionTasks {
    state: Mutex<ConnectionTasksState>,
    ended: Condvar,
}

#[derive(Default)]
struct ConnectionTasksState {
    next_id: u64,
    closed: bool,
    /// `None` until the task's handle is known.
    live: HashMap<u64, Option<AbortHandle>>,
}

impl ConnectionTasks {
    // glue: connection task registry of the Pinned topology
    fn spawn<F>(
        self: &Arc<Self>,
        on: &Handle,
        threads: Arc<[Handle]>,
        pool: &Handle,
        place: Arc<Place>,
        fut: F,
    ) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let id = {
            let mut s = self.state.lock();
            let id = s.next_id;
            s.next_id += 1;
            s.live.insert(id, None);
            id
        };
        // The task counts as ended only once its future is gone, also when it never ran or was
        // on the pool.
        let ended = ConnectionEnded {
            tasks: self.clone(),
            id,
        };
        let task = Movable::new(fut, place, ended, threads, pool.clone());
        // Not under the lock: a runtime that has shut down drops the task right here.
        let h = on.spawn(task);
        let mut s = self.state.lock();
        let closed = s.closed;
        if let Some(abort) = s.live.get_mut(&id) {
            *abort = Some(h.abort_handle());
            if closed {
                h.abort();
            }
        }
        h
    }

    /// Abort the tasks, including ones spawned from now on.
    // glue: shutdown
    fn abort_all(&self) {
        let mut s = self.state.lock();
        s.closed = true;
        for h in s.live.values().flatten() {
            h.abort();
        }
    }

    /// Wait until every task's future has been dropped, at most until `deadline`.
    #[expect(
        clippy::disallowed_methods,
        reason = "called when the Runtime is dropped outside any runtime"
    )]
    // glue: shutdown
    fn wait_ended(&self, deadline: Instant) {
        let mut s = self.state.lock();
        while !s.live.is_empty() {
            if self.ended.wait_until(&mut s, deadline).timed_out() {
                return;
            }
        }
    }
}

/// Removes a connection task from the registry when dropped.
struct ConnectionEnded {
    tasks: Arc<ConnectionTasks>,
    id: u64,
}

impl Drop for ConnectionEnded {
    // glue: connection task registry of the Pinned topology
    fn drop(&mut self) {
        let mut s = self.tasks.state.lock();
        s.live.remove(&self.id);
        if s.live.is_empty() {
            self.tasks.ended.notify_all();
        }
    }
}

/// How long dropping a [`Runtime`] waits for tasks that do not stop by themselves.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

/// A multi-thread runtime with `workers` workers.
// glue: N3 3.1 runtime construction
fn multi_thread(workers: usize, thread_name: String) -> std::io::Result<tokio::runtime::Runtime> {
    multi_thread_builder(workers, thread_name).build()
}

/// A multi-thread runtime whose threads, also those for blocking calls, are in the idle class.
// glue: runtime construction
fn idle_multi_thread(
    workers: usize,
    thread_name: String,
) -> std::io::Result<tokio::runtime::Runtime> {
    // A thread of the runtime cannot report a failure: find out here whether it is allowed.
    std::thread::Builder::new()
        .spawn(tidb_thread_class::enter_idle)?
        .join()
        .unwrap_or_else(|e| std::panic::resume_unwind(e))
        .map_err(|e| {
            std::io::Error::new(
                e.kind(),
                format!("cannot run statements in the idle scheduling class: {e}"),
            )
        })?;
    multi_thread_builder(workers, thread_name)
        .on_thread_start(|| {
            if let Err(e) = tidb_thread_class::enter_idle() {
                let err = e.to_string();
                tidb_base::log_warn!(
                    "a statement thread stays in the normal scheduling class",
                    "error" => err.as_str(),
                );
            }
        })
        .build()
}

/// PROTOTYPE hooks of `overflow`.
fn tracked(
    workers: usize,
    name: String,
    threads: &Arc<crate::overflow::Threads>,
    conn: Option<usize>,
) -> std::io::Result<tokio::runtime::Runtime> {
    if !threads.on() {
        return multi_thread(workers, name);
    }
    let (a, b, c) = (threads.clone(), threads.clone(), threads.clone());
    multi_thread_builder(workers, name)
        .on_thread_start(move || {
            if let Some(i) = conn {
                a.started(i);
            }
        })
        .on_thread_park(move || {
            crate::local::flush_thread();
            crate::topsql_cpu::flush_current_thread_if_nonempty();
            b.park(conn);
        })
        .on_thread_unpark(move || c.unpark(conn))
        .build()
}

// glue: N3 3.1 runtime construction
fn multi_thread_builder(workers: usize, thread_name: String) -> tokio::runtime::Builder {
    let mut b = tokio::runtime::Builder::new_multi_thread();
    b.worker_threads(workers)
        .thread_name(thread_name)
        // An idle worker's buffered metric observations show up in scrapes, and
        // idle workers flush any open Top SQL CPU window without lingering tags.
        .on_thread_park(|| {
            crate::local::flush_thread();
            crate::topsql_cpu::flush_current_thread_if_nonempty();
        })
        .enable_all();
    b
}

/// Owns the runtime threads. Dropping it shuts the runtime down.
pub struct Runtime {
    pool: ExecPool,
    steal: Option<tokio::runtime::Runtime>,
    /// `idle_statements`.
    idle: Option<tokio::runtime::Runtime>,
    /// `Pinned`: one per connection thread.
    pinned: Vec<tokio::runtime::Runtime>,
    no_steal: Vec<(
        tokio::sync::oneshot::Sender<()>,
        std::thread::JoinHandle<()>,
    )>,
}

impl Runtime {
    // glue: N3 3.1 runtime construction
    pub fn new(cfg: RuntimeConfig) -> std::io::Result<Runtime> {
        let n = cfg.worker_threads.max(1);
        if cfg.idle_statements && cfg.topology != Topology::Pinned {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "statements can only run in the idle scheduling class on the pinned topology",
            ));
        }
        match cfg.topology {
            Topology::Steal | Topology::Pinned => {
                let threads = crate::overflow::Threads::new(n);
                let rt = if cfg.topology == Topology::Pinned {
                    tracked(n, cfg.thread_name.clone(), &threads, None)?
                } else {
                    multi_thread(n, cfg.thread_name.clone())?
                };
                let mut pinned = Vec::new();
                if cfg.topology == Topology::Pinned {
                    for i in 0..n {
                        pinned.push(tracked(1, format!("tidb-rs-conn-{i}"), &threads, Some(i))?);
                    }
                }
                let idle = if cfg.idle_statements {
                    Some(idle_multi_thread(n, "tidb-rs-idle".to_owned())?)
                } else {
                    None
                };
                let id = NEXT_POOL_ID.fetch_add(1, Ordering::Relaxed);
                let pool = ExecPool::new(
                    id,
                    vec![idle.as_ref().unwrap_or(&rt).handle().clone()],
                    idle.is_some().then(|| rt.handle().clone()),
                    pinned.iter().map(|rt| rt.handle().clone()).collect(),
                    cfg.slice,
                    cfg.topology,
                    threads,
                );
                if pinned.len() > 1 {
                    let threads = pinned.iter().map(|rt| rt.handle().clone()).collect();
                    rt.spawn(pool.inner.balancer.clone().run(threads));
                }
                Ok(Runtime {
                    pool,
                    steal: Some(rt),
                    idle,
                    pinned,
                    no_steal: Vec::new(),
                })
            }
            Topology::NoSteal => {
                let id = NEXT_POOL_ID.fetch_add(1, Ordering::Relaxed);
                let mut handles = Vec::with_capacity(n);
                let mut threads = Vec::with_capacity(n);
                for i in 0..n {
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .on_thread_park(|| {
                            crate::local::flush_thread();
                            crate::topsql_cpu::flush_current_thread_if_nonempty();
                        })
                        .enable_all()
                        .build()?;
                    handles.push(rt.handle().clone());
                    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
                    let t = std::thread::Builder::new()
                        .name(format!("{}-{i}", cfg.thread_name))
                        .spawn(move || {
                            NO_STEAL_THREAD.with(|c| c.set((id, i)));
                            // Drives this thread's runtime (its tasks, timers and I/O) until
                            // shutdown.
                            rt.block_on(async {
                                let _ = rx.await;
                            });
                        })?;
                    threads.push((tx, t));
                }
                let pool = ExecPool::new(
                    id,
                    handles,
                    None,
                    Vec::new(),
                    cfg.slice,
                    cfg.topology,
                    crate::overflow::Threads::new(1),
                );
                Ok(Runtime {
                    pool,
                    steal: None,
                    idle: None,
                    pinned: Vec::new(),
                    no_steal: threads,
                })
            }
        }
    }

    // glue: accessor
    pub fn pool(&self) -> &ExecPool {
        &self.pool
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "entry point for main and tests, called outside the runtime"
    )]
    /// Run `fut` as a task and wait for it from outside the runtime (the process `main`,
    /// tests). On `Pinned` it runs on the shared runtime, not on a connection's thread.
    // glue: entry point
    pub fn block_on<F>(&self, fut: F) -> F::Output
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let handle = match &self.pool.inner.shared {
            Some(h) => h,
            None => self.pool.pick(),
        };
        let h = handle.spawn(slice::instrument(
            "block_on",
            self.pool.inner.slice,
            None,
            fut,
        ));
        match handle.block_on(h) {
            Ok(v) => v,
            Err(e) => std::panic::resume_unwind(e.into_panic()),
        }
    }
}

impl Drop for Runtime {
    // glue: shutdown
    fn drop(&mut self) {
        // Inside an async context (dropped from a task, or from another runtime's
        // block_on) blocking here would panic (tokio refuses to block a runtime thread) or,
        // on NoSteal, deadlock if this is one of our own threads: shut down without waiting.
        let in_async = Handle::try_current().is_ok();
        let deadline = Instant::now() + SHUTDOWN_TIMEOUT;
        if !self.pinned.is_empty() {
            self.pool.inner.connections.abort_all();
            if !in_async {
                self.pool.inner.connections.wait_ended(deadline);
            }
        }
        // The connections' runtimes last: the tasks of the work-stealing one may use timers
        // created on a connection's thread and the store connections served there, while what is
        // left on the connections' runtimes uses only its own.
        let work_stealing = self.idle.take().into_iter().chain(self.steal.take());
        for rt in work_stealing.chain(self.pinned.drain(..)) {
            if in_async {
                rt.shutdown_background();
            } else {
                // Waits for the worker threads, which drop the remaining tasks (so their
                // `spawn_with_recover` exit hooks run); blocking tasks get a bounded wait.
                rt.shutdown_timeout(deadline.saturating_duration_since(Instant::now()));
            }
        }
        for (tx, t) in self.no_steal.drain(..) {
            let _ = tx.send(());
            if !in_async {
                let _ = t.join();
            }
        }
    }
}

/// Handle to spawn tasks on the runtime (`ExecPool` of foundation-interfaces). Cheap to
/// clone; `Send + Sync`.
#[derive(Clone)]
pub struct ExecPool {
    inner: Arc<Inner>,
}

impl ExecPool {
    // glue: constructor
    fn new(
        id: usize,
        handles: Vec<Handle>,
        shared: Option<Handle>,
        connection_handles: Vec<Handle>,
        slice: SliceConfig,
        topology: Topology,
        threads: Arc<crate::overflow::Threads>,
    ) -> ExecPool {
        ExecPool {
            inner: Arc::new(Inner {
                id,
                handles,
                shared,
                balancer: Arc::new(Balancer::new(connection_handles.len())),
                connection_handles: connection_handles.into(),
                connections: Arc::default(),
                threads,
                next: AtomicUsize::new(0),
                slice,
                topology,
                blocking: BlockingPool::default(),
            }),
        }
    }

    // glue: accessor
    pub fn topology(&self) -> Topology {
        self.inner.topology
    }

    // glue: accessor
    pub fn slice_config(&self) -> SliceConfig {
        self.inner.slice
    }

    /// Shared Q3 blocking pool for this runtime (`BlockingKind::Spill` / `BlockingKind::Other`).
    // glue: accessor (N3 3.6 Q3)
    pub fn blocking(&self) -> &BlockingPool {
        &self.inner.blocking
    }

    /// `Pinned`: the runtimes of the connections, one per thread, in the order in which
    /// [`Self::place_connection`] uses them; else empty.
    // glue: accessor
    pub fn connection_runtimes(&self) -> &[Handle] {
        &self.inner.connection_handles
    }

    /// The work-stealing runtime for what is not part of a statement; the first one on
    /// `NoSteal`, which has none.
    // glue: accessor
    pub fn shared_runtime(&self) -> &Handle {
        self.inner.shared.as_ref().unwrap_or(&self.inner.handles[0])
    }

    /// The runtime on which [`Self::spawn`] starts a task when called here.
    // glue: accessor
    pub fn statement_runtime(&self) -> &Handle {
        self.local()
    }

    /// Round robin over the runtimes (one for Steal and Pinned).
    // glue: placement
    fn pick(&self) -> &Handle {
        let h = &self.inner.handles;
        if h.len() == 1 {
            return &h[0];
        }
        let i = self.inner.next.fetch_add(1, Ordering::Relaxed) % h.len();
        &h[i]
    }

    /// The runtime of the calling task if it is one of ours (NoSteal: stay on this thread),
    /// else a round-robin pick.
    // glue: placement
    fn local(&self) -> &Handle {
        let h = &self.inner.handles;
        let (id, i) = NO_STEAL_THREAD.with(|c| c.get());
        if id == self.inner.id {
            return &h[i];
        }
        self.pick()
    }

    /// The runtime of a new connection (N3 3.1 第 2 条), round robin. Register the connection's
    /// socket there: the runtime that polls a socket is the one that wakes its reader. Then
    /// start the connection with [`Self::spawn_connection_on`].
    // glue: N3 3.1 connection placement
    pub fn place_connection(&self) -> Handle {
        let h = &self.inner.connection_handles;
        if h.is_empty() {
            return self.pick().clone();
        }
        h[self.inner.next.fetch_add(1, Ordering::Relaxed) % h.len()].clone()
    }

    /// Start a connection on `runtime`, which [`Self::place_connection`] returned.
    // glue: N3 3.1 connection placement
    pub fn spawn_connection_on<F>(
        &self,
        runtime: &Handle,
        name: &'static str,
        fut: F,
    ) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let cfg = self.inner.slice;
        if self.inner.topology == Topology::Pinned {
            let threads = self.inner.connection_handles.clone();
            let home = threads.iter().position(|h| h.id() == runtime.id());
            let place = Arc::new(Place::new(
                home.unwrap_or_default(),
                self.inner.balancer.clone(),
            ));
            let fut = slice::instrument(name, cfg, Some(place.clone()), fut);
            let pool = self.pick();
            if self.inner.threads.on() {
                let shared = self.shared_runtime().clone();
                let fut = crate::overflow::Overflow::new(
                    fut,
                    place.clone(),
                    self.inner.threads.clone(),
                    shared,
                );
                return self
                    .inner
                    .connections
                    .spawn(runtime, threads, pool, place, fut);
            }
            self.inner
                .connections
                .spawn(runtime, threads, pool, place, fut)
        } else {
            runtime.spawn(slice::instrument(name, cfg, None, fut))
        }
    }

    /// Place a new connection and start it. Its statements run in this task; the tasks it
    /// spawns stay on its runtime (`NoSteal`) or run on the work-stealing one.
    // glue: N3 3.1 connection placement
    pub fn spawn_connection<F>(&self, name: &'static str, fut: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.spawn_connection_on(&self.place_connection(), name, fut)
    }

    /// `go f()` (mapping rule M-GO): a task on the caller's runtime; on `Pinned`, on the
    /// work-stealing one.
    // glue: N3 3.1 第 3 条 (M-GO)
    pub fn spawn<F>(&self, name: &'static str, fut: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.local()
            .spawn(slice::instrument(name, self.inner.slice, None, fut))
    }

    /// Go `util.WithRecovery(exec, recoverFn)` as a task (N3 3.2, mapping rule M-PANIC):
    /// `on_exit` is called exactly once when the task ends, however it ends: completed,
    /// panicked (the panic is logged and does not propagate) or cancelled (`abort`, runtime
    /// shutdown, also before it first ran). The handle yields `None` if the task panicked.
    ///
    /// `on_exit` runs inside the task, before anyone awaiting the handle wakes up, which is
    /// the order Go's deferred `recoverFn` gives.
    // go: pkg/util/misc.go WithRecovery L2 (a task: the hook also runs on cancellation, which goroutines do not have; panics are caught per poll)
    pub fn spawn_with_recover<F, R>(
        &self,
        name: &'static str,
        fut: F,
        on_exit: impl FnOnce(TaskExit) + Send + 'static,
    ) -> JoinHandle<Option<R>>
    where
        F: Future<Output = R> + Send + 'static,
        R: Send + 'static,
    {
        // Created before the task first runs, so dropping the unstarted task still fires it.
        let guard = ExitGuard(Some(on_exit));
        let task = async move {
            let guard = guard;
            match tidb_base::panic_guard::catch_unwind_future(fut).await {
                Ok(v) => {
                    guard.fire(TaskExit::Completed);
                    Some(v)
                }
                Err((payload, bt)) => {
                    let e = PanicError::from_payload(payload.as_ref());
                    metrics::panic();
                    // Go: logutil.BgLogger().Error("panic in the recoverable goroutine", ...),
                    // after recoverFn.
                    let stack = bt.unwrap_or_default();
                    guard.fire(TaskExit::Panicked(e));
                    tidb_base::log_error!(
                        "panic in the recoverable goroutine",
                        "r" => tidb_base::panic_guard::panic_payload_log_value(payload.as_ref()),
                        "stack trace" => &stack,
                    );
                    None
                }
            }
        };
        self.spawn(name, task)
    }
}
