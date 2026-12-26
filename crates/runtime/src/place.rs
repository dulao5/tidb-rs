//! Where a connection of [`Topology::Pinned`](crate::Topology::Pinned) runs (no Go counterpart:
//! the Go scheduler moves goroutines by itself).
//!
//! A connection stays on its own thread, so its state stays in that core's cache. A command that
//! uses more than [`SliceConfig::home_budget`](crate::SliceConfig::home_budget) of CPU would hold
//! up the other connections of the thread and could use no other core itself, so the rest of it
//! runs on the work-stealing pool: the task on the connection's thread hands the connection's
//! whole future to a task there, waits for it, and gets the future back when the command ends.
//!
//! The server marks the commands with [`command_started`] and [`command_ended`].
//!
//! Between two commands a connection may also move to another connection thread for good, when its
//! own is much busier ([`follow_advice`]). The task on the first thread stays: it starts the one
//! on the current thread, and stops it when the connection is aborted.

use std::cell::Cell;
use std::future::Future;
use std::future::poll_fn;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use tokio::runtime::Handle;
use tokio::task::JoinHandle;

use crate::balance::Balancer;
use crate::metrics;
use crate::slice;

/// Shared by a connection's future and the task that runs it. Both are polled by the same
/// thread at any moment, one inside the other; atomics only because the future changes threads.
pub(crate) struct Place {
    /// The future runs on the pool.
    away: AtomicBool,
    /// The future wants to be on the pool. It takes effect when the current poll returns.
    want_away: AtomicBool,
    /// The connection thread to which the future belongs. When it differs from the one where it
    /// runs, the future moves there after the current poll.
    home: AtomicUsize,
    /// Where it runs.
    lives: AtomicUsize,
    balancer: Arc<Balancer>,
}

impl Place {
    // glue: connection placement
    pub(crate) fn new(home: usize, balancer: Arc<Balancer>) -> Place {
        Place {
            away: AtomicBool::new(false),
            want_away: AtomicBool::new(false),
            home: AtomicUsize::new(home),
            lives: AtomicUsize::new(home),
            balancer,
        }
    }
    pub(crate) fn home(&self) -> usize {
        self.lives.load(Ordering::Relaxed)
    }
    pub(crate) fn leaves(&self, _lives: usize) -> bool {
        self.home.load(Ordering::Relaxed) != self.lives.load(Ordering::Relaxed)
    }
    pub(crate) fn is_away(&self) -> bool {
        self.away.load(Ordering::Relaxed)
    }
    pub(crate) fn wants_away(&self) -> bool {
        self.want_away.load(Ordering::Relaxed)
    }
}

/// The part of a task's state that decides when it moves.
pub(crate) struct Command {
    place: Arc<Place>,
    /// CPU left for the current command on the connection's thread; `None` between commands.
    left: Cell<Option<Duration>>,
    /// The number of the balancer's window, and the CPU used in it and in the one before.
    window: Cell<u32>,
    used: Cell<Duration>,
    used_before: Cell<Duration>,
}

impl Command {
    // glue: connection placement
    pub(crate) fn new(place: Arc<Place>) -> Command {
        Command {
            place,
            left: Cell::new(None),
            window: Cell::new(0),
            used: Cell::new(Duration::ZERO),
            used_before: Cell::new(Duration::ZERO),
        }
    }

    // glue: connection placement
    fn enter_window(&self) {
        let now = self.place.balancer.window();
        let was = self.window.replace(now);
        if now != was {
            let used = self.used.replace(Duration::ZERO);
            let previous = now == was.wrapping_add(1);
            self.used_before
                .set(if previous { used } else { Duration::ZERO });
        }
    }

    /// After each poll of the connection's future, which took `d`.
    // glue: connection placement
    pub(crate) fn polled(&self, d: Duration) {
        if !self.place.away.load(Ordering::Relaxed) {
            self.enter_window();
            self.used.set(self.used.get() + d);
        }
        let Some(left) = self.left.get() else { return };
        let left = left.saturating_sub(d);
        if left.is_zero() {
            // Asked for once per command.
            self.left.set(None);
            self.place.want_away.store(true, Ordering::Relaxed);
        } else {
            self.left.set(Some(left));
        }
    }
}

/// The connection starts to work on a command. No-op unless the task is a connection of a
/// `Pinned` pool.
// glue: connection placement
pub fn command_started() {
    slice::with_command(|c, cfg| c.left.set(Some(cfg.home_budget)));
}

/// The command has ended, with its response sent: the connection returns to its own thread, if
/// it has left it.
// glue: connection placement
pub async fn command_ended() {
    let away = slice::with_command(|c, _| {
        c.left.set(None);
        c.place.want_away.store(false, Ordering::Relaxed);
        c.place.away.load(Ordering::Relaxed)
    });
    if away != Some(true) {
        return;
    }
    // Pending once: whoever polls the connection sees that it wants to leave, and polls it again
    // at home without waiting for a wake-up.
    poll_fn(
        |_| match slice::with_command(|c, _| c.place.away.load(Ordering::Relaxed)) {
            Some(true) => Poll::Pending,
            _ => Poll::Ready(()),
        },
    )
    .await;
}

/// To be called between two commands. If the balancer advises it, the connection moves to another
/// connection thread, and this returns `true` there; the caller should let its socket follow.
// glue: connection placement
pub async fn follow_advice() -> bool {
    let moves = slice::with_command(|c, _| {
        c.enter_window();
        let home = c.place.home.load(Ordering::Relaxed);
        let to = c.place.balancer.take_advice(home, c.used_before.get())?;
        c.place.home.store(to, Ordering::Relaxed);
        Some(())
    });
    if moves.flatten().is_none() {
        return false;
    }
    metrics::connection_rebalanced();
    // Pending once: whoever polls the connection sees that it belongs elsewhere, and polls it
    // again there.
    let mut left = false;
    poll_fn(|_| {
        if std::mem::replace(&mut left, true) {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
    true
}

/// A connection's future and what must be dropped after it.
struct Connection<F, G> {
    fut: Pin<Box<F>>,
    place: Arc<Place>,
    _guard: G,
}

/// How a stay on the pool or on a connection thread ended.
enum Stay<F: Future, G> {
    /// The connection goes back to its thread, or to another one.
    Back(Connection<F, G>),
    /// The connection ended.
    Done(F::Output),
}

/// Runs a connection's future on the pool until it wants to go home or completes.
struct Away<F, G>(Option<Connection<F, G>>);

impl<F, G> Unpin for Away<F, G> {}

impl<F: Future, G> Future for Away<F, G> {
    type Output = Stay<F, G>;

    // glue: connection placement
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Stay<F, G>> {
        let Some(conn) = self.0.as_mut() else {
            return Poll::Pending;
        };
        match conn.fut.as_mut().poll(cx) {
            Poll::Ready(v) => Poll::Ready(Stay::Done(v)),
            Poll::Pending if conn.place.want_away.load(Ordering::Relaxed) => Poll::Pending,
            Poll::Pending => match self.0.take() {
                Some(conn) => Poll::Ready(Stay::Back(conn)),
                None => Poll::Pending,
            },
        }
    }
}

/// Stops the task on the pool when dropped: a connection that is aborted must not go on there.
struct AbortOnDrop<T>(JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    // glue: connection placement
    fn drop(&mut self) {
        self.0.abort();
    }
}

enum Where<F: Future, G> {
    Home(Connection<F, G>),
    Away(AbortOnDrop<Stay<F, G>>),
    Gone,
}

/// Runs a connection on one connection thread, except for its long commands, until it ends or
/// belongs to another thread.
struct Resident<F: Future, G> {
    at: Where<F, G>,
    thread: usize,
    pool: Handle,
}

impl<F: Future, G> Unpin for Resident<F, G> {}

impl<F: Future, G> Resident<F, G> {
    // glue: connection placement
    fn new(conn: Connection<F, G>, pool: Handle) -> Resident<F, G> {
        conn.place
            .lives
            .store(conn.place.home.load(Ordering::Relaxed), Ordering::Relaxed);
        Resident {
            thread: conn.place.home.load(Ordering::Relaxed),
            at: Where::Home(conn),
            pool,
        }
    }
}

impl<F, G> Future for Resident<F, G>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
    G: Send + 'static,
{
    type Output = Stay<F, G>;

    // glue: connection placement
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Stay<F, G>> {
        let thread = self.thread;
        loop {
            match &mut self.at {
                Where::Home(conn) => {
                    let leaves = conn.place.want_away.load(Ordering::Relaxed)
                        || conn.place.home.load(Ordering::Relaxed) != thread;
                    if !leaves && let Poll::Ready(v) = conn.fut.as_mut().poll(cx) {
                        return Poll::Ready(Stay::Done(v));
                    }
                    let away = conn.place.want_away.load(Ordering::Relaxed);
                    let elsewhere = conn.place.home.load(Ordering::Relaxed) != thread;
                    if !away && !elsewhere {
                        return Poll::Pending;
                    }
                    if let Where::Home(conn) = std::mem::replace(&mut self.at, Where::Gone) {
                        if elsewhere {
                            return Poll::Ready(Stay::Back(conn));
                        }
                        conn.place.away.store(true, Ordering::Relaxed);
                        metrics::connection_moved();
                        let task = self.pool.spawn(Away(Some(conn)));
                        self.at = Where::Away(AbortOnDrop(task));
                    }
                }
                Where::Away(task) => match Pin::new(&mut task.0).poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Ok(Stay::Done(v))) => return Poll::Ready(Stay::Done(v)),
                    Poll::Ready(Ok(Stay::Back(conn))) => {
                        conn.place.away.store(false, Ordering::Relaxed);
                        self.at = Where::Home(conn);
                    }
                    Poll::Ready(Err(e)) => {
                        self.at = Where::Gone;
                        if e.is_panic() {
                            std::panic::resume_unwind(e.into_panic());
                        }
                    }
                },
                // The pool has shut down and dropped the connection: this task is about to be
                // dropped as well.
                Where::Gone => return Poll::Pending,
            }
        }
    }
}

/// The task on the thread where the connection was placed first.
pub(crate) struct Movable<F: Future, G> {
    at: Thread<F, G>,
    /// The number of this thread.
    first: usize,
    threads: Arc<[Handle]>,
    pool: Handle,
}

enum Thread<F: Future, G> {
    First(Resident<F, G>),
    Other(AbortOnDrop<Stay<F, G>>),
    Gone,
}

impl<F: Future, G> Movable<F, G> {
    /// `fut` with the state `place` in its [`Command`]; `guard` is dropped after it, wherever
    /// that happens. `threads` are the connection threads, `pool` is where long commands go.
    // glue: connection placement
    pub(crate) fn new(
        fut: F,
        place: Arc<Place>,
        guard: G,
        threads: Arc<[Handle]>,
        pool: Handle,
    ) -> Movable<F, G> {
        let conn = Connection {
            fut: Box::pin(fut),
            place,
            _guard: guard,
        };
        let first = Resident::new(conn, pool.clone());
        Movable {
            first: first.thread,
            at: Thread::First(first),
            threads,
            pool,
        }
    }
}

impl<F: Future, G> Unpin for Movable<F, G> {}

impl<F, G> Future for Movable<F, G>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
    G: Send + 'static,
{
    type Output = F::Output;

    // glue: connection placement
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        loop {
            let stay = match &mut self.at {
                Thread::First(conn) => std::task::ready!(Pin::new(conn).poll(cx)),
                Thread::Other(task) => match std::task::ready!(Pin::new(&mut task.0).poll(cx)) {
                    Ok(stay) => stay,
                    Err(e) => {
                        self.at = Thread::Gone;
                        if e.is_panic() {
                            std::panic::resume_unwind(e.into_panic());
                        }
                        continue;
                    }
                },
                // That thread has shut down and dropped the connection: so will this one.
                Thread::Gone => return Poll::Pending,
            };
            let conn = match stay {
                Stay::Done(v) => return Poll::Ready(v),
                Stay::Back(conn) => conn,
            };
            let conn = Resident::new(conn, self.pool.clone());
            self.at = if conn.thread == self.first {
                Thread::First(conn)
            } else {
                Thread::Other(AbortOnDrop(self.threads[conn.thread].spawn(conn)))
            };
        }
    }
}
