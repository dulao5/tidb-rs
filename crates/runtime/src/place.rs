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

use std::cell::Cell;
use std::future::Future;
use std::future::poll_fn;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use tokio::runtime::Handle;
use tokio::task::JoinHandle;

use crate::metrics;
use crate::slice;

/// Shared by a connection's future and the task that runs it. Both are polled by the same
/// thread at any moment, one inside the other; atomics only because the future changes threads.
#[derive(Default)]
pub(crate) struct Place {
    /// The future runs on the pool.
    away: AtomicBool,
    /// The future wants to be on the pool. It takes effect when the current poll returns.
    want_away: AtomicBool,
}

/// The part of a task's state that decides when it moves.
pub(crate) struct Command {
    place: Arc<Place>,
    /// CPU left for the current command on the connection's thread; `None` between commands.
    left: Cell<Option<Duration>>,
}

impl Command {
    // glue: connection placement
    pub(crate) fn new(place: Arc<Place>) -> Command {
        Command {
            place,
            left: Cell::new(None),
        }
    }

    /// After each poll of the connection's future, which took `d`.
    // glue: connection placement
    pub(crate) fn polled(&self, d: Duration) {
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

/// A connection's future and what must be dropped after it.
struct Connection<F, G> {
    fut: Pin<Box<F>>,
    place: Arc<Place>,
    _guard: G,
}

/// How a stay on the pool ended.
enum Stay<F: Future, G> {
    /// The command ended.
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

/// The task on the connection's thread.
pub(crate) struct Movable<F: Future, G> {
    at: Where<F, G>,
    pool: Handle,
}

impl<F: Future, G> Movable<F, G> {
    /// `fut` with the state `place` in its [`Command`]; `guard` is dropped after it, wherever
    /// that happens.
    // glue: connection placement
    pub(crate) fn new(fut: F, place: Arc<Place>, guard: G, pool: Handle) -> Movable<F, G> {
        Movable {
            at: Where::Home(Connection {
                fut: Box::pin(fut),
                place,
                _guard: guard,
            }),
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
            match &mut self.at {
                Where::Home(conn) => {
                    if let Poll::Ready(v) = conn.fut.as_mut().poll(cx) {
                        return Poll::Ready(v);
                    }
                    if !conn.place.want_away.load(Ordering::Relaxed) {
                        return Poll::Pending;
                    }
                    if let Where::Home(conn) = std::mem::replace(&mut self.at, Where::Gone) {
                        conn.place.away.store(true, Ordering::Relaxed);
                        metrics::connection_moved();
                        let task = self.pool.spawn(Away(Some(conn)));
                        self.at = Where::Away(AbortOnDrop(task));
                    }
                }
                Where::Away(task) => match Pin::new(&mut task.0).poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Ok(Stay::Done(v))) => return Poll::Ready(v),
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
