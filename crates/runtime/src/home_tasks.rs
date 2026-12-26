//! Tasks that run inside the task that waits for them, until they are worth a task of their own.
//!
//! Go starts goroutines for the workers of an operator: they share a processor's run queue with
//! their starter, so a small statement pays little for them. A task here is spawned on the pool,
//! wakes another thread, and its result wakes the first one again; for a statement that reads ten
//! rows those wake-ups are a third of the CPU. [`HomeTasks`] keeps the same workers with the same
//! channels, but the consumer polls them while it waits. When there turns out to be more work than
//! one thread should do, [`HomeTasks::send_away`] moves them to the pool where they stand.
//!
//! Not a Go port.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::task::{Context, Poll, ready};

use parking_lot::Mutex;
use tokio::task::JoinHandle;

use crate::pool::ExecPool;

type Task = Pin<Box<dyn Future<Output = ()> + Send>>;

enum Slot {
    /// `None` while the consumer polls it, and when it has ended.
    Home(&'static str, Option<Task>),
    Away(JoinHandle<()>),
}

#[derive(Default)]
struct Slots {
    list: Vec<Slot>,
    /// The [`HomeTasks`] is gone: nothing is started any more.
    closed: bool,
}

#[derive(Default)]
struct Inner {
    pool: Option<ExecPool>,
    slots: Mutex<Slots>,
    /// Tasks at home that have not ended.
    home: AtomicUsize,
    /// New tasks go to the pool, and those at home follow after the current poll.
    away: AtomicBool,
}

impl Inner {
    // glue: go f() on the N3 ExecPool
    fn spawn(&self, name: &'static str, task: Task) -> JoinHandle<()> {
        match &self.pool {
            Some(pool) => pool.spawn(name, task),
            None => tokio::spawn(task),
        }
    }

    fn start(&self, name: &'static str, task: Task) {
        // Held over the spawn, so that the drop of the `HomeTasks` finds every handle.
        let mut slots = self.slots.lock();
        if slots.closed {
            drop(slots);
            return;
        }
        let slot = if self.away.load(Ordering::Acquire) {
            Slot::Away(self.spawn(name, task))
        } else {
            self.home.fetch_add(1, Ordering::Relaxed);
            Slot::Home(name, Some(task))
        };
        slots.list.push(slot);
    }

    /// Polls every task at home once, also those that the polled ones start.
    fn poll_home(&self, cx: &mut Context<'_>) {
        if self.home.load(Ordering::Relaxed) == 0 {
            return;
        }
        let mut i = 0;
        loop {
            // Polled without the lock: a task may start another one.
            let task = match self.slots.lock().list.get_mut(i) {
                None => break,
                Some(Slot::Home(_, task)) => task.take(),
                Some(Slot::Away(_)) => None,
            };
            if let Some(mut task) = task {
                if task.as_mut().poll(cx).is_ready() {
                    self.home.fetch_sub(1, Ordering::Relaxed);
                } else if let Slot::Home(_, slot) = &mut self.slots.lock().list[i] {
                    *slot = Some(task);
                }
            }
            i += 1;
        }
        if self.away.load(Ordering::Acquire) {
            self.move_out();
        }
    }

    fn move_out(&self) {
        for slot in &mut self.slots.lock().list {
            if let Slot::Home(name, task) = slot
                && let Some(task) = task.take()
            {
                self.home.fetch_sub(1, Ordering::Relaxed);
                *slot = Slot::Away(self.spawn(name, task));
            }
        }
    }
}

/// The tasks one consumer waits for. Dropping it drops the tasks at home and aborts the others.
#[derive(Default)]
pub struct HomeTasks(Arc<Inner>);

/// Starts tasks of a [`HomeTasks`] from one of its tasks.
pub struct HomeTaskStarter(Weak<Inner>);

impl HomeTasks {
    // glue: constructor
    pub fn new(pool: Option<ExecPool>) -> Self {
        Self(Arc::new(Inner {
            pool,
            ..Default::default()
        }))
    }

    /// Like `ExecPool::spawn`; but until [`Self::send_away`] the task runs only within
    /// [`Self::run`] and [`Self::join`]. It must not panic: Go's workers recover themselves.
    // glue: go f()
    pub fn start(&self, name: &'static str, task: impl Future<Output = ()> + Send + 'static) {
        self.0.start(name, Box::pin(task));
    }

    // glue: go f() from a worker
    pub fn starter(&self) -> HomeTaskStarter {
        HomeTaskStarter(Arc::downgrade(&self.0))
    }

    /// Moves the tasks to the pool, and starts later ones there. The consumer calls this before it
    /// stops waiting although a task still has work to do.
    // glue: N3 3.1
    pub fn send_away(&self) {
        self.0.away.store(true, Ordering::Release);
        if self.0.home.load(Ordering::Relaxed) != 0 {
            self.0.move_out();
        }
    }

    /// Waits for `fut`, and runs the tasks at home meanwhile.
    // glue: N3 3.1
    pub async fn run<F: Future>(&self, fut: F) -> F::Output {
        let mut fut = std::pin::pin!(fut);
        std::future::poll_fn(|cx| {
            self.0.poll_home(cx);
            fut.as_mut().poll(cx)
        })
        .await
    }

    /// Waits until all tasks have ended (Go `wg.Wait()`). If this is cancelled, the rest is still
    /// aborted by the drop.
    // glue: wg.Wait (M-WG)
    pub async fn join(&self) {
        std::future::poll_fn(|cx| {
            self.0.poll_home(cx);
            if self.0.home.load(Ordering::Relaxed) != 0 {
                return Poll::Pending;
            }
            let mut slots = self.0.slots.lock();
            while let Some(slot) = slots.list.last_mut() {
                if let Slot::Away(handle) = slot {
                    let _ = ready!(Pin::new(handle).poll(cx));
                }
                slots.list.pop();
            }
            Poll::Ready(())
        })
        .await;
    }
}

impl Drop for HomeTasks {
    // glue: N3 3.5 (dropped without Close)
    fn drop(&mut self) {
        // Dropped without the lock, which a starter in them may take.
        let slots = {
            let mut slots = self.0.slots.lock();
            slots.closed = true;
            std::mem::take(&mut slots.list)
        };
        for slot in slots {
            if let Slot::Away(handle) = slot {
                handle.abort();
            }
        }
    }
}

impl HomeTaskStarter {
    /// See [`HomeTasks::start`]. Nothing is started after the [`HomeTasks`] is gone. Not for a
    /// destructor in a task: a pool that shuts down drops a task under the lock taken here.
    // glue: go f() from a worker
    pub fn start(&self, name: &'static str, task: impl Future<Output = ()> + Send + 'static) {
        if let Some(inner) = self.0.upgrade() {
            inner.start(name, Box::pin(task));
        }
    }

    /// See [`HomeTasks::send_away`]; the caller itself moves after its current poll.
    // glue: N3 3.1
    pub fn send_away(&self) {
        if let Some(inner) = self.0.upgrade() {
            inner.away.store(true, Ordering::Release);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::sync::{mpsc, oneshot};

    /// Sends whether it runs in the task `home`, once before and once after it waits for `go`.
    async fn where_am_i(home: tokio::task::Id, tx: mpsc::Sender<bool>, go: oneshot::Receiver<()>) {
        let _ = tx.send(tokio::task::id() == home).await;
        let _ = go.await;
        let _ = tx.send(tokio::task::id() == home).await;
    }

    /// Runs `f` in a spawned task, which has an id, unlike the one of `#[tokio::test]`.
    async fn in_task<F: Future<Output = ()> + Send + 'static>(f: F) {
        tokio::time::timeout(Duration::from_secs(10), tokio::spawn(f))
            .await
            .expect("hangs")
            .unwrap();
    }

    #[tokio::test]
    async fn a_task_runs_in_the_consumer_until_it_is_sent_away() {
        for away in [false, true] {
            in_task(async move {
                let (tx, mut rx) = mpsc::channel(1);
                let (go_tx, go_rx) = oneshot::channel();
                let home = HomeTasks::default();
                home.start("t", where_am_i(tokio::task::id(), tx, go_rx));
                assert_eq!(home.run(rx.recv()).await, Some(true));
                if away {
                    home.send_away();
                }
                go_tx.send(()).unwrap();
                // Away, it goes on without `run`.
                let second = if away {
                    rx.recv().await
                } else {
                    home.run(rx.recv()).await
                };
                assert_eq!(second, Some(!away));
                home.join().await;
                assert_eq!(rx.recv().await, None);
            })
            .await;
        }
    }

    #[tokio::test]
    async fn a_task_starts_others_and_sends_all_away() {
        in_task(async {
            let me = tokio::task::id();
            let home = HomeTasks::default();
            let starter = home.starter();
            let (tx, mut rx) = mpsc::channel(8);
            home.start("first", async move {
                let (go_tx, go_rx) = oneshot::channel();
                starter.start("second", where_am_i(me, tx.clone(), go_rx));
                tokio::task::yield_now().await;
                starter.send_away();
                let (_, never) = oneshot::channel();
                starter.start("third", where_am_i(me, tx.clone(), never));
                tokio::task::yield_now().await;
                let _ = tx.send(tokio::task::id() == me).await;
                let _ = go_tx.send(());
            });
            // Once at home by the second task; everything after `send_away` is not.
            assert_eq!(home.run(rx.recv()).await, Some(true));
            for _ in 0..4 {
                assert_eq!(home.run(rx.recv()).await, Some(false));
            }
            home.join().await;
            assert_eq!(rx.recv().await, None);
        })
        .await;
    }

    #[tokio::test]
    async fn a_drop_ends_the_tasks_at_home_and_away() {
        in_task(async {
            for away in [false, true] {
                let (tx, mut rx) = mpsc::channel::<()>(1);
                let home = HomeTasks::default();
                // A starter in a task does not keep the tasks alive.
                let starter = home.starter();
                home.start("t", async move {
                    let _own = (tx, starter);
                    std::future::pending::<()>().await;
                });
                if away {
                    home.send_away();
                }
                let ended = home.run(tokio::time::timeout(Duration::from_millis(20), rx.recv()));
                assert!(ended.await.is_err());
                drop(home);
                assert_eq!(rx.recv().await, None);
            }
        })
        .await;
    }

    /// The drop aborts a task, and that task starts another one while it ends.
    #[tokio::test]
    async fn nothing_is_started_after_the_drop() {
        struct StartsOnDrop(HomeTaskStarter, mpsc::Sender<()>);
        impl Drop for StartsOnDrop {
            fn drop(&mut self) {
                let own = self.1.clone();
                self.0.start("late", async move {
                    let _own = own;
                    std::future::pending::<()>().await;
                });
            }
        }
        for away in [false, true] {
            in_task(async move {
                let (tx, mut rx) = mpsc::channel::<()>(1);
                let home = HomeTasks::default();
                // Keeps what the starter needs alive past the drop, as a task that upgraded its
                // starter just before does.
                let inner = Arc::clone(&home.0);
                let last = StartsOnDrop(home.starter(), tx);
                home.start("t", async move {
                    let _last = last;
                    std::future::pending::<()>().await;
                });
                if away {
                    home.send_away();
                    tokio::task::yield_now().await;
                }
                drop(home);
                // Every sender is gone: the late task was not started.
                assert_eq!(rx.recv().await, None);
                assert!(inner.slots.lock().list.is_empty());
            })
            .await;
        }
    }

    #[tokio::test]
    async fn join_runs_the_tasks_at_home_to_their_end() {
        in_task(async {
            let (tx, mut rx) = mpsc::channel(1);
            let home = HomeTasks::default();
            home.start("t", async move {
                tokio::time::sleep(Duration::from_millis(5)).await;
                let _ = tx.send(7).await;
            });
            home.join().await;
            assert_eq!(rx.try_recv(), Ok(7));
        })
        .await;
    }
}
