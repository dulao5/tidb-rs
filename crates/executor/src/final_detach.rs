//! glue: N3 §3.5 and A1 (no Go counterpart: Go never drops an executor without `Close`).
//!
//! The final zero-and-detach of an executor's trackers, run by the last of the executor and
//! its tasks to go. An executor that runs tasks (the parallel projection, the hash join, the
//! parallel sort, the index lookup join and the index hash join) and is dropped without
//! `Close` (a cancelled statement future) aborts its
//! tasks, but `JoinHandle::abort` does not wait: a task in the middle of a poll on another
//! thread runs on until its next `.await`, and an aborted task's future is dropped later on
//! the runtime. Either can still record in the executor's trackers. Detaching a tracker at
//! that moment can lose the record for good: `Tracker::remove` unlinks the child before it
//! subtracts the child's bytes from the parent, while a record adds to the child before it
//! reads the parent, so the parent (the statement tracker) would keep a wrong balance.
//!
//! So the executor and each of its tasks hold a share of a [`FinalDetach`], and each owner
//! drops its share after everything else it owns:
//! - the executor: the share is the **last field** of the executor (fields are dropped in
//!   declaration order);
//! - a running or aborted task: the spawned future is an [`OwnedTask`], which drops the
//!   task's future before its share;
//! - a task that has ended: the value it hands back is an [`Owned`], which drops the value
//!   before its share, whichever thread drops it;
//! - a block allocated through the executor's `TrackedAlloc`, for an executor whose blocks
//!   leave it (the parallel projection's output columns, which `swap_columns` hands to the
//!   parent, and which a parallel parent may free on a task of its own): the allocator's
//!   account holds a share (`TrackedAlloc::new_holding`), released after the account's last
//!   record, when its last handle (a clone, or a block that keeps one) goes, on whatever
//!   thread frees it.
//!
//! When the last share goes, nothing can still record, and the guard runs. Go has no such
//! path: its `Close` waits for the goroutines before anything is detached, and an executor is
//! never dropped without `Close`. An executor's `Close` keeps Go's order (it joins its tasks
//! and is then the last owner).

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use tidb_base::Error;
use tidb_memory::TrackedAlloc;
use tidb_memory::tracker::Tracker;
use tidb_runtime::{DoneGuard, WaitGroup};

/// The final zero-and-detach of an executor's trackers: the last flush of its `TrackedAlloc`
/// (if it has one), then for each tracker in order `replace_bytes_used(0)` and
/// `detach_without_resetting_killer()` (an in-flight `KILL` is kept). It runs once: from the
/// executor's `Close` when that does it (after joining the tasks), or else when the last
/// share goes (see the module comment). The `TrackedAlloc` given here is never one whose
/// account holds a share of this guard (`TrackedAlloc::new_holding`): the guard would keep
/// its own last share alive and never run. Such an account records its last bytes itself,
/// before it lets its share go.
// glue: drop-without-Close tracker zeroing/detach by the last owner (M-DEFER, A1)
pub(crate) struct FinalDetach {
    /// Zeroed and detached in this order (the memory tracker, then the disk tracker).
    trackers: Vec<Arc<Tracker>>,
    alloc: Option<TrackedAlloc>,
    /// Set once the zero-and-detach has succeeded.
    done: AtomicBool,
    /// Tests: sent once the guard has run and is being dropped.
    #[cfg(test)]
    gone_tx: Option<tokio::sync::oneshot::Sender<()>>,
}

impl FinalDetach {
    // glue: constructor of FinalDetach
    pub(crate) fn new(trackers: Vec<Arc<Tracker>>, alloc: Option<TrackedAlloc>) -> FinalDetach {
        FinalDetach {
            trackers,
            alloc,
            done: AtomicBool::new(false),
            #[cfg(test)]
            gone_tx: None,
        }
    }

    /// Tests: the guard sends on `gone_tx` once it has run and is being dropped.
    // glue: test hook of FinalDetach
    #[cfg(test)]
    pub(crate) fn notifying(
        mut self,
        gone_tx: Option<tokio::sync::oneshot::Sender<()>>,
    ) -> FinalDetach {
        self.gone_tx = gone_tx;
        self
    }

    /// Flushes the last pending bytes, zeroes the trackers and detaches them, unless that has
    /// already succeeded. An error leaves it to be tried again when the last share goes.
    // glue: the zero-and-detach that an executor's Close and the last owner run (A1)
    pub(crate) fn zero_and_detach(&self) -> Result<(), Error> {
        if self.done.load(Ordering::SeqCst) {
            return Ok(());
        }
        if let Some(alloc) = &self.alloc {
            alloc.flush();
        }
        for tracker in &self.trackers {
            // The statement tracker keeps the max (EXPLAIN ANALYZE's memory / disk columns).
            Tracker::zero_and_detach_keeping_max(tracker)?;
        }
        self.done.store(true, Ordering::SeqCst);
        Ok(())
    }

    /// Lets the guard go without zeroing or detaching the trackers: for an executor whose
    /// `Close` drops its tracker and leaves it attached to the statement's, as Go's does
    /// (the index lookup join's `e.memTracker = nil`). Only once the executor has joined its
    /// tasks, so that no task can still record.
    // glue: an executor's Close that leaves its tracker attached (A1)
    pub(crate) fn leave_attached(&self) {
        self.done.store(true, Ordering::SeqCst);
    }
}

impl Drop for FinalDetach {
    // glue: the last owner runs the zero-and-detach (errors ignored, as in any drop)
    fn drop(&mut self) {
        let _ = self.zero_and_detach();
        #[cfg(test)]
        if let Some(tx) = self.gone_tx.take() {
            let _ = tx.send(());
        }
    }
}

/// A task with its share of the [`FinalDetach`]. Fields are dropped in declaration order: an
/// aborted task's future (its chunks, channels, children and allocator handles) goes before
/// its share.
// glue: a task's share of FinalDetach (M-GO, M-DEFER)
pub(crate) struct OwnedTask<F> {
    fut: Pin<Box<F>>,
    share: Option<Arc<FinalDetach>>,
}

impl<F: Future> OwnedTask<F> {
    // glue: constructor of OwnedTask
    pub(crate) fn new(fut: F, share: Option<Arc<FinalDetach>>) -> OwnedTask<F> {
        OwnedTask {
            fut: Box::pin(fut),
            share,
        }
    }
}

impl<F: Future> Future for OwnedTask<F> {
    type Output = Owned<F::Output>;

    // glue: polls the task's future; the share moves into the value handed back
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let value = std::task::ready!(self.fut.as_mut().poll(cx));
        Poll::Ready(Owned {
            value,
            _share: self.share.take(),
        })
    }
}

/// The task of a worker that hands a value back when it ends: `give` gets the value with its
/// share. Counted in `wg` until it ends, or is dropped.
// glue: go f() with wg.Add / wg.Done (M-GO, M-WG)
pub(crate) fn hand_back<T, F: Future<Output = T>, G: FnOnce(Owned<T>)>(
    wg: &Arc<WaitGroup>,
    task: OwnedTask<F>,
    give: G,
) -> impl Future<Output = ()> + use<T, F, G> {
    wg.add(1);
    let done = DoneGuard(Arc::clone(wg));
    async move {
        let _done = done;
        give(task.await);
    }
}

/// What a task hands back, with its share of the [`FinalDetach`]. The handle may drop it on
/// any thread (or the runtime may, when nobody joins it); `value` goes before the share.
// glue: a task's share of FinalDetach after the task has ended
pub(crate) struct Owned<T> {
    value: T,
    _share: Option<Arc<FinalDetach>>,
}

impl<T> Owned<T> {
    /// Wraps `value` with a share of [`FinalDetach`] so `value` is always dropped before
    /// `share`, even when a blocking task's `JoinHandle` is dropped/aborted before completion.
    // glue: constructor of Owned for blocking offload tasks
    pub(crate) fn new(value: T, share: Option<Arc<FinalDetach>>) -> Owned<T> {
        Owned {
            value,
            _share: share,
        }
    }

    /// The value, without its share. Only for an owner that keeps a share of its own while
    /// it holds the value (the executor in `Close`, or a task that spawned this one): the
    /// share handed back here goes first.
    // glue: a task's value taken by an owner that holds its own share
    pub(crate) fn into_value(self) -> T {
        self.value
    }
}

/// Test helpers for the executors that use [`FinalDetach`].
#[expect(
    clippy::disallowed_methods,
    reason = "unit tests: blocking waits on the test thread are fine"
)]
#[cfg(test)]
pub(crate) mod testutil {
    use std::sync::Arc;
    use std::time::Duration;

    use tidb_memory::tracker::Tracker;

    /// How long a test waits for a signal. The signals are deterministic; the bound only
    /// keeps a broken executor from hanging the test run.
    pub(crate) const SIGNAL_TIMEOUT: Duration = Duration::from_secs(30);

    /// Waits until the final zero-and-detach has run and its last owner is gone (a closed
    /// receiver: the executor went before it made the guard, so no task existed either).
    pub(crate) async fn wait_last_owner_gone(gone: tokio::sync::oneshot::Receiver<()>) {
        let _ = tokio::time::timeout(SIGNAL_TIMEOUT, gone)
            .await
            .expect("the last owner of the executor's trackers never went");
    }

    /// Whether `exec` is one of `parent`'s children.
    pub(crate) fn is_attached(parent: &Arc<Tracker>, exec: &Arc<Tracker>) -> bool {
        parent
            .get_children_for_test()
            .iter()
            .any(|c| Arc::ptr_eq(c, exec))
    }

    /// A gate in a child's `Next`: the call blocks its thread (a task in the middle of a
    /// poll, which `abort()` cannot stop) until the test opens the gate.
    #[derive(Default)]
    pub(crate) struct Gate {
        open: std::sync::Mutex<bool>,
        cv: std::sync::Condvar,
        entered: tokio::sync::Notify,
    }

    impl Gate {
        /// Called by the child: blocks until the gate is open.
        pub(crate) fn pass(&self) {
            self.entered.notify_one();
            let mut open = self.open.lock().unwrap();
            while !*open {
                open = self.cv.wait(open).unwrap();
            }
        }

        /// Waits until a call is blocked at the gate.
        pub(crate) async fn wait_entered(&self) {
            tokio::time::timeout(SIGNAL_TIMEOUT, self.entered.notified())
                .await
                .expect("the child never reached the gate");
        }

        /// Lets the blocked call (and every later one) go on.
        pub(crate) fn open(&self) {
            *self.open.lock().unwrap() = true;
            self.cv.notify_all();
        }
    }

    /// Opens the gate when dropped, so that a failed assertion does not leave a runtime
    /// thread blocked at it.
    pub(crate) struct OpenOnDrop(pub(crate) Arc<Gate>);

    impl Drop for OpenOnDrop {
        fn drop(&mut self) {
            self.0.open();
        }
    }

    /// What a child sees of the executor's tracker when it is dropped: whether the tracker is
    /// still attached to the statement tracker (the share that guards it has not gone yet).
    #[derive(Default)]
    pub(crate) struct DropWatch {
        /// The statement tracker and the executor's tracker (set once `Open` made it).
        trackers: parking_lot::Mutex<Option<(Arc<Tracker>, Arc<Tracker>)>>,
        attached_at_drop: parking_lot::Mutex<Option<bool>>,
    }

    impl DropWatch {
        /// Watches `exec` under `stmt` from now on.
        pub(crate) fn watch(&self, stmt: &Arc<Tracker>, exec: &Arc<Tracker>) {
            *self.trackers.lock() = Some((Arc::clone(stmt), Arc::clone(exec)));
        }

        /// Called from the child's drop.
        pub(crate) fn record(&self) {
            if let Some((stmt, exec)) = &*self.trackers.lock() {
                *self.attached_at_drop.lock() = Some(is_attached(stmt, exec));
            }
        }

        /// `None` while the child lives (or before `watch`).
        pub(crate) fn attached_at_drop(&self) -> Option<bool> {
            *self.attached_at_drop.lock()
        }
    }
}

#[cfg(test)]
mod tests {
    use tidb_base::mysql::TypeLonglong;
    use tidb_chunk::ColAlloc;
    use tidb_chunk::chunk::{self, Chunk};
    use tidb_memory::tracker::{LabelForSQLText, new_tracker};
    use tidb_types::field_type::new_field_type;

    use super::*;

    /// A statement tracker with an executor tracker (and a disk tracker) attached, an
    /// allocator on the executor tracker and a guard of their final zero-and-detach.
    fn guarded_tracker() -> (Arc<Tracker>, Arc<Tracker>, TrackedAlloc, Arc<FinalDetach>) {
        let stmt_tracker = new_tracker(LabelForSQLText, -1);
        let exec = new_tracker(7, -1);
        exec.attach_to(&stmt_tracker).unwrap();
        let alloc = TrackedAlloc::new(Arc::clone(&exec));
        let guard = Arc::new(FinalDetach::new(
            vec![Arc::clone(&exec)],
            Some(alloc.clone()),
        ));
        (stmt_tracker, exec, alloc, guard)
    }

    fn tracked_chunk(alloc: &TrackedAlloc) -> Chunk {
        let chk = chunk::new_in(
            &[new_field_type(TypeLonglong)],
            32,
            32,
            ColAlloc::Tracked(alloc.clone()),
        );
        alloc.flush();
        chk
    }

    fn is_attached(stmt_tracker: &Arc<Tracker>, exec: &Arc<Tracker>) -> bool {
        stmt_tracker
            .get_children_for_test()
            .iter()
            .any(|c| Arc::ptr_eq(c, exec))
    }

    /// The executor's share goes first: the zero-and-detach waits for the task, which still
    /// holds memory, and runs when the value the task handed back (the last share) goes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn final_detach_runs_when_the_last_task_share_goes() {
        let (stmt_tracker, exec, alloc, guard) = guarded_tracker();
        let chk = tracked_chunk(&alloc);
        assert!(stmt_tracker.bytes_consumed() > 0);
        let release = Arc::new(tokio::sync::Notify::new());
        let release_task = Arc::clone(&release);
        let task = tokio::spawn(OwnedTask::new(
            async move {
                release_task.notified().await;
                drop(chk);
            },
            Some(Arc::clone(&guard)),
        ));
        drop(alloc);
        drop(guard);
        assert!(is_attached(&stmt_tracker, &exec));
        assert!(stmt_tracker.bytes_consumed() > 0);

        release.notify_one();
        let owned = task.await.unwrap();
        // The task's future is gone, but the value it handed back still holds a share.
        assert!(is_attached(&stmt_tracker, &exec));
        drop(owned);
        assert!(!is_attached(&stmt_tracker, &exec));
        assert_eq!(stmt_tracker.bytes_consumed(), 0);
        assert_eq!(exec.bytes_consumed(), 0);
    }

    /// An aborted task (the executor dropped without `Close`): the task's future, with the
    /// memory it holds, is dropped before its share, and the share is the last one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn final_detach_runs_when_an_aborted_task_is_dropped() {
        let (stmt_tracker, exec, alloc, guard) = guarded_tracker();
        let chk = tracked_chunk(&alloc);
        let task = tokio::spawn(OwnedTask::new(
            async move {
                std::future::pending::<()>().await;
                drop(chk);
            },
            Some(Arc::clone(&guard)),
        ));
        drop(alloc);
        drop(guard);
        assert!(is_attached(&stmt_tracker, &exec));
        task.abort();
        // A cancelled handle completes once the task's future has been dropped.
        let Err(err) = task.await else {
            panic!("the aborted task ended by itself");
        };
        assert!(err.is_cancelled());
        assert!(!is_attached(&stmt_tracker, &exec));
        assert_eq!(stmt_tracker.bytes_consumed(), 0);
        // The future's chunk was freed before the detach: a share dropped before the future
        // would leave the free on the detached tracker (a negative balance).
        assert_eq!(exec.bytes_consumed(), 0, "freed before the detach");
    }

    /// `Close` runs the zero-and-detach; the guard does not run it again when it goes.
    #[test]
    fn final_detach_runs_once() {
        let (stmt_tracker, exec, alloc, guard) = guarded_tracker();
        let chk = tracked_chunk(&alloc);
        drop(chk);
        guard.zero_and_detach().unwrap();
        assert!(!is_attached(&stmt_tracker, &exec));
        assert_eq!(stmt_tracker.bytes_consumed(), 0);
        // Attached again by someone else: dropping the guard must leave it alone.
        exec.attach_to(&stmt_tracker).unwrap();
        drop(alloc);
        drop(guard);
        assert!(is_attached(&stmt_tracker, &exec));
    }

    /// Several trackers (an executor's memory and disk trackers), no allocator: each is
    /// zeroed and detached, in order, when the last share goes.
    #[test]
    fn final_detach_zeroes_and_detaches_every_tracker() {
        let stmt_mem = new_tracker(LabelForSQLText, -1);
        let stmt_disk = new_tracker(LabelForSQLText, -1);
        let mem = new_tracker(7, -1);
        let disk = new_tracker(7, -1);
        mem.attach_to(&stmt_mem).unwrap();
        disk.attach_to(&stmt_disk).unwrap();
        mem.consume(100).unwrap();
        disk.consume(200).unwrap();
        let guard = Arc::new(FinalDetach::new(
            vec![Arc::clone(&mem), Arc::clone(&disk)],
            None,
        ));
        let share = Owned {
            value: (),
            _share: Some(Arc::clone(&guard)),
        };
        drop(guard);
        assert!(is_attached(&stmt_mem, &mem));
        assert!(is_attached(&stmt_disk, &disk));
        drop(share);
        assert!(!is_attached(&stmt_mem, &mem));
        assert!(!is_attached(&stmt_disk, &disk));
        assert_eq!(stmt_mem.bytes_consumed(), 0);
        assert_eq!(stmt_disk.bytes_consumed(), 0);
        assert_eq!(mem.bytes_consumed(), 0);
        assert_eq!(disk.bytes_consumed(), 0);
    }
}
