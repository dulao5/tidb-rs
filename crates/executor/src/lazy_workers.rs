//! Worker tasks that are started when there is work for them.
//!
//! Go starts all workers of a parallel operator up front (`index_lookup_concurrency` table workers
//! of an index lookup, for example). A small statement has work for one of them; the others are
//! created, wait, and are woken up only to end. Not a Go port.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use tidb_runtime::home_tasks::HomeTaskStarter;

/// Counts the tasks that are sent and not finished. A worker calls [`TasksInHand::finish_one`]
/// after each task it completed; one that ends on a panic does not, so it keeps counting as busy.
#[derive(Clone, Default)]
pub(crate) struct TasksInHand(Arc<AtomicUsize>);

impl TasksInHand {
    pub(crate) fn finish_one(&self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// The largest task that is handled in the consumer's task. The wake-ups that this saves are some
/// tens of microseconds, about what the rows of such a task cost. A tuned value,
/// not a limit of the design: measure again when the growth of the batch size changes.
const MAX_ROWS_AT_HOME: usize = 128;

/// Starts up to `limit` workers, each at the time a task finds all started ones busy. Belongs to
/// the single producer of the tasks.
///
/// The first worker shares the consumer's task with the producer. A second one means that there is
/// work for several threads: from then on all of them run on the pool.
pub(crate) struct LazyWorkers {
    limit: usize,
    started: usize,
    in_hand: TasksInHand,
    starter: HomeTaskStarter,
}

impl LazyWorkers {
    pub(crate) fn new(limit: usize, starter: HomeTaskStarter) -> Self {
        Self {
            limit: limit.max(1),
            started: 0,
            in_hand: TasksInHand::default(),
            starter,
        }
    }

    /// To be called before [`Self::before_send`] for a task of `rows` rows. If handling it takes
    /// long, the workers go to the pool: the producer would otherwise not get to the next task
    /// meanwhile, since at home it runs in turn with the worker.
    pub(crate) fn before_task_of(&self, rows: usize) {
        if rows > MAX_ROWS_AT_HOME {
            self.starter.send_away();
        }
    }

    /// Registers a task that is about to be sent. `worker` is called with the number of the new
    /// worker if one is needed. The count is of tasks and not of idle workers: a worker that has
    /// not picked up the previous task yet must not be taken for a free one.
    pub(crate) fn before_send<F>(
        &mut self,
        name: &'static str,
        worker: impl FnOnce(usize, TasksInHand) -> F,
    ) where
        F: Future<Output = ()> + Send + 'static,
    {
        let tasks = self.in_hand.0.fetch_add(1, Ordering::Relaxed) + 1;
        if tasks > self.started && self.started < self.limit {
            if self.started == 1 {
                self.starter.send_away();
            }
            let worker = worker(self.started, self.in_hand.clone());
            self.started += 1;
            self.starter.start(name, worker);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_runtime::home_tasks::HomeTasks;

    /// The number of the worker that `before_send` starts.
    fn send(workers: &mut LazyWorkers) -> Option<usize> {
        let mut started = None;
        workers.before_send("test", |id, _| {
            started = Some(id);
            async {}
        });
        started
    }

    #[tokio::test]
    async fn a_worker_is_started_only_when_all_others_are_busy() {
        let home = HomeTasks::default();
        let mut workers = LazyWorkers::new(3, home.starter());
        // One task after the other needs one worker.
        assert_eq!(send(&mut workers), Some(0));
        workers.in_hand.finish_one();
        for _ in 0..3 {
            assert_eq!(send(&mut workers), None);
            workers.in_hand.finish_one();
        }
        // Tasks at the same time get a worker each, up to the limit.
        let started: Vec<_> = (0..5).map(|_| send(&mut workers)).collect();
        assert_eq!(started, [None, Some(1), Some(2), None, None]);
        home.join().await;
    }
}
