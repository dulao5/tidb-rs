//! Evens out the connection threads of [`Topology::Pinned`](crate::Topology::Pinned) (no Go
//! counterpart: the Go scheduler moves goroutines by itself).
//!
//! Connections are placed in turn, but some are busier than others, and some threads also serve
//! the connections to TiKV. So every [`WINDOW`] a task compares how busy the threads were and
//! advises the busiest ones to give a connection to the least busy ones. A connection looks at
//! the advice between two commands, and follows it if its own share of the CPU fits the gap.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use tokio::runtime::Handle;

/// How often the threads are compared. Moving a connection costs a few system calls and cold
/// caches, which this makes negligible: a thread gives away one connection per window at most.
/// Not shorter, because tokio updates the time a thread was busy only every 61 polls.
pub(crate) const WINDOW: Duration = Duration::from_millis(250);

/// A thread that is less busy than this has no queue worth avoiding.
const BUSY: f64 = 0.6;
/// Smaller differences are noise.
const GAP: f64 = 0.15;
/// A connection that uses less than this is not worth moving.
const MIN_SHARE: f64 = 0.01;
/// The largest part of the gap that a connection may use. With one half the two threads are equal
/// after the move; a connection as large as the gap would only swap them.
const MAX_PART: f64 = 0.8;

pub(crate) struct Balancer {
    /// The number of the current window.
    window: AtomicU32,
    /// By thread: 0, or the thread to move to plus one, and in the lower half the largest share
    /// of the CPU that a connection may use, in millionths.
    advice: Vec<AtomicU64>,
}

#[derive(Debug, PartialEq, Clone, Copy)]
struct Move {
    from: usize,
    to: usize,
    max_share: f64,
}

/// The busiest threads each give one connection to the least busy ones.
// glue: connection placement
fn plan(busy: &[f64]) -> Vec<Move> {
    let mut order: Vec<usize> = (0..busy.len()).collect();
    order.sort_by(|a, b| busy[*b].total_cmp(&busy[*a]));
    (0..order.len() / 2)
        .map(|i| (order[i], order[order.len() - 1 - i]))
        .filter(|(from, to)| busy[*from] > BUSY && busy[*from] - busy[*to] > GAP)
        .map(|(from, to)| Move {
            from,
            to,
            max_share: (busy[from] - busy[to]) * MAX_PART,
        })
        .collect()
}

impl Balancer {
    // glue: constructor
    pub(crate) fn new(threads: usize) -> Balancer {
        Balancer {
            window: AtomicU32::new(0),
            advice: (0..threads).map(|_| AtomicU64::new(0)).collect(),
        }
    }

    // glue: accessor
    pub(crate) fn window(&self) -> u32 {
        self.window.load(Ordering::Relaxed)
    }

    // glue: connection placement
    fn publish(&self, moves: &[Move]) {
        for (i, a) in self.advice.iter().enumerate() {
            let v = moves.iter().find(|m| m.from == i).map_or(0, |m| {
                ((m.to as u64 + 1) << 32) | (m.max_share.min(1.0) * 1e6) as u64
            });
            // Mostly 0 before and after: do not take the line from the thread that reads it.
            if a.load(Ordering::Relaxed) != v {
                a.store(v, Ordering::Relaxed);
            }
        }
        self.window.fetch_add(1, Ordering::Relaxed);
    }

    /// The thread to which a connection of thread `home` should move that used `cpu` in the last
    /// window. Taking the advice uses it up.
    // glue: connection placement
    pub(crate) fn take_advice(&self, home: usize, cpu: Duration) -> Option<usize> {
        let slot = self.advice.get(home)?;
        let v = slot.load(Ordering::Relaxed);
        if v == 0 {
            return None;
        }
        let share = cpu.as_secs_f64() / WINDOW.as_secs_f64();
        let max_share = (v & u64::from(u32::MAX)) as f64 / 1e6;
        if !(MIN_SHARE..=max_share).contains(&share) {
            return None;
        }
        slot.compare_exchange(v, 0, Ordering::Relaxed, Ordering::Relaxed)
            .ok()
            .map(|v| (v >> 32) as usize - 1)
    }

    /// Compares the threads until the runtime shuts down.
    // glue: connection placement
    pub(crate) async fn run(self: Arc<Self>, threads: Vec<Handle>) {
        let sample = || -> Vec<Duration> {
            threads
                .iter()
                .map(|h| h.metrics().worker_total_busy_duration(0))
                .collect()
        };
        let mut tick = tokio::time::interval(WINDOW);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut last = (Instant::now(), sample());
        loop {
            tick.tick().await;
            let now = (Instant::now(), sample());
            let elapsed = now.0.duration_since(last.0).as_secs_f64();
            // The first tick comes at once.
            if elapsed < WINDOW.as_secs_f64() / 2.0 {
                continue;
            }
            let busy: Vec<f64> = now
                .1
                .iter()
                .zip(&last.1)
                .map(|(now, last)| now.saturating_sub(*last).as_secs_f64() / elapsed)
                .collect();
            self.publish(&plan(&busy));
            last = now;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn busy_threads_give_to_idle_ones() {
        let m = plan(&[0.9, 0.2, 0.85, 0.5]);
        assert_eq!(m.len(), 2);
        assert_eq!((m[0].from, m[0].to), (0, 1));
        assert!((m[0].max_share - 0.56).abs() < 1e-9);
        assert_eq!((m[1].from, m[1].to), (2, 3));
        // No thread is busy enough to have a queue; all are busy; one thread; none.
        assert_eq!(plan(&[0.55, 0.0]), []);
        assert_eq!(plan(&[0.98, 0.9, 0.95, 0.88]), []);
        assert_eq!(plan(&[1.0]), []);
        assert_eq!(plan(&[]), []);
    }

    #[test]
    fn advice_is_for_one_connection_that_fits() {
        let b = Balancer::new(2);
        let ms = Duration::from_millis;
        assert_eq!(b.take_advice(0, ms(25)), None);
        b.publish(&plan(&[0.9, 0.4]));
        assert_eq!(b.window(), 1);
        assert_eq!(b.take_advice(1, ms(25)), None);
        // 40% of a window at most.
        assert_eq!(b.take_advice(0, ms(110)), None);
        assert_eq!(b.take_advice(0, Duration::ZERO), None);
        assert_eq!(b.take_advice(0, ms(25)), Some(1));
        assert_eq!(b.take_advice(0, ms(25)), None);
        b.publish(&plan(&[0.9, 0.4]));
        b.publish(&plan(&[0.7, 0.6]));
        assert_eq!(b.take_advice(0, ms(25)), None, "old advice");
    }
}
