//! Two-tier cooperative cancellation primitives for statements and operators (N3 §3.3, #542):
//!
//! - [`KillCancel`]: resettable session-level notification bound to `SqlKiller.signal`
//!   (`Arc<AtomicU32>`). `SqlKiller::send_kill_signal` calls [`KillCancel::notify`].
//!   `SqlKiller::reset` wakes nobody: it only sets the signal back to 0, and every waiter waits
//!   for a non-zero one. [`KillCancel::cancelled`] always re-checks `signal != 0` after a wakeup,
//!   so a reset (e.g. `ResetContextOfStmt`, `Tracker::detach`, or `SLEEP`) never leaves a
//!   latched cancellation.
//! - [`ChildToken`]: one-shot, non-resettable operator-internal token (Go's private `closeCh` /
//!   `finishCh`, e.g. `Limit` early completion or `FinishResultSet`).

use std::future::poll_fn;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering::SeqCst;
use std::task::Poll;

use tokio::sync::watch;

/// Session-level, resettable cancellation token bound to `SqlKiller.signal` (and optionally
/// `SqlKiller.conn_id` so lower store/coprocessor layers format `[conn=<id>]` on `8175`/`8176`).
///
/// Copied several times per statement: one shared object, so a copy is one reference count.
#[derive(Clone, Debug)]
pub struct KillCancel(Arc<KillCancelInner>);

#[derive(Debug)]
struct KillCancelInner {
    signal: Arc<AtomicU32>,
    conn_id: Option<Arc<AtomicU64>>,
    notify_tx: watch::Sender<u64>,
}

impl Default for KillCancel {
    // glue: standalone KillCancel for contexts/tests without a session SqlKiller
    fn default() -> Self {
        Self::new(Arc::new(AtomicU32::new(0)))
    }
}

impl KillCancel {
    /// Creates a `KillCancel` bound to `signal` (`killer.signal_handle()`).
    // glue: N3 §3.3 item 2 (bind cancellation wakeup to SqlKiller.Signal)
    pub fn new(signal: Arc<AtomicU32>) -> Self {
        Self::build(signal, None)
    }

    /// Creates a `KillCancel` bound to both `signal` (`killer.signal_handle()`) and
    /// `conn_id` (`killer.conn_id_handle()`).
    // glue: N3 §3.3 item 2 (carry live session ConnID into store cancellation errors)
    pub fn with_conn_id(signal: Arc<AtomicU32>, conn_id: Arc<AtomicU64>) -> Self {
        Self::build(signal, Some(conn_id))
    }

    // glue: the shared constructor of `new` and `with_conn_id`
    fn build(signal: Arc<AtomicU32>, conn_id: Option<Arc<AtomicU64>>) -> Self {
        Self(Arc::new(KillCancelInner {
            signal,
            conn_id,
            notify_tx: watch::Sender::new(0),
        }))
    }

    /// Returns the bound session connection ID, if attached.
    // glue: N3 §3.3 item 2
    #[inline]
    pub fn conn_id(&self) -> Option<u64> {
        self.0.conn_id.as_ref().map(|c| c.load(SeqCst))
    }

    /// Returns true when the underlying `SqlKiller` signal is non-zero.
    // glue: N3 §3.3 item 2 (signal == 0 is the single source of truth)
    #[inline]
    pub fn is_killed(&self) -> bool {
        self.0.signal.load(SeqCst) != 0
    }

    /// Returns the raw `SqlKiller` signal code (`0` when unset).
    // glue: N3 §3.3 item 2
    #[inline]
    pub fn signal(&self) -> u32 {
        self.0.signal.load(SeqCst)
    }

    /// Returns the shared signal handle.
    // glue: N3 §3.3 item 2
    pub fn signal_handle(&self) -> Arc<AtomicU32> {
        Arc::clone(&self.0.signal)
    }

    /// Wakes waiters after `SqlKiller::send_kill_signal` stores a non-zero signal.
    // glue: N3 §3.3 item 2 (on_kill hook)
    pub fn notify(&self) {
        self.0
            .notify_tx
            .send_modify(|epoch| *epoch = epoch.wrapping_add(1));
    }

    /// Suspends until the underlying `SqlKiller` signal is non-zero.
    ///
    /// Re-verifies `is_killed()` after every watch wakeup so a concurrent or intervening
    /// `SqlKiller::reset()` (`SLEEP`, `Tracker::detach`, statement boundary reset) never
    /// triggers a spurious cancellation.
    // glue: N3 §3.3 item 2 (race-safe wait on resettable KillCancel)
    pub async fn cancelled(&self) {
        if self.is_killed() {
            return;
        }
        let mut rx = self.0.notify_tx.subscribe();
        loop {
            if rx.wait_for(|_| self.is_killed()).await.is_ok() {
                if self.is_killed() {
                    return;
                }
            } else {
                // Unreachable while `self` holds `notify_tx`, kept for totality.
                std::future::pending::<()>().await;
            }
        }
    }

    /// Runs `fut` until it finishes (`Some`) or the session is killed (`None`), like
    /// `select! { biased; _ = self.cancelled() => None, v = fut => Some(v) }`, but waits for the
    /// kill only once `fut` has to wait: see [`run_unless`].
    // glue: N3 §3.3 item 2
    pub async fn run<F: Future>(&self, fut: F) -> Option<F::Output> {
        run_unless(|| self.is_killed(), || self.cancelled(), fut).await
    }
}

/// Polls `fut` and starts `wait` only after `fut` returned `Pending` for the first time.
///
/// Waiting for a cancellation registers a waker in a shared list, under a lock, and removes it
/// again. Most of the futures run here finish at their first poll (a packet copied into the
/// write buffer, a read of buffered bytes) and need no registration. The cancellation is
/// checked before every poll of `fut`, and `wait` checks it again after it registered, so none
/// is missed.
// glue: shared body of KillCancel::run and ChildToken::run
async fn run_unless<F, W>(
    stopped: impl Fn() -> bool,
    wait: impl Fn() -> W,
    fut: F,
) -> Option<F::Output>
where
    F: Future,
    W: Future<Output = ()>,
{
    let mut fut = pin!(fut);
    let mut waiter = pin!(None);
    poll_fn(|cx| {
        if stopped() {
            return Poll::Ready(None);
        }
        if let Poll::Ready(value) = fut.as_mut().poll(cx) {
            return Poll::Ready(Some(value));
        }
        if waiter.is_none() {
            waiter.set(Some(wait()));
        }
        match waiter.as_mut().as_pin_mut() {
            Some(waiter) => waiter.poll(cx).map(|()| None),
            None => Poll::Pending,
        }
    })
    .await
}

/// Operator-internal, one-shot non-resettable cancellation token (Go's `closeCh` / `finishCh`).
#[derive(Clone, Debug)]
pub struct ChildToken(Arc<ChildTokenInner>);

#[derive(Debug)]
struct ChildTokenInner {
    cancelled: AtomicBool,
    tx: watch::Sender<bool>,
}

impl Default for ChildToken {
    // glue: N3 §3.3 item 4 (one-shot ChildToken)
    fn default() -> Self {
        Self::new()
    }
}

impl ChildToken {
    /// Creates an uncancelled one-shot `ChildToken`.
    // glue: N3 §3.3 item 4
    pub fn new() -> Self {
        Self(Arc::new(ChildTokenInner {
            cancelled: AtomicBool::new(false),
            tx: watch::Sender::new(false),
        }))
    }

    /// Returns true once [`ChildToken::cancel`] has been called.
    // glue: N3 §3.3 item 4
    #[inline]
    pub fn is_cancelled(&self) -> bool {
        self.0.cancelled.load(SeqCst)
    }

    /// Marks the token cancelled permanently and wakes all waiters.
    // glue: N3 §3.3 item 4
    pub fn cancel(&self) {
        if !self.0.cancelled.swap(true, SeqCst) {
            let _ = self.0.tx.send(true);
        }
    }

    /// Suspends until [`ChildToken::cancel`] is called.
    // glue: N3 §3.3 item 4
    pub async fn cancelled(&self) {
        if self.is_cancelled() {
            return;
        }
        let mut rx = self.0.tx.subscribe();
        let _ = rx.wait_for(|_| self.is_cancelled()).await;
    }

    /// Runs `fut` until it finishes (`Some`) or the token is cancelled (`None`), as
    /// [`KillCancel::run`].
    // glue: N3 §3.3 item 4
    pub async fn run<F: Future>(&self, fut: F) -> Option<F::Output> {
        run_unless(|| self.is_cancelled(), || self.cancelled(), fut).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn kill_cancel_reset_does_not_spuriously_wake() {
        let sig = Arc::new(AtomicU32::new(0));
        let cancel = KillCancel::new(Arc::clone(&sig));

        // 1. A wakeup while signal == 0 never completes cancelled().
        let c1 = cancel.clone();
        let h1 = tokio::spawn(async move {
            c1.cancelled().await;
        });
        tokio::task::yield_now().await;
        cancel.notify();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(
            !h1.is_finished(),
            "a wakeup without a signal must not trigger spurious cancellation"
        );

        // 2. Kill signal set -> cancelled() completes immediately; new waiters also return.
        sig.store(1, SeqCst);
        cancel.notify();
        h1.await.unwrap();
        assert!(cancel.is_killed());

        // Already-killed fast path.
        tokio::time::timeout(Duration::from_millis(50), cancel.cancelled())
            .await
            .expect("already killed should resolve at once");

        // 3. Reset signal -> 0 -> a new waiter stays suspended.
        sig.store(0, SeqCst);
        assert!(!cancel.is_killed());

        let c2 = cancel.clone();
        let h2 = tokio::spawn(async move {
            c2.cancelled().await;
        });
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(
            !h2.is_finished(),
            "reset KillCancel must wait for next kill"
        );

        // 4. Subsequent kill wakes waiter again.
        sig.store(2, SeqCst);
        cancel.notify();
        tokio::time::timeout(Duration::from_millis(50), h2)
            .await
            .expect("second kill wakes waiter")
            .unwrap();
    }

    /// A reset wakes nobody: a waiter that was already waiting still sees the next kill.
    #[tokio::test]
    async fn kill_cancel_waiter_survives_silent_resets() {
        let sig = Arc::new(AtomicU32::new(0));
        let cancel = KillCancel::new(Arc::clone(&sig));
        let c = cancel.clone();
        let h = tokio::spawn(async move { c.cancelled().await });
        tokio::time::sleep(Duration::from_millis(10)).await;
        for _ in 0..3 {
            sig.store(0, SeqCst);
        }
        sig.store(1, SeqCst);
        cancel.notify();
        tokio::time::timeout(Duration::from_millis(500), h)
            .await
            .expect("the kill wakes the waiter")
            .unwrap();
    }

    #[tokio::test]
    async fn kill_cancel_concurrent_notify_and_reset_before_poll() {
        let sig = Arc::new(AtomicU32::new(0));
        let cancel = KillCancel::new(Arc::clone(&sig));
        let c = cancel.clone();
        let h = tokio::spawn(async move {
            c.cancelled().await;
        });
        tokio::task::yield_now().await;

        // Notify and immediately reset before the spawned task gets polled (simulates SLEEP() resetting).
        sig.store(1, SeqCst);
        cancel.notify();
        sig.store(0, SeqCst);

        tokio::time::sleep(Duration::from_millis(15)).await;
        assert!(
            !h.is_finished(),
            "waiter re-checks atomic signal != 0 and stays suspended after reset"
        );

        sig.store(1, SeqCst);
        cancel.notify();
        tokio::time::timeout(Duration::from_millis(50), h)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn child_token_is_one_shot() {
        let tok = ChildToken::new();
        assert!(!tok.is_cancelled());
        let t2 = tok.clone();
        let h = tokio::spawn(async move {
            t2.cancelled().await;
        });
        tokio::task::yield_now().await;
        assert!(!h.is_finished());

        tok.cancel();
        assert!(tok.is_cancelled());
        tokio::time::timeout(Duration::from_millis(50), h)
            .await
            .unwrap()
            .unwrap();
        // Subsequent waits return immediately.
        tokio::time::timeout(Duration::from_millis(50), tok.cancelled())
            .await
            .unwrap();
    }

    /// `run` returns the value of a future that is ready at once without registering a waiter,
    /// stops a waiting future when it is cancelled, and does not start one after a cancellation.
    #[tokio::test]
    async fn run_registers_a_waiter_only_when_the_future_waits() {
        let tok = ChildToken::new();
        assert_eq!(tok.run(async { 7 }).await, Some(7));
        let (t2, receivers) = (tok.clone(), || tok.0.tx.receiver_count());
        let ready = tok.run(poll_fn(|_| Poll::Ready(receivers()))).await;
        assert_eq!(ready, Some(0), "no waiter while the future is polled first");
        let h = tokio::spawn(async move { t2.run(std::future::pending::<()>()).await });
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(receivers(), 1, "a waiting future has a waiter");
        tok.cancel();
        let stopped = tokio::time::timeout(Duration::from_millis(500), h).await;
        assert_eq!(stopped.expect("cancel wakes it").unwrap(), None);
        let polled = AtomicBool::new(false);
        let after = tok.run(async { polled.store(true, SeqCst) }).await;
        assert_eq!((after, polled.load(SeqCst)), (None, false));
    }

    #[tokio::test]
    async fn run_stops_on_a_kill_and_finishes_after_waiting() {
        let sig = Arc::new(AtomicU32::new(0));
        let cancel = KillCancel::new(Arc::clone(&sig));
        let slow = async {
            tokio::time::sleep(Duration::from_millis(5)).await;
            1
        };
        assert_eq!(cancel.run(slow).await, Some(1));
        let c = cancel.clone();
        let h = tokio::spawn(async move { c.run(std::future::pending::<()>()).await });
        tokio::time::sleep(Duration::from_millis(10)).await;
        // A reset (signal back to 0) before the task runs again does not stop it.
        sig.store(1, SeqCst);
        cancel.notify();
        sig.store(0, SeqCst);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(!h.is_finished());
        sig.store(3, SeqCst);
        cancel.notify();
        let stopped = tokio::time::timeout(Duration::from_millis(500), h).await;
        assert_eq!(stopped.expect("the kill wakes it").unwrap(), None);
    }
}
