//! PROTOTYPE: a connection that is woken while its own thread is busy is polled by an idle thread
//! of the pool.

use std::cell::Cell;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicIsize, AtomicU8, AtomicU64, AtomicUsize, Ordering::*};
use std::task::{Context, Poll, Wake, Waker};

use parking_lot::Mutex;
use tokio::runtime::Handle;

use crate::place::Place;

thread_local! { static CONN_THREAD: Cell<usize> = const { Cell::new(usize::MAX) }; }

#[derive(Default)]
struct Thread {
    unparked: AtomicBool,
    queued: AtomicUsize,
    _pad: [u64; 14],
}

/// Which threads are busy.
pub(crate) struct Threads {
    conn: Vec<Thread>,
    active: AtomicIsize,
    cores: isize,
    mode: u8,
}

pub static OVERFLOWS: AtomicU64 = AtomicU64::new(0);

impl Threads {
    pub(crate) fn new(n: usize) -> Arc<Threads> {
        Arc::new(Threads {
            conn: (0..n).map(|_| Thread::default()).collect(),
            active: AtomicIsize::new(2 * n as isize),
            cores: n as isize,
            mode: std::env::var("OVERFLOW")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(0),
        })
    }
    pub(crate) fn on(&self) -> bool {
        self.mode > 0
    }
    pub(crate) fn started(&self, i: usize) {
        CONN_THREAD.with(|c| c.set(i));
        self.conn[i].unparked.store(true, Relaxed);
    }
    pub(crate) fn park(&self, conn: Option<usize>) {
        self.active.fetch_sub(1, Relaxed);
        if let Some(i) = conn {
            self.conn[i].unparked.store(false, Relaxed);
        }
    }
    pub(crate) fn unpark(&self, conn: Option<usize>) {
        self.active.fetch_add(1, Relaxed);
        if let Some(i) = conn {
            self.conn[i].unparked.store(true, Relaxed);
        }
    }
    fn overflows(&self, home: usize) -> bool {
        let t = &self.conn[home];
        let busy = if CONN_THREAD.with(|c| c.get()) == home {
            t.queued.load(Relaxed) > 0
        } else {
            t.unparked.load(Relaxed)
        };
        busy && self.active.load(Relaxed) < self.cores
    }
}

const IDLE: u8 = 0;
const SCHEDULED: u8 = 1;
const RUNNING: u8 = 2;
const NOTIFIED: u8 = 3;

struct Shared<F: Future> {
    state: AtomicU8,
    /// Counted in `queued` of this thread plus one.
    queued_on: AtomicUsize,
    fut: Mutex<Option<Pin<Box<F>>>>,
    out: Mutex<Option<std::thread::Result<F::Output>>>,
    home: Mutex<Waker>,
    place: Arc<Place>,
    threads: Arc<Threads>,
    pool: Handle,
}

impl<F> Shared<F>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    fn dispatch(self: &Arc<Self>) {
        let home = self.place.home();
        if !self.place.is_away() && !self.place.leaves(home) && self.threads.overflows(home) {
            OVERFLOWS.fetch_add(1, Relaxed);
            let me = self.clone();
            self.pool.spawn(async move { me.run_elsewhere() });
        } else {
            if !self.place.is_away() {
                self.threads.conn[home].queued.fetch_add(1, Relaxed);
                self.queued_on.store(home + 1, Relaxed);
            }
            self.home.lock().wake_by_ref();
        }
    }

    fn unqueue(&self) {
        let q = self.queued_on.swap(0, Relaxed);
        if q > 0 {
            self.threads.conn[q - 1].queued.fetch_sub(1, Relaxed);
        }
    }

    /// Polls once. `None`: somebody else is polling.
    fn run(self: &Arc<Self>) -> Option<Poll<F::Output>> {
        loop {
            let s = self.state.load(Acquire);
            if s == RUNNING || s == NOTIFIED {
                return None;
            }
            if self
                .state
                .compare_exchange(s, RUNNING, AcqRel, Relaxed)
                .is_ok()
            {
                break;
            }
        }
        self.unqueue();
        let waker = Waker::from(self.clone());
        let mut cx = Context::from_waker(&waker);
        let mut g = self.fut.lock();
        let r = match g.as_mut() {
            Some(f) => f.as_mut().poll(&mut cx),
            None => return Some(Poll::Pending),
        };
        if r.is_ready() {
            *g = None;
        }
        drop(g);
        if r.is_pending()
            && self
                .state
                .compare_exchange(RUNNING, IDLE, AcqRel, Acquire)
                .is_err()
        {
            self.state.store(SCHEDULED, Release);
            self.dispatch();
        }
        Some(r)
    }

    fn run_elsewhere(self: Arc<Self>) {
        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.run()));
        match r {
            Ok(Some(Poll::Ready(v))) => *self.out.lock() = Some(Ok(v)),
            Ok(_) if self.place.leaves(self.place.home()) || self.place.wants_away() => {}
            Ok(_) => return,
            Err(e) => {
                *self.fut.lock() = None;
                *self.out.lock() = Some(Err(e));
            }
        }
        self.home.lock().wake_by_ref();
    }
}

impl<F> Wake for Shared<F>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        let was = self.state.try_update(AcqRel, Acquire, |s| match s {
            IDLE => Some(SCHEDULED),
            RUNNING => Some(NOTIFIED),
            _ => None,
        });
        if was == Ok(IDLE) {
            self.dispatch();
        }
    }
}

pub(crate) struct Overflow<F: Future>(Arc<Shared<F>>);

impl<F: Future> Overflow<F> {
    pub(crate) fn new(fut: F, place: Arc<Place>, threads: Arc<Threads>, pool: Handle) -> Self {
        Overflow(Arc::new(Shared {
            state: AtomicU8::new(SCHEDULED),
            queued_on: AtomicUsize::new(0),
            fut: Mutex::new(Some(Box::pin(fut))),
            out: Mutex::new(None),
            home: Mutex::new(Waker::noop().clone()),
            place,
            threads,
            pool,
        }))
    }
}

impl<F: Future> Unpin for Overflow<F> {}

impl<F: Future> Drop for Overflow<F> {
    fn drop(&mut self) {
        let f = self.0.fut.lock().take();
        drop(f);
    }
}

impl<F> Future for Overflow<F>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    type Output = F::Output;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let s = &self.0;
        {
            let mut h = s.home.lock();
            if !h.will_wake(cx.waker()) {
                *h = cx.waker().clone();
            }
        }
        if let Some(v) = s.out.lock().take() {
            return match v {
                Ok(v) => Poll::Ready(v),
                Err(e) => std::panic::resume_unwind(e),
            };
        }
        s.run().unwrap_or(Poll::Pending)
    }
}
