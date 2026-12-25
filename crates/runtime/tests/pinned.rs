//! `Topology::Pinned`: a connection stays on its thread, what it spawns does not run there, a
//! synchronous wait does not stop the thread's other connections, and shutdown ends the
//! connections before the runtimes whose timers and sockets they may hold.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use tidb_runtime::{Runtime, RuntimeConfig, Topology};

fn pinned(threads: usize) -> Runtime {
    Runtime::new(RuntimeConfig {
        topology: Topology::Pinned,
        worker_threads: threads,
        ..RuntimeConfig::default()
    })
    .expect("runtime")
}

fn thread_name() -> String {
    std::thread::current().name().unwrap_or_default().to_owned()
}

struct SetOnDrop(Arc<AtomicBool>);

impl Drop for SetOnDrop {
    fn drop(&mut self) {
        // Long enough that a shutdown which does not wait is noticed.
        #[allow(clippy::disallowed_methods, reason = "a test")]
        std::thread::sleep(Duration::from_millis(50));
        self.0.store(true, Ordering::SeqCst);
    }
}

#[test]
fn connections_stay_on_their_threads_and_their_tasks_run_on_the_pool() {
    let rt = pinned(3);
    let pool = rt.pool().clone();
    assert_eq!(pool.connection_runtimes().len(), 3);
    let names = rt.block_on(async move {
        assert!(!thread_name().starts_with("tidb-rs-conn-"));
        let mut conns = Vec::new();
        for _ in 0..6 {
            let p = pool.clone();
            conns.push(pool.spawn_connection("test-pinned", async move {
                let here = thread_name();
                for _ in 0..20 {
                    let there = p.spawn("test-pinned-child", async { thread_name() });
                    assert!(!there.await.unwrap().starts_with("tidb-rs-conn-"));
                    assert_eq!(thread_name(), here);
                }
                here
            }));
        }
        let mut names = Vec::new();
        for c in conns {
            names.push(c.await.unwrap());
        }
        names
    });
    let want: Vec<String> = (0..6).map(|i| format!("tidb-rs-conn-{}", i % 3)).collect();
    assert_eq!(names, want);
}

/// Ticks of a 5 ms timer in one connection while another one of the same thread waits 300 ms.
/// Timers can be coarse (30 ms on a busy macOS), so do not expect 60.
#[allow(
    clippy::disallowed_methods,
    reason = "the blocking wait is what is tested"
)]
fn ticks_during_a_wait(wait: fn()) -> u32 {
    let rt = pinned(1);
    let pool = rt.pool().clone();
    rt.block_on(async move {
        let ticks = Arc::new(AtomicU32::new(0));
        let t = ticks.clone();
        let ticking = pool.spawn_connection("test-ticks", async move {
            loop {
                tokio::time::sleep(Duration::from_millis(5)).await;
                t.fetch_add(1, Ordering::SeqCst);
            }
        });
        let n = pool
            .spawn_connection("test-wait", async move {
                tokio::time::sleep(Duration::from_millis(20)).await;
                let before = ticks.load(Ordering::SeqCst);
                wait();
                ticks.load(Ordering::SeqCst) - before
            })
            .await
            .unwrap();
        ticking.abort();
        n
    })
}

#[test]
#[allow(
    clippy::disallowed_methods,
    reason = "the blocking wait is what is tested"
)]
fn a_synchronous_wait_does_not_stop_the_other_connections_of_the_thread() {
    let n = ticks_during_a_wait(|| {
        tidb_runtime::block_in_place("test", || std::thread::sleep(Duration::from_millis(300)))
    });
    assert!(n >= 3, "{n} ticks inside block_in_place");
    // An async wait driven by the blocked thread.
    let n = ticks_during_a_wait(|| {
        tidb_runtime::block_in_place("test", || {
            tokio::runtime::Handle::current()
                .block_on(tokio::time::sleep(Duration::from_millis(300)))
        })
    });
    assert!(n >= 3, "{n} ticks inside block_in_place + block_on");
    // The control: without the hand-off the thread is blocked.
    let n = ticks_during_a_wait(|| std::thread::sleep(Duration::from_millis(300)));
    assert_eq!(n, 0);
    let waits = prometheus::gather()
        .iter()
        .find(|f| f.get_name() == "tidb_rs_runtime_block_in_place_seconds")
        .map(|f| f.get_metric()[0].get_histogram().get_sample_count());
    assert_eq!(waits, Some(2));
}

/// The connection polls a timer of another connection thread, as a statement moved between
/// threads does. Polling it after that runtime has shut down would panic.
#[test]
fn shutdown_ends_the_connections_before_the_runtimes() {
    for _ in 0..20 {
        let rt = pinned(2);
        let pool = rt.pool().clone();
        let (dropped, panicked) = (
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(false)),
        );
        let (d, p) = (SetOnDrop(dropped.clone()), panicked.clone());
        let timers = pool.connection_runtimes()[0].clone();
        let (started_tx, started) = mpsc::channel();
        let on = pool.connection_runtimes()[1].clone();
        pool.spawn_connection_on(&on, "test-shutdown", async move {
            let _d = d;
            let mut first = true;
            loop {
                let sleep = {
                    let _entered = timers.enter();
                    tokio::time::sleep(Duration::from_micros(200))
                };
                let polled = tidb_base::panic_guard::catch_unwind_future(sleep).await;
                if polled.is_err() {
                    p.store(true, Ordering::SeqCst);
                    return;
                }
                if std::mem::take(&mut first) {
                    started_tx.send(()).unwrap();
                }
            }
        });
        #[allow(clippy::disallowed_methods, reason = "a test, outside any runtime")]
        started.recv().unwrap();
        drop(rt);
        assert!(
            dropped.load(Ordering::SeqCst),
            "the connection outlived the runtime"
        );
        assert!(
            !panicked.load(Ordering::SeqCst),
            "a timer runtime was shut down first"
        );
    }
}

/// Spawning on a runtime that has shut down drops the future; it must not hang.
#[test]
fn a_connection_after_shutdown_is_cancelled() {
    let rt = pinned(1);
    let pool = rt.pool().clone();
    drop(rt);
    let h = pool.spawn_connection("test-late", async {});
    let e = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(h)
        .unwrap_err();
    assert!(e.is_cancelled());
}
