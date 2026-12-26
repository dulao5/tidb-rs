//! `Topology::Pinned`: a connection stays on its thread, what it spawns does not run there, a
//! synchronous wait does not stop the thread's other connections, and shutdown stops the
//! connections' threads after everything that may still use their timers and sockets.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use tidb_runtime::place::{command_ended, command_started, follow_advice};
use tidb_runtime::{Runtime, RuntimeConfig, Topology, checkpoint};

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

/// A task that keeps polling timers of `timers`, and reports the first one that fired, its own
/// end and a panic.
async fn poll_timers(
    timers: tokio::runtime::Handle,
    started: mpsc::Sender<()>,
    dropped: Arc<AtomicBool>,
    panicked: Arc<AtomicBool>,
) {
    let _dropped = SetOnDrop(dropped);
    loop {
        let sleep = {
            let _entered = timers.enter();
            tokio::time::sleep(Duration::from_micros(200))
        };
        let polled = tidb_base::panic_guard::catch_unwind_future(sleep).await;
        if polled.is_err() {
            panicked.store(true, Ordering::SeqCst);
            return;
        }
        let _ = started.send(());
    }
}

/// A connection and a task of the pool each poll timers of a connection thread, as a statement
/// moved between threads does. Polling one after its runtime has shut down would panic.
#[test]
fn shutdown_stops_the_connection_threads_last() {
    for _ in 0..5 {
        let rt = pinned(2);
        let pool = rt.pool().clone();
        let panicked = Arc::new(AtomicBool::new(false));
        let (conn_dropped, task_dropped) = (Arc::default(), Arc::default());
        let timers = &pool.connection_runtimes()[0];
        let (conn_tx, conn_started) = mpsc::channel();
        let (task_tx, task_started) = mpsc::channel();
        pool.spawn_connection_on(
            &pool.connection_runtimes()[1],
            "test-shutdown-conn",
            poll_timers(
                timers.clone(),
                conn_tx,
                Arc::clone(&conn_dropped),
                panicked.clone(),
            ),
        );
        pool.spawn(
            "test-shutdown-task",
            poll_timers(
                timers.clone(),
                task_tx,
                Arc::clone(&task_dropped),
                panicked.clone(),
            ),
        );
        #[allow(clippy::disallowed_methods, reason = "a test, outside any runtime")]
        for started in [conn_started, task_started] {
            started.recv().unwrap();
        }
        drop(rt);
        assert!(
            conn_dropped.load(Ordering::SeqCst),
            "the connection outlived the runtime"
        );
        assert!(
            task_dropped.load(Ordering::SeqCst),
            "the task outlived the runtime"
        );
        assert!(
            !panicked.load(Ordering::SeqCst),
            "a connection thread was shut down before a task that used its timers"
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

/// 10 ms of work that yields as statements do.
async fn long_work() {
    let end = Instant::now() + Duration::from_millis(10);
    while Instant::now() < end {
        std::hint::spin_loop();
        checkpoint(&()).await.unwrap();
    }
}

fn at_home() -> bool {
    thread_name() == "tidb-rs-conn-0"
}

#[test]
fn a_long_command_goes_on_in_the_pool_and_the_next_one_starts_at_home() {
    let rt = pinned(1);
    let pool = rt.pool().clone();
    rt.block_on(async move {
        pool.spawn_connection("test-move", async {
            // Outside a command nothing moves.
            long_work().await;
            assert!(at_home());
            command_ended().await;
            for _ in 0..3 {
                command_started();
                tokio::task::yield_now().await;
                assert!(at_home(), "a short command moved");
                command_ended().await;
                command_started();
                long_work().await;
                assert!(!at_home(), "a long command stayed");
                // Timers and wake-ups from other tasks reach it there.
                tokio::time::sleep(Duration::from_millis(1)).await;
                assert!(!at_home());
                command_ended().await;
                assert!(at_home(), "the connection did not come back");
            }
        })
        .await
        .unwrap();
    });
}

/// A connection that ends or panics while it is on the pool ends its task the same way.
#[test]
fn the_end_of_a_moved_connection_reaches_its_task() {
    let rt = pinned(1);
    let pool = rt.pool().clone();
    rt.block_on(async move {
        let done = pool.spawn_connection("test-done", async {
            command_started();
            long_work().await;
            assert!(!at_home());
            7
        });
        assert_eq!(done.await.unwrap(), 7);
        let panicked = pool.spawn_connection("test-panic", async {
            command_started();
            long_work().await;
            assert!(!at_home());
            panic!("on the pool");
        });
        let e = panicked.await.unwrap_err();
        assert_eq!(*e.into_panic().downcast::<&str>().unwrap(), "on the pool");
    });
}

/// Aborting a connection, or shutting down, stops the part that runs on the pool.
#[test]
fn a_moved_connection_can_be_stopped() {
    for abort in [true, false] {
        let rt = pinned(1);
        let pool = rt.pool().clone();
        let dropped: Arc<AtomicBool> = Arc::default();
        let d = SetOnDrop(dropped.clone());
        let (tx, moved) = mpsc::channel();
        let conn = pool.spawn_connection("test-stop", async move {
            let _d = d;
            command_started();
            loop {
                long_work().await;
                if !at_home() {
                    let _ = tx.send(());
                }
            }
        });
        #[allow(clippy::disallowed_methods, reason = "a test, outside any runtime")]
        moved.recv().unwrap();
        if abort {
            conn.abort();
            let end = Instant::now() + Duration::from_secs(10);
            while !dropped.load(Ordering::SeqCst) {
                assert!(Instant::now() < end, "the moved part goes on");
                std::thread::yield_now();
            }
        }
        drop(rt);
        assert!(
            dropped.load(Ordering::SeqCst),
            "the moved part outlived the runtime"
        );
    }
}

/// 1 ms of work without a pause: with a few such connections a thread is always busy.
async fn short_command() {
    command_started();
    let end = Instant::now() + Duration::from_millis(1);
    while Instant::now() < end {
        std::hint::spin_loop();
    }
    tokio::task::yield_now().await;
    command_ended().await;
}

/// Six busy connections start on one of two threads. One of them moves, and then both threads are
/// always busy, so that the others stay.
#[test]
fn a_connection_leaves_a_busy_thread() {
    let rt = pinned(2);
    let pool = rt.pool().clone();
    rt.block_on(async move {
        let first = pool.connection_runtimes()[0].clone();
        let end = Instant::now() + Duration::from_secs(2);
        let conns: Vec<_> = (0..6)
            .map(|_| {
                pool.spawn_connection_on(&first, "test-leave", async move {
                    let mut here = thread_name();
                    assert_eq!(here, "tidb-rs-conn-0");
                    let mut moves = 0;
                    while Instant::now() < end {
                        short_command().await;
                        assert_eq!(thread_name(), here);
                        if follow_advice().await {
                            assert_ne!(thread_name(), here);
                            here = thread_name();
                            moves += 1;
                        }
                    }
                    (here, moves)
                })
            })
            .collect();
        let (mut on_second, mut moves) = (0, 0);
        for c in conns {
            let (here, n) = c.await.unwrap();
            on_second += usize::from(here == "tidb-rs-conn-1");
            moves += n;
        }
        assert!((1..=4).contains(&on_second), "{on_second} of 6 moved");
        assert!(moves <= 6, "{moves} moves in 2 s");
    });
}

/// Aborting a connection that has moved, or shutting down, stops it, and its long commands still
/// go to the pool and come back to the new thread.
#[test]
fn a_connection_on_another_thread_can_be_stopped() {
    for abort in [true, false] {
        let rt = pinned(2);
        let pool = rt.pool().clone();
        let first = pool.connection_runtimes()[0].clone();
        let (tx, moved) = mpsc::channel();
        // Whichever moves first goes on with the checks; the others keep the thread busy.
        let conns: Vec<_> = (0..6)
            .map(|i| {
                let dropped: Arc<AtomicBool> = Arc::default();
                let d = SetOnDrop(dropped.clone());
                let tx = tx.clone();
                let conn = pool.spawn_connection_on(&first, "test-stop-moved", async move {
                    let _d = d;
                    loop {
                        short_command().await;
                        if follow_advice().await {
                            break;
                        }
                    }
                    assert_eq!(thread_name(), "tidb-rs-conn-1");
                    command_started();
                    long_work().await;
                    assert!(!thread_name().starts_with("tidb-rs-conn"));
                    command_ended().await;
                    assert_eq!(thread_name(), "tidb-rs-conn-1");
                    let _ = tx.send(i);
                    std::future::pending::<()>().await;
                });
                (conn, dropped)
            })
            .collect();
        #[allow(clippy::disallowed_methods, reason = "a test, outside any runtime")]
        let i = moved
            .recv_timeout(Duration::from_secs(30))
            .expect("a connection moved");
        let (conn, dropped) = &conns[i];
        assert!(!dropped.load(Ordering::SeqCst));
        if abort {
            conn.abort();
            let end = Instant::now() + Duration::from_secs(10);
            while !dropped.load(Ordering::SeqCst) {
                assert!(Instant::now() < end, "the moved connection goes on");
                std::thread::yield_now();
            }
        }
        drop(rt);
        assert!(conns.iter().all(|(_, d)| d.load(Ordering::SeqCst)));
    }
}
