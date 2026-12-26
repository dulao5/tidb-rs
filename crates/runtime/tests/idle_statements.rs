//! `RuntimeConfig::idle_statements`: which threads are in the idle scheduling class.

use tidb_runtime::{Runtime, RuntimeConfig, Topology};

fn runtime(topology: Topology) -> std::io::Result<Runtime> {
    Runtime::new(RuntimeConfig {
        topology,
        worker_threads: 1,
        idle_statements: true,
        ..RuntimeConfig::default()
    })
}

#[test]
fn other_topologies_refuse_it() {
    for topology in [Topology::Steal, Topology::NoSteal] {
        let e = runtime(topology).err().expect("an error");
        assert_eq!(e.kind(), std::io::ErrorKind::InvalidInput);
    }
}

#[cfg(not(target_os = "linux"))]
#[test]
fn a_system_without_the_class_refuses_it() {
    let e = runtime(Topology::Pinned).err().expect("an error");
    assert_eq!(e.kind(), std::io::ErrorKind::Unsupported);
}

#[cfg(target_os = "linux")]
mod linux {
    use std::time::{Duration, Instant};

    use tidb_runtime::checkpoint;
    use tidb_runtime::place::{command_ended, command_started};
    use tidb_thread_class::is_idle;

    use super::*;

    #[test]
    fn only_long_commands_and_the_tasks_of_statements_run_in_the_idle_class() {
        let rt = runtime(Topology::Pinned).expect("runtime");
        let pool = rt.pool().clone();
        rt.block_on(async move {
            assert!(!is_idle(), "the main task");
            let background = pool.shared_runtime().spawn(async { is_idle() });
            assert!(!background.await.unwrap(), "a background task");
            let p = pool.clone();
            pool.spawn_connection("test-idle", async move {
                for _ in 0..3 {
                    command_started();
                    assert!(!is_idle(), "a short command");
                    let worker = p.spawn("test-idle-worker", async { is_idle() });
                    assert!(worker.await.unwrap(), "a statement's worker");
                    let end = Instant::now() + Duration::from_millis(10);
                    while Instant::now() < end {
                        std::hint::spin_loop();
                        checkpoint(&()).await.unwrap();
                    }
                    assert!(is_idle(), "a long command");
                    command_ended().await;
                    assert!(!is_idle(), "between commands");
                }
            })
            .await
            .unwrap();
        });
    }

    /// A thread is in the class of the one that starts it.
    #[test]
    fn blocking_calls_run_in_the_class_of_the_runtime_that_starts_them() {
        let rt = runtime(Topology::Pinned).expect("runtime");
        let pool = rt.pool().clone();
        let shared = pool.shared_runtime().clone();
        rt.block_on(async move {
            let task = pool.spawn("test-idle-spawner", async move {
                let blocking = tokio::task::spawn_blocking(is_idle).await.unwrap();
                let elsewhere = shared.spawn(async { tokio::task::spawn_blocking(is_idle).await });
                (blocking, elsewhere.await.unwrap().unwrap())
            });
            assert_eq!(task.await.unwrap(), (true, false));
        });
    }
}
