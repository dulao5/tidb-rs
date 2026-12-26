use std::sync::Arc;
use std::sync::Weak;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use parking_lot::Mutex;

use super::*;
use crate::BlockingKind;
use crate::Runtime;
use crate::RuntimeConfig;
use crate::SliceConfig;
use crate::Topology;

static TEST_LOCK: Mutex<()> = Mutex::new(());

struct TestGuard {
    _lock: parking_lot::MutexGuard<'static, ()>,
}

impl TestGuard {
    fn acquire(enabled: bool) -> Self {
        let lock = TEST_LOCK.lock();
        set_enabled(false);
        let _ = drain_cpu_buckets();
        if enabled {
            set_enabled(true);
        }
        Self { _lock: lock }
    }
}

impl Drop for TestGuard {
    fn drop(&mut self) {
        set_enabled(false);
        flush_current_thread_if_nonempty();
        let _ = drain_cpu_buckets();
    }
}

struct RecordingSink {
    total_ns: AtomicU64,
    last_sql_id: AtomicU64,
    calls: AtomicU64,
}

impl RecordingSink {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            total_ns: AtomicU64::new(0),
            last_sql_id: AtomicU64::new(0),
            calls: AtomicU64::new(0),
        })
    }

    fn total(&self) -> Duration {
        Duration::from_nanos(self.total_ns.load(Ordering::Relaxed))
    }

    fn calls(&self) -> u64 {
        self.calls.load(Ordering::Relaxed)
    }
}

struct WeakSink(Weak<RecordingSink>);

impl StmtCpuSink for WeakSink {
    fn merge_tidb_cpu_time(&self, sql_id: u64, d: Duration) {
        if let Some(s) = self.0.upgrade() {
            let ns = u64::try_from(d.as_nanos()).unwrap_or(u64::MAX);
            s.total_ns.fetch_add(ns, Ordering::Relaxed);
            s.last_sql_id.store(sql_id, Ordering::Relaxed);
            s.calls.fetch_add(1, Ordering::Relaxed);
        }
    }
}

fn weak_sink(s: &Arc<RecordingSink>) -> Arc<dyn StmtCpuSink> {
    Arc::new(WeakSink(Arc::downgrade(s)))
}

/// Burn `d` of the calling thread's own CPU time.
///
/// Spinning for `d` of wall-clock time is not enough: on a contended CI runner the thread is
/// descheduled part of the time and accrues less CPU than `d`, which made the ">= N ms CPU"
/// assertions below flaky (#1550). Spin until the thread CPU clock has advanced by `d`, with a
/// generous wall-clock cap so a broken clock cannot hang the test. Falls back to wall-clock
/// spinning where the thread CPU clock is unavailable.
fn busy_spin(d: Duration) {
    let wall_start = Instant::now();
    let wall_cap = d * 50 + Duration::from_secs(1);
    let cpu_start = crate::stall::thread_cpu_time();
    let mut x = 1u64;
    loop {
        for _ in 0..1024 {
            x = std::hint::black_box(x.wrapping_mul(6364136223846793005).wrapping_add(1));
        }
        let wall = wall_start.elapsed();
        let done = match (cpu_start, crate::stall::thread_cpu_time()) {
            (Some(start), Some(now)) => now.saturating_sub(start) >= d,
            _ => wall >= d,
        };
        if done || wall >= wall_cap {
            break;
        }
    }
    let _ = std::hint::black_box(x);
}

fn test_runtime(topology: Topology, workers: usize) -> Runtime {
    Runtime::new(RuntimeConfig {
        topology,
        worker_threads: workers,
        thread_name: "topsql-test".to_owned(),
        slice: SliceConfig {
            classify_stalls: false,
            stall_threshold: Duration::from_secs(5),
            ..SliceConfig::default()
        },
        idle_statements: false,
    })
    .expect("build runtime")
}

#[test]
fn disabled_mode_zero_clock_reads_and_empty_buckets() {
    let _g = TestGuard::acquire(false);
    let rt = test_runtime(Topology::Steal, 2);
    let pool = rt.pool().clone();
    let sink = RecordingSink::new();
    let sink_dyn = weak_sink(&sink);

    let reads_before = THREAD_CPU_CLOCK_READS.load(Ordering::Relaxed);
    rt.block_on(async move {
        let _tag = attach_process_info(1, 10, Some(sink_dyn), true, 1.0, true);
        let _d1 = attach_sql_digest(SmallDigest::from_slice(b"sql-disabled"));
        let _d2 = attach_sql_and_plan_digest(
            SmallDigest::from_slice(b"sql-disabled"),
            SmallDigest::from_slice(b"plan-disabled"),
        );
        for _ in 0..8 {
            busy_spin(Duration::from_millis(2));
            tokio::task::yield_now().await;
        }
        pool.blocking()
            .spawn_blocking(BlockingKind::Other, || busy_spin(Duration::from_millis(3)))
            .await
            .expect("blocking ok");
        credit_current_stmt_tail_and_seal();
    });
    drop(rt);

    let reads_after = THREAD_CPU_CLOCK_READS.load(Ordering::Relaxed);
    assert_eq!(
        reads_after - reads_before,
        0,
        "OFF mode must perform zero CLOCK_THREAD_CPUTIME_ID reads"
    );
    assert_eq!(sink.total(), Duration::ZERO);
    assert!(drain_cpu_buckets().is_empty());
}

#[test]
fn multi_thread_10ms_window_apportionment_both_topologies() {
    for topology in [Topology::Steal, Topology::NoSteal] {
        let _g = TestGuard::acquire(true);
        let rt = test_runtime(topology, 2);
        let pool = rt.pool().clone();

        let sql_heavy = SmallDigest::from_slice(b"sql-heavy");
        let plan_heavy = SmallDigest::from_slice(b"plan-heavy");
        let sql_light = SmallDigest::from_slice(b"sql-light");
        let plan_light = SmallDigest::from_slice(b"plan-light");
        let sql_unsampled = SmallDigest::from_slice(b"sql-unsampled");
        let plan_unsampled = SmallDigest::from_slice(b"plan-unsampled");

        let sink_heavy = RecordingSink::new();
        let sink_light = RecordingSink::new();
        let sink_unsampled = RecordingSink::new();

        let sh = weak_sink(&sink_heavy);
        let sl = weak_sink(&sink_light);
        let su = weak_sink(&sink_unsampled);

        rt.block_on(async move {
            // Heavy task: 100% weight = 1.0, spins ~40ms across yields.
            let h1 = pool.spawn("heavy", async move {
                let _g = attach_process_info(1, 1, Some(sh), true, 1.0, true);
                let _d = attach_sql_and_plan_digest(sql_heavy, plan_heavy);
                for _ in 0..20 {
                    busy_spin(Duration::from_millis(2));
                    tokio::task::yield_now().await;
                }
                credit_current_stmt_tail_and_seal();
            });
            // Light task: sampled with weight = 2.0 (simulates 50% rate), spins ~12ms.
            let h2 = pool.spawn("light", async move {
                let _g = attach_process_info(2, 2, Some(sl), true, 2.0, true);
                let _d = attach_sql_and_plan_digest(sql_light, plan_light);
                for _ in 0..12 {
                    busy_spin(Duration::from_millis(1));
                    tokio::task::yield_now().await;
                }
                credit_current_stmt_tail_and_seal();
            });
            // Unsampled task (#122): account_stmt_cpu=true, sampled_for_topsql=false.
            let h3 = pool.spawn("unsampled", async move {
                let _g = attach_process_info(3, 3, Some(su), false, 0.0, true);
                let _d = attach_sql_and_plan_digest(sql_unsampled, plan_unsampled);
                for _ in 0..15 {
                    busy_spin(Duration::from_millis(1));
                    tokio::task::yield_now().await;
                }
                credit_current_stmt_tail_and_seal();
            });
            h1.await.expect("h1");
            h2.await.expect("h2");
            h3.await.expect("h3");
        });
        // Dropping runtime joins worker threads so all windows flush cleanly.
        drop(rt);

        let buckets = drain_cpu_buckets();
        let heavy_ns = *buckets.get(&(sql_heavy, plan_heavy)).unwrap_or(&0);
        let light_ns = *buckets.get(&(sql_light, plan_light)).unwrap_or(&0);
        assert!(
            heavy_ns >= 15_000_000,
            "{topology:?}: expected >= 15ms for heavy in bucket, got {heavy_ns}ns"
        );
        assert!(
            light_ns >= 8_000_000,
            "{topology:?}: expected >= 8ms weighted for light in bucket, got {light_ns}ns"
        );
        // Unsampled statement must NOT enter Top SQL buckets, yet MUST still receive
        // statement-level Tidb_cpu_time (#122 owner decision).
        assert!(
            !buckets.contains_key(&(sql_unsampled, plan_unsampled)),
            "{topology:?}: unsampled statement must not enter Top SQL buckets"
        );
        assert!(
            sink_heavy.total() >= Duration::from_millis(10),
            "{topology:?}: heavy stmt cpu too small: {:?}",
            sink_heavy.total()
        );
        assert!(
            sink_light.total() >= Duration::from_millis(4),
            "{topology:?}: light stmt cpu too small: {:?}",
            sink_light.total()
        );
        assert!(
            sink_unsampled.total() >= Duration::from_millis(5),
            "{topology:?}: unsampled stmt cpu must still be accounted (#122): {:?}",
            sink_unsampled.total()
        );
        // Light bucket was scaled by 2.0x relative to its statement CPU.
        assert!(
            light_ns as f64 > sink_light.total().as_nanos() as f64 * 1.4,
            "{topology:?}: expected light bucket ({light_ns}ns) to reflect 2.0x weight over stmt cpu ({:?})",
            sink_light.total()
        );
    }
}

#[test]
fn child_task_inherits_tag_and_plan_update() {
    let _g = TestGuard::acquire(true);
    let rt = test_runtime(Topology::Steal, 2);
    let pool = rt.pool().clone();
    let sink = RecordingSink::new();
    let sink_dyn = weak_sink(&sink);

    let sql = SmallDigest::from_slice(b"sql-parent");
    let plan = SmallDigest::from_slice(b"plan-parent");

    rt.block_on(async move {
        let _guard = attach_process_info(7, 42, Some(sink_dyn), true, 1.0, true);
        let d_sql = attach_sql_digest(sql);
        assert!(!d_sql.is_active(), "in-place update returns inactive guard");

        // Spawn child before plan is attached; parent then attaches plan digest in place.
        let gate = Arc::new(tokio::sync::Notify::new());
        let gate_child = Arc::clone(&gate);
        let child = pool.spawn("child-worker", async move {
            gate_child.notified().await;
            for _ in 0..10 {
                busy_spin(Duration::from_millis(2));
                tokio::task::yield_now().await;
            }
        });

        let d_plan = attach_sql_and_plan_digest(sql, plan);
        assert!(
            !d_plan.is_active(),
            "in-place plan update returns inactive guard"
        );
        gate.notify_one();
        child.await.expect("child ok");
        credit_current_stmt_tail_and_seal();
    });
    drop(rt);

    let buckets = drain_cpu_buckets();
    let plan_ns = *buckets.get(&(sql, plan)).unwrap_or(&0);
    assert!(
        plan_ns >= 8_000_000,
        "child CPU must be attributed to updated (sql, plan), got {plan_ns}ns (buckets={buckets:?})"
    );
    assert!(
        sink.total() >= Duration::from_millis(5),
        "child CPU must credit parent's StmtCpuSink, got {:?}",
        sink.total()
    );
    assert_eq!(sink.last_sql_id.load(Ordering::Relaxed), 42);
}

#[test]
fn blocking_pool_spawn_and_try_spawn_propagate_cpu() {
    let _g = TestGuard::acquire(true);
    let rt = test_runtime(Topology::Steal, 2);
    let pool = rt.pool().clone();
    let sink = RecordingSink::new();
    let sink_dyn = weak_sink(&sink);
    let sink_in_task = Arc::clone(&sink);

    let sql = SmallDigest::from_slice(b"sql-blocking");
    let plan = SmallDigest::from_slice(b"plan-blocking");

    rt.block_on(async move {
        let _guard = attach_process_info(9, 99, Some(sink_dyn), true, 1.0, true);
        let _d = attach_sql_and_plan_digest(sql, plan);

        // 1. spawn_blocking normal completion.
        pool.blocking()
            .spawn_blocking(BlockingKind::Spill, || busy_spin(Duration::from_millis(12)))
            .await
            .expect("spawn_blocking ok");

        // 2. try_spawn_blocking normal completion.
        let handle = tokio::runtime::Handle::current();
        let jh = pool
            .blocking()
            .try_spawn_blocking(&handle, BlockingKind::Other, || {
                busy_spin(Duration::from_millis(12));
                7usize
            })
            .ok()
            .expect("slot free");
        assert_eq!(jh.await.expect("try_spawn ok"), 7);

        // 3. try_spawn_blocking panic unwind still credits via RAII BlockingCpuGuard.
        let jh_panic = pool
            .blocking()
            .try_spawn_blocking(&handle, BlockingKind::Other, || -> usize {
                busy_spin(Duration::from_millis(10));
                panic!("expected blocking panic");
            })
            .ok()
            .expect("slot free");
        assert!(jh_panic.await.expect_err("panic expected").is_panic());

        // Seal statement, then verify a late blocking task still credits Top SQL bucket
        // without adding to StmtCpuSink.
        credit_current_stmt_tail_and_seal();
        let stmt_after_seal = sink_in_task.total();

        pool.blocking()
            .spawn_blocking(BlockingKind::Spill, || busy_spin(Duration::from_millis(10)))
            .await
            .expect("post-seal blocking ok");
        assert_eq!(
            sink_in_task.total(),
            stmt_after_seal,
            "sealed tag must not receive further StmtCpuSink credits from blocking tasks"
        );
    });
    drop(rt);

    let buckets = drain_cpu_buckets();
    let total_ns = *buckets.get(&(sql, plan)).unwrap_or(&0);
    assert!(
        total_ns >= 25_000_000,
        "expected >= 25ms total blocking CPU in bucket, got {total_ns}ns"
    );
    assert!(
        sink.total() >= Duration::from_millis(15),
        "expected >= 15ms pre-seal blocking CPU in StmtCpuSink, got {:?}",
        sink.total()
    );
}

#[test]
fn tail_credit_is_zero_syscall_and_seal_prevents_double_credit() {
    let _g = TestGuard::acquire(true);
    let rt = test_runtime(Topology::NoSteal, 1);
    let sink = RecordingSink::new();
    let sink_dyn = weak_sink(&sink);

    let sql = SmallDigest::from_slice(b"sql-tail");
    let plan = SmallDigest::from_slice(b"plan-tail");

    rt.block_on(async move {
        let _guard = attach_process_info(11, 101, Some(sink_dyn), true, 1.0, true);
        let _d = attach_sql_and_plan_digest(sql, plan);

        // Short single-poll statement (< 10ms): no window flush has occurred yet.
        busy_spin(Duration::from_millis(3));

        let reads_before = THREAD_CPU_CLOCK_READS.load(Ordering::Relaxed);
        credit_current_stmt_tail_and_seal();
        let reads_after = THREAD_CPU_CLOCK_READS.load(Ordering::Relaxed);
        assert_eq!(
            reads_after - reads_before,
            0,
            "credit_current_stmt_tail_and_seal must execute zero CLOCK_THREAD_CPUTIME_ID syscalls"
        );

        let after_first_seal = sink.total();
        let calls_after_first = sink.calls();
        assert!(
            after_first_seal >= Duration::from_millis(1),
            "single-poll statement must get immediate tail credit, got {after_first_seal:?}"
        );

        // Second call is strictly idempotent.
        credit_current_stmt_tail_and_seal();
        assert_eq!(sink.total(), after_first_seal);
        assert_eq!(sink.calls(), calls_after_first);

        // Additional work after seal + 10ms window flush must NOT credit StmtCpuSink,
        // while still crediting the Top SQL 1s bucket.
        busy_spin(Duration::from_millis(12));
        tokio::task::yield_now().await;
        assert_eq!(
            sink.total(),
            after_first_seal,
            "window flush after seal must not double-credit StmtCpuSink"
        );
    });
    drop(rt);

    let buckets = drain_cpu_buckets();
    let bucket_ns = *buckets.get(&(sql, plan)).unwrap_or(&0);
    assert!(
        bucket_ns >= 8_000_000,
        "Top SQL bucket must still receive exact apportioned CPU after seal, got {bucket_ns}ns"
    );
}

#[test]
fn on_thread_park_flushes_sub_10ms_work_and_releases_tags() {
    let _g = TestGuard::acquire(true);
    let rt = test_runtime(Topology::NoSteal, 1);
    let pool = rt.pool().clone();
    let sink = RecordingSink::new();
    let sink_dyn = weak_sink(&sink);

    let sql = SmallDigest::from_slice(b"sql-park");
    let plan = SmallDigest::from_slice(b"plan-park");

    let tag = TopSqlTaskTag::new(15, 202, Some(sink_dyn), true, 1.0, true);
    tag.set_digests(sql, plan);
    let weak_tag = Arc::downgrade(&tag.inner);

    let jh = pool.spawn("short-park", async move {
        let _guard = attach_task_tag(Some(tag));
        busy_spin(Duration::from_millis(3));
        // Notice: < 10ms, no explicit flush or seal; worker parks once task finishes.
    });

    // Wait for the spawned task to finish, then give the idle worker a brief moment to park.
    let wait_rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("wait rt");
    wait_rt.block_on(jh).expect("short-park task ok");

    // Poll briefly until on_thread_park has flushed and released the Arc<TopSqlTagInner>.
    let deadline = Instant::now() + Duration::from_secs(2);
    while weak_tag.strong_count() > 0 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(
        weak_tag.strong_count(),
        0,
        "on_thread_park must flush and release all Arc<TopSqlTagInner> references"
    );

    let buckets = drain_cpu_buckets();
    let ns = *buckets.get(&(sql, plan)).unwrap_or(&0);
    assert!(
        ns >= 1_000_000,
        "on_thread_park must commit sub-10ms work to 1s bucket without waiting for runtime drop, got {ns}ns"
    );
    assert!(
        sink.total() >= Duration::from_millis(1),
        "on_thread_park must flush StmtCpuSink, got {:?}",
        sink.total()
    );
}

#[test]
fn thread_exit_drop_flushes_into_static_buckets_safely() {
    let _g = TestGuard::acquire(true);
    let sql = SmallDigest::from_slice(b"sql-exit");
    let plan = SmallDigest::from_slice(b"plan-exit");
    let sink = RecordingSink::new();
    let sink_dyn = weak_sink(&sink);

    let handle = std::thread::spawn(move || {
        let now = Instant::now();
        ensure_thread_baseline(now);
        let tag = TopSqlTaskTag::new(20, 303, Some(sink_dyn), true, 1.0, true);
        tag.set_digests(sql, plan);
        busy_spin(Duration::from_millis(4));
        // Record a deterministic < 10ms slice (fixed timestamp offset from `now`, immune to
        // wall-clock scheduling stalls) so it stays buffered and flushes only in ThreadCpuWindow::drop.
        let pending = record_poll_slice_pending(
            Some(&tag.inner),
            Duration::from_millis(4),
            now + Duration::from_millis(4),
        );
        assert!(
            pending.is_none(),
            "sub-10ms slice must stay buffered until thread-exit Drop"
        );
    });
    handle.join().expect("thread exited without TLS drop panic");

    let buckets = drain_cpu_buckets();
    let ns = *buckets.get(&(sql, plan)).unwrap_or(&0);
    assert!(
        ns >= 1_000_000,
        "ThreadCpuWindow::drop must flush residual CPU into static buckets, got {ns}ns"
    );
    assert_eq!(
        sink.calls(),
        0,
        "ThreadCpuWindow::drop must NOT invoke external StmtCpuSink during TLS destruction"
    );
}

#[test]
fn multi_stmt_isolation_and_reenable_epoch_reset() {
    let _g = TestGuard::acquire(true);
    let rt = test_runtime(Topology::NoSteal, 1);
    let sql1 = SmallDigest::from_slice(b"sql-multi-1");
    let plan1 = SmallDigest::from_slice(b"plan-multi-1");
    let sql2 = SmallDigest::from_slice(b"sql-multi-2");
    let plan2 = SmallDigest::from_slice(b"plan-multi-2");

    rt.block_on(async move {
        let _guard = attach_process_info(30, 1, None, true, 1.0, true);
        // Statement 1.
        let _d1 = attach_sql_digest(sql1);
        let _p1 = attach_sql_and_plan_digest(sql1, plan1);
        busy_spin(Duration::from_millis(4));
        credit_current_stmt_tail_and_seal();

        // Statement 2 on the same connection task (must fork a new unsealed tag_id).
        let _d2 = attach_sql_digest(sql2);
        assert!(
            _d2.is_active(),
            "forked sibling tag must return active guard"
        );
        let _p2 = attach_sql_and_plan_digest(sql2, plan2);
        busy_spin(Duration::from_millis(4));
        credit_current_stmt_tail_and_seal();
    });

    // Poll until on_thread_park flushes both statements' buckets (immune to >20ms CI stalls).
    let mut buckets = std::collections::HashMap::new();
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        for (k, v) in drain_cpu_buckets() {
            *buckets.entry(k).or_insert(0u64) += v;
        }
        if *buckets.get(&(sql1, plan1)).unwrap_or(&0) >= 1_000_000
            && *buckets.get(&(sql2, plan2)).unwrap_or(&0) >= 1_000_000
        {
            break;
        }
        if Instant::now() >= deadline {
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        *buckets.get(&(sql1, plan1)).unwrap_or(&0) >= 1_000_000,
        "stmt 1 CPU must remain attributed to (sql1, plan1): {buckets:?}"
    );
    assert!(
        *buckets.get(&(sql2, plan2)).unwrap_or(&0) >= 1_000_000,
        "stmt 2 CPU must be attributed to (sql2, plan2): {buckets:?}"
    );

    // Disable -> burn 40ms CPU on the same worker -> re-enable -> run 3ms stmt.
    // The 40ms OFF-period CPU must NOT leak into the post-reenable statement.
    set_enabled(false);
    rt.block_on(async move {
        busy_spin(Duration::from_millis(40));
    });
    let _ = drain_cpu_buckets();

    let sql3 = SmallDigest::from_slice(b"sql-after-reenable");
    let plan3 = SmallDigest::from_slice(b"plan-after-reenable");
    set_enabled(true);
    rt.block_on(async move {
        let _guard = attach_process_info(30, 2, None, true, 1.0, true);
        let _d3 = attach_sql_and_plan_digest(sql3, plan3);
        busy_spin(Duration::from_millis(3));
    });
    drop(rt);

    let buckets = drain_cpu_buckets();
    let ns3 = *buckets.get(&(sql3, plan3)).unwrap_or(&0);
    assert!(
        (1_000_000..25_000_000).contains(&ns3),
        "re-enable must reset thread CPU baseline (expected ~3ms, not 40ms+), got {ns3}ns"
    );
}

#[test]
fn outside_instrumented_task_is_safe_noop() {
    let _g = TestGuard::acquire(true);
    let _guard = attach_process_info(1, 1, None, true, 1.0, true);
    let _g1 = attach_sql_digest(SmallDigest::from_slice(b"no-task"));
    let _g2 = attach_sql_and_plan_digest(
        SmallDigest::from_slice(b"no-task"),
        SmallDigest::from_slice(b"no-plan"),
    );
    assert!(current_task_tag().is_none());
    credit_current_stmt_tail_and_seal();
    clear_task_tag();
}

#[test]
fn aborted_idle_task_does_not_steal_cpu_on_guard_drop() {
    let _g = TestGuard::acquire(true);
    let rt = test_runtime(Topology::NoSteal, 1);
    let pool = rt.pool().clone();

    let sql_a = SmallDigest::from_slice(b"sql-abort-a");
    let plan_a = SmallDigest::from_slice(b"plan-abort-a");
    let sql_b = SmallDigest::from_slice(b"sql-abort-b");
    let plan_b = SmallDigest::from_slice(b"plan-abort-b");

    let a_ready = Arc::new(tokio::sync::Notify::new());
    let a_ready_tx = Arc::clone(&a_ready);

    let handle_a = pool.spawn("task-a", async move {
        let _guard = attach_process_info(1, 1, None, true, 1.0, true);
        let _d = attach_sql_and_plan_digest(sql_a, plan_a);
        busy_spin(Duration::from_millis(1));
        a_ready_tx.notify_one();
        // Park idle on a timer; will be aborted while idle.
        tokio::time::sleep(Duration::from_secs(10)).await;
    });

    rt.block_on(async move {
        a_ready.notified().await;
        // Let task A sit idle for 300ms (its 1ms pre-sleep work flushes on park).
        tokio::time::sleep(Duration::from_millis(300)).await;

        let _guard = attach_process_info(2, 2, None, true, 1.0, true);
        let _d = attach_sql_and_plan_digest(sql_b, plan_b);
        for i in 0..12 {
            if i == 6 {
                // Abort idle task A mid-window.
                handle_a.abort();
            }
            busy_spin(Duration::from_millis(1));
            tokio::task::yield_now().await;
        }
        let _ = handle_a.await;
    });
    drop(rt);

    let buckets = drain_cpu_buckets();
    let ns_a = *buckets.get(&(sql_a, plan_a)).unwrap_or(&0);
    let ns_b = *buckets.get(&(sql_b, plan_b)).unwrap_or(&0);
    assert!(
        ns_a < 5_000_000,
        "aborted idle task A must not steal CPU from idle wall time: A={ns_a}ns, B={ns_b}ns"
    );
    assert!(
        ns_b >= 6_000_000 && ns_b > ns_a,
        "active task B must receive its own CPU (~12ms): A={ns_a}ns, B={ns_b}ns"
    );
}

#[test]
fn nested_digest_attach_restores_outer_user_tag() {
    let _g = TestGuard::acquire(true);
    let rt = test_runtime(Topology::NoSteal, 1);

    let sql_user = SmallDigest::from_slice(b"sql-user");
    let plan_user = SmallDigest::from_slice(b"plan-user");
    let sql_internal = SmallDigest::from_slice(b"sql-internal");
    let plan_internal = SmallDigest::from_slice(b"plan-internal");

    rt.block_on(async move {
        // Without a process tag, attach_sql_digest / attach_sql_and_plan_digest are safe
        // no-ops (never bypass sampling rate or leak a lazy tag on background tasks).
        let no_tag_guard = attach_sql_digest(sql_internal);
        assert!(!no_tag_guard.is_active());
        assert!(current_task_tag().is_none());

        let _outer = attach_process_info(40, 1, None, true, 1.0, true);
        let user_d = attach_sql_and_plan_digest(sql_user, plan_user);
        assert!(
            !user_d.is_active(),
            "in-place user digest update returns inactive guard"
        );
        busy_spin(Duration::from_millis(4));

        // Simulate nested internal SQL (ExecuteInternal / ExecRestrictedSQL) inside user stmt.
        {
            let inner = attach_sql_and_plan_digest(sql_internal, plan_internal);
            assert!(
                inner.is_active(),
                "nested different digest must fork and return active restoring guard"
            );
            assert_eq!(
                current_task_tag().unwrap().digests(),
                (sql_internal, plan_internal)
            );
            for _ in 0..4 {
                busy_spin(Duration::from_millis(1));
                tokio::task::yield_now().await;
            }
        }

        // Guard dropped: outer user tag MUST be restored, and all subsequent CPU must go
        // back to (sql_user, plan_user), NOT (sql_internal, plan_internal).
        assert_eq!(current_task_tag().unwrap().digests(), (sql_user, plan_user));
        for _ in 0..12 {
            busy_spin(Duration::from_millis(1));
            tokio::task::yield_now().await;
        }
    });
    drop(rt);

    let buckets = drain_cpu_buckets();
    let user_ns = *buckets.get(&(sql_user, plan_user)).unwrap_or(&0);
    let internal_ns = *buckets.get(&(sql_internal, plan_internal)).unwrap_or(&0);
    assert!(
        user_ns >= 10_000_000,
        "post-nested CPU must return to outer user digest (~16ms total): user={user_ns}ns, internal={internal_ns}ns"
    );
    assert!(
        (1_000_000..10_000_000).contains(&internal_ns),
        "internal digest should only get its own ~4ms scope: user={user_ns}ns, internal={internal_ns}ns"
    );
    assert!(
        user_ns > internal_ns,
        "user digest (~16ms) must exceed internal digest (~4ms): user={user_ns}ns, internal={internal_ns}ns"
    );
}
