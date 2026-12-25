//! The executors' tasks on the session's `ExecPool` (#363; N3-A1 §3.1 items 3 and 5, §3.6;
//! spec `specs/D05.3-session/spec.md` §9.4, `specs/D12.5-sort/spec.md` §7.2).
//!
//! A statement whose plan is a sort over the mock plan of `tidb_executor::testutil` runs
//! through the session (`runStmt`, the record set, `Close`) on an instrumented runtime. The
//! session uses `max_chunk_size = 1` with `ROWS = 5`, so after the sort's 2-chunk inline probe
//! (`INLINE_PROBED = 2`, exceeding `max_chunk_size = 1`) it promotes to its parallel path and
//! the remaining `Next` calls run inside the sort's spawned fetcher task. Each `Next` that
//! returns a row does some work ([`MockWork`]): a long busy loop with time-sliced checkpoints
//! or with none, or a blocking call.
//!
//! The stall count is process-wide: the other tests of this crate that run tasks on an
//! instrumented runtime set a 60 s stall threshold, so they never count a stall, and the
//! runs below are one test, so they do not overlap.
//!
//! A run whose stalls must be zero comes after an unmeasured run of the same statement
//! ([`warm_up`]), with and without the pool, in each topology (#1333). The first run of a
//! code path in a process pages the test binary's code in: a page that is not in the page
//! cache is read from disk in a major page fault, and the thread sleeps in the fault, which
//! the stall classifier counts as a voluntary context switch, i.e. `blocked`. The first
//! statement of a cold binary takes ~100 major faults in one poll (the first one on the
//! no-steal runtime ~20 more), so on a CI runner, whose page cache does not hold every debug
//! test binary and whose disk is busy, that poll can pass the threshold although the code
//! blocks nowhere. A missing checkpoint or a blocking call stalls on every run, so the
//! measured runs still see it.

use std::sync::Arc;
use std::sync::atomic::Ordering::SeqCst;
use std::time::Duration;

use tidb_executor::testutil::{MockCounters, MockWork, mock_plan_with_work};
use tidb_expression::Expr;
use tidb_planner::core::physical_plans::PhysicalSort;
use tidb_planner::physicalop::BasePhysicalPlan;
use tidb_planner::util::byitem::ByItems;
use tidb_runtime::slice::StallCheck;
use tidb_runtime::stall::StallCause;
use tidb_runtime::{Runtime, RuntimeConfig, SliceConfig, Topology};

use super::{MockStore, compile, session};
use crate::Session;
use crate::session::run_stmt;

/// Rows of the mock child; each costs one busy loop in the child's `Next`.
/// With `max_chunk_size = 1`, `SortExec` probes the first 2 chunks (`INLINE_PROBED`) inline
/// before promoting the remaining 3 rows + EOF (4 `Next` calls) to its spawned `ChunkFetcher`.
const ROWS: i64 = 5;
/// Number of child `Next` calls probed inline in `SortExec::fetch_chunks` before promoting
/// to parallel mode (`total_rows = 2 > max_chunk_size = 1`).
const INLINE_PROBED: usize = 2;
/// The busy loop of each `Next`: twice the stall threshold below.
const WORK: Duration = Duration::from_millis(100);

/// An instrumented runtime: the default 1 ms time slice; a stall threshold above OS
/// scheduling noise on a busy CI runner (as the runtime's own stall test), and stalls
/// classified, so that a stall caused by machine load is not taken for the code's.
fn runtime(topology: Topology) -> Runtime {
    Runtime::new(RuntimeConfig {
        topology,
        worker_threads: 2,
        slice: SliceConfig {
            stall_threshold: Duration::from_millis(50),
            classify_stalls: true,
            ..SliceConfig::default()
        },
        ..RuntimeConfig::default()
    })
    .unwrap()
}

/// `SELECT a FROM t ORDER BY a DESC` over the mock child doing `work` in each `Next`, run
/// through the session on `rt`: the sorted rows and the child's counters.
fn run_sort(rt: &Runtime, s: Session, work: MockWork) -> (Session, Vec<i64>, Arc<MockCounters>) {
    let mut s = s;
    s.vars_mut().init_chunk_size = 1;
    s.vars_mut().max_chunk_size = 1;
    let mut stmt = compile(&mut s, "SELECT a FROM t ORDER BY a DESC", 0);
    let (child, counters) = mock_plan_with_work(ROWS, work);
    let key = Expr::Column((*child.schema().columns[0]).clone()).into_ref();
    let mut base = BasePhysicalPlan::default();
    base.children = vec![child];
    stmt.plan = Some(Arc::new(PhysicalSort {
        base,
        by_items: vec![ByItems {
            expr: key,
            desc: true,
        }],
        is_partial_sort: false,
    }));
    let (s, rows) = rt.block_on(async move {
        let mut s = s;
        let mut rs = run_stmt(&mut s, stmt).await.unwrap().expect("rows");
        let mut chk = rs.new_chunk().unwrap();
        let mut rows = Vec::new();
        loop {
            rs.next(&mut s, &mut chk).await.unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            rows.extend((0..chk.num_rows()).map(|i| chk.get_row(i).get_int64(0)));
        }
        rs.close(&mut s).await.unwrap();
        (s, rows)
    });
    assert!(s.is_idle(), "{}", s.state_snapshot());
    (s, rows, counters)
}

/// Runs the statement of [`run_sort`] once without measuring it, so that the measured run of
/// the same statement that follows does not pay for paging its code paths in (see the module
/// documentation).
fn warm_up(rt: &Runtime, s: Session, work: MockWork) -> Session {
    let (s, rows, _) = run_sort(rt, s, work);
    assert_eq!(rows, (0..ROWS).rev().collect::<Vec<_>>());
    s
}

/// The session gives its `ExecPool` to the executors (`ExecCtx.pool`), and the sort starts
/// its tasks there, so the instrumentation of the pool covers them: a long loop with
/// time-sliced checkpoints yields (and does not stall), a long loop without them is reported
/// as a stall, and a blocking call is reported as a `blocked` stall. Without a pool (the
/// session before #363) the same tasks run uninstrumented: the checkpoints never yield and
/// the stall goes unnoticed. In both topologies.
#[test]
fn executor_tasks_run_on_the_session_exec_pool() {
    let with_checkpoints = MockWork::Loop {
        per_next: WORK,
        checkpoints: true,
    };
    let without_checkpoints = MockWork::Loop {
        per_next: WORK,
        checkpoints: false,
    };
    let blocking = MockWork::Block { per_next: WORK };
    // The statements run longer than the slow log threshold, and their hand-built plans (a
    // sort over a mock reader) have no statistics, which the slow log's plan encoding needs:
    // the slow log is off while the test runs (no test of this binary reads it).
    let _global_cfg_guard = super::GLOBAL_OOM_TEST_LOCK.lock();
    struct SlowLogOff;
    impl Drop for SlowLogOff {
        fn drop(&mut self) {
            tidb_base::config::get_global_config()
                .instance
                .enable_slow_log
                .store(true);
        }
    }
    tidb_base::config::get_global_config()
        .instance
        .enable_slow_log
        .store(false);
    let _slow_log_off = SlowLogOff;
    for topology in [Topology::Steal, Topology::NoSteal] {
        let rt = runtime(topology);
        let store = MockStore::new(10);
        let mut s = session(&store);
        s.set_exec_pool(Some(rt.pool().clone()));

        s = warm_up(&rt, s, with_checkpoints);

        // A long loop with checkpoints, in a task on the session's pool: it yields at its
        // checkpoints (many polls per loop), and no poll is the code's stall.
        let check = StallCheck::start();
        let (s2, rows, c) = run_sort(&rt, s, with_checkpoints);
        s = s2;
        assert_eq!(rows, (0..ROWS).rev().collect::<Vec<_>>(), "{topology:?}");
        let nexts = c.nexts.load(SeqCst);
        assert!(nexts > ROWS as usize, "{topology:?}");
        assert_eq!(
            c.instrumented_nexts.load(SeqCst),
            nexts,
            "{topology:?}: every Next of the child ran in a task of the ExecPool"
        );
        assert_eq!(c.work_loops.load(SeqCst), ROWS as usize, "{topology:?}");
        assert!(
            c.work_polls.load(SeqCst) > 5 * ROWS as usize,
            "{topology:?}: the loops yielded only {} times",
            c.work_polls.load(SeqCst) - ROWS as usize
        );
        check.assert_no_code_stalls();

        // The same loop without checkpoints: the loops never yield (the fetcher may even run
        // several of them in one poll, as long as the chunk channel has room), so the polls
        // run past the threshold and are reported as stalls.
        let check = StallCheck::start();
        let (s2, rows, c) = run_sort(&rt, s, without_checkpoints);
        s = s2;
        assert_eq!(rows, (0..ROWS).rev().collect::<Vec<_>>(), "{topology:?}");
        assert_eq!(
            c.instrumented_nexts.load(SeqCst),
            c.nexts.load(SeqCst),
            "{topology:?}"
        );
        assert_eq!(c.work_polls.load(SeqCst), ROWS as usize, "{topology:?}");
        assert!(
            check.stalls() >= 1,
            "{topology:?}: no stall reported for {ROWS} non-yielding loops"
        );

        // A blocking call in each `Next`: the thread sleeps for twice the threshold in one
        // poll, which is reported as the code's stall (`blocked`, which `assert_no_code_stalls`
        // fails on), however busy the machine.
        let check = StallCheck::start();
        let (s2, rows, c) = run_sort(&rt, s, blocking);
        s = s2;
        assert_eq!(rows, (0..ROWS).rev().collect::<Vec<_>>(), "{topology:?}");
        assert_eq!(
            c.instrumented_nexts.load(SeqCst),
            c.nexts.load(SeqCst),
            "{topology:?}"
        );
        assert_eq!(c.work_loops.load(SeqCst), ROWS as usize, "{topology:?}");
        // Only Linux has the per-thread switch counts that tell `blocked` from `off_cpu`.
        let cause = if cfg!(target_os = "linux") {
            StallCause::Blocked
        } else {
            StallCause::OffCpu
        };
        assert!(
            check.stalls_by(cause) >= 1,
            "{topology:?}: no {cause:?} stall reported for {ROWS} blocking calls"
        );

        // Without a pool (the session before #363): the 2 inline probe calls run on the
        // `rt.block_on` connection task (instrumented and checkpoint-yielding), while after
        // promotion the sort's spawned fetcher task goes to the raw tokio runtime outside the
        // ExecPool instrumentation (so the remaining 4 `Next` calls are uninstrumented and
        // never trigger stalls).
        s.set_exec_pool(None);
        s = warm_up(&rt, s, with_checkpoints);
        let check = StallCheck::start();
        let (_, rows, c) = run_sort(&rt, s, with_checkpoints);
        assert_eq!(rows, (0..ROWS).rev().collect::<Vec<_>>(), "{topology:?}");
        assert!(c.nexts.load(SeqCst) > ROWS as usize, "{topology:?}");
        assert_eq!(
            c.instrumented_nexts.load(SeqCst),
            INLINE_PROBED,
            "{topology:?}: only the {INLINE_PROBED} inline probe Next calls on block_on should be instrumented; spawned fetcher Next calls must run uninstrumented"
        );
        assert_eq!(check.stalls(), 0, "{topology:?}");
    }
}
