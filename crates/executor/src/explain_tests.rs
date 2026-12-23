//! Tests of the EXPLAIN ANALYZE executor (D12.12, spec §7): when the target plan's executor is
//! closed, the error joining of the deferred `Close`, the RU stats registered before that
//! `Close`, and the builder creating the runtime stats collection.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use parking_lot::Mutex;
use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_chunk::chunk::Chunk;
use tidb_execdetails::execdetails::RuntimeStatsColl;
use tidb_planner::core::common_plans::{Explain, ExplainRendered};

use crate::adapter::TelemetryInfo;
use crate::adapter::tests::MockSession;
use crate::builder::new_executor_builder;
use crate::exec::ExecCtx;
use crate::executor_required_rows_test::default_ctx;
use crate::explain::ExplainExec;
use crate::glue::{Plan, SessionContext};
use crate::internal::exec::executor::{
    self as exec, BaseExecutorV2, Executor, new_base_executor, new_base_executor_v2,
};
use crate::testutil::mock_plan;

/// The target plan's id (`MockPhysicalPlan::id`).
const TARGET_PLAN_ID: i64 = 7;

/// What the child executor saw.
#[derive(Default)]
struct Probe {
    nexts: AtomicUsize,
    closed: AtomicUsize,
    /// The target plan's runtime stats string when the child was closed.
    root_stats_at_close: Mutex<Option<String>>,
}

/// A child returning `rows` rows (one per `Next`), failing its `Next` / `Close` on request.
struct Child {
    base: BaseExecutorV2,
    rows: i64,
    next_err: bool,
    close_err: bool,
    coll: Arc<RuntimeStatsColl>,
    probe: Arc<Probe>,
}

#[async_trait]
impl Executor for Child {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*test.Child"
    }

    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        let n = self.probe.nexts.fetch_add(1, Ordering::SeqCst) as i64;
        if self.next_err {
            return Err(Error::plain("next failed"));
        }
        req.reset();
        if n < self.rows {
            req.append_int64(0, n);
        }
        Ok(())
    }
    async fn close(&mut self) -> Result<(), Error> {
        self.probe.closed.fetch_add(1, Ordering::SeqCst);
        *self.probe.root_stats_at_close.lock() =
            Some(self.coll.get_root_stats(TARGET_PLAN_ID).string());
        if self.close_err {
            return Err(Error::plain("close failed"));
        }
        Ok(())
    }
}

/// An EXPLAIN ANALYZE executor over a [`Child`], and the context it runs with.
fn explain_exec(
    sctx: &mut MockSession,
    next_err: bool,
    close_err: bool,
) -> (ExplainExec, ExecCtx, Arc<Probe>, Arc<RuntimeStatsColl>) {
    let coll = RuntimeStatsColl::new(None);
    sctx.vars.stmt_ctx_mut().runtime_stats_coll = Some(Arc::clone(&coll));
    let ctx = ExecCtx::new(sctx.vars.stmt_ctx_arc());
    let (target, _) = mock_plan(1);
    let probe = Arc::new(Probe::default());
    let child = Child {
        base: new_base_executor_v2(
            sctx.get_session_vars(),
            &sctx.sql_killer(),
            Some(target.schema().clone()),
            0,
            Vec::new(),
        ),
        rows: 3,
        next_err,
        close_err,
        coll: Arc::clone(&coll),
        probe: Arc::clone(&probe),
    };
    let explain = Explain {
        target_plan: Some(target),
        format: "row".to_owned(),
        analyze: true,
        ..Default::default()
    };
    let base = new_base_executor(
        sctx.get_session_vars(),
        &sctx.sql_killer(),
        None,
        0,
        Vec::new(),
    );
    let e = ExplainExec::new(
        base,
        explain,
        Some(Box::new(child)),
        Ok(ExplainRendered::default()),
    );
    (e, ctx, probe, coll)
}

/// Go `Close` after `Open` without `Next`: the target plan's executor is closed once.
#[tokio::test]
async fn close_without_next_closes_the_target_once() {
    let mut sctx = default_ctx();
    let (mut e, ctx, probe, _) = explain_exec(&mut sctx, false, false);
    exec::open(&ctx, &mut e).await.unwrap();
    exec::close(&mut e).await.unwrap();
    assert_eq!(probe.closed.load(Ordering::SeqCst), 1);
    assert_eq!(probe.nexts.load(Ordering::SeqCst), 0);
}

/// The target plan runs to its end in the first `Next`, is closed there (the deferred
/// `Close`), and not again by `Close`; the RU stats are registered on the target plan before
/// its executor is closed, as `RU:0.00` (resource control is not ported; ruling).
#[tokio::test]
async fn next_runs_the_target_and_closes_it_after_registering_ru() {
    let mut sctx = default_ctx();
    let (mut e, ctx, probe, coll) = explain_exec(&mut sctx, false, false);
    exec::open(&ctx, &mut e).await.unwrap();
    let mut chk = exec::new_first_chunk(&e);
    exec::next(&ctx, &mut e, &mut chk).await.unwrap();
    assert_eq!(chk.num_rows(), 0, "no rows were rendered");
    // 3 rows, one per Next, and the empty chunk that ends the loop.
    assert_eq!(probe.nexts.load(Ordering::SeqCst), 4);
    assert_eq!(probe.closed.load(Ordering::SeqCst), 1);
    assert_eq!(
        probe.root_stats_at_close.lock().as_deref(),
        Some("RU:0.00"),
        "RU registered before the target's Close"
    );
    assert_eq!(coll.get_root_stats(TARGET_PLAN_ID).string(), "RU:0.00");
    exec::close(&mut e).await.unwrap();
    assert_eq!(probe.closed.load(Ordering::SeqCst), 1, "closed once");
}

/// When `ExecCtx.ru_details` carries accumulated RU from storage RPCs, `EXPLAIN ANALYZE`
/// registers those RU totals on the target plan (`RU:x.xx`, block D15.2).
#[tokio::test]
async fn explain_analyze_registers_accumulated_ru_details() {
    let mut sctx = default_ctx();
    let (mut e, mut ctx, probe, coll) = explain_exec(&mut sctx, false, false);
    let ru = Arc::new(tidb_execdetails::clientgo::AtomicRUDetails::default());
    ru.add(tidb_execdetails::clientgo::RUDetails::new_with(
        1.25, 0.5, 0,
    ));
    ctx.ru_details = Some(ru);
    exec::open(&ctx, &mut e).await.unwrap();
    let mut chk = exec::new_first_chunk(&e);
    exec::next(&ctx, &mut e, &mut chk).await.unwrap();
    assert_eq!(
        probe.root_stats_at_close.lock().as_deref(),
        Some("RU:1.75"),
        "accumulated RU registered before the target's Close"
    );
    assert_eq!(coll.get_root_stats(TARGET_PLAN_ID).string(), "RU:1.75");
    exec::close(&mut e).await.unwrap();
}

/// Go joins the errors of `Next` and the deferred `Close` as `err + ", " + err1` (a plain
/// error), and returns the one that happened otherwise. The deferred `Close` runs on each
/// path.
#[tokio::test]
async fn errors_of_next_and_close_are_joined() {
    let mut sctx = default_ctx();
    for (next_err, close_err, want) in [
        (true, false, Some("next failed")),
        (false, true, Some("close failed")),
        (true, true, Some("next failed, close failed")),
        (false, false, None),
    ] {
        let (mut e, ctx, probe, _) = explain_exec(&mut sctx, next_err, close_err);
        exec::open(&ctx, &mut e).await.unwrap();
        let mut chk = exec::new_first_chunk(&e);
        let got = exec::next(&ctx, &mut e, &mut chk).await.err();
        assert_eq!(
            got.as_ref().map(|e| e.to_string()).as_deref(),
            want,
            "{next_err} {close_err}"
        );
        assert_eq!(probe.closed.load(Ordering::SeqCst), 1, "deferred Close ran");
        // Go: executed is set, so Close does not close the target again.
        exec::close(&mut e).await.unwrap();
        assert_eq!(probe.closed.load(Ordering::SeqCst), 1);
        // The RU stats are registered even when the target failed (executed is set).
        assert_eq!(probe.root_stats_at_close.lock().as_deref(), Some("RU:0.00"));
    }
}

/// The EXPLAIN ANALYZE plan of `target`.
fn explain_plan(target: Plan) -> Plan {
    let mut explain = Explain {
        target_plan: Some(target),
        format: "row".to_owned(),
        analyze: true,
        ..Default::default()
    };
    explain.prepare_schema().unwrap();
    Arc::new(explain)
}

/// Go `buildExplain`: with ANALYZE and no runtime stats collection in the statement context
/// (`tidb_enable_collect_execution_info` off), the builder creates one before it builds the
/// target plan, whose executors record into it; it always builds the target plan's executor.
#[tokio::test]
async fn build_explain_creates_the_runtime_stats_coll() {
    let mut sctx = default_ctx();
    assert!(sctx.vars.stmt_ctx().runtime_stats_coll.is_none());
    let (target, counters) = mock_plan(2);
    let plan = explain_plan(target);
    let mut b = new_executor_builder(&sctx, None, Arc::new(TelemetryInfo::default()));
    let mut e = b.build(&mut sctx, Some(&plan)).await.expect("built");
    assert_eq!(counters.built.load(Ordering::SeqCst), 1);
    let coll = sctx
        .vars
        .stmt_ctx()
        .runtime_stats_coll
        .clone()
        .expect("created");
    let ctx = ExecCtx::new(sctx.vars.stmt_ctx_arc());
    e.open(&ctx).await.unwrap();
    let mut chk = exec::new_first_chunk(e.as_ref());
    exec::next(&ctx, e.as_mut(), &mut chk).await.unwrap();
    // The mock plan renders no row (its explain id is `_0`); the target plan ran and its
    // RU stats are in the collection the builder created.
    assert_eq!(chk.num_rows(), 0);
    assert_eq!(coll.get_root_stats(TARGET_PLAN_ID).string(), "RU:0.00");
    assert!(coll.exists_root_stats(TARGET_PLAN_ID));
    assert_eq!(counters.nexts.load(Ordering::SeqCst), 3);
    e.close().await.unwrap();
    assert_eq!(counters.closed.load(Ordering::SeqCst), 1);
}

/// The memory debug mode (both variables set) is a boundary stub: the builder refuses the
/// statement before the target plan is built.
#[tokio::test]
async fn memory_debug_mode_is_a_boundary_stub() {
    let mut sctx = default_ctx();
    sctx.vars.memory_debug_mode_min_heap_in_use = 1 << 30;
    sctx.vars.memory_debug_mode_alarm_ratio = 1;
    let (target, counters) = mock_plan(2);
    let plan = explain_plan(target);
    let mut b = new_executor_builder(&sctx, None, Arc::new(TelemetryInfo::default()));
    assert!(b.build(&mut sctx, Some(&plan)).await.is_none());
    let err = b.err.expect("an error");
    assert_eq!(blocked_by(&err), Some("X"), "{err}");
    assert_eq!(counters.built.load(Ordering::SeqCst), 0);
}
