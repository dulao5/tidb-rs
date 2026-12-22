//! glue: test doubles for the crates above the executors (feature `test-util`): Go's
//! `testutil.MockPhysicalPlan`, a physical plan that builds its own executor, here one that
//! returns the integers `0..rows` in one `BIGINT` column, one row per `Next`. The session's
//! tests (VS1-14) run statements with it while the real executors are not ported.
//!
//! The mock's executor can also do some CPU work in each `Next` ([`MockWork`]), with or
//! without time-sliced checkpoints, and counts whether it ran inside a task of an `ExecPool`:
//! the session's tests of the executors' tasks on the session's pool (N3-A1 §3.1 item 5,
//! §3.6) use it.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::mysql::TypeLonglong;
use tidb_chunk::chunk::Chunk;
use tidb_expression::Column;
use tidb_expression::schema::new_schema;
use tidb_memory::sqlkiller::SqlKiller;
use tidb_planner::physicalop::BasePhysicalPlan;
use tidb_planner::property::StatsInfo;
use tidb_planner::{PhysicalKind, PhysicalPlan, PhysicalPlanRef, Schema};
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::field_type::new_field_type;

use crate::exec::ExecCtx;
use crate::glue::Plan;
use crate::internal::exec::executor::{BaseExecutorV2, Executor, new_base_executor_v2};

/// Global variables for the executors' own `SessionVars` (empty values).
struct NoGlobals;

impl GlobalVarAccessor for NoGlobals {
    // glue: test double
    fn get_global_sys_var(&self, _: &str) -> Result<String, Error> {
        Ok(String::new())
    }
    // glue: test double
    fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
        Ok(())
    }
    // glue: test double
    fn get_tidb_table_value(&self, _: &str) -> Result<String, Error> {
        Ok(String::new())
    }
    // glue: test double
    fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
        Ok(())
    }
}

/// Counts what the mock's executors did.
#[derive(Default, Debug)]
pub struct MockCounters {
    /// Executors built.
    pub built: AtomicUsize,
    /// `Next` calls.
    pub nexts: AtomicUsize,
    /// `Close` calls.
    pub closed: AtomicUsize,
    /// `Next` calls that ran inside a task started through an `ExecPool` (instrumented: its
    /// checkpoints can yield, its stalls are detected; N3-A1 §3.1 item 5, §3.6).
    pub instrumented_nexts: AtomicUsize,
    /// Polls of the [`MockWork`] loops, summed: more polls than loops means a loop yielded
    /// at its checkpoints.
    pub work_polls: AtomicUsize,
    /// [`MockWork`] loops run (one per `Next` that returns a row).
    pub work_loops: AtomicUsize,
}

/// Work the mock's executor does in each `Next` that returns a row.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum MockWork {
    /// None.
    #[default]
    None,
    /// A busy loop of `per_next`, with a time-sliced checkpoint (`CheckpointStride`, the
    /// clock read every 16 iterations; N3-A1 §3.1 item 5) in each iteration when
    /// `checkpoints`, or none at all.
    Loop {
        per_next: Duration,
        checkpoints: bool,
    },
    /// A blocking call of `per_next` (`std::thread::sleep`): what the stall detector must
    /// report as `blocked` (mapping rule M-BLOCK).
    Block { per_next: Duration },
}

/// Go's `testutil.MockPhysicalPlan`: the executor builder returns [`MockPhysicalPlan::get_executor`].
#[derive(Clone)]
pub struct MockPhysicalPlan {
    base: BasePhysicalPlan,
    schema: Schema,
    children: Vec<PhysicalPlanRef>,
    rows: i64,
    /// The kind the plan reports. Only a `TableReader` mock is built into the mock executor;
    /// any other kind reaches the builder's boundary stubs (`Blocked`), as a real plan of
    /// that kind would.
    pub kind: PhysicalKind,
    /// What the executors did.
    pub counters: Arc<MockCounters>,
    /// The work of each `Next` of the executors built from now on.
    pub work: MockWork,
}

/// A plan whose executor returns `0..rows`.
// glue: test double
pub fn mock_plan(rows: i64) -> (Plan, Arc<MockCounters>) {
    mock_plan_of_kind(rows, PhysicalKind::TableReader)
}

/// [`mock_plan`] reporting `kind`.
///
/// The plan carries its `StatsInfo` (an estimate of `rows` rows), as every physical plan the
/// optimizer returns does (Go's `Init(ctx, stats, offset)`). The slow log encodes the plan of
/// a statement over the slow log threshold (`getPlanTree`), which reads each operator's
/// estimated rows (`GetEstRowCountForDisplay` → `StatsCount`); without stats that panics, as
/// Go's nil `StatsInfo()` would (#1050).
// glue: test double
pub fn mock_plan_of_kind(rows: i64, kind: PhysicalKind) -> (Plan, Arc<MockCounters>) {
    let counters = Arc::new(MockCounters::default());
    let col = Arc::new(Column {
        unique_id: 1,
        ret_type: Arc::new(new_field_type(TypeLonglong)),
        ..Column::default()
    });
    let mut base = BasePhysicalPlan::default();
    base.plan.set_stats(Some(Arc::new(StatsInfo {
        row_count: rows as f64,
        ..StatsInfo::default()
    })));
    let plan: Plan = Arc::new(MockPhysicalPlan {
        base,
        schema: new_schema(vec![col]),
        children: Vec::new(),
        rows,
        kind,
        counters: Arc::clone(&counters),
        work: MockWork::None,
    });
    (plan, counters)
}

/// [`mock_plan`] whose executors do `work` in each `Next` that returns a row.
// glue: test double
pub fn mock_plan_with_work(rows: i64, work: MockWork) -> (Plan, Arc<MockCounters>) {
    let (plan, counters) = mock_plan(rows);
    let mut mock = plan
        .as_any()
        .downcast_ref::<MockPhysicalPlan>()
        .expect("mock_plan builds a MockPhysicalPlan")
        .clone();
    mock.work = work;
    (Arc::new(mock), counters)
}

/// [`mock_plan`] whose single output column is `col` (a join needs distinct columns on its
/// two sides).
// glue: test double
pub fn mock_plan_with_column(rows: i64, col: Arc<Column>) -> (Plan, Arc<MockCounters>) {
    let (plan, counters) = mock_plan(rows);
    let mut mock = plan
        .as_any()
        .downcast_ref::<MockPhysicalPlan>()
        .expect("mock_plan builds a MockPhysicalPlan")
        .clone();
    mock.schema = new_schema(vec![col]);
    (Arc::new(mock), counters)
}

impl MockPhysicalPlan {
    /// `GetExecutor`.
    // glue: test double (Go testutil.MockPhysicalPlan.GetExecutor)
    pub fn get_executor(&self) -> Box<dyn Executor> {
        self.counters.built.fetch_add(1, Ordering::SeqCst);
        let vars = SessionVars::new(Box::new(NoGlobals));
        Box::new(Rows {
            base: new_base_executor_v2(
                &vars,
                &SqlKiller::new(),
                Some(self.schema.clone()),
                7,
                Vec::new(),
            ),
            next: 0,
            n: self.rows,
            counters: Arc::clone(&self.counters),
            work: self.work,
        })
    }
}

impl PhysicalPlan for MockPhysicalPlan {
    // glue: test double
    fn kind(&self) -> PhysicalKind {
        self.kind
    }
    // glue: test double
    fn id(&self) -> i32 {
        7
    }
    // glue: test double
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    // glue: test double
    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }
    // glue: test double
    fn schema(&self) -> &Schema {
        &self.schema
    }
    // glue: test double
    fn set_schema(&mut self, schema: Schema) {
        self.schema = schema;
    }
    // glue: test double
    fn children(&self) -> &[PhysicalPlanRef] {
        &self.children
    }
    // glue: test double
    fn children_mut(&mut self) -> &mut Vec<PhysicalPlanRef> {
        &mut self.children
    }
    // glue: test double
    fn as_dyn(&self) -> &dyn PhysicalPlan {
        self
    }
    // glue: test double
    fn base_physical(&self) -> &BasePhysicalPlan {
        &self.base
    }
    // glue: test double
    fn base_physical_mut(&mut self) -> &mut BasePhysicalPlan {
        &mut self.base
    }
    // glue: test double
    fn clone_node(&self) -> PhysicalPlanRef {
        Arc::new(self.clone())
    }
}

/// Returns `0..n`, one row per `Next`.
struct Rows {
    base: BaseExecutorV2,
    next: i64,
    n: i64,
    counters: Arc<MockCounters>,
    work: MockWork,
}

/// A busy loop of `per_next`, with a time-sliced checkpoint in each iteration when
/// `checkpoints` (the hook is `()`: only the time slice).
// glue: test double
async fn busy_loop(per_next: Duration, checkpoints: bool) {
    let mut stride = tidb_runtime::CheckpointStride::new(16);
    let hook = crate::exec::ExecCtx::new(Arc::new(tidb_sessionctx::stmtctx::new_stmt_ctx()));
    let until = Instant::now() + per_next;
    while Instant::now() < until {
        std::hint::spin_loop();
        if checkpoints {
            let _ = stride.checkpoint(&hook).await;
        }
    }
}

/// A blocking call inside an async `Next`, on purpose: the session's tests check that the
/// stall detector reports it (a blocking call on a runtime thread, mapping rule M-BLOCK).
// glue: test double
#[expect(
    clippy::disallowed_methods,
    reason = "test double: a deliberate blocking call that the stall detector must report"
)]
fn blocking_call(d: Duration) {
    std::thread::sleep(d);
}

/// Counts the polls of the future it wraps.
struct PollCount<F> {
    inner: Pin<Box<F>>,
    polls: usize,
}

impl<F: Future> Future for PollCount<F> {
    type Output = usize;

    // glue: test double
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<usize> {
        self.polls += 1;
        match self.inner.as_mut().poll(cx) {
            Poll::Ready(_) => Poll::Ready(self.polls),
            Poll::Pending => Poll::Pending,
        }
    }
}

#[async_trait]
impl Executor for Rows {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*test.Rows"
    }

    // glue: test double
    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }
    // glue: test double
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }
    // glue: test double
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        self.counters.nexts.fetch_add(1, Ordering::SeqCst);
        if tidb_runtime::slice::task_cpu_time().is_some() {
            self.counters
                .instrumented_nexts
                .fetch_add(1, Ordering::SeqCst);
        }
        req.reset();
        if self.next < self.n {
            if let MockWork::Loop {
                per_next,
                checkpoints,
            } = self.work
            {
                let polls = PollCount {
                    inner: Box::pin(busy_loop(per_next, checkpoints)),
                    polls: 0,
                }
                .await;
                self.counters.work_polls.fetch_add(polls, Ordering::SeqCst);
                self.counters.work_loops.fetch_add(1, Ordering::SeqCst);
            }
            if let MockWork::Block { per_next } = self.work {
                blocking_call(per_next);
                self.counters.work_loops.fetch_add(1, Ordering::SeqCst);
            }
            req.append_int64(0, self.next);
        }
        self.next += 1;
        Ok(())
    }
    // glue: test double
    async fn close(&mut self) -> Result<(), Error> {
        self.counters.closed.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/// Private lock serializing tests that mutate process-wide spill/disk globals
/// (`EnableTmpStorageOnOOM`, `GLOBAL_DISK_USAGE_TRACKER`) against tests that rely on their
/// default values (`EnableTmpStorageOnOOM == true`, unlimited global disk quota).
///
/// Kept private to `testutil` so callers must go through [`SpillGlobalsFixture`] or the RAII
/// mutator guards rather than ad-hoc raw lock calls.
#[cfg(test)]
static SPILL_GLOBALS_LOCK: tokio::sync::RwLock<()> = tokio::sync::RwLock::const_new(());

/// Marker trait proving that the holder owns a lock on [`SPILL_GLOBALS_LOCK`] (either a shared
/// read lock via [`SpillGlobalsFixture`] or an exclusive write lock via [`TmpStorageOomOffGuard`]
/// / [`GlobalDiskQuotaGuard`]).
///
/// Shared spill test-context constructors accept `&impl SpillGlobalsAccess` (or embed
/// [`SpillGlobalsFixture`] directly) so new spill tests cannot accidentally omit isolation and
/// write-guard tests cannot deadlock by re-acquiring the read lock.
#[cfg(test)]
pub(crate) trait SpillGlobalsAccess {}

/// Shared read fixture for spill tests that rely on default process-wide spill/disk settings
/// (`EnableTmpStorageOnOOM == true` and unlimited `GLOBAL_DISK_USAGE_TRACKER`).
///
/// Multiple readers run concurrently; mutator guards ([`TmpStorageOomOffGuard`],
/// [`GlobalDiskQuotaGuard`]) wait until all active [`SpillGlobalsFixture`]s drop.
#[cfg(test)]
pub(crate) struct SpillGlobalsFixture {
    _guard: tokio::sync::RwLockReadGuard<'static, ()>,
}

#[cfg(test)]
impl SpillGlobalsFixture {
    pub(crate) async fn acquire() -> Self {
        Self {
            _guard: SPILL_GLOBALS_LOCK.read().await,
        }
    }

    pub(crate) fn acquire_blocking() -> Self {
        Self {
            _guard: SPILL_GLOBALS_LOCK.blocking_read(),
        }
    }
}

#[cfg(test)]
impl SpillGlobalsAccess for SpillGlobalsFixture {}

/// RAII guard that holds the exclusive write lock on [`SPILL_GLOBALS_LOCK`] while
/// `EnableTmpStorageOnOOM` is forced to `false`, restoring the previous value on drop (including
/// unwind) before releasing the lock.
#[cfg(test)]
pub(crate) struct TmpStorageOomOffGuard {
    prev: bool,
    _guard: tokio::sync::RwLockWriteGuard<'static, ()>,
}

#[cfg(test)]
impl TmpStorageOomOffGuard {
    pub(crate) async fn acquire() -> Self {
        let guard = SPILL_GLOBALS_LOCK.write().await;
        let prev = tidb_sessionctx::variable::tidb_vars::EnableTmpStorageOnOOM
            .swap(false, Ordering::SeqCst);
        Self {
            prev,
            _guard: guard,
        }
    }
}

#[cfg(test)]
impl SpillGlobalsAccess for TmpStorageOomOffGuard {}

#[cfg(test)]
impl Drop for TmpStorageOomOffGuard {
    fn drop(&mut self) {
        tidb_sessionctx::variable::tidb_vars::EnableTmpStorageOnOOM
            .store(self.prev, Ordering::SeqCst);
    }
}

/// RAII guard that holds the exclusive write lock on [`SPILL_GLOBALS_LOCK`] while
/// `GLOBAL_DISK_USAGE_TRACKER`'s bytes limit is overridden, restoring the previous limit on drop
/// (including unwind) before releasing the lock.
#[cfg(test)]
pub(crate) struct GlobalDiskQuotaGuard {
    prev_limit: i64,
    _guard: tokio::sync::RwLockWriteGuard<'static, ()>,
}

#[cfg(test)]
impl GlobalDiskQuotaGuard {
    pub(crate) fn acquire_blocking(limit: i64) -> Self {
        let guard = SPILL_GLOBALS_LOCK.blocking_write();
        Self::install(guard, limit)
    }

    #[allow(dead_code)]
    pub(crate) async fn acquire(limit: i64) -> Self {
        let guard = SPILL_GLOBALS_LOCK.write().await;
        Self::install(guard, limit)
    }

    fn install(guard: tokio::sync::RwLockWriteGuard<'static, ()>, limit: i64) -> Self {
        let prev_limit = crate::select::GLOBAL_DISK_USAGE_TRACKER.get_bytes_limit();
        crate::select::GLOBAL_DISK_USAGE_TRACKER.set_bytes_limit(limit);
        Self {
            prev_limit,
            _guard: guard,
        }
    }
}

#[cfg(test)]
impl SpillGlobalsAccess for GlobalDiskQuotaGuard {}

#[cfg(test)]
impl Drop for GlobalDiskQuotaGuard {
    fn drop(&mut self) {
        crate::select::GLOBAL_DISK_USAGE_TRACKER.set_bytes_limit(self.prev_limit);
    }
}

/// Private lock serializing tests that mutate process-wide observability/logging/config globals
/// (`tidb_log` level/sinks, `tidb_base::config` global config, `StmtSummaryByDigestMap`,
/// `QueryLogMaxLen`) against tests that read them (e.g., `ExecStmt::finish_execute_stmt`,
/// `log_slow_query`, `summary_stmt`, `format_sql`, stmt-summary retrievers).
///
/// Kept private to `testutil` so all mutators restore state on drop under the exclusive write
/// lock and readers share the read lock concurrently.
#[cfg(test)]
static OBSERVE_GLOBALS_LOCK: tokio::sync::RwLock<()> = tokio::sync::RwLock::const_new(());

/// Shared read fixture for tests that read process-wide observability/logging/config globals.
#[cfg(test)]
pub(crate) struct ObserveGlobalsFixture {
    _guard: tokio::sync::RwLockReadGuard<'static, ()>,
}

#[cfg(test)]
impl ObserveGlobalsFixture {
    pub(crate) async fn acquire() -> Self {
        Self {
            _guard: OBSERVE_GLOBALS_LOCK.read().await,
        }
    }

    pub(crate) fn acquire_blocking() -> Self {
        Self {
            _guard: OBSERVE_GLOBALS_LOCK.blocking_read(),
        }
    }
}

/// Test fixture wrapping [`crate::adapter::ExecStmt`] with an [`ObserveGlobalsFixture`] read
/// guard so `exec` / `point_get` / `finish_execute_stmt` / `close_record_set` cannot race with
/// concurrent tests that toggle global logger level, slow-log / stmt-summary config, or
/// `QueryLogMaxLen`.
#[cfg(test)]
pub(crate) struct TestExecStmt {
    pub(crate) stmt: crate::adapter::ExecStmt,
    _obs: ObserveGlobalsFixture,
}

#[cfg(test)]
impl TestExecStmt {
    pub(crate) async fn new(
        sql: String,
        plan: Option<Plan>,
        is: Option<crate::glue::InfoSchemaRef>,
    ) -> Self {
        let obs = ObserveGlobalsFixture::acquire().await;
        Self {
            stmt: crate::adapter::ExecStmt::new(sql, plan, is),
            _obs: obs,
        }
    }

    pub(crate) fn new_blocking(
        sql: String,
        plan: Option<Plan>,
        is: Option<crate::glue::InfoSchemaRef>,
    ) -> Self {
        let obs = ObserveGlobalsFixture::acquire_blocking();
        Self {
            stmt: crate::adapter::ExecStmt::new(sql, plan, is),
            _obs: obs,
        }
    }
}

#[cfg(test)]
impl std::ops::Deref for TestExecStmt {
    type Target = crate::adapter::ExecStmt;

    fn deref(&self) -> &Self::Target {
        &self.stmt
    }
}

#[cfg(test)]
impl std::ops::DerefMut for TestExecStmt {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.stmt
    }
}

/// RAII guard that holds the exclusive write lock on [`OBSERVE_GLOBALS_LOCK`] while installing a
/// process-wide `tidb_log` `MemorySink` at `level` (with an in-memory slow-query sink so tests
/// never create a stray `tidb-slow.log` file on disk). Restores the previous global log level on
/// drop (including unwind) before releasing the lock.
#[cfg(test)]
pub(crate) struct ProcessLoggerGuard {
    sink: Arc<tidb_log::sink::MemorySink>,
    prev_level: tidb_base::structured_log::LogLevel,
    _guard: tokio::sync::RwLockWriteGuard<'static, ()>,
}

#[cfg(test)]
impl ProcessLoggerGuard {
    pub(crate) async fn install(level: &str) -> Self {
        let guard = OBSERVE_GLOBALS_LOCK.write().await;
        let prev_level = tidb_log::get_level();
        let sink = tidb_log::sink::MemorySink::new();
        let slow_sink = tidb_log::sink::MemorySink::new();
        let cfg = tidb_base::config::LogConfig {
            level: level.to_owned(),
            format: "text".to_owned(),
            disable_timestamp: false,
            disable_error_verbose: true,
            ..tidb_base::config::LogConfig::default()
        };
        tidb_log::init_logger_with_slow_query_sink(
            &cfg,
            "",
            Arc::clone(&sink) as _,
            slow_sink as _,
        )
        .unwrap();
        Self {
            sink,
            prev_level,
            _guard: guard,
        }
    }

    pub(crate) fn sink(&self) -> &Arc<tidb_log::sink::MemorySink> {
        &self.sink
    }
}

#[cfg(test)]
impl Drop for ProcessLoggerGuard {
    fn drop(&mut self) {
        let _ = tidb_log::set_level_enum(self.prev_level);
    }
}

/// RAII guard that holds the exclusive write lock on [`OBSERVE_GLOBALS_LOCK`] while mutating
/// `tidb_base::config` global configuration, restoring the full previous snapshot on drop
/// (including unwind) before releasing the lock.
#[cfg(test)]
pub(crate) struct GlobalConfigGuard {
    prev: tidb_base::config::Config,
    _guard: tokio::sync::RwLockWriteGuard<'static, ()>,
}

#[cfg(test)]
impl GlobalConfigGuard {
    pub(crate) fn update_blocking(f: impl FnOnce(&mut tidb_base::config::Config)) -> Self {
        let guard = OBSERVE_GLOBALS_LOCK.blocking_write();
        Self::install(guard, f)
    }

    #[allow(dead_code)]
    pub(crate) async fn update(f: impl FnOnce(&mut tidb_base::config::Config)) -> Self {
        let guard = OBSERVE_GLOBALS_LOCK.write().await;
        Self::install(guard, f)
    }

    fn install(
        guard: tokio::sync::RwLockWriteGuard<'static, ()>,
        f: impl FnOnce(&mut tidb_base::config::Config),
    ) -> Self {
        let prev = (**tidb_base::config::get_global_config()).clone();
        tidb_base::config::update_global(f);
        Self {
            prev,
            _guard: guard,
        }
    }
}

#[cfg(test)]
impl Drop for GlobalConfigGuard {
    fn drop(&mut self) {
        let prev = self.prev.clone();
        tidb_base::config::update_global(|c| *c = prev);
    }
}

/// RAII guard that holds the exclusive write lock on [`OBSERVE_GLOBALS_LOCK`] while mutating the
/// process-wide `StmtSummaryByDigestMap` (clearing and optionally lowering `max_stmt_count`),
/// restoring the default capacity (`3000`) and clearing the map on drop (including unwind) before
/// releasing the lock.
#[cfg(test)]
pub(crate) struct StmtSummaryMapGuard {
    _guard: tokio::sync::RwLockWriteGuard<'static, ()>,
}

#[cfg(test)]
impl StmtSummaryMapGuard {
    const DEFAULT_MAX_STMT_COUNT: u32 = 3000;

    pub(crate) fn acquire_blocking() -> Self {
        let guard = OBSERVE_GLOBALS_LOCK.blocking_write();
        tidb_observe::stmtsummary::StmtSummaryByDigestMap.clear();
        Self { _guard: guard }
    }

    #[allow(dead_code)]
    pub(crate) async fn acquire() -> Self {
        let guard = OBSERVE_GLOBALS_LOCK.write().await;
        tidb_observe::stmtsummary::StmtSummaryByDigestMap.clear();
        Self { _guard: guard }
    }

    pub(crate) fn set_max_stmt_count(&self, count: u32) -> Result<(), Error> {
        tidb_observe::stmtsummary::StmtSummaryByDigestMap.set_max_stmt_count(count)
    }
}

#[cfg(test)]
impl Drop for StmtSummaryMapGuard {
    fn drop(&mut self) {
        let _ = tidb_observe::stmtsummary::StmtSummaryByDigestMap
            .set_max_stmt_count(Self::DEFAULT_MAX_STMT_COUNT);
        tidb_observe::stmtsummary::StmtSummaryByDigestMap.clear();
    }
}

/// RAII guard that holds the exclusive write lock on [`OBSERVE_GLOBALS_LOCK`] while mutating the
/// process-wide `QueryLogMaxLen` atomic, restoring its previous value on drop (including unwind)
/// before releasing the lock.
#[cfg(test)]
pub(crate) struct QueryLogMaxLenGuard {
    prev: i32,
    _guard: tokio::sync::RwLockWriteGuard<'static, ()>,
}

#[cfg(test)]
impl QueryLogMaxLenGuard {
    pub(crate) fn acquire_blocking(value: i32) -> Self {
        let guard = OBSERVE_GLOBALS_LOCK.blocking_write();
        let prev =
            tidb_sessionctx::variable::tidb_vars::QueryLogMaxLen.swap(value, Ordering::SeqCst);
        Self {
            prev,
            _guard: guard,
        }
    }

    pub(crate) fn set(&self, value: i32) {
        tidb_sessionctx::variable::tidb_vars::QueryLogMaxLen.store(value, Ordering::SeqCst);
    }
}

#[cfg(test)]
impl Drop for QueryLogMaxLenGuard {
    fn drop(&mut self) {
        tidb_sessionctx::variable::tidb_vars::QueryLogMaxLen.store(self.prev, Ordering::SeqCst);
    }
}

#[cfg(test)]
mod global_test_fixtures_tests {
    use super::*;

    #[tokio::test]
    async fn tmp_storage_oom_off_guard_restores_flag_and_blocks_readers() {
        let guard = TmpStorageOomOffGuard::acquire().await;
        assert!(
            !tidb_sessionctx::variable::tidb_vars::EnableTmpStorageOnOOM.load(Ordering::SeqCst)
        );
        assert!(
            SPILL_GLOBALS_LOCK.try_read().is_err(),
            "exclusive write guard must block SpillGlobalsFixture readers"
        );
        drop(guard);
        let t1 = tokio::spawn(async {
            let _r = SpillGlobalsFixture::acquire().await;
            assert!(
                tidb_sessionctx::variable::tidb_vars::EnableTmpStorageOnOOM.load(Ordering::SeqCst)
            );
        });
        let t2 = tokio::spawn(async {
            let _r = SpillGlobalsFixture::acquire().await;
            assert!(
                tidb_sessionctx::variable::tidb_vars::EnableTmpStorageOnOOM.load(Ordering::SeqCst)
            );
        });
        t1.await.unwrap();
        t2.await.unwrap();
    }

    #[test]
    fn global_disk_quota_guard_restores_limit_on_unwind() {
        let before = {
            let _r = SpillGlobalsFixture::acquire_blocking();
            crate::select::GLOBAL_DISK_USAGE_TRACKER.get_bytes_limit()
        };
        let res = std::panic::catch_unwind(|| {
            let _guard = GlobalDiskQuotaGuard::acquire_blocking(512);
            assert_eq!(
                crate::select::GLOBAL_DISK_USAGE_TRACKER.get_bytes_limit(),
                512
            );
            assert!(SPILL_GLOBALS_LOCK.try_read().is_err());
            panic!("simulated test failure");
        });
        assert!(res.is_err());
        let _r = SpillGlobalsFixture::acquire_blocking();
        assert_eq!(
            crate::select::GLOBAL_DISK_USAGE_TRACKER.get_bytes_limit(),
            before
        );
    }

    #[tokio::test]
    async fn process_logger_guard_restores_level_and_blocks_observe_readers() {
        let before = {
            let _r = ObserveGlobalsFixture::acquire().await;
            tidb_log::get_level()
        };
        let guard = ProcessLoggerGuard::install("debug").await;
        assert_eq!(
            tidb_log::get_level(),
            tidb_base::structured_log::LogLevel::Debug
        );
        assert!(
            OBSERVE_GLOBALS_LOCK.try_read().is_err(),
            "ProcessLoggerGuard must block ObserveGlobalsFixture / TestExecStmt readers"
        );
        drop(guard);
        let _r = ObserveGlobalsFixture::acquire().await;
        assert_eq!(tidb_log::get_level(), before);
    }

    #[test]
    fn global_config_and_query_log_max_len_guards_restore_on_unwind() {
        let (before_persistent, before_max_len) = {
            let _r = ObserveGlobalsFixture::acquire_blocking();
            (
                tidb_base::config::get_global_config()
                    .instance
                    .stmt_summary_enable_persistent,
                tidb_sessionctx::variable::tidb_vars::QueryLogMaxLen.load(Ordering::SeqCst),
            )
        };
        let res = std::panic::catch_unwind(|| {
            let _cfg = GlobalConfigGuard::update_blocking(|c| {
                c.instance.stmt_summary_enable_persistent = !before_persistent;
            });
            assert_eq!(
                tidb_base::config::get_global_config()
                    .instance
                    .stmt_summary_enable_persistent,
                !before_persistent
            );
            panic!("simulated config test panic");
        });
        assert!(res.is_err());

        let res = std::panic::catch_unwind(|| {
            let max_len = QueryLogMaxLenGuard::acquire_blocking(6);
            assert_eq!(
                tidb_sessionctx::variable::tidb_vars::QueryLogMaxLen.load(Ordering::SeqCst),
                6
            );
            max_len.set(0);
            assert_eq!(
                tidb_sessionctx::variable::tidb_vars::QueryLogMaxLen.load(Ordering::SeqCst),
                0
            );
            panic!("simulated QueryLogMaxLen test panic");
        });
        assert!(res.is_err());

        let _r = ObserveGlobalsFixture::acquire_blocking();
        assert_eq!(
            tidb_base::config::get_global_config()
                .instance
                .stmt_summary_enable_persistent,
            before_persistent
        );
        assert_eq!(
            tidb_sessionctx::variable::tidb_vars::QueryLogMaxLen.load(Ordering::SeqCst),
            before_max_len
        );
    }
}
