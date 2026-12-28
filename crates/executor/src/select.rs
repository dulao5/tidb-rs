//! go-file: pkg/executor/select.go
//!
//! `ResetContextOfStmt` and `isWeakConsistencyRead` (block D12.2), ported ahead of VS1-35
//! by VS1-14: the session calls them before `Compile` (spec `specs/D05.3-session/spec.md`
//! §2.4). The executors of the file come with VS1-35.
//!
//! Not ported here, each the business of another block (spec §2.4): the ANALYZE tracker
//! (ANALYZE is delegated to Go TiDB), the SQL digest of an `EXECUTE`'s statement (not
//! computed, `parser.NormalizeDigest`), Top SQL and pprof labels (D14.2), the index usage collector (D11.2), the CTE / union-scan maps (their
//! executors are not ported: nothing to clear), and the plan cache switches (D13.1). Statements outside the
//! Rust AST (`Stmt::Unported`: INSERT, UPDATE, DELETE, EXPLAIN, ...) are a boundary stub
//! (D02.2).

// Constants keep their Go names (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::sync::atomic::Ordering;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant, SystemTime};

use async_trait::async_trait;
use tidb_base::dbterror::exeerrors::{ErrMaxExecTimeExceeded, ErrSubqueryMoreThan1Row};
use tidb_chunk::chunk::{self, Chunk};
use tidb_chunk::chunk_util::ColumnSwapHelper;
use tidb_expression::ExprRef;
use tidb_expression::chunk_executor::{vectorizable, vectorized_filter};
use tidb_expression::eval::RpnState;
use tidb_expression::expression::{EvalState, eval_bool};
use tidb_kv::kv::Snapshot;
use tidb_memory::action::{ActionOnExceed, ActionRef, BaseOOMAction, DefPanicPriority};
use tidb_memory::tracker::{
    LabelForGlobalAnalyzeMemory, LabelForGlobalMemory, LabelForGlobalStorage, Tracker, new_tracker,
};
use tidb_sessionctx::exprctx::EvalContextRef;

use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_base::mysql::{NoPriority, PriorityEnum, SQLMode, ServerStatusCursorExists};
use tidb_execdetails::execdetails::RuntimeStatsColl;
use tidb_memory::tracker::LabelForSQLText;
use tidb_parser::ast;
use tidb_planner::core::plan_cache_utils::get_prepared_stmt;
use tidb_sessionctx::errctx;
use tidb_sessionctx::stmtctx::{StatementContext, allocate_task_id};
use tidb_sessionctx::variable::session::SessionVars;

use crate::exec::ExecCtx;
use crate::glue::SessionContext;
use crate::internal::exec::executor::{self as exec, BaseExecutor, BaseExecutorV2, Executor};

/// Starts the executor backend components (Go `executor.Start`, `pkg/executor/select.go:155`).
///
/// Delegates to `pd_helper_start`; Rust's `ApproximateTableCountCache` evicts expired entries
/// lazily on lookup/insert, so no background eviction goroutine is started.
// go: Start L2 (delegates to pd_helper_start; lazy TTL eviction on read needs no background goroutine)
pub fn start() {
    crate::infoschema_reader::pd_helper_start();
}

/// Stops the executor backend components (Go `executor.Stop`, `pkg/executor/select.go:160`).
///
/// Delegates to `pd_helper_stop`; Rust's `ApproximateTableCountCache` evicts expired entries
/// lazily on lookup/insert, so no background eviction goroutine needs stopping.
// go: Stop L2 (delegates to pd_helper_stop; lazy TTL eviction on read needs no background goroutine)
pub fn stop() {
    crate::infoschema_reader::pd_helper_stop();
}

// Panic messages of the global trackers' action (Go `const` block of select.go).
/// globalPanicStorageExceed represents the panic message when out of storage quota.
const globalPanicStorageExceed: &str = "Out Of Quota For Local Temporary Space!";
/// globalPanicMemoryExceed represents the panic message when out of memory limit.
const globalPanicMemoryExceed: &str = "Out Of Global Memory Limit!";
/// globalPanicAnalyzeMemoryExceed represents the panic message when out of analyze memory limit.
const globalPanicAnalyzeMemoryExceed: &str = "Out Of Global Analyze Memory Limit!";

/// globalPanicOnExceed panics when GlobalDisTracker storage usage exceeds storage quota.
#[derive(Default)]
pub struct GlobalPanicOnExceed {
    base: BaseOOMAction,
    /// For synchronization.
    mutex: parking_lot::Mutex<()>,
}

/// GlobalDiskUsageTracker is the ancestor of all the Executors' disk tracker (`pkg/executor/select.go:95,137-138`).
///
/// Shares the process-wide `tidb_memory::tracker::GlobalDiskUsageTracker` instance (also read by
/// `INFORMATION_SCHEMA.MEMORY_USAGE.DISK_USAGE`) and installs [`GlobalPanicOnExceed`] on first access.
// glue: Go GlobalDiskUsageTracker package var + init() wiring
pub static GLOBAL_DISK_USAGE_TRACKER: LazyLock<Arc<Tracker>> = LazyLock::new(|| {
    let tracker = Arc::clone(&tidb_memory::tracker::GlobalDiskUsageTracker);
    let action: ActionRef = Arc::new(GlobalPanicOnExceed::default());
    tracker.set_action_on_exceed(Some(action));
    tracker
});

impl ActionOnExceed for GlobalPanicOnExceed {
    /// Action panics when storage usage exceeds storage quota.
    ///
    /// Go's `panic(msg)` is the error its recovery (`util.GetRecoverError`) makes of it: the
    /// message as a plain error (M-PANIC, as `PanicOnExceed.Action` of the memory crate).
    // go: globalPanicOnExceed.Action L1 [M-PANIC, M-LOCK]
    fn action(&self, t: &Arc<Tracker>) -> Result<(), Error> {
        let _guard = self.mutex.lock();
        let msg = match t.label() {
            LabelForGlobalStorage => globalPanicStorageExceed,
            LabelForGlobalMemory => globalPanicMemoryExceed,
            LabelForGlobalAnalyzeMemory => globalPanicAnalyzeMemoryExceed,
            _ => "Out of Unknown Resource Quota!",
        };
        // TODO(hawkingrei): should return error instead.
        Err(Error::plain(msg))
    }
    // glue: Go embeds BaseOOMAction; forwarded to its SetFallback
    fn set_fallback(&self, a: Option<ActionRef>) {
        self.base.set_fallback(a)
    }
    // glue: Go embeds BaseOOMAction; forwarded to its GetFallback
    fn get_fallback(&self) -> Option<ActionRef> {
        self.base.get_fallback()
    }
    /// GetPriority get the priority of the Action
    // go: globalPanicOnExceed.GetPriority L1
    fn get_priority(&self) -> i64 {
        DefPanicPriority
    }
    // glue: Go embeds BaseOOMAction; forwarded to its SetFinished
    fn set_finished(&self) {
        self.base.set_finished()
    }
    // glue: Go embeds BaseOOMAction; forwarded to its IsFinished
    fn is_finished(&self) -> bool {
        self.base.is_finished()
    }
}

/// checkMaxExecutionTimeExceeded validates whether the current statement already hit the
/// max_execution_time limit. Centralized here so different executors share the same behaviour.
///
/// Go reads the session (`sctx`, which may be nil) and its process info
/// (`sctx.ShowProcess()`); the executors do not hold the session (N2), so the caller passes
/// the session variables and the process info's start time (`None`: no process info, or a
/// zero time). Its callers are the locking reads (`SELECT ... FOR UPDATE`, the write path X),
/// none of which is ported yet.
// go: checkMaxExecutionTimeExceeded L2 (the session variables and the process start time are passed in: executors do not hold the session, N2)
pub fn check_max_execution_time_exceeded(
    sess_vars: Option<&SessionVars>,
    process_time: Option<SystemTime>,
) -> Result<(), Error> {
    let Some(sess_vars) = sess_vars else {
        return Ok(());
    };

    if !sess_vars.stmt_ctx().in_select_stmt {
        return Ok(());
    }

    let max_exec_time_ms = sess_vars.get_max_execution_time();
    if max_exec_time_ms == 0 {
        return Ok(());
    }

    let Some(process_time) = process_time else {
        return Ok(());
    };

    // time.Since: a start time in the future gives a negative duration (never exceeded).
    let elapsed = SystemTime::now()
        .duration_since(process_time)
        .unwrap_or(Duration::ZERO);
    if elapsed >= Duration::from_millis(max_exec_time_ms) {
        return Err(ErrMaxExecTimeExceeded.gen_with_stack_by_args(Vec::new()));
    }

    Ok(())
}

/// LimitExec represents limit executor
/// It ignores 'Offset' rows from src, then returns 'Count' rows at maximum.
pub struct LimitExec {
    pub(crate) base: BaseExecutor,

    pub(crate) begin: u64,
    pub(crate) end: u64,
    pub(crate) cursor: u64,

    /// meetFirstBatch represents whether we have met the first valid Chunk from child.
    pub(crate) meet_first_batch: bool,

    /// Go's `nil` (before `Open`, after `Close`) is `None`.
    pub(crate) child_result: Option<Chunk>,

    /// columnIdxsUsedByChild keep column indexes of child executor used for inline projection
    pub(crate) column_idxs_used_by_child: Option<Vec<usize>>,
    pub(crate) column_swap_helper: Option<ColumnSwapHelper>,
    /// Captured `TRACE` span handle from `Open` for slow `Close > 1ms` (`limitExec.Close`).
    pub(crate) trace_span: Option<tidb_execdetails::tracing::util::SpanHandle>,
}

#[async_trait]
impl Executor for LimitExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.LimitExec"
    }

    // glue: M-SELF
    fn base(&self) -> &BaseExecutorV2 {
        &self.base.base
    }
    // glue: M-SELF
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base.base
    }

    /// Next implements the Executor Next interface.
    ///
    /// The child's chunk is taken out of the executor while `Next` runs, so that
    /// `adjustRequiredRows` (a method of the executor) can be given it; it is put back
    /// whatever `Next` returns.
    // go: LimitExec.Next L1
    async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if self.cursor >= self.end {
            return Ok(());
        }
        let mut child_result = self
            .child_result
            .take()
            .expect("LimitExec.Next before Open or after Close (Go: nil chunk)");
        let r = self.next_with(ctx, req, &mut child_result).await;
        self.child_result = Some(child_result);
        r
    }

    /// Open implements the Executor Open interface.
    // go: LimitExec.Open L1
    async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        self.trace_span = ctx.trace_span.clone();
        self.base.base.open(ctx).await?;
        self.child_result = Some(exec::try_new_cache_chunk(
            self.base.base.meta.children(0).as_ref(),
        ));
        self.cursor = 0;
        self.meet_first_batch = self.begin == 0;
        Ok(())
    }

    /// Close implements the Executor Close interface.
    // go: LimitExec.Close L1
    async fn close(&mut self) -> Result<(), Error> {
        let start = Instant::now();
        let start_sys = std::time::SystemTime::now();

        self.child_result = None;
        let err = self.base.base.close().await;

        let elapsed = start.elapsed();
        if elapsed > Duration::from_millis(1) {
            tidb_base::log_info!(
                "limit executor close takes a long time",
                "elapsed" => elapsed,
            );
            if let Some(span) = self.trace_span.take() {
                let child = span.start_child_at("limitExec.Close", start_sys);
                child.finish();
            }
        } else {
            self.trace_span = None;
        }
        err
    }
}

impl LimitExec {
    /// The body of `Next` after its first check, with the child's chunk (see `Next`).
    // go-part: LimitExec.Next
    async fn next_with(
        &mut self,
        ctx: &ExecCtx,
        req: &mut Chunk,
        child_result: &mut Chunk,
    ) -> Result<(), Error> {
        let max_chunk_size = self.max_chunk_size().max(0) as usize;
        while !self.meet_first_batch {
            // transfer req's requiredRows to childResult and then adjust it in childResult
            child_result.set_required_rows(req.required_rows() as isize, max_chunk_size);
            self.adjust_required_rows(child_result);
            exec::next(ctx, self.base.base.meta.children(0).as_mut(), child_result).await?;
            let batch_size = child_result.num_rows() as u64;
            // no more data.
            if batch_size == 0 {
                return Ok(());
            }
            let new_cursor = self.cursor.wrapping_add(batch_size);
            if new_cursor >= self.begin {
                self.meet_first_batch = true;
                let (begin, mut end) = (self.begin.wrapping_sub(self.cursor), batch_size);
                if new_cursor > self.end {
                    end = self.end.wrapping_sub(self.cursor);
                }
                self.cursor = self.cursor.wrapping_add(end);
                if begin == end {
                    break;
                }
                match &self.column_idxs_used_by_child {
                    Some(cols) => {
                        req.append(&child_result.prune(cols), begin as usize, end as usize)
                    }
                    None => req.append(child_result, begin as usize, end as usize),
                }
                return Ok(());
            }
            self.cursor = self.cursor.wrapping_add(batch_size);
        }
        child_result.reset();
        child_result.set_required_rows(req.required_rows() as isize, max_chunk_size);
        self.adjust_required_rows(child_result);
        exec::next(ctx, self.base.base.meta.children(0).as_mut(), child_result).await?;
        let mut batch_size = child_result.num_rows() as u64;
        // no more data.
        if batch_size == 0 {
            return Ok(());
        }
        if self.cursor.wrapping_add(batch_size) > self.end {
            child_result.truncate_to(self.end.wrapping_sub(self.cursor) as usize);
            batch_size = self.end.wrapping_sub(self.cursor);
        }
        self.cursor = self.cursor.wrapping_add(batch_size);

        if self.column_idxs_used_by_child.is_some() {
            // buildLimit sets the helper together with the used columns (Go dereferences it).
            let helper = self
                .column_swap_helper
                .as_ref()
                .expect("buildLimit sets the column swap helper with the used columns");
            helper.swap_columns(child_result, req)?;
        } else {
            req.swap_columns(child_result);
        }
        Ok(())
    }

    /// Go converts the unsigned cursor to `int` (M-INT: wrapping, as Go).
    // go: LimitExec.adjustRequiredRows L1 [M-INT]
    pub(crate) fn adjust_required_rows<'a>(&self, chk: &'a mut Chunk) -> &'a mut Chunk {
        // the limit of maximum number of rows the LimitExec should read
        let limit_total = self.end.wrapping_sub(self.cursor) as isize;

        let limit_required = if self.cursor < self.begin {
            // if cursor is less than begin, it have to read (begin-cursor) rows to ignore
            // and then read chk.RequiredRows() rows to return,
            // so the limit is (begin-cursor)+chk.RequiredRows().
            (self.begin as isize)
                .wrapping_sub(self.cursor as isize)
                .wrapping_add(chk.required_rows() as isize)
        } else {
            // if cursor is equal or larger than begin, just read chk.RequiredRows() rows to return.
            chk.required_rows() as isize
        };

        let max_chunk_size = self.max_chunk_size().max(0) as usize;
        chk.set_required_rows(limit_total.min(limit_required), max_chunk_size)
    }
}

/// TableDualExec represents a dual table executor.
pub struct TableDualExec {
    pub(crate) base: BaseExecutorV2,

    /// numDualRows can only be 0 or 1.
    pub(crate) num_dual_rows: isize,
    pub(crate) num_returned: isize,
}

#[async_trait]
impl Executor for TableDualExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.TableDualExec"
    }

    // glue: M-SELF
    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }
    // glue: M-IFACE
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }
    // glue: M-IFACE
    fn as_any_mut(&mut self) -> Option<&mut dyn std::any::Any> {
        Some(self)
    }
    // glue: M-SELF
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }

    /// Open implements the Executor Open interface.
    // go: TableDualExec.Open L1
    async fn open(&mut self, _ctx: &ExecCtx) -> Result<(), Error> {
        self.num_returned = 0;
        Ok(())
    }

    /// Next implements the Executor Next interface.
    // go: TableDualExec.Next L1
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if self.num_returned >= self.num_dual_rows {
            return Ok(());
        }
        let schema_len = self.base.meta.get_schema().map_or(0, |s| s.len());
        if schema_len == 0 {
            req.set_num_virtual_rows(1);
        } else {
            for i in 0..schema_len {
                req.append_null(i);
            }
        }
        self.num_returned = self.num_dual_rows;
        Ok(())
    }
}

/// selectionExecutorContext is the execution context for the `SelectionExec`
#[derive(Clone)]
pub struct SelectionExecutorContext {
    /// `nil` (no statement tracker: contexts that did not run `ResetContextOfStmt`) is `None`.
    pub(crate) stmt_mem_tracker: Option<Arc<Tracker>>,
    pub(crate) eval_ctx: EvalContextRef,
    pub(crate) enable_vectorized_expression: bool,
    pub(crate) restricted_sql_executor: Option<tidb_sessionctx::expropt::SQLExecutorRef>,
    pub(crate) prefetched_sql_digests: Option<Arc<tidb_sessionctx::expropt::PrefetchedSqlDigests>>,
    /// Per-chunk armed [`EvalContextRef`] used by `un_batched_next` while iterating a prefetched
    /// chunk (`#1526`). Never shared with any other operator.
    pub(crate) armed_eval_ctx: Option<EvalContextRef>,
}

// go: newSelectionExecutorContext L1 [M-CTX]
pub fn new_selection_executor_context(sctx: &dyn SessionContext) -> SelectionExecutorContext {
    SelectionExecutorContext {
        stmt_mem_tracker: sctx.get_session_vars().stmt_ctx().mem_tracker.clone(),
        eval_ctx: sctx.get_expr_ctx().get_eval_ctx(),
        enable_vectorized_expression: sctx.get_session_vars().enable_vectorized_expression,
        restricted_sql_executor: sctx.get_restricted_sql_executor(),
        prefetched_sql_digests: sctx.prefetched_sql_digests(),
        armed_eval_ctx: None,
    }
}

/// SelectionExec represents a filter executor.
///
/// Go keeps an iterator over `childResult` and the current row (`inputIter`, `inputRow`)
/// across `Next` calls; here the current row is its index in `childResult` (`None` is the
/// iterator's `End()`), the iterator is not kept (M-ROW: no row borrowed across calls).
/// The evaluation state of the filters (populated from `ExecCtx.eval_state` on `Open`
/// under Apply, plus the vector evaluation's scratch columns) belongs to the executor (N4 §3.4).
pub struct SelectionExec {
    pub(crate) ctx: SelectionExecutorContext,
    pub(crate) base: BaseExecutorV2,

    pub(crate) batched: bool,
    pub(crate) has_sleep: bool,
    pub(crate) has_decode_sql_digests: bool,
    pub(crate) filters: tidb_types::CowVec<ExprRef>,
    pub(crate) selected: Vec<bool>,
    pub(crate) input_row: Option<usize>,
    pub(crate) child_result: Option<Chunk>,

    pub(crate) mem_tracker: Option<Arc<Tracker>>,

    pub(crate) eval_state: EvalState,
    pub(crate) rpn: RpnState,
}

#[async_trait]
impl Executor for SelectionExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.SelectionExec"
    }

    // glue: M-SELF
    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }
    // glue: M-IFACE
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }
    // glue: M-IFACE
    fn as_any_mut(&mut self) -> Option<&mut dyn std::any::Any> {
        Some(self)
    }
    // glue: M-SELF
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }

    /// Open implements the Executor Open interface.
    // go: SelectionExec.Open L2 (no failpoint)
    async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        self.base.open(ctx).await?;
        self.open_inner(ctx)
    }

    /// Close implements plannercore.Plan Close interface.
    // go: SelectionExec.Close L1
    async fn close(&mut self) -> Result<(), Error> {
        self.ctx.armed_eval_ctx = None;
        if let Some(child_result) = self.child_result.take()
            && let Some(t) = &self.mem_tracker
        {
            // Releasing memory never runs an action.
            let _ = t.consume(-child_result.memory_usage());
        }
        self.selected = Vec::new();
        self.base.close().await
    }

    /// Next implements the Executor Next interface.
    // go: SelectionExec.Next L1 [M-ROW]
    async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.grow_and_reset(self.max_chunk_size().max(0) as usize);

        if !self.batched {
            return self.un_batched_next(ctx, req).await;
        }

        let child_result = self
            .child_result
            .as_mut()
            .expect("SelectionExec.Next before Open or after Close (Go: nil chunk)");
        loop {
            while let Some(i) = self.input_row {
                if req.is_full() {
                    return Ok(());
                }

                if self.selected[i] {
                    req.append_row(child_result.get_row(i));
                }
                self.input_row = iter_next(i, child_result);
            }
            let m_size = child_result.memory_usage();
            let r = exec::next(ctx, self.base.meta.children(0).as_mut(), child_result).await;
            consume(&self.mem_tracker, child_result.memory_usage() - m_size)?;
            r?;
            // no more data.
            if child_result.num_rows() == 0 {
                return Ok(());
            }
            let eval_ctx = if self.has_decode_sql_digests {
                let armed = crate::decode_sql_digests::prefetch_for_chunk(
                    &self.ctx.eval_ctx,
                    &self.eval_state,
                    self.ctx.prefetched_sql_digests.as_ref(),
                    self.ctx.restricted_sql_executor.as_ref(),
                    self.ctx.stmt_mem_tracker.as_ref(),
                    &self.filters,
                    child_result,
                )
                .await?;
                self.base.killer.handle_sql_killer_signal()?;
                armed
            } else {
                Arc::clone(&self.ctx.eval_ctx)
            };
            if self.has_sleep {
                let eval_ctx_c = Arc::clone(&eval_ctx);
                let eval_state_c = self.eval_state.clone();
                let vec_enabled = self.ctx.enable_vectorized_expression;
                let filters_c = self.filters.clone();
                let mut rpn_owned = std::mem::take(&mut self.rpn);
                let mut child_owned = std::mem::take(child_result);
                let selected_owned = std::mem::take(&mut self.selected);
                let (res, rpn_back, child_back) = crate::sleep::spawn_blocking_eval(move || {
                    let r = vectorized_filter(
                        &*eval_ctx_c,
                        &eval_state_c,
                        &mut rpn_owned,
                        vec_enabled,
                        &filters_c,
                        &mut child_owned,
                        selected_owned,
                    );
                    (r, rpn_owned, child_owned)
                })
                .await?;
                self.rpn = rpn_back;
                *child_result = child_back;
                self.selected = res?;
            } else {
                self.selected = vectorized_filter(
                    &*eval_ctx,
                    &self.eval_state,
                    &mut self.rpn,
                    self.ctx.enable_vectorized_expression,
                    &self.filters,
                    child_result,
                    std::mem::take(&mut self.selected),
                )?;
            }
            self.input_row = iter_begin(child_result);
        }
    }

    // glue: Go interface method Executor.Detach
    fn detach(&self) -> Option<Box<dyn Executor>> {
        crate::detach::selection_exec_detach(self)
    }

    // glue: 2-phase detachability check for SelectionExec
    fn can_detach(&self) -> bool {
        self.filters.iter().all(|expr| {
            tidb_expression::evaluator::get_optional_eval_props_for_expr(expr).is_empty()
        })
    }

    // glue: 2-phase opened-state transfer for SelectionExec
    fn detach_opened(&mut self) -> Option<Box<dyn Executor>> {
        crate::detach::selection_exec_detach_opened(self)
    }
}

impl SelectionExec {
    // go: SelectionExec.open L1
    pub(crate) fn open_inner(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        self.eval_state = ctx.eval_state.clone();
        let mem_tracker = match &self.mem_tracker {
            Some(t) => {
                t.reset()?;
                Arc::clone(t)
            }
            None => {
                let t = new_tracker(self.base.meta.id(), -1);
                self.mem_tracker = Some(Arc::clone(&t));
                t
            }
        };
        if let Some(parent) = &self.ctx.stmt_mem_tracker {
            mem_tracker.attach_to(parent)?;
        }
        let child_result = exec::try_new_cache_chunk(self.base.meta.children(0).as_ref());
        mem_tracker.consume(child_result.memory_usage())?;
        self.batched = vectorizable(&self.filters);
        self.has_sleep = self
            .filters
            .iter()
            .any(|f| tidb_expression::util::expr_has_sleep(f));
        self.has_decode_sql_digests = self
            .filters
            .iter()
            .any(|f| tidb_expression::util::expr_has_decode_sql_digests(f));
        if self.batched {
            self.selected = Vec::with_capacity(chunk::InitialCapacity);
        }
        self.input_row = None;
        self.child_result = Some(child_result);
        Ok(())
    }

    /// unBatchedNext filters input rows one by one and returns once an input row is selected.
    /// For sql with "SETVAR" in filter and "GETVAR" in projection, for example: "SELECT @a FROM t WHERE (@a := 2) > 0",
    /// we have to set batch size to 1 to do the evaluation of filter and projection.
    // go: SelectionExec.unBatchedNext L1 [M-ROW]
    async fn un_batched_next(&mut self, ctx: &ExecCtx, chk: &mut Chunk) -> Result<(), Error> {
        let has_sleep = self.has_sleep;
        let has_decode_sql_digests = self.has_decode_sql_digests;
        let child_result = self
            .child_result
            .as_mut()
            .expect("SelectionExec.Next before Open or after Close (Go: nil chunk)");
        loop {
            while let Some(i) = self.input_row {
                let eval_ctx = self
                    .ctx
                    .armed_eval_ctx
                    .as_ref()
                    .unwrap_or(&self.ctx.eval_ctx);
                let selected = if has_sleep {
                    let eval_ctx_c = Arc::clone(eval_ctx);
                    let eval_state_c = self.eval_state.clone();
                    let filters_c = self.filters.clone();
                    let child_owned = std::mem::take(child_result);
                    let (res, child_back) = crate::sleep::spawn_blocking_eval(move || {
                        let r = eval_bool(
                            &*eval_ctx_c,
                            &eval_state_c,
                            &filters_c,
                            child_owned.get_row(i),
                        );
                        (r, child_owned)
                    })
                    .await?;
                    *child_result = child_back;
                    res?.0
                } else {
                    eval_bool(
                        &**eval_ctx,
                        &self.eval_state,
                        &self.filters,
                        child_result.get_row(i),
                    )?
                    .0
                };
                if selected {
                    chk.append_row(child_result.get_row(i));
                    self.input_row = iter_next(i, child_result);
                    return Ok(());
                }
                self.input_row = iter_next(i, child_result);
            }
            self.ctx.armed_eval_ctx = None;
            let m_size = child_result.memory_usage();
            let r = exec::next(ctx, self.base.meta.children(0).as_mut(), child_result).await;
            consume(&self.mem_tracker, child_result.memory_usage() - m_size)?;
            r?;
            self.input_row = iter_begin(child_result);
            // no more data.
            if child_result.num_rows() == 0 {
                return Ok(());
            }
            if has_decode_sql_digests {
                let armed = crate::decode_sql_digests::prefetch_for_chunk(
                    &self.ctx.eval_ctx,
                    &self.eval_state,
                    self.ctx.prefetched_sql_digests.as_ref(),
                    self.ctx.restricted_sql_executor.as_ref(),
                    self.ctx.stmt_mem_tracker.as_ref(),
                    &self.filters,
                    child_result,
                )
                .await?;
                self.base.killer.handle_sql_killer_signal()?;
                self.ctx.armed_eval_ctx = Some(armed);
            }
        }
    }
}

/// Callback interface mirroring Go's local `tableIter` interface inside
/// `TableScanExec.nextChunk4InfoSchema` (`pkg/executor/select.go:841-843`).
// glue: Go local tableIter interface for TableScanExec
pub trait RecordIterTable: Send + Sync {
    /// Iterates virtual table rows, calling `f` with each row's datums until EOF or `f`
    /// returns `Ok(false)`.
    fn iter_records(
        &self,
        cols: &[tidb_model::ColumnInfo],
        f: &mut dyn FnMut(&[tidb_types::datum::Datum]) -> Result<bool, Error>,
    ) -> Result<(), Error>;
}

/// TableScanExec is a table scan executor without result fields (`pkg/executor/select.go:818-869`).
pub struct TableScanExec {
    pub(crate) base: BaseExecutor,

    pub(crate) t: Arc<dyn RecordIterTable>,
    pub(crate) columns: Vec<tidb_model::ColumnInfo>,
    pub(crate) virtual_table_chunk_list: Option<tidb_chunk::list::List>,
    pub(crate) virtual_table_chunk_idx: usize,
}

/// Constructs a [`TableScanExec`].
// glue: Go struct literal TableScanExec{BaseExecutor: ..., t: ..., columns: ...}
pub fn new_table_scan_exec(
    base: BaseExecutor,
    t: Arc<dyn RecordIterTable>,
    columns: Vec<tidb_model::ColumnInfo>,
) -> TableScanExec {
    TableScanExec {
        base,
        t,
        columns,
        virtual_table_chunk_list: None,
        virtual_table_chunk_idx: 0,
    }
}

#[async_trait]
impl Executor for TableScanExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.TableScanExec"
    }

    // glue: M-SELF
    fn base(&self) -> &BaseExecutorV2 {
        &self.base.base
    }

    // glue: M-SELF
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base.base
    }

    /// Open implements the Executor Open interface.
    // go: TableScanExec.Open L1
    async fn open(&mut self, _ctx: &ExecCtx) -> Result<(), Error> {
        self.virtual_table_chunk_list = None;
        Ok(())
    }

    /// Next implements the Executor Next interface.
    // go: TableScanExec.Next L1
    async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.grow_and_reset(self.max_chunk_size().max(0) as usize);
        self.next_chunk_4_info_schema(ctx, req)
    }
}

impl TableScanExec {
    // go: TableScanExec.nextChunk4InfoSchema L2 (RecordIterTable trait replaces Go type assertion to local tableIter)
    fn next_chunk_4_info_schema(&mut self, _ctx: &ExecCtx, chk: &mut Chunk) -> Result<(), Error> {
        chk.grow_and_reset(self.max_chunk_size().max(0) as usize);
        if self.virtual_table_chunk_list.is_none() {
            let ret_types: Vec<tidb_parser::types::FieldType> = exec::ret_types(self)
                .iter()
                .map(|t| (**t).clone())
                .collect();
            let mut list = tidb_chunk::list::new_list(
                ret_types.clone(),
                self.init_cap().max(0) as usize,
                self.max_chunk_size().max(0) as usize,
            );
            let mut mutable_row = tidb_chunk::mutrow::mut_row_from_types(&ret_types);
            self.t.iter_records(&self.columns, &mut |rec| {
                mutable_row.set_datums(rec);
                list.append_row(mutable_row.to_row())?;
                Ok(true)
            })?;
            self.virtual_table_chunk_list = Some(list);
        }
        let list = self
            .virtual_table_chunk_list
            .as_mut()
            .expect("virtual_table_chunk_list initialized above");
        // no more data.
        if self.virtual_table_chunk_idx >= list.num_chunks() {
            return Ok(());
        }
        let virtual_table_chunk = list.get_chunk_mut(self.virtual_table_chunk_idx);
        self.virtual_table_chunk_idx += 1;
        chk.swap_columns(virtual_table_chunk);
        Ok(())
    }
}

/// MaxOneRowExec checks if the number of rows that a query returns is at maximum one.
/// It's built from subquery expression.
pub struct MaxOneRowExec {
    pub(crate) base: BaseExecutorV2,
    pub(crate) evaluated: bool,
}

/// Constructs a [`MaxOneRowExec`] wrapping `base` (whose child 0 is the subquery executor).
// glue: Go struct literal MaxOneRowExec{BaseExecutor: ...} (buildMaxOneRow)
pub fn new_max_one_row_exec(base: BaseExecutorV2) -> MaxOneRowExec {
    MaxOneRowExec {
        base,
        evaluated: false,
    }
}

#[async_trait]
impl Executor for MaxOneRowExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.MaxOneRowExec"
    }

    // glue: M-SELF
    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }

    // glue: M-SELF
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }

    /// Open implements the Executor Open interface.
    // go: MaxOneRowExec.Open L1
    async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        self.base.open(ctx).await?;
        self.evaluated = false;
        Ok(())
    }

    /// Next implements the Executor Next interface.
    // go: MaxOneRowExec.Next L1
    async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if self.evaluated {
            return Ok(());
        }
        self.evaluated = true;
        exec::next(ctx, self.base.meta.children(0).as_mut(), req).await?;

        let num = req.num_rows();
        if num == 0 {
            let num_cols = self.base.meta.schema().len();
            for i in 0..num_cols {
                req.append_null(i);
            }
            return Ok(());
        } else if num != 1 {
            return Err(ErrSubqueryMoreThan1Row.clone());
        }

        let mut child_chunk = exec::try_new_cache_chunk(self.base.meta.children(0).as_ref());
        exec::next(ctx, self.base.meta.children(0).as_mut(), &mut child_chunk).await?;
        if child_chunk.num_rows() != 0 {
            return Err(ErrSubqueryMoreThan1Row.clone());
        }

        Ok(())
    }
}

/// `inputIter.Begin()` of an `Iterator4Chunk` over `chk`, as a row index (`None`: `End()`).
// glue: Iterator4Chunk.Begin as a row index (M-ROW)
fn iter_begin(chk: &Chunk) -> Option<usize> {
    (chk.num_rows() > 0).then_some(0)
}

/// `inputIter.Next()` after row `i`, as a row index (`None`: `End()`).
// glue: Iterator4Chunk.Next as a row index (M-ROW)
fn iter_next(i: usize, chk: &Chunk) -> Option<usize> {
    (i + 1 < chk.num_rows()).then_some(i + 1)
}

/// `e.memTracker.Consume(bs)`: an action of the tracker (Go: a panic, recovered into the
/// statement's error) is an error here (M-PANIC).
// glue: memory.Tracker.Consume of an executor's tracker (M-PANIC)
pub(crate) fn consume(t: &Option<Arc<Tracker>>, bs: i64) -> Result<(), Error> {
    match t {
        Some(t) => t.consume(bs),
        None => Ok(()),
    }
}

/// ResetContextOfStmt resets the StmtContext and session variables.
/// Before every execution, we must clear statement context.
///
/// `text` is `s.Text()` (the parser AST does not keep the text). Go recovers a panic here;
/// panics are caught at the task boundary (M-PANIC). The old statement context is not
/// written (`SetVarHintRestore = nil` on it): it may be shared with the statement
/// checkpoint of VS1 plan §4.6 (N2), and the new context starts without restores anyway.
// go: ResetContextOfStmt L2 (see the module doc for the parts of other blocks; the old context is not written)
pub fn reset_context_of_stmt(
    ctx: &mut dyn SessionContext,
    s: &ast::Stmt,
    text: &str,
) -> Result<(), Error> {
    // log-skip: ResetContextOfStmt:925 panics are caught at the task boundary (M-PANIC)
    let log_hook = ctx.mem_exceed_log_hook();
    let killer = ctx.sql_killer();
    let vars = ctx.get_session_vars_mut();
    let restore: Vec<(String, String)> = vars
        .stmt_ctx()
        .set_var_hint_restore
        .iter()
        .flatten()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    for (name, val) in restore {
        if vars.set_system_var(&name, &val).is_err() {
            tidb_base::log_warn!(
                "Failed to restore the variable after SET_VAR hint",
                "variable name" => name.as_str(),
                "expected value" => val.as_str(),
            );
        }
    }
    let mut sc_arc: Arc<StatementContext> =
        if vars.state.txn_ctx.could_retry || vars.has_status_flag(ServerStatusCursorExists) {
            // Must construct new statement context object, the retry history need context for
            // every statement.
            // TODO: Maybe one day we can get rid of transaction retry, then this logic can be
            // deleted.
            Arc::new(tidb_sessionctx::stmtctx::new_stmt_ctx())
        } else {
            vars.init_statement_context()
        };
    let sc = Arc::get_mut(&mut sc_arc).expect("a new statement context");
    sc.set_time_zone(vars.location());
    sc.task_id = allocate_task_id();
    // CTEStorageMap / TblInfo2UnionScan: not ported (their executors), nothing to clear.
    sc.lock_table_ids.clear();
    sc.table_stats.clear();
    sc.related_table_ids.clear();
    sc.is_staleness = false;
    sc.enable_optimize_trace = false;
    sc.optimize_tracer = None;
    sc.enable_optimizer_ce_trace = false;
    sc.optimizer_ce_trace = None;
    sc.enable_optimizer_debug_trace = false;
    sc.optimizer_debug_trace = None;
    sc.is_sync_stats_failed = false;
    sc.is_explain_analyze_dml = false;
    sc.resource_group_name.clone_from(&vars.resource_group_name);
    // Firstly we assume that UseDynamicPruneMode can be enabled according session variable,
    // then we will check other conditions in PlanBuilder.buildDataSource
    sc.use_dynamic_prune_mode = vars.is_dynamic_partition_prune_enabled();

    sc.stats_load_timeout = std::time::Duration::ZERO;
    sc.stats_load_needed_items.clear();
    sc.stats_load_result_ch.clear();
    sc.stats_load_start_time = None;

    sc.sysdate_is_now = vars.sysdate_is_now;

    let _ = vars.mem_root.detach();
    vars.mem_root.unbind_actions();
    vars.mem_root.set_bytes_limit(vars.mem_quota_query);
    vars.mem_root.reset_max_consumed();
    // Go detaches the disk root here and attaches it to the global tracker again below; that
    // changes nothing when both happen, so an attached root stays attached.
    let tmp_storage =
        tidb_sessionctx::variable::tidb_vars::EnableTmpStorageOnOOM.load(Ordering::SeqCst);
    let disk_root_attached = tmp_storage && vars.disk_root.is_child_of(&GLOBAL_DISK_USAGE_TRACKER);
    if !disk_root_attached {
        let _ = vars.disk_root.detach();
    }
    vars.disk_root.reset_max_consumed();
    vars.mem_root
        .session_id
        .store(vars.connection_id, Ordering::SeqCst);
    vars.mem_root.ensure_killer(&killer);
    vars.disk_root.ensure_killer(&killer);
    killer.reset();
    killer.conn_id.store(vars.connection_id, Ordering::SeqCst);

    // isAnalyze: ANALYZE is delegated to Go TiDB (not in the Rust AST), also as the
    // statement of an EXECUTE: the SQL text tracker.
    let prepared = match s {
        ast::Stmt::Execute(exec_stmt) => Some(get_prepared_stmt(exec_stmt, vars)?),
        _ => None,
    };
    sc.init_mem_tracker(LabelForSQLText, -1);
    if tidb_sessionctx::variable::tidb_vars::OOMAction
        .eq_ignore_ascii_case(tidb_sessionctx::variable::OOMActionCancel)
    {
        let action = vars.reuse_oom_panic(vars.mem_root.killer(), vars.connection_id, log_hook);
        vars.mem_root.set_action_on_exceed(Some(action));
    } else {
        let action = vars.reuse_oom_log(vars.connection_id, log_hook);
        vars.mem_root.set_action_on_exceed(Some(action));
    }
    if let Some(stmt_mem) = &sc.mem_tracker {
        stmt_mem
            .session_id
            .store(vars.connection_id, Ordering::SeqCst);
        let _ = stmt_mem.attach_to(&vars.mem_root);
    }
    sc.init_disk_tracker(LabelForSQLText, -1);
    if tmp_storage && let Some(stmt_disk) = &sc.disk_tracker {
        let _ = stmt_disk.attach_to(&vars.disk_root);
        if !disk_root_attached {
            let _ = vars.disk_root.attach_to(&GLOBAL_DISK_USAGE_TRACKER);
        }
    }

    // Guard early returns inside reset_context_of_stmt before `vars.set_stmt_ctx(sc_arc)` so
    // `mem_root.children` / `disk_root.children` never leak strong `Arc<Tracker>` references.
    struct ResetTrackerGuard {
        mem: Option<Arc<Tracker>>,
        disk: Option<Arc<Tracker>>,
        armed: bool,
    }
    impl Drop for ResetTrackerGuard {
        // glue: N3 §3.5 RAII guard detaching trackers on early return from ResetContextOfStmt
        fn drop(&mut self) {
            if self.armed {
                if let Some(t) = &self.mem {
                    let _ = t.detach_without_resetting_killer();
                }
                if let Some(t) = &self.disk {
                    let _ = t.detach_without_resetting_killer();
                }
            }
        }
    }
    let mut tracker_guard = ResetTrackerGuard {
        mem: sc.mem_tracker.clone(),
        disk: sc.disk_tracker.clone(),
        armed: true,
    };

    // EXECUTE: Go's second GetPreparedStmt finds the same statement. `isWeakConsistencyRead`
    // of the EXECUTE node reads the statement again (planner IsReadOnly), so it is evaluated
    // before the statement is held for the rest of the function (the lock is not reentrant).
    if let Some(prepare_stmt) = &prepared {
        let select_without_lock = matches!(
            &*prepare_stmt.lock().prepared_ast.stmt,
            ast::Stmt::Select(sel) if sel.lock_info.is_none()
        );
        if select_without_lock {
            sc.weak_consistency = is_weak_consistency_read(vars, s)?;
        }
    }
    let prepared = prepared.as_ref().map(|p| p.lock());
    let (s, text) = match &prepared {
        Some(prepare_stmt) => {
            // s = prepareStmt.PreparedAst.Stmt
            sc.init_sql_digest(
                prepare_stmt.normalized_sql.clone(),
                prepare_stmt.sql_digest.clone(),
            );
            // For `execute stmt` SQL, should reset the SQL digest with the prepare SQL digest.
            if tidb_sessionctx::topsql_state::top_sql_enabled()
                && !prepare_stmt.sql_digest.string().is_empty()
            {
                sc.is_sql_registered
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                // Register metadata and update the current unsealed task tag in place; if the
                // outer tag was sealed (multi-stmt), `Session::execute_stmt` immediately re-attaches
                // the same `sc.sql_digest()` and keeps the active guard alive across execution.
                let _ = tidb_observe::topsql::attach_and_register_sql_info(
                    &prepare_stmt.normalized_sql,
                    Some(&prepare_stmt.sql_digest),
                    vars.in_restricted_sql,
                );
            }
            // `s.Text()` of the prepared statement is its SQL (`StmtText`).
            (
                &*prepare_stmt.prepared_ast.stmt,
                prepare_stmt.stmt_text.as_str(),
            )
        }
        None => (s, text),
    };
    // execute missed stmtID uses empty sql
    sc.original_sql.clear();
    sc.original_sql.push_str(text);
    let s = if let ast::Stmt::Explain(explain_stmt) = s {
        sc.in_explain_stmt = true;
        sc.explain_format.clone_from(&explain_stmt.format);
        sc.in_explain_analyze_stmt = explain_stmt.analyze;
        let fmt_lower = explain_stmt.format.to_lowercase();
        sc.ignore_explain_id_suffix = fmt_lower == tidb_types::explain_format::ExplainFormatBrief;
        sc.in_verbose_explain = fmt_lower == tidb_types::explain_format::ExplainFormatVerbose;
        &explain_stmt.stmt
    } else if let ast::Stmt::ExplainFor(explain_for_stmt) = s {
        sc.in_explain_stmt = true;
        sc.in_explain_analyze_stmt = true;
        sc.explain_format.clear();
        let fmt_lower = explain_for_stmt.format.to_lowercase();
        sc.in_verbose_explain = fmt_lower == tidb_types::explain_format::ExplainFormatVerbose;
        s
    } else {
        sc.explain_format.clear();
        s
    };

    // TODO: Many same bool variables here.
    // We should set only two variables (
    // IgnoreErr and StrictSQLMode) to avoid setting the same bool variables and
    // pushing them down to TiKV as flags.

    sc.in_restricted_sql = vars.in_restricted_sql;
    vars.sync_live_mdl();
    let sql_mode = SQLMode(vars.sql_mode);

    let mut err_levels = sc.err_levels();
    err_levels[errctx::ErrGroupDividedByZero.0 as usize] = errctx::LevelWarn;
    match s {
        ast::Stmt::Select(stmt) => {
            sc.in_select_stmt = true;

            // Return warning for truncate error in selection.
            sc.set_type_flags(
                sc.type_flags()
                    .with_truncate_as_warning(true)
                    .with_ignore_zero_in_date(true)
                    .with_ignore_invalid_date_err(sql_mode.has_allow_invalid_dates_mode()),
            );
            let opts = &stmt.select_stmt_opts;
            sc.priority = PriorityEnum(opts.priority as isize);
            sc.not_fill_cache = !opts.sql_cache;
            sc.weak_consistency = is_weak_consistency_read(vars, s)?;
        }
        ast::Stmt::SetOpr(_) => {
            sc.in_select_stmt = true;
            sc.set_type_flags(
                sc.type_flags()
                    .with_truncate_as_warning(true)
                    .with_ignore_zero_in_date(true)
                    .with_ignore_invalid_date_err(sql_mode.has_allow_invalid_dates_mode()),
            );
        }
        ast::Stmt::Show(stmt) => {
            sc.set_type_flags(
                sc.type_flags()
                    .with_ignore_truncate_err(true)
                    .with_ignore_zero_in_date(true)
                    .with_ignore_invalid_date_err(sql_mode.has_allow_invalid_dates_mode()),
            );
            if matches!(
                stmt.tp,
                ast::ShowStmtType::Warnings
                    | ast::ShowStmtType::Errors
                    | ast::ShowStmtType::SessionStates
            ) {
                sc.in_show_warning = true;
                sc.set_warnings(vars.stmt_ctx().get_warnings());
            }
        }
        ast::Stmt::SetSessionStates(_) => {
            sc.in_set_session_states_stmt = true;
            sc.set_type_flags(
                sc.type_flags()
                    .with_ignore_truncate_err(true)
                    .with_ignore_zero_in_date(true)
                    .with_ignore_invalid_date_err(sql_mode.has_allow_invalid_dates_mode()),
            );
        }
        // Read-only node DML PREPARE (`#978`, `#979`): `COM_STMT_PREPARE` (and `EXECUTE`,
        // which rejects with 1792 in a read-only transaction or 1235 outside) resets the
        // statement context on the parsed `Stmt::Unported` DML AST without executing DML.
        s if tidb_planner::core::plan_cache_utils::is_prepare_only_dml(s) => {
            sc.set_type_flags(
                sc.type_flags()
                    .with_ignore_truncate_err(true)
                    .with_ignore_zero_in_date(true)
                    .with_ignore_invalid_date_err(sql_mode.has_allow_invalid_dates_mode()),
            );
        }
        // UPDATE, DELETE, INSERT, CREATE / ALTER TABLE, LOAD DATA, IMPORT INTO, SPLIT
        // REGION (primarily DML/DDL write path, plus a small set of unported non-DML statements).
        // ADMIN statements take Go's `default` arm.
        // glue: stub, blocked-by:D09.15 (unported statements, primarily DML/DDL write path)
        ast::Stmt::Unported(n) if !n.kind.starts_with("AdminStmt#") => {
            return Err(blocked(
                "D09.15",
                &tidb_sessionctx::stmtctx::unported_stmt_name(n.kind),
            ));
        }
        _ => {
            sc.set_type_flags(
                sc.type_flags()
                    .with_ignore_truncate_err(true)
                    .with_ignore_zero_in_date(true)
                    .with_ignore_invalid_date_err(sql_mode.has_allow_invalid_dates_mode()),
            );
        }
    }

    if err_levels != sc.err_levels() {
        sc.set_err_levels(err_levels);
    }

    let global_config = tidb_base::config::get_global_config();
    // WithAllowNegativeToUnsigned with false value indicates values less than 0 should be
    // clipped to 0 for unsigned integer types. This is the case for `insert`, `update`,
    // `alter table`, `create table` and `load data infile` statements, when not in strict
    // SQL mode. see https://dev.mysql.com/doc/refman/5.7/en/out-of-range-and-overflow.html
    // (inImportInto: IMPORT INTO is not in the Rust AST, false.)
    let allow_negative = !sc.in_insert_stmt
        && !sc.in_load_data_stmt
        && !sc.in_update_stmt
        && !sc.in_create_or_alter_stmt;
    sc.set_type_flags(
        sc.type_flags()
            .with_skip_utf8_check(vars.skip_utf8_check)
            .with_skip_sacii_check(vars.skip_ascii_check)
            .with_skip_utf8mb4_check(!global_config.instance.check_mb4_value_in_utf8.load())
            .with_allow_negative_to_unsigned(allow_negative),
    );

    vars.state.plan_cache_params.lock().reset();
    let priority = PriorityEnum(
        tidb_sessionctx::variable::tidb_vars::ForcePriority.load(Ordering::SeqCst) as isize,
    );
    if priority != NoPriority {
        sc.priority = priority;
    }
    let old = vars.stmt_ctx();
    if old.last_insert_id() > 0 {
        sc.prev_last_insert_id = old.last_insert_id();
    } else {
        sc.prev_last_insert_id = old.prev_last_insert_id;
    }
    sc.prev_affected_rows = 0;
    if old.in_update_stmt
        || old.in_delete_stmt
        || old.in_insert_stmt
        || old.in_set_session_states_stmt
    {
        sc.prev_affected_rows = old.affected_rows() as i64;
    } else if old.in_select_stmt {
        sc.prev_affected_rows = -1;
    }
    if global_config.instance.enable_collect_execution_info.load() {
        // In ExplainFor case, RuntimeStatsColl should not be reset for reuse,
        // because ExplainFor need to display the last statement information.
        // `old.runtime_stats_coll` stays untouched (it may be shared with a checkpoint or
        // `ProcessInfo`); reuse only the unshared collector stashed on the recycled `sc` (#685).
        let reuse = if matches!(s, ast::Stmt::ExplainFor(_)) {
            None
        } else {
            sc.take_reusable_runtime_stats_coll()
        };
        sc.runtime_stats_coll = Some(RuntimeStatsColl::new(reuse));
        // also enable index usage collector: D11.2.
    } else {
        // turn off the index usage collector: D11.2.
    }

    sc.plan_cache_tracker.set_force_plan_cache(
        tidb_planner::util::fixcontrol::get_bool_with_default(
            vars.get_optimizer_fix_control_map(),
            tidb_planner::util::fixcontrol::Fix49736,
            false,
        ),
    );
    sc.plan_cache_tracker.set_always_warn_skip_cache(
        sc.in_explain_stmt
            && sc.explain_format == tidb_types::explain_format::ExplainFormatPlanCache,
    );
    let (err_count, warn_count) = old.num_error_warnings();
    vars.sys_error_count = err_count;
    vars.sys_warning_count = warn_count;
    vars.exchange_chunk_status();
    tracker_guard.armed = false;
    vars.set_stmt_ctx(sc_arc);
    vars.prev_found_in_plan_cache = vars.found_in_plan_cache;
    vars.found_in_plan_cache = false;
    vars.prev_found_in_binding = vars.found_in_binding;
    vars.found_in_binding = false;
    vars.duration_wait_ts = 0;
    // vars.CurrInsertBatchExtraCols / CurrInsertValues: the write path.
    ctx.reset_plan_ctx();

    Ok(())
}

/// setOptionForTopSQL sets the Top SQL options of a snapshot (or transaction).
///
/// Mirrors Go v8.5.8 `pkg/executor/select.go:1304-1316`: unconditionally sets
/// `kv.ResourceGroupTagger` from `sc.GetResourceGroupTagger()` and, when attached,
/// `kv.RPCInterceptor` from `sc.KvExecCounter` so point get and batch point get
/// `Get` / `BatchGet` requests to TiKV carry SQL/plan digests and per-store KV exec counts.
/// A pipelined transaction (Go returns early) does not exist because tidb-rs transactions
/// never write.
// go: setOptionForTopSQL L2 (no pipelined transaction: read-only)
pub fn set_option_for_top_sql(sc: &StatementContext, snapshot: Option<&dyn Snapshot>) {
    let Some(snapshot) = snapshot else {
        return;
    };
    snapshot.set_option(
        tidb_kv::option::ResourceGroupTagger,
        Box::new(sc.get_resource_group_tagger()),
    );
    if let Some(counter) = sc.kv_exec_counter() {
        snapshot.set_option(tidb_kv::option::RPCInterceptor, Box::new(counter));
    }
}

/// `plannercore.IsReadOnly(node, vars)` is a boundary stub (`blocked-by:D02.2`), reached only
/// with `tidb_read_consistency = weak` (Go's `&&` order is kept); its error is returned
/// (M-ERRVAL).
// go: isWeakConsistencyRead L1 [M-ERRVAL]
fn is_weak_consistency_read(session_vars: &SessionVars, node: &ast::Stmt) -> Result<bool, Error> {
    Ok(session_vars.connection_id > 0
        && session_vars.read_consistency == "weak"
        && tidb_planner::core::common_plans::is_auto_commit_txn(session_vars)
        && tidb_planner::optimize::is_read_only(node, session_vars)?)
}

pub use tidb_planner::planctx::{
    err_subquery_needs_async_eval, err_subquery_needs_read_ts, is_subquery_needs_async_eval,
    is_subquery_needs_read_ts,
};

/// `plannercore.EvalSubqueryFirstRow` (`pkg/executor/select.go:593-644`): builds and executes an
/// uncorrelated subquery's physical plan during optimization, returning its first row (or `None`
/// if empty).
///
/// Enforces `Fix43817`, records `SetSkipPlanCache` + `RewritePhaseInfo` (`PreprocessSubQueries`,
/// `DurationPreprocessSubQuery`), and drops all executor handles (and `ExecCtx` clones of
/// `stmt_ctx`) before returning so the outer planner retains exclusive access to `stmt_ctx_mut`.
// go: init L2 (registers plannercore.EvalSubqueryFirstRow; called explicitly by Session::build_eval_subquery_first_row under N2)
pub async fn eval_subquery_first_row(
    sctx: &mut dyn crate::glue::SessionContext,
    p: &tidb_planner::PhysicalPlanRef,
    is: crate::glue::InfoSchemaRef,
) -> Result<Option<Vec<tidb_types::datum::Datum>>, Error> {
    if tidb_planner::util::fixcontrol::get_bool_with_default(
        sctx.get_session_vars().get_optimizer_fix_control_map(),
        tidb_planner::util::fixcontrol::Fix43817,
        false,
    ) {
        return Err(tidb_base::errors::new_no_stack_error(
            "evaluate non-correlated sub-queries during optimization phase is not allowed by fix-control 43817",
        ));
    }

    let begin = Instant::now();
    let res = {
        let mut trace_guard =
            crate::trace::SctxTraceSpanGuard::enter(sctx, "executor.EvalSubQuery");
        let sctx = trace_guard.sctx();
        let mut b = crate::builder::new_executor_builder(
            sctx,
            Some(is),
            Arc::new(crate::adapter::TelemetryInfo::default()),
        );
        let built = b.build(sctx, Some(p)).await;
        if let Some(err) = b.err {
            Err(err)
        } else if let Some(mut executor) = built {
            let mut exec_ctx = crate::ExecCtx::with_killer(
                sctx.get_session_vars().stmt_ctx_arc(),
                sctx.sql_killer(),
                sctx.kill_cancel(),
            );
            exec_ctx.pool = sctx.exec_pool();
            exec_ctx.kv_exec_details = sctx.kv_exec_details_handle();
            exec_ctx.ru_details = sctx.ru_details_handle();
            exec_ctx.trace_span = sctx.trace_span();
            exec_ctx.trace_info = sctx.command_trace_info().or_else(|| {
                let vars = sctx.get_session_vars();
                (vars.connection_id != 0 || !vars.session_alias.is_empty()).then(|| {
                    tidb_kv::TraceInfo {
                        connection_id: vars.connection_id,
                        session_alias: vars.session_alias.clone(),
                    }
                })
            });
            let row_res = match exec::open(&exec_ctx, executor.as_mut()).await {
                Err(err) => Err(err),
                Ok(()) => {
                    // Before executing the sub-query, we need update the processinfo to make the
                    // progress bar more accurate, because the sub-query may take a long time.
                    sctx.update_process_info();
                    let mut chk = exec::try_new_cache_chunk(executor.as_ref());
                    match exec::next(&exec_ctx, executor.as_mut(), &mut chk).await {
                        Err(err) => Err(err),
                        Ok(()) => {
                            if chk.num_rows() == 0 {
                                Ok(None)
                            } else {
                                let row = crate::distsql::get_datum_row(
                                    &chk.get_row(0),
                                    exec::ret_types(executor.as_ref()),
                                );
                                Ok(Some(row))
                            }
                        }
                    }
                }
            };
            tidb_base::terror::log(exec::close(executor.as_mut()).await.err().as_ref());
            // Drop executor and ExecCtx before returning so stmt_ctx Arc strong_count returns to 1.
            drop(executor);
            drop(exec_ctx);
            row_res
        } else {
            Err(tidb_base::errors::new("executor builder returned nil"))
        }
    };

    if !matches!(&res, Err(e) if is_subquery_needs_read_ts(e)) {
        let vars = sctx.get_session_vars_mut();
        vars.stmt_ctx()
            .plan_cache_tracker
            .set_skip_plan_cache("query has uncorrelated sub-queries is un-cacheable");
        vars.preprocess_sub_queries += 1;
        vars.duration_preprocess_sub_query += begin.elapsed().as_nanos() as i64;
    }

    res
}

#[cfg(test)]
mod eval_subquery_tests {
    use super::*;

    #[test]
    fn subquery_needs_read_ts_sentinel_survives_wrapping() {
        let err = err_subquery_needs_read_ts();
        assert!(is_subquery_needs_read_ts(&err));
        assert!(is_subquery_needs_read_ts(&tidb_base::errors::trace(
            err.clone()
        )));
        assert!(is_subquery_needs_read_ts(&tidb_base::errors::annotate(
            err.clone(),
            "outer context"
        )));
        assert!(is_subquery_needs_read_ts(
            &tidb_base::errors::new("outer wrapper").wrap(err)
        ));
        assert!(!is_subquery_needs_read_ts(&tidb_base::errors::new(
            "uncorrelated subquery evaluation requires statement read timestamp"
        )));
        assert!(!is_subquery_needs_read_ts(&tidb_base::errors::new(
            "other error"
        )));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn exec_ctx_exposes_session_mem_tracker_and_blocking_handle() {
        let mem_root = tidb_memory::tracker::new_tracker(tidb_memory::tracker::LabelForSession, -1);
        let mut sc = tidb_sessionctx::stmtctx::new_stmt_ctx();
        sc.init_mem_tracker(LabelForSQLText, -1);
        sc.mem_tracker
            .as_ref()
            .unwrap()
            .attach_to(&mem_root)
            .unwrap();

        let mut ctx = ExecCtx::new(Arc::new(sc));
        let got = ctx
            .session_mem_tracker()
            .expect("session_mem_tracker resolves attached mem_root");
        assert!(Arc::ptr_eq(&got, &mem_root));
        assert!(ctx.blocking_pool().is_none());
        assert!(ctx.blocking_handle().is_none());

        let rt = tidb_runtime::Runtime::new(tidb_runtime::RuntimeConfig {
            worker_threads: 1,
            ..Default::default()
        })
        .unwrap();
        ctx.pool = Some(rt.pool().clone());
        assert!(ctx.blocking_pool().is_some());
        let (pool, handle) = ctx
            .blocking_handle()
            .expect("blocking_handle captures pool + current tokio handle");
        let jh = pool
            .try_spawn_blocking(&handle, tidb_runtime::blocking::BlockingKind::Spill, || {
                7usize
            })
            .ok()
            .expect("slot available");
        assert_eq!(jh.await.unwrap(), 7);
    }

    /// A statement that spills after it left its connection's thread must not start a thread
    /// for the runtime of that thread.
    #[test]
    fn spill_handle_is_not_the_one_of_the_connections_thread() {
        let rt = tidb_runtime::Runtime::new(tidb_runtime::RuntimeConfig {
            topology: tidb_runtime::Topology::Pinned,
            worker_threads: 1,
            ..Default::default()
        })
        .unwrap();
        let pool = rt.pool().clone();
        rt.block_on(async move {
            let p = pool.clone();
            pool.spawn_connection("test-spill-handle", async move {
                let mut ctx = ExecCtx::new(Arc::new(tidb_sessionctx::stmtctx::new_stmt_ctx()));
                ctx.pool = Some(p.clone());
                let (_, handle) = ctx.blocking_handle().expect("a pool");
                assert_ne!(handle.id(), tokio::runtime::Handle::current().id());
                let of_workers = p
                    .spawn("test-spill-worker", async {
                        tokio::runtime::Handle::current().id()
                    })
                    .await
                    .unwrap();
                assert_eq!(handle.id(), of_workers);
            })
            .await
            .unwrap();
        });
    }

    #[test]
    fn global_disk_usage_tracker_enforces_quota_on_spill_file() {
        let _quota = crate::testutil::GlobalDiskQuotaGuard::acquire_blocking(512);
        let dir = std::env::temp_dir().join(format!(
            "tidb-rs-global-disk-tracker-test-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();

        let sess_disk = tidb_memory::disk::new_tracker(tidb_memory::tracker::LabelForSession, -1);
        sess_disk.attach_to(&GLOBAL_DISK_USAGE_TRACKER).unwrap();
        let op_disk = tidb_memory::disk::new_tracker(42, -1);
        op_disk.attach_to(&sess_disk).unwrap();

        let file_path;
        {
            let mut sf = tidb_chunk::chunk_util::SpillFile::create_in(
                &dir,
                "global_quota_",
                false,
                Some(Arc::clone(&op_disk)),
            )
            .unwrap();
            file_path = sf.path().unwrap().to_path_buf();
            sf.write_bytes(&[b'x'; 256]).unwrap();
            let err = sf.write_bytes(&[b'y'; 400]).unwrap_err();
            assert_eq!(err.to_string(), globalPanicStorageExceed);
        }

        assert!(!file_path.exists());
        assert_eq!(op_disk.bytes_consumed(), 0);
        assert_eq!(sess_disk.bytes_consumed(), 0);
        let _ = sess_disk.detach();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
