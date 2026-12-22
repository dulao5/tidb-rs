//! go-file: pkg/executor/explain.go
//!
//! `ExplainExec` (block D12.12): the EXPLAIN and EXPLAIN ANALYZE executor.
//!
//! - Shared plans are immutable (N13 / CLAUDE.md rule 9) and executors do not hold the session
//!   (N2), so `executorBuilder.buildExplain` renders the static columns of the `Explain` plan
//!   (or the rendering error) from the session's `PlanCtx` and hands that result to
//!   `ExplainExec`. `generateExplainInfo` runs the target plan (EXPLAIN ANALYZE) and then fills
//!   the runtime columns from the statement context the executors ran with (spec D12.12 §4.1
//!   "渲染时机").
//! - EXPLAIN ANALYZE of a statement without a result (DML, `getAnalyzeExecToExecutedNoDelay`)
//!   is the write path (X): the router does not send it to the new stack.
//! - The memory debug mode (`tidb_memory_debug_mode_min_heap_inuse` and
//!   `tidb_memory_debug_mode_alarm_ratio` both non-zero) relies on Go's `runtime.GC()`,
//!   `runtime.ReadMemStats`, and `runtime/pprof.WriteHeapProfile` and is permanently out of
//!   scope (`X`).
// go-exception: X ExplainExec.getAnalyzeExecToExecutedNoDelay (DML write path only, D12.12 EXPLAIN ANALYZE spec §1.2)
// go-exception: X getHeapProfile (Go runtime/pprof heap profiling has no Rust counterpart, D12.12 EXPLAIN ANALYZE spec §1.2)
// go-exception: X memoryDebugModeHandler.fetchCurrentMemoryUsage (Go runtime.GC() and MemStats have no Rust counterpart, D12.12 EXPLAIN ANALYZE spec §1.2)
// go-exception: X memoryDebugModeHandler.genInfo (Go memory debug mode, D12.12 EXPLAIN ANALYZE spec §1.2)
// go-exception: X memoryDebugModeHandler.getTrackerTreeMemUseLogs (Go memory debug mode, D12.12 EXPLAIN ANALYZE spec §1.2)
// go-exception: X memoryDebugModeHandler.run (Go memory debug mode, D12.12 EXPLAIN ANALYZE spec §1.2)
// go-exception: X updateTriggerIntervalByHeapInUse (Go memory debug mode, D12.12 EXPLAIN ANALYZE spec §1.2)

use async_trait::async_trait;
use tidb_base::Error;
use tidb_chunk::chunk::Chunk;
use tidb_execdetails::clientgo::RUDetails;
use tidb_execdetails::execdetails::RURuntimeStats;
use tidb_planner::core::common_plans::{Explain, ExplainRendered};

use crate::exec::ExecCtx;
use crate::internal::exec::executor::{self as exec, BaseExecutor, BaseExecutorV2, Executor};

/// ExplainExec represents an explain executor.
pub struct ExplainExec {
    pub base: BaseExecutor,
    pub explain: Explain,
    pub analyze_exec: Option<Box<dyn Executor>>,
    pub executed: bool,
    /// The result of `Explain.RenderResult` without the runtime columns, rendered in
    /// `buildExplain` so the executor does not hold `&mut SessionContext` (N2) or mutate the
    /// shared plan (N13).
    rendered: Option<Result<ExplainRendered, Error>>,
    pub rows: Option<Vec<Vec<String>>>,
    pub cursor: usize,
}

impl ExplainExec {
    /// Constructs a new [`ExplainExec`].
    // glue: ExplainExec constructor
    pub fn new(
        base: BaseExecutor,
        explain: Explain,
        analyze_exec: Option<Box<dyn Executor>>,
        rendered: Result<ExplainRendered, Error>,
    ) -> ExplainExec {
        ExplainExec {
            base,
            explain,
            analyze_exec,
            executed: false,
            rendered: Some(rendered),
            rows: None,
            cursor: 0,
        }
    }

    /// Runs the target plan to the end and closes it (Go closes it in a `defer`).
    ///
    /// Go's deferred `exec.Close` becomes a step every path of the function reaches: the body
    /// before it is one expression without early returns, and an async `Close` cannot run in
    /// a drop guard. Panics are caught at the task boundary (M-PANIC) as for every executor.
    // go: ExplainExec.executeAnalyzeExec L2 (deferred Close is the last step on every path; the memory debug mode is a builder stub; RU details are those of a statement without resource control, RU:0.00 per ruling)
    async fn execute_analyze_exec(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        let mut err = Ok(());
        let run = self.explain.analyze && self.analyze_exec.is_some() && !self.executed;
        if run {
            // The memory debug mode (tidb_memory_debug_mode_min_heap_inuse and
            // tidb_memory_debug_mode_alarm_ratio both set) is refused when the executor is
            // built (`memory_debug_mode_blocked`), so it never runs here.
            self.executed = true;
            let analyze_exec = self.analyze_exec.as_mut().expect("checked above").as_mut();
            let mut chk = exec::try_new_cache_chunk(analyze_exec);
            loop {
                err = exec::next(ctx, analyze_exec, &mut chk).await;
                if err.is_err() || chk.num_rows() == 0 {
                    break;
                }
            }
        }
        // Register the RU runtime stats to the runtime stats collection after the analyze
        // executor has been executed.
        if self.explain.analyze && self.analyze_exec.is_some() && self.executed {
            // Go reads the statement's `RUDetails` from the context (`util.RUDetailsCtxKey`;
            // the connection always sets one) and client-go's resource control interceptor
            // adds each request's RU to it. Resource control is not ported (N10): no request
            // consumes RU through it, so the details are the zero ones Go has with resource
            // control off (`RU:0.00`; temporary ruling, docs/testing/rulings.toml).
            if let (Some(coll), Some(target_plan)) =
                (&ctx.stmt.runtime_stats_coll, &self.explain.target_plan)
            {
                coll.register_stats(
                    target_plan.id() as i64,
                    Box::new(RURuntimeStats {
                        ru_details: Some(RUDetails::new()),
                    }),
                );
            }
        }
        if run {
            // defer: exec.Close(e.analyzeExec), joining both errors.
            let analyze_exec = self.analyze_exec.as_mut().expect("checked above").as_mut();
            if let Err(err1) = exec::close(analyze_exec).await {
                err = match err {
                    Err(err) => {
                        let mut msg = err.error();
                        msg.extend_from_slice(b", ");
                        msg.extend_from_slice(&err1.error());
                        Err(tidb_base::errors::new(msg))
                    }
                    Ok(()) => Err(err1),
                };
            }
        }
        err
    }

    // go: ExplainExec.generateExplainInfo L2 (fills the runtime columns of the rows rendered at build time from the statement context the target plan ran with)
    async fn generate_explain_info(&mut self, ctx: &ExecCtx) -> Result<Vec<Vec<String>>, Error> {
        if self.explain.analyze {
            self.execute_analyze_exec(ctx).await?;
        }
        let rendered = self
            .rendered
            .take()
            .unwrap_or_else(|| Ok(ExplainRendered::default()))?;
        rendered.finish(&ctx.stmt, self.explain.runtime_stats_coll.as_ref())
    }
}

#[async_trait]
impl Executor for ExplainExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.ExplainExec"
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
    // go: ExplainExec.Open L1
    async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        if self.explain.analyze
            && let Some(analyze_exec) = &mut self.analyze_exec
        {
            return exec::open(ctx, analyze_exec.as_mut()).await;
        }
        Ok(())
    }

    /// Close implements the Executor Close interface.
    // go: ExplainExec.Close L1
    async fn close(&mut self) -> Result<(), Error> {
        self.rows = None;
        if self.explain.analyze
            && !self.executed
            && let Some(analyze_exec) = &mut self.analyze_exec
        {
            // Open(), but Next() is not called.
            return exec::close(analyze_exec.as_mut()).await;
        }
        Ok(())
    }

    /// Next implements the Executor Next interface.
    // go: ExplainExec.Next L1
    async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        if self.rows.is_none() {
            let rows = self.generate_explain_info(ctx).await?;
            self.rows = Some(rows);
        }

        let max_chunk_size = self.base().alloc.max_chunk_size() as usize;
        req.grow_and_reset(max_chunk_size);
        let Some(rows) = &self.rows else {
            return Ok(());
        };
        if self.cursor >= rows.len() {
            return Ok(());
        }

        let num_cur_rows = std::cmp::min(req.capacity(), rows.len() - self.cursor);
        for row in &rows[self.cursor..self.cursor + num_cur_rows] {
            for (j, cell) in row.iter().enumerate() {
                req.append_string(j, cell.as_bytes());
            }
        }
        self.cursor += num_cur_rows;
        Ok(())
    }
}
