//! go-file: pkg/executor/explain.go
//!
//! `ExplainExec` (block D12.12): non-`ANALYZE` EXPLAIN executor.
//!
//! - Shared plans are immutable (N13 / CLAUDE.md rule 9) and executors do not hold the session
//!   (N2), so `executorBuilder.buildExplain` renders the `Explain` plan's rows (or error) from
//!   the session's `PlanCtx` and hands that result to `ExplainExec`, which yields it inside
//!   `generateExplainInfo` on the first `Next` call.
//! - `EXPLAIN ANALYZE` (`analyze == true`) is a boundary stub (`blocked-by:D12.12`).

use async_trait::async_trait;
use tidb_base::Error;
use tidb_chunk::chunk::Chunk;
use tidb_planner::core::common_plans::Explain;

use crate::exec::ExecCtx;
use crate::internal::exec::executor::{BaseExecutor, BaseExecutorV2, Executor};

/// ExplainExec represents an explain executor.
pub struct ExplainExec {
    pub base: BaseExecutor,
    pub explain: Explain,
    pub analyze_exec: Option<Box<dyn Executor>>,
    pub executed: bool,
    /// Pre-rendered result from `Explain.RenderResult(ctx)` computed in `buildExplain` so the
    /// executor does not hold `&mut SessionContext` (N2) or mutate the shared plan (N13).
    rendered: Option<Result<Vec<Vec<String>>, Error>>,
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
        rendered: Result<Vec<Vec<String>>, Error>,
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

    // go: ExplainExec.generateExplainInfo L2 (non-ANALYZE only; consumes rendered rows from Explain.RenderResult)
    async fn generate_explain_info(&mut self, _ctx: &ExecCtx) -> Result<Vec<Vec<String>>, Error> {
        match self.rendered.take() {
            Some(res) => res,
            None => Ok(Vec::new()),
        }
    }
}

#[async_trait]
impl Executor for ExplainExec {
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
            return crate::internal::exec::executor::open(ctx, analyze_exec.as_mut()).await;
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
            return crate::internal::exec::executor::close(analyze_exec.as_mut()).await;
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
