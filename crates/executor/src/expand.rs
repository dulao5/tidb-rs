//! go-file: pkg/executor/expand.go
//!
//! `ExpandExec`: the executor of the ROLLUP Expand operator (block D12.10). Every child
//! chunk is projected once per level projection (grouping set). Go never runs it in parallel
//! (`open` sets `numWorkers` to 0), so it is a plain loop like the un-parallel projection: no
//! core/shell split (CONSTITUTION rule 14 covers heavy operators).

use std::sync::Arc;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_chunk::chunk::Chunk;
use tidb_execdetails::execdetails::{ConcurrencyInfo, RuntimeStatsWithConcurrencyInfo};
use tidb_expression::eval::RpnState;
use tidb_expression::evaluator::EvaluatorSuite;
use tidb_expression::expression::EvalState;
use tidb_memory::tracker::{Tracker, new_tracker};

use crate::exec::ExecCtx;
use crate::internal::exec::executor::{self as exec, BaseExecutorV2, Executor};
use crate::projection::ProjectionExecutorContext;
use crate::select::consume;

/// ExpandExec is used to execute expand logical plan.
pub struct ExpandExec {
    /// The session state Go reads through `e.Ctx()` (the projection's executor context: the
    /// statement memory tracker, runtime stats, eval context and vectorization switch).
    pub(crate) ctx: ProjectionExecutorContext,
    pub(crate) base: BaseExecutorV2,

    pub(crate) num_workers: i64,
    pub(crate) child_result: Option<Chunk>,
    pub(crate) mem_tracker: Option<Arc<Tracker>>,

    /// levelIterOffset is responsible for the level iteration offset.
    pub(crate) level_iter_offset: i64,

    /// levelEvaluatorSuits is responsible for the level projections.
    /// each level is an implicit projection helped by a evaluatorSuit.
    pub(crate) level_evaluator_suits: Vec<EvaluatorSuite>,

    pub(crate) eval_state: EvalState,
    pub(crate) rpn: RpnState,
}

impl ExpandExec {
    /// The executor as the builder makes it (Go: the composite literal of `buildExpand`).
    // glue: constructor (Go composite literal)
    pub fn new(
        ctx: ProjectionExecutorContext,
        base: BaseExecutorV2,
        num_workers: i64,
        level_evaluator_suits: Vec<EvaluatorSuite>,
    ) -> ExpandExec {
        ExpandExec {
            ctx,
            base,
            num_workers,
            child_result: None,
            mem_tracker: None,
            level_iter_offset: 0,
            level_evaluator_suits,
            eval_state: EvalState::new(),
            rpn: RpnState::default(),
        }
    }

    // go: ExpandExec.open L1 [M-CTX]
    fn open_inner(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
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

        // todo: implement the parallel execution logic
        self.num_workers = 0;

        if self.is_unparalleled() {
            // levelIterOffset = -1 means we should cache a child chunk first.
            self.level_iter_offset = -1;
            let child_result = exec::try_new_cache_chunk(self.base.meta.children(0).as_ref());
            mem_tracker.consume(child_result.memory_usage())?;
            self.child_result = Some(child_result);
        }
        Ok(())
    }

    // go: ExpandExec.isUnparalleled L1
    fn is_unparalleled(&self) -> bool {
        self.num_workers <= 0
    }

    // go: ExpandExec.unParallelExecute L1 [M-CTX]
    async fn un_parallel_execute(&mut self, ctx: &ExecCtx, chk: &mut Chunk) -> Result<(), Error> {
        let max_chunk_size = self.max_chunk_size().max(0) as usize;
        let child_result = self
            .child_result
            .as_mut()
            .expect("ExpandExec.Next before Open or after Close (Go: nil chunk)");
        // for one cache input chunk, if it has already been processed N times, we need to fetch a new one.
        if self.level_iter_offset == -1
            || self.level_iter_offset > self.level_evaluator_suits.len() as i64 - 1
        {
            child_result.set_required_rows(chk.required_rows() as isize, max_chunk_size);
            let m_size = child_result.memory_usage();
            exec::next(ctx, self.base.meta.children(0).as_mut(), child_result).await?;
            consume(&self.mem_tracker, child_result.memory_usage() - m_size)?;
            if child_result.num_rows() == 0 {
                return Ok(());
            }
            // when cache a new child chunk, rewind the levelIterOffset.
            self.level_iter_offset = 0;
        }
        self.level_evaluator_suits[self.level_iter_offset as usize].run(
            &*self.ctx.eval_ctx,
            &self.eval_state,
            &mut self.rpn,
            self.ctx.enable_vectorized_expression,
            child_result,
            chk,
        )?;
        self.level_iter_offset += 1;
        Ok(())
    }

    // go: ExpandExec.parallelExecute L1
    fn parallel_execute(&mut self, _chk: &mut Chunk) -> Result<(), Error> {
        Err(Error::plain("parallel expand eval logic not implemented"))
    }
}

#[async_trait]
impl Executor for ExpandExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.ExpandExec"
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
    // go: ExpandExec.Open L1
    async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        self.base.open(ctx).await?;
        self.open_inner(ctx)
    }

    /// Next implements the Executor Next interface.
    // go: ExpandExec.Next L1
    async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.grow_and_reset(self.max_chunk_size().max(0) as usize);
        if self.is_unparalleled() {
            return self.un_parallel_execute(ctx, req).await;
        }
        self.parallel_execute(req)
    }

    /// Close implements the Executor Close interface.
    // go: ExpandExec.Close L1
    async fn close(&mut self) -> Result<(), Error> {
        // if e.BaseExecutor.Open returns error, e.childResult will be nil
        if self.is_unparalleled()
            && let Some(child_result) = self.child_result.take()
            && let Some(t) = &self.mem_tracker
        {
            // Releasing memory never runs an action.
            let _ = t.consume(-child_result.memory_usage());
        }
        if self.base.stats.runtime_stats().is_some() {
            let runtime_stats = RuntimeStatsWithConcurrencyInfo::default();
            if self.is_unparalleled() {
                runtime_stats.set_concurrency_info(&[ConcurrencyInfo::new("Concurrency", 0)]);
            } else {
                runtime_stats
                    .set_concurrency_info(&[ConcurrencyInfo::new("Concurrency", self.num_workers)]);
            }
            if let Some(coll) = &self.ctx.stmt_runtime_stats_coll {
                coll.register_stats(self.base.meta.id() as i64, Box::new(runtime_stats));
            }
        }
        self.base.close().await
    }
}

#[cfg(test)]
mod tests {
    use tidb_base::mysql::TypeLonglong;
    use tidb_expression::constant::{new_int64_const, new_null};
    use tidb_expression::evaluator::new_evaluator_suite;
    use tidb_expression::expression::Expr;
    use tidb_expression::schema::new_schema;
    use tidb_expression::{BuildContext, Column};
    use tidb_memory::sqlkiller::SqlKiller;
    use tidb_memory::tracker::LabelForSQLText;
    use tidb_sessionctx::stmtctx::new_stmt_ctx;
    use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
    use tidb_types::field_type::new_field_type;

    use super::*;
    use crate::internal::exec::executor::{new_base_executor_v2, new_first_chunk};

    struct NoGlobals;

    impl GlobalVarAccessor for NoGlobals {
        fn get_global_sys_var(&self, _: &str) -> Result<String, Error> {
            Ok(String::new())
        }
        fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
            Ok(())
        }
        fn get_tidb_table_value(&self, _: &str) -> Result<String, Error> {
            Ok(String::new())
        }
        fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
            Ok(())
        }
    }

    /// A child sending `0..total` in its one column, `per_chunk` rows at a time.
    struct Source {
        base: BaseExecutorV2,
        total: i64,
        per_chunk: usize,
        sent: i64,
    }

    #[async_trait]
    impl Executor for Source {
        // glue: Go reflect.TypeOf(e).String() for Next tracing span name
        fn go_type_name(&self) -> &'static str {
            "*test.Source"
        }

        fn base(&self) -> &BaseExecutorV2 {
            &self.base
        }
        fn base_mut(&mut self) -> &mut BaseExecutorV2 {
            &mut self.base
        }
        async fn next(&mut self, _ctx: &ExecCtx, chk: &mut Chunk) -> Result<(), Error> {
            chk.reset();
            while self.sent < self.total && chk.num_rows() < self.per_chunk {
                chk.append_int64(0, self.sent);
                self.sent += 1;
            }
            Ok(())
        }
    }

    fn int_col(unique_id: i64, index: isize) -> Arc<Column> {
        Arc::new(Column {
            unique_id,
            index,
            ret_type: Arc::new(new_field_type(TypeLonglong)),
            ..Column::default()
        })
    }

    /// Every child chunk is sent once per level projection (grouping set), in level order:
    /// `GROUP BY a WITH ROLLUP` over `a` = 0..5 in chunks of 3 gives, per child chunk,
    /// `(a, NULL, gid 0)` rows and then `(a, a, gid 1)` rows; the memory of the cached child
    /// chunk is given back on close.
    #[tokio::test]
    async fn expand_sends_each_child_chunk_once_per_level() {
        let a = int_col(1, 0);
        let mut vars = SessionVars::new(Box::new(NoGlobals));
        vars.init_chunk_size = 32;
        vars.max_chunk_size = 32;
        let killer = SqlKiller::new();
        let stmt_tracker = new_tracker(LabelForSQLText, -1);
        let mut stmt = new_stmt_ctx();
        stmt.mem_tracker = Some(Arc::clone(&stmt_tracker));
        let cancel = tidb_runtime::cancel::KillCancel::new(killer.signal_handle());
        let ctx = ExecCtx::with_killer(Arc::new(stmt), Arc::clone(&killer), cancel);

        let child = Box::new(Source {
            base: new_base_executor_v2(
                &vars,
                &killer,
                Some(new_schema(vec![Arc::clone(&a)])),
                1,
                Vec::new(),
            ),
            total: 5,
            per_chunk: 3,
            sent: 0,
        });
        let col_a = Expr::Column((*a).clone()).into_ref();
        let levels = [
            vec![
                Arc::clone(&col_a),
                Expr::Constant(new_null()).into_ref(),
                Expr::Constant(new_int64_const(0)).into_ref(),
            ],
            vec![
                Arc::clone(&col_a),
                Arc::clone(&col_a),
                Expr::Constant(new_int64_const(1)).into_ref(),
            ],
        ];
        let suites = levels
            .iter()
            .map(|exprs| new_evaluator_suite(exprs, true))
            .collect();
        let out_schema = new_schema(vec![Arc::clone(&a), int_col(2, 1), int_col(3, 2)]);
        let proj_ctx = ProjectionExecutorContext {
            stmt_mem_tracker: Some(Arc::clone(&stmt_tracker)),
            stmt_runtime_stats_coll: None,
            eval_ctx: tidb_sessionctx::exprstatic::new_expr_context(Vec::new()).get_eval_ctx(),
            enable_vectorized_expression: true,
            restricted_sql_executor: None,
            prefetched_sql_digests: None,
        };
        let mut exe = ExpandExec::new(
            proj_ctx,
            new_base_executor_v2(&vars, &killer, Some(out_schema), 2, vec![child]),
            4,
            suites,
        );
        exe.open(&ctx).await.unwrap();
        // Go forces the un-parallel execution in open.
        assert_eq!(exe.num_workers, 0);

        let mut got = Vec::new();
        let mut chk = new_first_chunk(&exe);
        loop {
            exe.next(&ctx, &mut chk).await.unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            for i in 0..chk.num_rows() {
                let row = chk.get_row(i);
                let b = (!row.is_null(1)).then(|| row.get_int64(1));
                got.push((row.get_int64(0), b, row.get_int64(2)));
            }
        }
        let want = vec![
            (0, None, 0),
            (1, None, 0),
            (2, None, 0),
            (0, Some(0), 1),
            (1, Some(1), 1),
            (2, Some(2), 1),
            (3, None, 0),
            (4, None, 0),
            (3, Some(3), 1),
            (4, Some(4), 1),
        ];
        assert_eq!(got, want);
        assert!(stmt_tracker.bytes_consumed() > 0);
        exe.close().await.unwrap();
        assert_eq!(stmt_tracker.bytes_consumed(), 0);
    }
}
