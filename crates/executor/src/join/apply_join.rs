//! go-file: pkg/executor/join/hash_join_v1.go
//!
//! `NestedLoopApplyExec`: the single-threaded async `Executor` shell wrapping
//! [`NestedLoopApplyCore`] (CLAUDE.md rule 14; block D12.6 / D12.10; spec
//! `specs/D12.10-apply/spec.md`).
//!
//! Mapping:
//! - Child 0 of `BaseExecutorV2` is `OuterExec`, child 1 is `InnerExec` (matching Go's
//!   `NewBaseExecutor(..., outerExec, innerExec)` in `buildApply`).
//! - `Open` opens ONLY `OuterExec` (never `InnerExec`). `InnerExec` is opened and closed
//!   once per cache-missed outer row inside `fetch_all_inners` (always closed on error,
//!   matching Go's `defer terror.Log(exec.Close(e.InnerExec))`).
//! - `Close` registers `JoinRuntimeStats` with `ConcurrencyInfo("concurrency", 0)` (Go's
//!   lowercase label for serial Apply) and closes `OuterExec`.

use std::sync::Arc;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::list::{List, new_list, new_list_with_mem_tracker};
use tidb_memory::tracker::{LabelForInnerList, Tracker, new_tracker};

use super::apply_join_core::{
    ApplyExecCtx, NestedLoopApplyCore, OuterRowStep, bind_outer_row_and_encode_key,
    build_apply_runtime_stats, filter_and_append_inner_chunk,
};
use super::hash_join_v1_core::agg_executor_tree_input_empty;
use super::joiner::Joiner;
use crate::exec::ExecCtx;
use crate::internal::applycache::{ApplyCache, new_apply_cache};
use crate::internal::exec::executor::{self as exec, BaseExecutorV2, Executor};
use tidb_expression::{CorrelatedColumn, ExprRef};

/// NestedLoopApplyExec is the executor for apply.
pub struct NestedLoopApplyExec {
    pub base: BaseExecutorV2,
    pub core: NestedLoopApplyCore,

    outer_chunk: Option<Chunk>,
    inner_chunk: Option<Chunk>,
    /// Reusable `List` buffer when `can_use_cache == false` (`Arc::make_mut` reuses it in place).
    reusable_inner_list: Option<Arc<List>>,
    cache: Option<Arc<ApplyCache>>,

    mem_tracker: Option<Arc<Tracker>>,
    inner_list_tracker: Option<Arc<Tracker>>,
    stmt_runtime_stats_coll: Option<Arc<tidb_execdetails::execdetails::RuntimeStatsColl>>,
}

/// Parts required to build a [`NestedLoopApplyExec`] (Go's struct literal in `buildApply`).
pub struct NestedLoopApplyParts {
    /// Base executor with `[outer_exec, inner_exec]` as its two children.
    pub base: BaseExecutorV2,
    pub ctx: ApplyExecCtx,
    pub inner_filter: Vec<ExprRef>,
    pub outer_filter: Vec<ExprRef>,
    pub joiner: Box<dyn Joiner>,
    pub can_use_cache: bool,
    pub outer_schema: Vec<Arc<CorrelatedColumn>>,
    pub outer: bool,
}

/// Constructs a [`NestedLoopApplyExec`].
// glue: Go struct literal NestedLoopApplyExec{...} (buildApply)
pub fn new_nested_loop_apply_exec(parts: NestedLoopApplyParts) -> NestedLoopApplyExec {
    NestedLoopApplyExec {
        base: parts.base,
        core: NestedLoopApplyCore::new(
            parts.ctx,
            parts.inner_filter,
            parts.outer_filter,
            parts.joiner,
            parts.can_use_cache,
            parts.outer_schema,
            parts.outer,
        ),
        outer_chunk: None,
        inner_chunk: None,
        reusable_inner_list: None,
        cache: None,
        mem_tracker: None,
        inner_list_tracker: None,
        stmt_runtime_stats_coll: None,
    }
}

impl NestedLoopApplyExec {
    // go: NestedLoopApplyExec.fetchSelectedOuterRow L2 (uses row index into outer_chunk instead of *chunk.Row [M-ROW])
    async fn fetch_selected_outer_row(
        &mut self,
        ctx: &ExecCtx,
        req: &mut Chunk,
    ) -> Result<Option<usize>, Error> {
        loop {
            {
                let outer_chunk = self
                    .outer_chunk
                    .as_ref()
                    .expect("NestedLoopApplyExec.Open initialized outer_chunk");
                match self.core.step_outer_chunk(outer_chunk, req) {
                    OuterRowStep::Selected(idx) => return Ok(Some(idx)),
                    OuterRowStep::OutputFull => return Ok(None),
                    OuterRowStep::NeedOuterChunk => {}
                }
            }

            let outer_chunk = self
                .outer_chunk
                .as_mut()
                .expect("NestedLoopApplyExec.Open initialized outer_chunk");
            let outer_exec = self.base.meta.children(0);
            exec::next(ctx, outer_exec.as_mut(), outer_chunk).await?;
            if outer_chunk.num_rows() == 0 {
                return Ok(None);
            }
            let agg_empty = self.core.is_first_outer_chunk
                && outer_chunk.num_rows() == 1
                && agg_executor_tree_input_empty(self.base.meta.children(0).as_ref());
            let outer_chunk = self
                .outer_chunk
                .as_mut()
                .expect("NestedLoopApplyExec.Open initialized outer_chunk");
            self.core.prepare_outer_chunk(outer_chunk, agg_empty)?;
        }
    }

    /// fetchAllInners reads all data from the inner table and stores them in a List.
    // go: NestedLoopApplyExec.fetchAllInners L2 (passes child_ctx with outer row's EvalState [N4 §3.4]; closes InnerExec on every path [M-DEFER])
    async fn fetch_all_inners(&mut self, child_ctx: &ExecCtx) -> Result<Arc<List>, Error> {
        let inner_types: Vec<_> = exec::ret_types(self.base.meta.children(1).as_ref())
            .iter()
            .map(|f| (**f).clone())
            .collect();
        let init_cap = self.init_cap().max(0) as usize;
        let max_chunk_size = self.max_chunk_size().max(0) as usize;
        let inner_tracker = Arc::clone(
            self.inner_list_tracker
                .as_ref()
                .expect("NestedLoopApplyExec.Open initialized inner_list_tracker"),
        );

        let open_res = {
            let inner_exec = self.base.meta.children(1);
            exec::open(child_ctx, inner_exec.as_mut()).await
        };
        if let Err(err) = open_res {
            let inner_exec = self.base.meta.children(1);
            if let Err(close_err) = exec::close(inner_exec.as_mut()).await {
                let msg = close_err.to_string();
                tidb_base::log_error!("close inner executor failed", "error" => msg.as_str());
            }
            return Err(err);
        }

        // Release any previous reference held by core so `reusable_inner_list` has strong_count == 1.
        self.core.inner_list = None;
        let mut target_list = if self.core.can_use_cache {
            // Create a fresh unattached List so each cached entry tracks only its own chunks
            // and ApplyCache accounts for it once under LabelForApplyCache (matching parallel_apply.go:315).
            new_list(inner_types, init_cap, max_chunk_size)
        } else {
            let mut list = match self.reusable_inner_list.take().and_then(Arc::into_inner) {
                Some(l) => l,
                None => {
                    new_list_with_mem_tracker(inner_types, init_cap, max_chunk_size, inner_tracker)
                }
            };
            if let Err(err) = list.reset() {
                let inner_exec = self.base.meta.children(1);
                if let Err(close_err) = exec::close(inner_exec.as_mut()).await {
                    let msg = close_err.to_string();
                    tidb_base::log_error!("close inner executor failed", "error" => msg.as_str());
                }
                return Err(err);
            }
            list
        };

        let fetch_res: Result<(), Error> = async {
            let inner_chunk = self
                .inner_chunk
                .as_mut()
                .expect("NestedLoopApplyExec.Open initialized inner_chunk");
            loop {
                {
                    let inner_exec = self.base.meta.children(1);
                    exec::next(child_ctx, inner_exec.as_mut(), inner_chunk).await?;
                }
                if inner_chunk.num_rows() == 0 {
                    return Ok(());
                }
                filter_and_append_inner_chunk(
                    &self.core.ctx,
                    &child_ctx.eval_state,
                    &mut self.core.inner_rpn,
                    &self.core.inner_filter,
                    inner_chunk,
                    &mut self.core.inner_selected,
                    &mut target_list,
                )?;
            }
        }
        .await;

        let close_res = {
            let inner_exec = self.base.meta.children(1);
            exec::close(inner_exec.as_mut()).await
        };
        if let Err(close_err) = close_res {
            let msg = close_err.to_string();
            tidb_base::log_error!("close inner executor failed", "error" => msg.as_str());
        }
        fetch_res?;

        let arc_list = Arc::new(target_list);
        if !self.core.can_use_cache {
            self.reusable_inner_list = Some(Arc::clone(&arc_list));
        }
        Ok(arc_list)
    }
    /// Zeroes and detaches the executor's memory tracker from the statement tracker (N3 §3.5).
    // glue: N3 §3.5 tracker cleanup on Close, re-Open, and Drop
    fn release_mem_tracker(&mut self) {
        self.core.inner_list = None;
        self.reusable_inner_list = None;
        self.cache = None;
        self.inner_list_tracker = None;
        if let Some(t) = self.mem_tracker.take() {
            let _ = t.replace_bytes_used(0);
            let _ = t.detach();
        }
    }
}

impl Drop for NestedLoopApplyExec {
    // glue: N3 §3.5 (if dropped without Close, zero and detach mem_tracker from statement tracker)
    fn drop(&mut self) {
        self.release_mem_tracker();
    }
}

#[async_trait]
impl Executor for NestedLoopApplyExec {
    // glue: M-SELF
    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }

    // glue: M-SELF
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }

    /// Open implements the Executor interface.
    // go: NestedLoopApplyExec.Open L2 (opens only OuterExec; allocates trackers and ApplyCache; captures parent EvalState [N4 §3.4])
    async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        self.release_mem_tracker();
        {
            let outer_exec = self.base.meta.children(0);
            exec::open(ctx, outer_exec.as_mut()).await?;
        }
        self.core.reset_for_open(ctx.eval_state.clone());
        self.stmt_runtime_stats_coll = ctx
            .stmt
            .runtime_stats_coll
            .clone()
            .or_else(|| self.core.ctx.stmt_runtime_stats_coll.clone());

        let outer_chunk = exec::try_new_cache_chunk(self.base.meta.children(0).as_ref());
        let inner_chunk = exec::try_new_cache_chunk(self.base.meta.children(1).as_ref());
        self.outer_chunk = Some(outer_chunk);
        self.inner_chunk = Some(inner_chunk);

        let mem_tracker = new_tracker(self.base.meta.id(), -1);
        if let Some(stmt_tracker) = ctx.stmt.mem_tracker.as_ref().or(self
            .core
            .ctx
            .stmt_mem_tracker
            .as_ref())
        {
            mem_tracker.attach_to(stmt_tracker)?;
        }
        // Store immediately after attach_to so Drop cleans it up if a later fallible step fails.
        self.mem_tracker = Some(Arc::clone(&mem_tracker));

        let inner_list_tracker = new_tracker(LabelForInnerList, -1);
        inner_list_tracker.attach_to(&mem_tracker)?;
        let inner_types: Vec<_> = exec::ret_types(self.base.meta.children(1).as_ref())
            .iter()
            .map(|f| (**f).clone())
            .collect();
        let init_cap = self.init_cap().max(0) as usize;
        let max_chunk_size = self.max_chunk_size().max(0) as usize;
        self.reusable_inner_list = Some(Arc::new(new_list_with_mem_tracker(
            inner_types,
            init_cap,
            max_chunk_size,
            Arc::clone(&inner_list_tracker),
        )));
        self.inner_list_tracker = Some(inner_list_tracker);

        if self.core.can_use_cache {
            let cache = Arc::new(new_apply_cache(self.core.ctx.mem_quota_apply_cache)?);
            cache.get_mem_tracker().attach_to(&mem_tracker)?;
            self.cache = Some(cache);
        } else {
            self.cache = None;
        }
        Ok(())
    }

    /// Close implements the Executor interface.
    // go: NestedLoopApplyExec.Close L1
    async fn close(&mut self) -> Result<(), Error> {
        self.release_mem_tracker();
        if self.base.stats.runtime_stats().is_some()
            && let Some(coll) = &self.stmt_runtime_stats_coll
        {
            let runtime_stats = build_apply_runtime_stats(
                self.core.can_use_cache,
                self.core.cache_hit_counter,
                self.core.cache_access_counter,
                "concurrency",
                0,
            );
            coll.register_stats(self.base.meta.id() as i64, Box::new(runtime_stats));
        }
        let outer_exec = self.base.meta.children(0);
        exec::close(outer_exec.as_mut()).await
    }

    /// Next implements the Executor interface.
    // go: NestedLoopApplyExec.Next L2 (drives sync NestedLoopApplyCore with async child I/O, rule 14)
    async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        loop {
            if self.core.inner_exhausted() {
                {
                    let outer_chunk = self
                        .outer_chunk
                        .as_ref()
                        .expect("NestedLoopApplyExec.Open initialized outer_chunk");
                    self.core.finish_prev_outer_row(outer_chunk, req);
                }
                self.core.outer_row_idx = None;
                if req.is_full() {
                    return Ok(());
                }

                let next_outer = self.fetch_selected_outer_row(ctx, req).await?;
                let Some(outer_idx) = next_outer else {
                    return Ok(());
                };
                self.core.outer_row_idx = Some(outer_idx);
                self.core.has_match = false;
                self.core.has_null = false;

                let (inner_eval_state, key) = {
                    let outer_chunk = self
                        .outer_chunk
                        .as_ref()
                        .expect("NestedLoopApplyExec.Open initialized outer_chunk");
                    bind_outer_row_and_encode_key(
                        &self.core.parent_eval_state,
                        &self.core.outer_schema,
                        outer_chunk.get_row(outer_idx),
                        &ctx.stmt,
                        self.core.can_use_cache,
                    )?
                };

                let inner_list = if self.core.can_use_cache {
                    self.core.cache_access_counter += 1;
                    let cache = self
                        .cache
                        .as_ref()
                        .expect("NestedLoopApplyExec.Open initialized cache");
                    if let Some(cached) = cache.get(&key)? {
                        self.core.cache_hit_counter += 1;
                        cached
                    } else {
                        let child_ctx = ctx.with_eval_state(inner_eval_state.clone());
                        let fetched = self.fetch_all_inners(&child_ctx).await?;
                        let _ = self
                            .cache
                            .as_ref()
                            .expect("cache initialized")
                            .set(key, Arc::clone(&fetched))?;
                        fetched
                    }
                } else {
                    let child_ctx = ctx.with_eval_state(inner_eval_state.clone());
                    self.fetch_all_inners(&child_ctx).await?
                };

                self.core.begin_inner_match(inner_list, inner_eval_state);
            }

            let is_full = {
                let outer_chunk = self
                    .outer_chunk
                    .as_ref()
                    .expect("NestedLoopApplyExec.Open initialized outer_chunk");
                self.core.match_inners(outer_chunk, req)?
            };
            if is_full {
                return Ok(());
            }
        }
    }
}
