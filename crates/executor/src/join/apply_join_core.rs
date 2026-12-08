//! go-file: pkg/executor/join/hash_join_v1.go
//!
//! Single-threaded synchronous core of `NestedLoopApplyExec` and shared core helpers for
//! `ParallelNestedLoopApplyExec` (CLAUDE.md rule 14; block D12.6 / D12.10; spec
//! `specs/D12.10-apply/spec.md`).
//!
//! Mapping:
//! - Go stores `*chunk.Row` (`outerRow`) and `chunk.Iterator` (`innerIter`) borrowing from
//!   `OuterChunk` and `InnerList`. Rust avoids self-referential borrows by storing an
//!   `Option<usize>` row index into `outer_chunk` and a [`ListCursor`] (`chk_idx`,
//!   `row_idx`) into an `Arc<List>`, bridged to `Joiner::try_to_match_inners` via
//!   [`ListCursorIter`].
//! - Correlated column values are written into a per-execution [`EvalState`] (N4 §3.4)
//!   rather than mutating shared `CorrelatedColumn.Data` pointers (CLAUDE.md rule 9), so
//!   immutable physical plans and concurrent Apply workers share expressions safely and
//!   nested correlated Apply inherits parent correlated slots automatically.
//! - Go's `sessionctx.Context` is replaced by the frozen [`ApplyExecCtx`] (N2, M-CTX).

use std::sync::Arc;

use tidb_base::Error;
use tidb_chunk::chunk::{self, Chunk};
use tidb_chunk::iterator::Iterator as ChunkIterator;
use tidb_chunk::list::List;
use tidb_chunk::row::Row;
use tidb_codec::codec::encode_key;
use tidb_execdetails::execdetails::{ConcurrencyInfo, RuntimeStatsColl};
use tidb_expression::chunk_executor::vectorized_filter;
use tidb_expression::eval::RpnState;
use tidb_expression::expression::EvalState;
use tidb_expression::{CorrelatedColumn, ExprRef};
use tidb_memory::tracker::Tracker;
use tidb_sessionctx::exprctx::EvalContextRef;
use tidb_sessionctx::stmtctx::StatementContext;

use super::hash_join_v1_core::{JoinRuntimeStats, new_join_runtime_stats};
use super::joiner::Joiner;

/// Frozen session fields read by [`super::apply_join::NestedLoopApplyExec`] and
/// [`super::parallel_apply::ParallelNestedLoopApplyExec`] (N2, M-CTX).
#[derive(Clone)]
pub struct ApplyExecCtx {
    /// `ctx.GetExprCtx().GetEvalCtx()`.
    pub eval_ctx: EvalContextRef,
    /// `ctx.GetSessionVars().EnableVectorizedExpression`.
    pub enable_vectorized_expression: bool,
    /// `ctx.GetSessionVars().MemQuotaApplyCache`.
    pub mem_quota_apply_cache: i64,
    /// `ctx.GetSessionVars().StmtCtx.MemTracker`.
    pub stmt_mem_tracker: Option<Arc<Tracker>>,
    /// `ctx.GetSessionVars().StmtCtx.RuntimeStatsColl`.
    pub stmt_runtime_stats_coll: Option<Arc<RuntimeStatsColl>>,
}

/// Resumable row cursor over an immutable [`List`] (`Arc<List>`), replacing Go's
/// self-referential `chunk.Iterator` field (`e.innerIter` / `e.innerIter[id]`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ListCursor {
    chk_idx: usize,
    row_idx: usize,
}

impl ListCursor {
    /// Positions the cursor at the first row of `list` (or at end if `list` is empty).
    // glue: Iterator4List.Begin without borrowing List across Next calls (M-ROW)
    pub fn begin(list: &List) -> ListCursor {
        let mut chk_idx = 0;
        while chk_idx < list.num_chunks() && list.get_chunk(chk_idx).num_rows() == 0 {
            chk_idx += 1;
        }
        ListCursor {
            chk_idx,
            row_idx: 0,
        }
    }

    /// Returns a cursor positioned at the end of `list`.
    // glue: Iterator4List at End
    pub fn end(list: &List) -> ListCursor {
        ListCursor {
            chk_idx: list.num_chunks(),
            row_idx: 0,
        }
    }

    /// Whether the cursor has reached the end of `list`.
    // glue: iter.Current() == iter.End()
    #[inline]
    pub fn is_end(&self, list: &List) -> bool {
        self.chk_idx >= list.num_chunks()
    }
}

/// Short-lived [`ChunkIterator`] adapter borrowing an immutable [`List`] and a mutable
/// [`ListCursor`] for one `Joiner::try_to_match_inners` call.
pub struct ListCursorIter<'a> {
    list: &'a List,
    cursor: &'a mut ListCursor,
}

impl<'a> ListCursorIter<'a> {
    /// Wraps `list` and `cursor` as a `chunk::Iterator`.
    // glue: adapter from Arc<List> + ListCursor to chunk::Iterator
    pub fn new(list: &'a List, cursor: &'a mut ListCursor) -> ListCursorIter<'a> {
        ListCursorIter { list, cursor }
    }
}

impl<'a> ChunkIterator<'a> for ListCursorIter<'a> {
    // glue: Iterator4List.Begin over ListCursor
    fn begin(&mut self) -> Row<'a> {
        *self.cursor = ListCursor::begin(self.list);
        self.current()
    }

    // glue: Iterator4List.Next over ListCursor
    fn next(&mut self) -> Row<'a> {
        if self.cursor.chk_idx >= self.list.num_chunks() {
            return Row::default();
        }
        let cur_chk = self.list.get_chunk(self.cursor.chk_idx);
        self.cursor.row_idx += 1;
        if self.cursor.row_idx >= cur_chk.num_rows() {
            self.cursor.chk_idx += 1;
            self.cursor.row_idx = 0;
            while self.cursor.chk_idx < self.list.num_chunks()
                && self.list.get_chunk(self.cursor.chk_idx).num_rows() == 0
            {
                self.cursor.chk_idx += 1;
            }
        }
        self.current()
    }

    // glue: Iterator4List.Len over ListCursor
    fn len(&self) -> usize {
        self.list.len()
    }

    // glue: Iterator4List.Current over ListCursor
    fn current(&self) -> Row<'a> {
        if self.cursor.chk_idx >= self.list.num_chunks() {
            return Row::default();
        }
        self.list
            .get_chunk(self.cursor.chk_idx)
            .get_row(self.cursor.row_idx)
    }

    // glue: Iterator4List.ReachEnd over ListCursor
    fn reach_end(&mut self) {
        self.cursor.chk_idx = self.list.num_chunks();
        self.cursor.row_idx = 0;
    }

    // glue: Iterator4List.Error over ListCursor
    fn error(&self) -> Option<&Error> {
        None
    }
}

/// Binds an outer row's correlated column datums into a per-execution [`EvalState`] (cloned
/// from `parent_eval_state` so enclosing Apply scopes are preserved) and, when `encode_cache_key`
/// is true, encodes the apply-cache key via `codec::encode_key` + `stmt_ctx.handle_error`.
///
/// Reuses `reuse_state` in place when its `Arc` is unshared (`strong_count == 1`).
// go-part: NestedLoopApplyExec.Next L2 (correlated values written to EvalState rather than mutating CorrelatedColumn.Data [N4 §3.4, rule 9])
pub fn bind_outer_row_and_encode_key(
    parent_eval_state: &EvalState,
    outer_schema: &[Arc<CorrelatedColumn>],
    outer_row: Row<'_>,
    stmt_ctx: &StatementContext,
    encode_cache_key: bool,
) -> Result<(EvalState, Vec<u8>), Error> {
    let mut inner_state = parent_eval_state.clone();
    let mut key = Vec::new();
    let loc = if encode_cache_key {
        Some(stmt_ctx.time_zone())
    } else {
        None
    };
    for col in outer_schema {
        let datum = outer_row.get_datum(col.column.index as usize, &col.column.ret_type);
        if let Some(tz) = &loc {
            let enc_res = encode_key(tz, &mut key, std::slice::from_ref(&datum));
            if let Err(err) = enc_res {
                stmt_ctx.handle_error(err)?;
            }
        }
        inner_state.set_correlated(col, datum);
    }
    Ok((inner_state, key))
}

/// Builds the `JoinRuntimeStats` registered on `Close` by both serial and parallel Apply.
// go-part: NestedLoopApplyExec.Close L1
pub fn build_apply_runtime_stats(
    use_cache: bool,
    cache_hit_counter: u64,
    cache_access_counter: u64,
    concurrency_label: &'static str,
    concurrency: i64,
) -> JoinRuntimeStats {
    let stats = new_join_runtime_stats();
    if use_cache {
        let hit_ratio = if cache_access_counter > 0 {
            cache_hit_counter as f64 / cache_access_counter as f64
        } else {
            0.0
        };
        stats.set_cache_info(true, hit_ratio);
    } else {
        stats.set_cache_info(false, 0.0);
    }
    stats
        .base
        .set_concurrency_info(&[ConcurrencyInfo::new(concurrency_label, concurrency)]);
    stats
}

/// Filters `inner_chunk` with `inner_filter` under `inner_eval_state` and appends selected
/// rows to `target_list`.
// go-part: NestedLoopApplyExec.fetchAllInners L2 (uses EvalState + RpnState [N4 §3.4])
pub fn filter_and_append_inner_chunk(
    ctx: &ApplyExecCtx,
    inner_eval_state: &EvalState,
    rpn: &mut RpnState,
    inner_filter: &[ExprRef],
    inner_chunk: &mut Chunk,
    selected_buf: &mut Vec<bool>,
    target_list: &mut List,
) -> Result<(), Error> {
    let selected = vectorized_filter(
        &*ctx.eval_ctx,
        inner_eval_state,
        rpn,
        ctx.enable_vectorized_expression,
        inner_filter,
        inner_chunk,
        std::mem::take(selected_buf),
    )?;
    *selected_buf = selected;
    for (i, &sel) in selected_buf.iter().enumerate().take(inner_chunk.num_rows()) {
        if sel {
            target_list.append_row(inner_chunk.get_row(i))?;
        }
    }
    Ok(())
}

/// Result of advancing the outer chunk cursor inside [`NestedLoopApplyCore::step_outer_chunk`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OuterRowStep {
    /// Selected outer row at `outer_chunk.get_row(idx)`.
    Selected(usize),
    /// The current outer chunk is exhausted; caller must fetch the next outer chunk.
    NeedOuterChunk,
    /// Output chunk `req` became full while emitting unmatched outer rows; return from `Next`.
    OutputFull,
}

/// Single-threaded synchronous state machine for [`super::apply_join::NestedLoopApplyExec`]
/// (CLAUDE.md rule 14).
pub struct NestedLoopApplyCore {
    pub ctx: ApplyExecCtx,
    pub inner_filter: Vec<ExprRef>,
    pub outer_filter: Vec<ExprRef>,
    pub joiner: Box<dyn Joiner>,

    pub can_use_cache: bool,
    pub cache_hit_counter: u64,
    pub cache_access_counter: u64,

    pub outer_schema: Vec<Arc<CorrelatedColumn>>,
    pub outer: bool,

    pub outer_chunk_cursor: usize,
    pub is_first_outer_chunk: bool,
    pub outer_selected: Vec<bool>,
    pub inner_selected: Vec<bool>,

    /// Active inner rows for the current `outer_row_idx`, shared as `Arc<List>` so cached
    /// lists and freshly fetched lists use one uniform representation.
    pub inner_list: Option<Arc<List>>,
    pub inner_cursor: ListCursor,
    /// Current outer row index in `outer_chunk` (`None` before first match or after EOF/full).
    pub outer_row_idx: Option<usize>,
    pub has_match: bool,
    pub has_null: bool,

    /// Enclosing execution's `EvalState` captured on `Open` (for `outer_filter` and nested Apply).
    pub parent_eval_state: EvalState,
    pub outer_rpn: RpnState,
    pub inner_rpn: RpnState,
}

impl NestedLoopApplyCore {
    /// Creates a new core for `NestedLoopApplyExec`.
    // glue: Go struct literal NestedLoopApplyExec{...} (rule 14 core)
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        ctx: ApplyExecCtx,
        inner_filter: Vec<ExprRef>,
        outer_filter: Vec<ExprRef>,
        joiner: Box<dyn Joiner>,
        can_use_cache: bool,
        outer_schema: Vec<Arc<CorrelatedColumn>>,
        outer: bool,
    ) -> NestedLoopApplyCore {
        NestedLoopApplyCore {
            ctx,
            inner_filter,
            outer_filter,
            joiner,
            can_use_cache,
            cache_hit_counter: 0,
            cache_access_counter: 0,
            outer_schema,
            outer,
            outer_chunk_cursor: 0,
            is_first_outer_chunk: true,
            outer_selected: Vec::with_capacity(chunk::InitialCapacity),
            inner_selected: Vec::with_capacity(chunk::InitialCapacity),
            inner_list: None,
            inner_cursor: ListCursor::default(),
            outer_row_idx: None,
            has_match: false,
            has_null: false,
            parent_eval_state: EvalState::new(),
            outer_rpn: RpnState::default(),
            inner_rpn: RpnState::default(),
        }
    }

    /// Resets per-execution state on `Open`.
    // go-part: NestedLoopApplyExec.Open L1
    pub fn reset_for_open(&mut self, parent_eval_state: EvalState) {
        self.parent_eval_state = parent_eval_state.clone();
        self.joiner.set_eval_state(parent_eval_state);
        self.outer_chunk_cursor = 0;
        self.is_first_outer_chunk = true;
        self.outer_selected.clear();
        self.inner_selected.clear();
        self.inner_list = None;
        self.inner_cursor = ListCursor::default();
        self.outer_row_idx = None;
        self.has_match = false;
        self.has_null = false;
        self.cache_hit_counter = 0;
        self.cache_access_counter = 0;
    }

    /// Whether the current inner iterator is absent or exhausted (`e.innerIter == nil || Current == End`).
    // go-part: NestedLoopApplyExec.Next L1
    pub fn inner_exhausted(&self) -> bool {
        match &self.inner_list {
            None => true,
            Some(list) => self.inner_cursor.is_end(list),
        }
    }

    /// Handles an unmatched previous outer row before moving to the next outer row.
    // go-part: NestedLoopApplyExec.Next L1
    pub fn finish_prev_outer_row(&mut self, outer_chunk: &Chunk, req: &mut Chunk) {
        if let Some(idx) = self.outer_row_idx
            && !self.has_match
        {
            self.joiner
                .on_miss_match(self.has_null, outer_chunk.get_row(idx), req);
        }
    }

    /// Evaluates `outer_filter` over a freshly fetched non-empty `outer_chunk`, applying
    /// Go's `aggExecutorTreeInputEmpty` rule on the first chunk (`hash_join_v1.go:1287-1289`).
    // go-part: NestedLoopApplyExec.fetchSelectedOuterRow L1
    pub fn prepare_outer_chunk(
        &mut self,
        outer_chunk: &mut Chunk,
        agg_tree_input_empty: bool,
    ) -> Result<(), Error> {
        let selected = vectorized_filter(
            &*self.ctx.eval_ctx,
            &self.parent_eval_state,
            &mut self.outer_rpn,
            self.ctx.enable_vectorized_expression,
            &self.outer_filter,
            outer_chunk,
            std::mem::take(&mut self.outer_selected),
        )?;
        self.outer_selected = selected;
        // For cases like `select count(1), (select count(1) from s where s.a > t.a) as sub from t where t.a = 1`,
        // if outer child has no row satisfying `t.a = 1`, `sub` should be `null` instead of `0`;
        // the outer `count(1)` produces one row <0, null> over empty input, so mark it not selected
        // to trigger the mismatch join procedure.
        if self.is_first_outer_chunk
            && outer_chunk.num_rows() == 1
            && self.outer_selected[0]
            && agg_tree_input_empty
        {
            self.outer_selected[0] = false;
        }
        self.is_first_outer_chunk = false;
        self.outer_chunk_cursor = 0;
        Ok(())
    }

    /// Advances through the current `outer_chunk`, emitting `OnMissMatch` for filtered-out
    /// outer rows when `self.outer` is true.
    // go-part: NestedLoopApplyExec.fetchSelectedOuterRow L1
    pub fn step_outer_chunk(&mut self, outer_chunk: &Chunk, req: &mut Chunk) -> OuterRowStep {
        while self.outer_chunk_cursor < outer_chunk.num_rows() {
            let idx = self.outer_chunk_cursor;
            let selected = self.outer_selected[idx];
            self.outer_chunk_cursor += 1;
            if selected {
                return OuterRowStep::Selected(idx);
            } else if self.outer {
                self.joiner
                    .on_miss_match(false, outer_chunk.get_row(idx), req);
                if req.is_full() {
                    return OuterRowStep::OutputFull;
                }
            }
        }
        OuterRowStep::NeedOuterChunk
    }

    /// Starts matching a newly selected outer row (`outer_row_idx`) with `inner_list`.
    // go-part: NestedLoopApplyExec.Next L1
    pub fn begin_inner_match(&mut self, inner_list: Arc<List>, inner_eval_state: EvalState) {
        self.inner_cursor = ListCursor::begin(&inner_list);
        self.inner_list = Some(inner_list);
        self.joiner.set_eval_state(inner_eval_state);
    }

    /// Joins the current `outer_row_idx` against the remaining inner rows in `self.inner_list`.
    /// Returns `Ok(true)` if `req` is full after the call.
    // go-part: NestedLoopApplyExec.Next L1
    pub fn match_inners(&mut self, outer_chunk: &Chunk, req: &mut Chunk) -> Result<bool, Error> {
        let outer_row = outer_chunk.get_row(
            self.outer_row_idx
                .expect("outer_row_idx set before match_inners"),
        );
        let list = self
            .inner_list
            .as_ref()
            .expect("inner_list set before match_inners");
        let mut iter = ListCursorIter::new(list, &mut self.inner_cursor);
        let (matched, is_null) = self.joiner.try_to_match_inners(outer_row, &mut iter, req)?;
        self.has_match = self.has_match || matched;
        self.has_null = self.has_null || is_null;
        Ok(req.is_full())
    }
}
