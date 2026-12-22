//! go-file: pkg/executor/window.go
//!
//! `WindowExec` and its three frame processors (`aggWindowProcessor`,
//! `rowFrameWindowProcessor`, `rangeFrameWindowProcessor`) — block D12.9.
//!
//! Mapping notes:
//! - Input chunks from child are wrapped in `Arc<Chunk>` so `group_rows` holds zero-copy
//!   [`RowHandle`]s (`M-ROW`) that can live across chunks without borrowing `&self` while
//!   `result_chunks` are mutated.
//! - Go's `windowProcessor` interface is represented as an enum [`WindowProcessor`] over the
//!   three concrete processors (`Agg`, `RowFrame`, `RangeFrame`) so every Go method retains its
//!   exact signature and provenance.
//! - `WindowExec` reads the evaluation context from the session when built (`N2`) and captures
//!   `EvalState` in `open` (`N4 §3.4`).

use std::collections::VecDeque;
use std::sync::Arc;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::row::RowHandle;
use tidb_expression::Column;
use tidb_expression::expression::EvalState;
use tidb_parser::ast::BoundType;
use tidb_planner::logicalop::FrameBound;
use tidb_sessionctx::exprctx::EvalContextRef;

use crate::aggfuncs::{AggFunc, PartialResult};
use crate::exec::ExecCtx;
use crate::internal::exec::executor::{self as exec, BaseExecutor, BaseExecutorV2, Executor};
use crate::internal::vecgroupchecker::VecGroupChecker;

/// WindowExec is the executor for window functions.
pub struct WindowExec {
    pub(crate) base: BaseExecutor,

    pub(crate) group_checker: VecGroupChecker,
    /// `child_result` stores the child chunk (`Arc<Chunk>` for zero-copy `RowHandle`s, M-ROW).
    child_result: Option<Arc<Chunk>>,
    /// `executed` indicates the child executor is drained or something unexpected happened.
    executed: bool,
    /// `result_chunks` stores the chunks to return.
    result_chunks: VecDeque<Chunk>,
    /// `remaining_rows_in_chunk` indicates how many rows in `result_chunks[i]` are not prepared.
    remaining_rows_in_chunk: VecDeque<usize>,

    pub(crate) num_window_funcs: usize,
    pub(crate) processor: WindowProcessor,

    /// Evaluation context read from the session when built (N2).
    eval_ctx: EvalContextRef,
    /// Per-execution evaluation state captured in `open` (N4 §3.4).
    eval_state: EvalState,
}

impl WindowExec {
    /// Constructs a new [`WindowExec`].
    // glue: WindowExec composite literal (executorBuilder.buildWindow)
    pub fn new(
        base: BaseExecutor,
        group_checker: VecGroupChecker,
        num_window_funcs: usize,
        processor: WindowProcessor,
        eval_ctx: EvalContextRef,
    ) -> Self {
        Self {
            base,
            group_checker,
            child_result: None,
            executed: false,
            result_chunks: VecDeque::new(),
            remaining_rows_in_chunk: VecDeque::new(),
            num_window_funcs,
            processor,
            eval_ctx,
            eval_state: EvalState::default(),
        }
    }

    // go: WindowExec.preparedChunkAvailable L1
    fn prepared_chunk_available(&self) -> bool {
        !self.result_chunks.is_empty() && self.remaining_rows_in_chunk[0] == 0
    }

    // go: WindowExec.consumeOneGroup L1 [M-ROW]
    async fn consume_one_group(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        let mut group_rows: Vec<RowHandle> = Vec::new();
        if self.group_checker.is_exhausted() {
            let eof = self.fetch_child(ctx).await?;
            if eof {
                self.executed = true;
                return self.consume_group_rows(&mut group_rows);
            }
            let child_res = self.child_result.as_ref().expect("set by fetch_child");
            self.group_checker
                .split_into_groups(&self.eval_state, child_res)?;
        }
        let (begin, end) = self.group_checker.get_next_group();
        let child_res = self
            .child_result
            .as_ref()
            .expect("child_result set before get_next_group");
        group_rows.reserve(end - begin);
        for i in begin..end {
            group_rows.push(RowHandle::new(Arc::clone(child_res), i));
        }
        let child_num_rows = child_res.num_rows();
        if self.group_checker.is_exhausted() {
            // Release our extra `Arc<Chunk>` owner so returned `result_chunks` have unique column
            // ownership (N5a 3.2) once `group_rows` drops.
            self.child_result = None;
        }

        let mut meet_last_group = end == child_num_rows;
        while meet_last_group {
            meet_last_group = false;
            let eof = self.fetch_child(ctx).await?;
            if eof {
                self.executed = true;
                return self.consume_group_rows(&mut group_rows);
            }

            let child_res = self.child_result.as_ref().expect("set by fetch_child");
            let is_first_group_same_as_prev = self
                .group_checker
                .split_into_groups(&self.eval_state, child_res)?;

            if is_first_group_same_as_prev {
                let (begin, end) = self.group_checker.get_next_group();
                group_rows.reserve(end - begin);
                for i in begin..end {
                    group_rows.push(RowHandle::new(Arc::clone(child_res), i));
                }
                let child_num_rows = child_res.num_rows();
                if self.group_checker.is_exhausted() {
                    self.child_result = None;
                }
                meet_last_group = end == child_num_rows;
            }
        }
        self.consume_group_rows(&mut group_rows)
    }

    // go: WindowExec.consumeGroupRows L1 [M-ROW]
    fn consume_group_rows(&mut self, group_rows: &mut Vec<RowHandle>) -> Result<(), Error> {
        let mut remaining_rows_in_group = group_rows.len();
        if remaining_rows_in_group == 0 {
            return Ok(());
        }
        for i in 0..self.result_chunks.len() {
            let remained = self.remaining_rows_in_chunk[i].min(remaining_rows_in_group);
            self.remaining_rows_in_chunk[i] -= remained;
            remaining_rows_in_group -= remained;

            self.processor
                .consume_group_rows(&self.eval_ctx, &self.eval_state, group_rows)?;
            self.processor.append_result2_chunk(
                &self.eval_ctx,
                &self.eval_state,
                group_rows,
                &mut self.result_chunks[i],
                remained,
            )?;
            if remaining_rows_in_group == 0 {
                self.processor.reset_partial_result();
                break;
            }
        }
        Ok(())
    }

    // go: WindowExec.fetchChild L1 [M-ROW]
    async fn fetch_child(&mut self, ctx: &ExecCtx) -> Result<bool, Error> {
        let mut child_result = exec::try_new_cache_chunk(self.base.base.meta.children(0).as_ref());
        exec::next(
            ctx,
            self.base.base.meta.children(0).as_mut(),
            &mut child_result,
        )
        .await?;
        // No more data.
        let num_rows = child_result.num_rows();
        if num_rows == 0 {
            return Ok(true);
        }

        let mut result_chk = self.base.base.alloc.alloc_pool().alloc(
            self.base.base.meta.ret_field_types(),
            0,
            num_rows,
        );
        self.copy_chk(&child_result, &mut result_chk)?;
        self.result_chunks.push_back(result_chk);
        self.remaining_rows_in_chunk.push_back(num_rows);

        self.child_result = Some(Arc::new(child_result));
        Ok(false)
    }

    // go: WindowExec.copyChk L1
    fn copy_chk(&self, src: &Chunk, dst: &mut Chunk) -> Result<(), Error> {
        let schema = self.base.base.meta.schema();
        let columns = &schema.columns[..schema.columns.len() - self.num_window_funcs];
        for (i, col) in columns.iter().enumerate() {
            dst.make_ref_to(i, src, col.index as usize)?;
        }
        Ok(())
    }
}

#[async_trait]
impl Executor for WindowExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.WindowExec"
    }

    // glue: M-SELF
    fn base(&self) -> &BaseExecutorV2 {
        &self.base.base
    }

    // glue: M-SELF
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base.base
    }

    // glue: promoted BaseExecutor.Open + N4 EvalState capture and reopen reset (R84 / #1149: Go
    // WindowExec omits Open, leaving `executed = true` on Apply reopen and returning empty rows
    // or hanging under Shuffle; Rust intentionally resets per-execution state here).
    async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        self.eval_state = ctx.eval_state.clone();
        self.child_result = None;
        self.executed = false;
        self.result_chunks.clear();
        self.remaining_rows_in_chunk.clear();
        self.group_checker.reset();
        self.processor.reset_partial_result();
        self.base.base.open(ctx).await
    }

    /// Close implements the Executor Close interface.
    // go: WindowExec.Close L1
    async fn close(&mut self) -> Result<(), Error> {
        self.base.base.close().await
    }

    /// Next implements the Executor Next interface.
    // go: WindowExec.Next L1
    async fn next(&mut self, ctx: &ExecCtx, chk: &mut Chunk) -> Result<(), Error> {
        chk.reset();
        while !self.executed && !self.prepared_chunk_available() {
            if let Err(err) = self.consume_one_group(ctx).await {
                self.executed = true;
                return Err(err);
            }
        }
        if let Some(mut ready) = self.result_chunks.pop_front() {
            chk.swap_columns(&mut ready);
            self.remaining_rows_in_chunk.pop_front();
        }
        Ok(())
    }
}

/// `windowProcessor` is the dispatch enum for processing different kinds of windows.
pub enum WindowProcessor {
    Agg(AggWindowProcessor),
    RowFrame(RowFrameWindowProcessor),
    RangeFrame(RangeFrameWindowProcessor),
}

impl WindowProcessor {
    // glue: dispatch for windowProcessor.consumeGroupRows
    fn consume_group_rows(
        &mut self,
        eval_ctx: &EvalContextRef,
        eval_state: &EvalState,
        rows: &mut Vec<RowHandle>,
    ) -> Result<(), Error> {
        match self {
            WindowProcessor::Agg(p) => p.consume_group_rows(eval_ctx, eval_state, rows),
            WindowProcessor::RowFrame(p) => p.consume_group_rows(rows),
            WindowProcessor::RangeFrame(p) => p.consume_group_rows(rows),
        }
    }

    // glue: dispatch for windowProcessor.appendResult2Chunk
    fn append_result2_chunk(
        &mut self,
        eval_ctx: &EvalContextRef,
        eval_state: &EvalState,
        rows: &[RowHandle],
        chk: &mut Chunk,
        remained: usize,
    ) -> Result<(), Error> {
        match self {
            WindowProcessor::Agg(p) => p.append_result2_chunk(eval_ctx, chk, remained),
            WindowProcessor::RowFrame(p) => {
                p.append_result2_chunk(eval_ctx, eval_state, rows, chk, remained)
            }
            WindowProcessor::RangeFrame(p) => {
                p.append_result2_chunk(eval_ctx, eval_state, rows, chk, remained)
            }
        }
    }

    // glue: dispatch for windowProcessor.resetPartialResult
    fn reset_partial_result(&mut self) {
        match self {
            WindowProcessor::Agg(p) => p.reset_partial_result(),
            WindowProcessor::RowFrame(p) => p.reset_partial_result(),
            WindowProcessor::RangeFrame(p) => p.reset_partial_result(),
        }
    }
}

/// Whole-partition window processor (when `v.Frame == nil`).
pub struct AggWindowProcessor {
    pub(crate) window_funcs: Vec<Box<dyn AggFunc>>,
    pub(crate) partial_results: Vec<PartialResult>,
}

impl AggWindowProcessor {
    // go: aggWindowProcessor.consumeGroupRows L1 [M-ROW]
    fn consume_group_rows(
        &mut self,
        eval_ctx: &EvalContextRef,
        eval_state: &EvalState,
        rows: &mut Vec<RowHandle>,
    ) -> Result<(), Error> {
        for (i, window_func) in self.window_funcs.iter().enumerate() {
            window_func.update_partial_result_handles(
                &**eval_ctx,
                eval_state,
                rows,
                &mut self.partial_results[i],
            )?;
        }
        rows.clear();
        Ok(())
    }

    // go: aggWindowProcessor.appendResult2Chunk L1
    fn append_result2_chunk(
        &mut self,
        eval_ctx: &EvalContextRef,
        chk: &mut Chunk,
        mut remained: usize,
    ) -> Result<(), Error> {
        while remained > 0 {
            for (i, window_func) in self.window_funcs.iter().enumerate() {
                window_func.append_final_result2_chunk(
                    &**eval_ctx,
                    &mut self.partial_results[i],
                    chk,
                )?;
            }
            remained -= 1;
        }
        Ok(())
    }

    // go: aggWindowProcessor.resetPartialResult L1
    fn reset_partial_result(&mut self) {
        for (i, window_func) in self.window_funcs.iter().enumerate() {
            window_func.reset_partial_result(&mut self.partial_results[i]);
        }
    }
}

/// `ROWS`-frame window processor.
pub struct RowFrameWindowProcessor {
    pub(crate) window_funcs: Vec<Box<dyn AggFunc>>,
    pub(crate) partial_results: Vec<PartialResult>,
    pub(crate) start: FrameBound,
    pub(crate) end: FrameBound,
    pub(crate) cur_row_idx: u64,
}

impl RowFrameWindowProcessor {
    // go: rowFrameWindowProcessor.getStartOffset L1
    fn get_start_offset(&self, num_rows: u64) -> u64 {
        if self.start.unbounded {
            return 0;
        }
        match self.start.tp {
            BoundType::Preceding => self.cur_row_idx.saturating_sub(self.start.num),
            BoundType::Following => {
                let offset = self.cur_row_idx.wrapping_add(self.start.num);
                if offset >= num_rows { num_rows } else { offset }
            }
            BoundType::CurrentRow => self.cur_row_idx,
        }
    }

    // go: rowFrameWindowProcessor.getEndOffset L1
    fn get_end_offset(&self, num_rows: u64) -> u64 {
        if self.end.unbounded {
            return num_rows;
        }
        match self.end.tp {
            BoundType::Preceding => {
                if self.cur_row_idx >= self.end.num {
                    self.cur_row_idx - self.end.num + 1
                } else {
                    0
                }
            }
            BoundType::Following => {
                let offset = self.cur_row_idx.wrapping_add(self.end.num);
                if offset >= num_rows {
                    num_rows
                } else {
                    offset + 1
                }
            }
            BoundType::CurrentRow => self.cur_row_idx + 1,
        }
    }

    // go: rowFrameWindowProcessor.consumeGroupRows L1
    fn consume_group_rows(&mut self, _rows: &[RowHandle]) -> Result<(), Error> {
        Ok(())
    }

    // go: rowFrameWindowProcessor.appendResult2Chunk L1 [M-ROW]
    fn append_result2_chunk(
        &mut self,
        eval_ctx: &EvalContextRef,
        eval_state: &EvalState,
        rows: &[RowHandle],
        chk: &mut Chunk,
        mut remained: usize,
    ) -> Result<(), Error> {
        let num_rows = rows.len() as u64;
        let mut initialized_sliding_window = false;
        let mut last_start: u64 = 0;
        let mut last_end: u64 = 0;
        let get_row = |u: u64| rows[u as usize].row();

        while remained > 0 {
            let start = self.get_start_offset(num_rows);
            let end = self.get_end_offset(num_rows);
            self.cur_row_idx += 1;
            remained -= 1;
            let shift_start = start.wrapping_sub(last_start);
            let shift_end = end.wrapping_sub(last_end);

            if start >= end {
                for (i, window_func) in self.window_funcs.iter().enumerate() {
                    if initialized_sliding_window
                        && let Some(sliding) = window_func.as_sliding_window()
                    {
                        sliding.slide(
                            &**eval_ctx,
                            eval_state,
                            &get_row,
                            last_start,
                            last_end,
                            shift_start,
                            shift_end,
                            &mut self.partial_results[i],
                        )?;
                    }
                    window_func.append_final_result2_chunk(
                        &**eval_ctx,
                        &mut self.partial_results[i],
                        chk,
                    )?;
                }
                last_start = start;
                last_end = end;
                continue;
            }

            for (i, window_func) in self.window_funcs.iter_mut().enumerate() {
                let is_sliding = window_func.as_sliding_window().is_some();
                if is_sliding && initialized_sliding_window {
                    window_func.as_sliding_window().unwrap().slide(
                        &**eval_ctx,
                        eval_state,
                        &get_row,
                        last_start,
                        last_end,
                        shift_start,
                        shift_end,
                        &mut self.partial_results[i],
                    )?;
                } else {
                    // For MinMaxSlidingWindowAggFuncs, it needs the absolute value of each start
                    // of window, to compare whether elements inside deque are out of current
                    // window.
                    if let Some(min_max) = window_func.as_max_min_sliding_mut() {
                        min_max.set_window_start(start);
                    }
                    window_func.update_partial_result_handles(
                        &**eval_ctx,
                        eval_state,
                        &rows[start as usize..end as usize],
                        &mut self.partial_results[i],
                    )?;
                }
                window_func.append_final_result2_chunk(
                    &**eval_ctx,
                    &mut self.partial_results[i],
                    chk,
                )?;
                if !is_sliding {
                    window_func.reset_partial_result(&mut self.partial_results[i]);
                }
            }
            if !initialized_sliding_window {
                initialized_sliding_window = true;
            }
            last_start = start;
            last_end = end;
        }
        for (i, window_func) in self.window_funcs.iter().enumerate() {
            window_func.reset_partial_result(&mut self.partial_results[i]);
        }
        Ok(())
    }

    // go: rowFrameWindowProcessor.resetPartialResult L1
    fn reset_partial_result(&mut self) {
        self.cur_row_idx = 0;
    }
}

/// `RANGE`-frame window processor.
pub struct RangeFrameWindowProcessor {
    pub(crate) window_funcs: Vec<Box<dyn AggFunc>>,
    pub(crate) partial_results: Vec<PartialResult>,
    pub(crate) start: FrameBound,
    pub(crate) end: FrameBound,
    pub(crate) cur_row_idx: u64,
    pub(crate) last_start_offset: u64,
    pub(crate) last_end_offset: u64,
    pub(crate) order_by_cols: Vec<Arc<Column>>,
    /// `expected_cmp_result` is used to decide if one value is included in the frame.
    pub(crate) expected_cmp_result: i64,
}

impl RangeFrameWindowProcessor {
    // go: rangeFrameWindowProcessor.getStartOffset L1 [M-ROW]
    fn get_start_offset(
        &mut self,
        eval_ctx: &EvalContextRef,
        eval_state: &EvalState,
        rows: &[RowHandle],
    ) -> Result<u64, Error> {
        if self.start.unbounded {
            return Ok(0);
        }
        let num_rows = rows.len() as u64;
        while self.last_start_offset < num_rows {
            let mut res: i64 = 0;
            for i in 0..self.order_by_cols.len() {
                let cmp = self.start.cmp_funcs[i]
                    .as_ref()
                    .expect("range frame start cmp_func must be initialized");
                let (r, _is_null) = cmp.call(
                    &**eval_ctx,
                    eval_state,
                    &self.start.compare_cols[i],
                    &self.start.calc_funcs[i],
                    rows[self.last_start_offset as usize].row(),
                    rows[self.cur_row_idx as usize].row(),
                )?;
                res = r;
                if res != 0 {
                    break;
                }
            }
            // For asc, break when the current value is greater or equal to the calculated result;
            // For desc, break when the current value is less or equal to the calculated result.
            if res != self.expected_cmp_result {
                break;
            }
            self.last_start_offset += 1;
        }
        Ok(self.last_start_offset)
    }

    // go: rangeFrameWindowProcessor.getEndOffset L1 [M-ROW]
    fn get_end_offset(
        &mut self,
        eval_ctx: &EvalContextRef,
        eval_state: &EvalState,
        rows: &[RowHandle],
    ) -> Result<u64, Error> {
        let num_rows = rows.len() as u64;
        if self.end.unbounded {
            return Ok(num_rows);
        }
        while self.last_end_offset < num_rows {
            let mut res: i64 = 0;
            for i in 0..self.order_by_cols.len() {
                let cmp = self.end.cmp_funcs[i]
                    .as_ref()
                    .expect("range frame end cmp_func must be initialized");
                let (r, _is_null) = cmp.call(
                    &**eval_ctx,
                    eval_state,
                    &self.end.calc_funcs[i],
                    &self.end.compare_cols[i],
                    rows[self.cur_row_idx as usize].row(),
                    rows[self.last_end_offset as usize].row(),
                )?;
                res = r;
                if res != 0 {
                    break;
                }
            }
            // For asc, break when the calculated result is greater than the current value.
            // For desc, break when the calculated result is less than the current value.
            if res == self.expected_cmp_result {
                break;
            }
            self.last_end_offset += 1;
        }
        Ok(self.last_end_offset)
    }

    // go: rangeFrameWindowProcessor.appendResult2Chunk L1 [M-ROW]
    fn append_result2_chunk(
        &mut self,
        eval_ctx: &EvalContextRef,
        eval_state: &EvalState,
        rows: &[RowHandle],
        chk: &mut Chunk,
        mut remained: usize,
    ) -> Result<(), Error> {
        let mut initialized_sliding_window = false;
        let mut last_start: u64 = 0;
        let mut last_end: u64 = 0;
        let get_row = |u: u64| rows[u as usize].row();

        while remained > 0 {
            let start = self.get_start_offset(eval_ctx, eval_state, rows)?;
            let end = self.get_end_offset(eval_ctx, eval_state, rows)?;
            self.cur_row_idx += 1;
            remained -= 1;
            let shift_start = start.wrapping_sub(last_start);
            let shift_end = end.wrapping_sub(last_end);

            if start >= end {
                for (i, window_func) in self.window_funcs.iter().enumerate() {
                    if initialized_sliding_window
                        && let Some(sliding) = window_func.as_sliding_window()
                    {
                        sliding.slide(
                            &**eval_ctx,
                            eval_state,
                            &get_row,
                            last_start,
                            last_end,
                            shift_start,
                            shift_end,
                            &mut self.partial_results[i],
                        )?;
                    }
                    window_func.append_final_result2_chunk(
                        &**eval_ctx,
                        &mut self.partial_results[i],
                        chk,
                    )?;
                }
                last_start = start;
                last_end = end;
                continue;
            }

            for (i, window_func) in self.window_funcs.iter_mut().enumerate() {
                let is_sliding = window_func.as_sliding_window().is_some();
                if is_sliding && initialized_sliding_window {
                    window_func.as_sliding_window().unwrap().slide(
                        &**eval_ctx,
                        eval_state,
                        &get_row,
                        last_start,
                        last_end,
                        shift_start,
                        shift_end,
                        &mut self.partial_results[i],
                    )?;
                } else {
                    if let Some(min_max) = window_func.as_max_min_sliding_mut() {
                        min_max.set_window_start(start);
                    }
                    window_func.update_partial_result_handles(
                        &**eval_ctx,
                        eval_state,
                        &rows[start as usize..end as usize],
                        &mut self.partial_results[i],
                    )?;
                }
                window_func.append_final_result2_chunk(
                    &**eval_ctx,
                    &mut self.partial_results[i],
                    chk,
                )?;
                if !is_sliding {
                    window_func.reset_partial_result(&mut self.partial_results[i]);
                }
            }
            if !initialized_sliding_window {
                initialized_sliding_window = true;
            }
            last_start = start;
            last_end = end;
        }
        for (i, window_func) in self.window_funcs.iter().enumerate() {
            window_func.reset_partial_result(&mut self.partial_results[i]);
        }
        Ok(())
    }

    // go: rangeFrameWindowProcessor.consumeGroupRows L1
    fn consume_group_rows(&mut self, _rows: &[RowHandle]) -> Result<(), Error> {
        Ok(())
    }

    // go: rangeFrameWindowProcessor.resetPartialResult L1
    fn reset_partial_result(&mut self) {
        self.cur_row_idx = 0;
        self.last_start_offset = 0;
        self.last_end_offset = 0;
    }
}
