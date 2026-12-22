//! go-file: pkg/executor/pipelined_window.go
//!
//! `PipelinedWindowExec`: pipelined (streaming) window function executor — block D12.9.
//!
//! Mapping notes:
//! - Child chunks are wrapped in `Arc<Chunk>` so `rows` holds zero-copy [`RowHandle`]s (`M-ROW`),
//!   while preserving Go's `accumulated`/`dropped` chunk-release invariants (`dataInfo`).
//! - `PipelinedWindowExec` reads the evaluation context from the session when built (`N2`) and
//!   captures `EvalState` in `open` (`N4 §3.4`).

use std::collections::VecDeque;
use std::sync::Arc;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::row::{Row, RowHandle};
use tidb_expression::Column;
use tidb_expression::expression::EvalState;
use tidb_parser::ast::BoundType;
use tidb_planner::logicalop::FrameBound;
use tidb_sessionctx::exprctx::EvalContextRef;

use crate::aggfuncs::{AggFunc, PartialResult};
use crate::exec::ExecCtx;
use crate::internal::exec::executor::{self as exec, BaseExecutor, BaseExecutorV2, Executor};
use crate::internal::vecgroupchecker::VecGroupChecker;

struct DataInfo {
    chk: Chunk,
    remaining: u64,
    accumulated: u64,
}

/// PipelinedWindowExec is the pipelined executor for window functions.
pub struct PipelinedWindowExec {
    pub(crate) base: BaseExecutor,
    pub(crate) num_window_funcs: usize,
    pub(crate) window_funcs: Vec<Box<dyn AggFunc>>,
    pub(crate) partial_results: Vec<PartialResult>,
    pub(crate) start: FrameBound,
    pub(crate) end: FrameBound,
    pub(crate) group_checker: VecGroupChecker,

    child_result: Option<Arc<Chunk>>,
    data: VecDeque<DataInfo>,
    data_idx: usize,

    /// `done` indicates the child executor is drained or something unexpected happened.
    done: bool,
    accumulated: u64,
    dropped: u64,
    row_to_consume: u64,
    new_partition: bool,

    cur_row_idx: u64,
    /// `last_start_row` and `last_end_row` define the previous frame range.
    last_start_row: u64,
    last_end_row: u64,
    staged_start_row: u64,
    staged_end_row: u64,
    row_start: u64,
    pub(crate) order_by_cols: Vec<Arc<Column>>,
    /// `expected_cmp_result` is used to decide if one value is included in the frame.
    pub(crate) expected_cmp_result: i64,

    /// `rows` keeps rows starting from `row_start`.
    rows: Vec<RowHandle>,
    row_cnt: u64,
    whole: bool,
    pub(crate) is_range_frame: bool,
    empty_frame: bool,
    initialized_sliding_window: bool,

    /// Evaluation context read from the session when built (N2).
    eval_ctx: EvalContextRef,
    /// Per-execution evaluation state captured in `open` (N4 §3.4).
    eval_state: EvalState,
}

impl PipelinedWindowExec {
    /// Constructs a new [`PipelinedWindowExec`].
    // glue: PipelinedWindowExec composite literal (executorBuilder.buildWindow)
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        base: BaseExecutor,
        group_checker: VecGroupChecker,
        num_window_funcs: usize,
        window_funcs: Vec<Box<dyn AggFunc>>,
        partial_results: Vec<PartialResult>,
        start: FrameBound,
        end: FrameBound,
        order_by_cols: Vec<Arc<Column>>,
        expected_cmp_result: i64,
        is_range_frame: bool,
        eval_ctx: EvalContextRef,
    ) -> Self {
        Self {
            base,
            num_window_funcs,
            window_funcs,
            partial_results,
            start,
            end,
            group_checker,
            child_result: None,
            data: VecDeque::new(),
            data_idx: 0,
            done: false,
            accumulated: 0,
            dropped: 0,
            row_to_consume: 0,
            new_partition: false,
            cur_row_idx: 0,
            last_start_row: 0,
            last_end_row: 0,
            staged_start_row: 0,
            staged_end_row: 0,
            row_start: 0,
            order_by_cols,
            expected_cmp_result,
            rows: Vec::new(),
            row_cnt: 0,
            whole: false,
            is_range_frame,
            empty_frame: false,
            initialized_sliding_window: false,
            eval_ctx,
            eval_state: EvalState::default(),
        }
    }

    // go: PipelinedWindowExec.firstResultChunkNotReady L1
    fn first_result_chunk_not_ready(&self) -> bool {
        if !self.done && self.data.is_empty() {
            return true;
        }
        // chunk can't be ready unless:
        // 1. all of the rows in the chunk are filled,
        // 2. self.rows doesn't contain rows in the chunk.
        !self.data.is_empty()
            && (self.data[0].remaining != 0 || self.data[0].accumulated > self.dropped)
    }

    // go: PipelinedWindowExec.getRowsInPartition L1 [M-ROW]
    async fn get_rows_in_partition(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        self.new_partition = true;
        if self.rows.is_empty() {
            // if getRowsInPartition is called for the first time, we ignore it as a new partition
            self.new_partition = false;
        }

        if self.group_checker.is_exhausted() {
            let drained = self.fetch_child(ctx).await?;
            // we return immediately to use a combination of true newPartition but 0 in
            // rowToConsume to indicate the data source is drained.
            if drained {
                self.done = true;
                return Ok(());
            }
            let child_res = self.child_result.as_ref().expect("set by fetch_child");
            let same_partition = self
                .group_checker
                .split_into_groups(&self.eval_state, child_res)?;
            if same_partition {
                // the only case that when getRowsInPartition gets called, it is not a new partition.
                self.new_partition = false;
            }
        }
        let (begin, end) = self.group_checker.get_next_group();
        self.row_to_consume += (end - begin) as u64;
        let child_res = self
            .child_result
            .as_ref()
            .expect("child_result set before get_next_group");
        self.rows.reserve(end - begin);
        for i in begin..end {
            self.rows.push(RowHandle::new(Arc::clone(child_res), i));
        }
        if self.group_checker.is_exhausted() {
            // Release our extra `Arc<Chunk>` owner so returned `data[0].chk` has unique column
            // ownership (N5a 3.2) once `self.rows` drops all handles referencing it.
            self.child_result = None;
        }
        Ok(())
    }

    // go: PipelinedWindowExec.fetchChild L1 [M-ROW]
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
        self.accumulated += num_rows as u64;
        self.data.push_back(DataInfo {
            chk: result_chk,
            remaining: num_rows as u64,
            accumulated: self.accumulated,
        });

        self.child_result = Some(Arc::new(child_result));
        Ok(false)
    }

    // go: PipelinedWindowExec.copyChk L1
    fn copy_chk(&self, src: &Chunk, dst: &mut Chunk) -> Result<(), Error> {
        let schema = self.base.base.meta.schema();
        let columns = &schema.columns[..schema.columns.len() - self.num_window_funcs];
        for (i, col) in columns.iter().enumerate() {
            dst.make_ref_to(i, src, col.index as usize)?;
        }
        Ok(())
    }

    // go: PipelinedWindowExec.getRow L1 [M-ROW]
    fn get_row(&self, i: u64) -> Row<'_> {
        self.rows[(i - self.row_start) as usize].row()
    }

    // go: PipelinedWindowExec.getRows L1 [M-ROW]
    fn get_rows(rows: &[RowHandle], row_start: u64, start: u64, end: u64) -> &[RowHandle] {
        &rows[(start - row_start) as usize..(end - row_start) as usize]
    }

    /// `finish` is called upon a whole partition is consumed.
    // go: PipelinedWindowExec.finish L1
    fn finish(&mut self) {
        self.whole = true;
    }

    // go: PipelinedWindowExec.getStart L1 [M-ROW]
    fn get_start(&mut self) -> Result<u64, Error> {
        if self.start.unbounded {
            return Ok(0);
        }
        if self.is_range_frame {
            let mut start = self.last_start_row.max(self.staged_start_row);
            while start < self.row_cnt {
                let mut res: i64 = 0;
                for i in 0..self.order_by_cols.len() {
                    let cmp = self.start.cmp_funcs[i]
                        .as_ref()
                        .expect("range frame start cmp_func must be initialized");
                    let (r, _is_null) = cmp.call(
                        &*self.eval_ctx,
                        &self.eval_state,
                        &self.start.compare_cols[i],
                        &self.start.calc_funcs[i],
                        self.get_row(start),
                        self.get_row(self.cur_row_idx),
                    )?;
                    res = r;
                    if res != 0 {
                        break;
                    }
                }
                // For asc, break when the calculated result is greater than the current value.
                // For desc, break when the calculated result is less than the current value.
                if res != self.expected_cmp_result {
                    break;
                }
                start += 1;
            }
            self.staged_start_row = start;
            return Ok(start);
        }
        match self.start.tp {
            BoundType::Preceding => {
                if self.cur_row_idx > self.start.num {
                    Ok(self.cur_row_idx - self.start.num)
                } else {
                    Ok(0)
                }
            }
            BoundType::Following => Ok(self.cur_row_idx.wrapping_add(self.start.num)),
            BoundType::CurrentRow => Ok(self.cur_row_idx),
        }
    }

    // go: PipelinedWindowExec.getEnd L1 [M-ROW]
    fn get_end(&mut self) -> Result<u64, Error> {
        if self.end.unbounded {
            return Ok(self.row_cnt);
        }
        if self.is_range_frame {
            let mut end = self.last_end_row.max(self.staged_end_row);
            while end < self.row_cnt {
                let mut res: i64 = 0;
                for i in 0..self.order_by_cols.len() {
                    let cmp = self.end.cmp_funcs[i]
                        .as_ref()
                        .expect("range frame end cmp_func must be initialized");
                    let (r, _is_null) = cmp.call(
                        &*self.eval_ctx,
                        &self.eval_state,
                        &self.end.calc_funcs[i],
                        &self.end.compare_cols[i],
                        self.get_row(self.cur_row_idx),
                        self.get_row(end),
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
                end += 1;
            }
            self.staged_end_row = end;
            return Ok(end);
        }
        match self.end.tp {
            BoundType::Preceding => {
                if self.cur_row_idx >= self.end.num {
                    Ok(self.cur_row_idx - self.end.num + 1)
                } else {
                    Ok(0)
                }
            }
            BoundType::Following => Ok(self.cur_row_idx.wrapping_add(self.end.num).wrapping_add(1)),
            BoundType::CurrentRow => Ok(self.cur_row_idx + 1),
        }
    }

    /// `produce` produces rows and appends them to `chk` (at `self.data[data_idx]`), returning
    /// the number of rows appended.
    // go: PipelinedWindowExec.produce L1 [M-ROW]
    fn produce(&mut self, data_idx: usize, mut remained: u64) -> Result<u64, Error> {
        let mut produced: u64 = 0;
        while remained > 0 {
            let enough = self.enough_to_produce()?;
            if !enough {
                break;
            }
            let mut start = self.get_start()?;
            let mut end = self.get_end()?;
            if end > self.row_cnt {
                end = self.row_cnt;
            }
            if start >= self.row_cnt {
                start = self.row_cnt;
            }
            // if start >= end, we should return a default value, and we reset the frame to empty.
            if start >= end {
                let chk = &mut self.data[data_idx].chk;
                for (i, wf) in self.window_funcs.iter().enumerate() {
                    if !self.empty_frame {
                        wf.reset_partial_result(&mut self.partial_results[i]);
                    }
                    wf.append_final_result2_chunk(
                        &*self.eval_ctx,
                        &mut self.partial_results[i],
                        chk,
                    )?;
                }
                if !self.empty_frame {
                    self.empty_frame = true;
                    self.initialized_sliding_window = false;
                }
            } else {
                self.empty_frame = false;
                let row_start = self.row_start;
                let last_start_row = self.last_start_row;
                let last_end_row = self.last_end_row;
                let initialized = self.initialized_sliding_window;
                let rows = &self.rows;
                let chk = &mut self.data[data_idx].chk;
                let eval_ctx = &*self.eval_ctx;
                let eval_state = &self.eval_state;
                let get_row = |u: u64| rows[(u - row_start) as usize].row();

                for (i, wf) in self.window_funcs.iter_mut().enumerate() {
                    if last_start_row != start || last_end_row != end {
                        if initialized && let Some(sliding) = wf.as_sliding_window() {
                            sliding.slide(
                                eval_ctx,
                                eval_state,
                                &get_row,
                                last_start_row,
                                last_end_row,
                                start.wrapping_sub(last_start_row),
                                end.wrapping_sub(last_end_row),
                                &mut self.partial_results[i],
                            )?;
                        } else {
                            // For MinMaxSlidingWindowAggFuncs, it needs the absolute value of
                            // each start of window, to compare whether elements inside deque are
                            // out of current window.
                            if let Some(min_max) = wf.as_max_min_sliding_mut() {
                                min_max.set_window_start(start);
                            }
                            wf.reset_partial_result(&mut self.partial_results[i]);
                            let slice = Self::get_rows(rows, row_start, start, end);
                            wf.update_partial_result_handles(
                                eval_ctx,
                                eval_state,
                                slice,
                                &mut self.partial_results[i],
                            )?;
                        }
                    }
                    wf.append_final_result2_chunk(eval_ctx, &mut self.partial_results[i], chk)?;
                }
                self.initialized_sliding_window = true;
            }
            self.cur_row_idx += 1;
            self.last_start_row = start;
            self.last_end_row = end;

            produced += 1;
            remained -= 1;
        }
        let extend = self
            .cur_row_idx
            .min(self.last_end_row)
            .min(self.last_start_row);
        if extend > self.row_start {
            let num_drop = extend - self.row_start;
            self.dropped += num_drop;
            self.rows.drain(..num_drop as usize);
            self.row_start = extend;
        }
        Ok(produced)
    }

    // go: PipelinedWindowExec.enoughToProduce L1
    fn enough_to_produce(&mut self) -> Result<bool, Error> {
        if self.cur_row_idx >= self.row_cnt {
            return Ok(false);
        }
        if self.whole {
            return Ok(true);
        }
        let start = self.get_start()?;
        let end = self.get_end()?;
        Ok(end < self.row_cnt && start < self.row_cnt)
    }

    /// `reset` resets the processor for the next partition.
    // go: PipelinedWindowExec.reset L1
    fn reset(&mut self) {
        self.last_start_row = 0;
        self.last_end_row = 0;
        self.staged_start_row = 0;
        self.staged_end_row = 0;
        self.empty_frame = false;
        self.cur_row_idx = 0;
        self.whole = false;
        let num_drop = self.row_cnt - self.row_start;
        self.dropped += num_drop;
        self.rows.drain(..num_drop as usize);
        self.row_start = 0;
        self.row_cnt = 0;
        self.initialized_sliding_window = false;
        for (i, window_func) in self.window_funcs.iter().enumerate() {
            window_func.reset_partial_result(&mut self.partial_results[i]);
        }
    }
}

#[async_trait]
impl Executor for PipelinedWindowExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.PipelinedWindowExec"
    }

    // glue: M-SELF
    fn base(&self) -> &BaseExecutorV2 {
        &self.base.base
    }

    // glue: M-SELF
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base.base
    }

    /// Close implements the Executor Close interface.
    // go: PipelinedWindowExec.Close L1
    async fn close(&mut self) -> Result<(), Error> {
        self.base.base.close().await
    }

    /// Open implements the Executor Open interface.
    // go: PipelinedWindowExec.Open L2 (captures N4 EvalState and resets empty_frame/child_result/group_checker/partial_results for safe reopen; see R84 / #1149)
    async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        self.eval_state = ctx.eval_state.clone();
        self.done = false;
        self.new_partition = false;
        self.whole = false;
        self.initialized_sliding_window = false;
        self.empty_frame = false;
        self.data_idx = 0;
        self.cur_row_idx = 0;
        self.dropped = 0;
        self.row_to_consume = 0;
        self.accumulated = 0;
        self.last_start_row = 0;
        self.last_end_row = 0;
        self.staged_start_row = 0;
        self.staged_end_row = 0;
        self.row_start = 0;
        self.row_cnt = 0;
        self.rows.clear();
        self.data.clear();
        self.child_result = None;
        self.group_checker.reset();
        for (i, window_func) in self.window_funcs.iter().enumerate() {
            window_func.reset_partial_result(&mut self.partial_results[i]);
        }
        self.base.base.open(ctx).await
    }

    /// Next implements the Executor Next interface.
    // go: PipelinedWindowExec.Next L1
    async fn next(&mut self, ctx: &ExecCtx, chk: &mut Chunk) -> Result<(), Error> {
        chk.reset();

        while self.first_result_chunk_not_ready() {
            // We firstly gather enough rows and consume them, until we are able to produce.
            // For unbounded frame, it needs to consume the whole partition before being able
            // to produce, in which case enough_to_produce will be false until so.
            let enough = self.enough_to_produce()?;
            if !enough {
                if !self.done && self.row_to_consume == 0 {
                    self.get_rows_in_partition(ctx).await?;
                }
                if self.done || self.new_partition {
                    self.finish();
                    // If we continued, the rows will not be consumed, so next time we should
                    // consume them instead of calling get_rows_in_partition.
                    let enough = self.enough_to_produce()?;
                    if enough {
                        continue;
                    }
                    self.new_partition = false;
                    self.reset();
                    if self.row_to_consume == 0 {
                        // no more data
                        break;
                    }
                }
                self.row_cnt += self.row_to_consume;
                self.row_to_consume = 0;
            }

            // Ready to produce data.
            if self.data.len() > self.data_idx && self.data[self.data_idx].remaining != 0 {
                let remaining = self.data[self.data_idx].remaining;
                let produced = self.produce(self.data_idx, remaining)?;
                self.data[self.data_idx].remaining -= produced;
                if self.data[self.data_idx].remaining == 0 {
                    self.data_idx += 1;
                }
            }
        }
        if let Some(mut ready) = self.data.pop_front() {
            chk.swap_columns(&mut ready.chk);
            self.data_idx -= 1;
        }
        Ok(())
    }
}
