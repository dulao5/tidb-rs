//! go-file: pkg/executor/sortexec/topn.go
//!
//! `TopNExec`: keeps the top `Offset + Count` rows of its child in a heap instead of sorting
//! all of them, spilling to disk via `DataInDiskByChunks` + `MultiWayMerger<DiskSource>` when
//! memory exceeds quota (`D12.5` + `D01.10` SP5b).
//!
//! - In-memory path: loads the first `Offset + Count` rows in Stage 1, updates the max-heap in
//!   Stage 2 (compacting when dead rows exceed `topNCompactionFactor`), sorts `row_ptrs`, and
//!   streams rows from `chk_heap` in `Next`, checking `is_spill_needed()` every 10 rows so a
//!   parent operator exceeding quota can trigger mid-output spill (`in_memory_then_spill_flag`).
//! - Spill path: spills the main heap via `BlockingPool::spawn_blocking(BlockingKind::Spill, ...)`,
//!   spawns `Concurrency` [`TopNWorker`] tasks with async `Notify` backpressure (`Steal` &
//!   `NoSteal`-safe), flushes remaining worker heaps on EOF, and streams results either directly
//!   from a single spilled file (`GenerateTopNResultsWhenSpillOnlyOnce`) or through a batched
//!   offloaded `MultiWayMerger<DiskSource>` (`generateResultWithMultiWayMerge`).
//! - The rank top-n (`RankInfo`, a top-n over rows already ordered by a prefix of the sort
//!   key: the planner's `PrefixCol` of the partial-order top-n) loads rows until the prefix
//!   of the last needed row ends, then sorts them; `executeRankTopN` runs inline like
//!   `executeTopN`. Those rows can be the whole table, so more than one batch of them is
//!   sorted in batches with checkpoints and merged (N3-A1 §3.1 item 5, spec §8.2).

// Go identifiers for package constants (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use async_trait::async_trait;
use parking_lot::Mutex;
use tidb_base::Error;
use tidb_base::errors;
use tidb_base::gostd::sort::sort;
use tidb_base::mysql;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::list::RowPtr;
use tidb_chunk::row::{Row, RowHandle};
use tidb_codec::codec::encode_hash_chunk_row_idx;
use tidb_expression::{Expr, ExprRef};
use tidb_memory::action::{ActionOnExceed, ActionRef};
use tidb_memory::tracker::{Tracker, new_tracker};
use tidb_parser::types::FieldType;
use tidb_planner::core::physical_plans::PhysicalLimit;
use tidb_planner::ranger::ranger::cut_datum_by_prefix_len;
use tidb_runtime::CheckpointStride;
use tidb_sessionctx::variable::tidb_vars::EnableTmpStorageOnOOM;
use tidb_types::collate::{Collator, get_collator};
use tidb_types::context::Context as TypeContext;
use tidb_types::datum::{Datum, GoValue};
use tokio::sync::{Mutex as AsyncMutex, mpsc, watch};
use tokio::task::JoinHandle;

use super::heap;
use super::multi_way_merge::{DiskSource, MultiWayMerger, new_multi_way_merger};
use super::parallel_sort_worker::{MAX_SORTED_ROWS_PER_BATCH, MERGE_CHECKPOINT_STRIDE};
use super::sort::{SortExec, SortKeys, Spawner};
use super::sort_util::{
    DataInDiskByChunks, DoneGuard, FinishCh, RowWithError, WaitGroup, new_finish_ch,
};
use super::topn_chunk_heap::TopNChunkHeap;
use super::topn_spill::{
    SharedTopNHeap, TopNSpillAction, TopNSpillHelper, new_top_n_spiller_helper,
};
use super::topn_worker::{SharedTopNChunkChannel, new_top_n_worker};
use crate::exec::{ExecCtx, spawn_spill_blocking};
use crate::final_detach::{FinalDetach, Owned, OwnedTask};
use crate::internal::exec::executor::{
    self as exec, BaseExecutorV2, Executor, try_new_cache_chunk,
};

/// `topNCompactionFactor`.
const topNCompactionFactor: usize = 4;

/// The rows the rank top-n sorts at once before a checkpoint (N3-A1 §3.1 item 5): the
/// parallel sort's batch cap (`MAX_SORTED_ROWS_PER_BATCH`, #371). Up to this many loaded rows
/// are sorted as Go does; more are sorted in batches and merged (spec §8.2).
// glue: N3-A1 §3.1 item 5 (the batch of the rank top-n's sort, spec §8.2)
pub const RANK_TOP_N_ROWS_PER_BATCH: usize = MAX_SORTED_ROWS_PER_BATCH;

/// `truncateKey`: one prefix key of a row (`val` is the key's bytes, Go's string).
#[derive(Clone, PartialEq, Eq, Default)]
struct TruncateKey {
    val: Vec<u8>,
    is_null: bool,
}

/// `rankInfo`: the prefix keys of a rank top-n.
#[derive(Default)]
pub struct RankInfo {
    pub truncate_key_exprs: Vec<ExprRef>,
    truncate_field_types: Vec<FieldType>,
    /// `nil` (`None`) for a key that is not a string.
    truncate_field_collators: Vec<Option<&'static dyn Collator>>,
    truncate_key_col_idxs: Vec<usize>,
    pub truncate_key_prefix_char_counts: Vec<isize>,
    prev_truncate_keys: Vec<TruncateKey>,
    truncate_key_count: usize,
}

/// Pull-driven output state machine for [`TopNExec::next`], avoiding unbounded result buffering
/// while supporting mid-output spill (`in_memory_then_spill_flag = true`).
enum TopNOutputState {
    /// `fetch_chunks` has not run yet.
    NotStarted,
    /// Streaming remaining rows from `self.chk_heap` (`row_ptrs[idx..]`).
    InMemory,
    /// Streaming remaining rows of a RankTopN from `self.chk_heap` (`row_ptrs[idx..total_limit]`),
    /// without mid-output spill checks (Go `executeRankTopN` does not spill).
    RankInMemory,
    /// Streaming from a single spilled `DataInDiskByChunks` (`GenerateTopNResultsWhenSpillOnlyOnce`).
    SpillOnlyOnce {
        in_disk: Arc<DataInDiskByChunks>,
        next_chk_idx: usize,
        cur_chk: Option<Arc<Chunk>>,
        cur_row_idx: usize,
        skipped_row_num: u64,
    },
    /// Streaming from `MultiWayMerger<DiskSource>` (`generateResultWithMultiWayMerge`).
    MultiWayMerge {
        merger: Option<MultiWayMerger<DiskSource>>,
        output_row_num: u64,
        offset: u64,
        limit: u64,
    },
    /// Exhausted or closed.
    Done,
}

/// TopNExec implements a Top-N algorithm and it is built from a SELECT statement with ORDER
/// BY and LIMIT. Instead of sorting all the rows fetched from the table, it keeps the Top-N
/// elements only in a heap to reduce memory usage.
pub struct TopNExec {
    pub sort: SortExec,
    pub limit: PhysicalLimit,

    /// `resultChannel`: buffered result rows / errors (used by test helpers
    /// `InitTopNExecForTest` / `GenerateTopNResultsWhenSpillOnlyOnce` / `GetResultForTest`
    /// and any pre-queued errors).
    result_channel: VecDeque<RowWithError<RowHandle>>,
    /// Whether `resultChannel` has been closed.
    result_channel_closed: bool,

    /// Pull-driven output cursor for `Next`.
    output_state: TopNOutputState,
    /// Set while a `Next` future is suspended across `.await` so a dropped future causes
    /// subsequent `Next` calls to error instead of silently losing state or replaying rows.
    interrupted: bool,

    /// `finishCh` sender (`None` means `Open` was not called).
    finish_ch: Option<watch::Sender<bool>>,
    /// Active Stage-2 worker tasks to join on `Close` even if `Next` was cancelled.
    worker_tasks: Vec<JoinHandle<Owned<()>>>,
    /// Active chunk-channel sender kept so `Close` can close it immediately.
    chunk_channel_tx: Option<mpsc::Sender<(Chunk, DoneGuard)>>,

    chk_heap: Option<TopNChunkHeap>,

    spill_helper: Option<Arc<TopNSpillHelper>>,
    spill_action: Option<Arc<TopNSpillAction>>,
    session_mem_tracker: Option<Arc<Tracker>>,

    /// Normally, heap will be stored in memory after it has been built. However, other
    /// executors may trigger topn spill after the heap is built and inMemoryThenSpillFlag
    /// will be set to true at this time.
    in_memory_then_spill_flag: bool,

    /// Topn executor has two stage: 1. Building heap, in this stage all received rows will be
    /// inserted into heap. 2. Updating heap, in this stage only rows that is smaller than the
    /// heap top could be inserted and we will drop the heap top.
    ///
    /// This variable is only used for test.
    is_spill_triggered_in_stage1_for_test: bool,
    is_spill_triggered_in_stage2_for_test: bool,

    pub concurrency: isize,

    /// ColumnIdxsUsedByChild keep column indexes of child executor used for inline projection.
    pub column_idxs_used_by_child: Vec<usize>,

    /// `typeCtx`: the statement's type context, taken in `Open` for a rank top-n (`None` is
    /// Go's zero value, never read then).
    type_ctx: Option<TypeContext>,

    pub rank_info: RankInfo,

    /// Optional per-instance override for `EnableTmpStorageOnOOM` so parallel unit tests can
    /// test `OFF -> 8175` without mutating the process-global atomic.
    #[cfg(test)]
    enable_tmp_storage_override: Option<bool>,

    /// Shared guard for final zero-and-detach of `mem_tracker` and `disk_tracker` (also stored
    /// in `self.sort.final_detach` and cloned into Stage-2 workers and `BlockingPool` spill
    /// jobs). Must remain the **last field** so it drops after all other owned state.
    final_detach: Option<Arc<FinalDetach>>,
}

/// A top-n executor over `sort` (Go's composite literal in `buildTopN`).
// glue: Go composite literal sortexec.TopNExec{...} (buildTopN)
pub fn new_top_n_exec(sort: SortExec, limit: PhysicalLimit, concurrency: isize) -> TopNExec {
    TopNExec {
        sort,
        limit,
        result_channel: VecDeque::new(),
        result_channel_closed: false,
        output_state: TopNOutputState::NotStarted,
        interrupted: false,
        finish_ch: None,
        worker_tasks: Vec::new(),
        chunk_channel_tx: None,
        chk_heap: None,
        spill_helper: None,
        spill_action: None,
        session_mem_tracker: None,
        in_memory_then_spill_flag: false,
        is_spill_triggered_in_stage1_for_test: false,
        is_spill_triggered_in_stage2_for_test: false,
        concurrency,
        column_idxs_used_by_child: Vec::new(),
        type_ctx: None,
        rank_info: RankInfo::default(),
        #[cfg(test)]
        enable_tmp_storage_override: None,
        final_detach: None,
    }
}

impl SortKeys {
    // go: TopNExec.greaterRow L2 (a method of the sort keys, see SortKeys)
    pub fn greater_row(&self, row_i: Row<'_>, row_j: Row<'_>) -> bool {
        for (i, &col_idx) in self.key_columns.iter().enumerate() {
            let cmp_func = &self.key_cmp_funcs[i];
            let mut cmp = cmp_func(row_i, col_idx, row_j, col_idx);
            if self.descs[i] {
                cmp = cmp.wrapping_neg();
            }
            if cmp > 0 {
                return true;
            } else if cmp < 0 {
                return false;
            }
        }
        false
    }
}

impl TopNExec {
    /// `close(e.resultChannel)`.
    // glue: Go close(chan) on the result queue
    fn close_result_channel(&mut self) {
        self.result_channel_closed = true;
    }

    /// Marks `TopNSpillAction` finished and unbinds it from `session_mem_tracker` so a retired
    /// `TopNExec` never suppresses downstream `8175` OOM errors or leaks action chains on reopen.
    // glue: retire & unbind TopNSpillAction when no spillable heap data remains
    fn retire_spill_action(&mut self) {
        if let Some(action) = self.spill_action.take() {
            action.set_finished();
            if let Some(sess) = &self.session_mem_tracker {
                let action_ref: ActionRef = action;
                sess.unbind_action_from_hard_limit(&action_ref);
            }
        }
        self.session_mem_tracker = None;
    }

    /// Transitions to `Done`, clears any remaining in-memory heap, and retires the spill action.
    // glue: terminal output transition
    fn finish_output_and_retire(&mut self) {
        if let Some(chk_heap) = self.chk_heap.as_mut() {
            let _ = chk_heap.clear();
        }
        self.output_state = TopNOutputState::Done;
        self.close_result_channel();
        self.retire_spill_action();
    }

    // glue: e.chkHeap (a nil pointer dereference panics in Go)
    fn heap(&self) -> &TopNChunkHeap {
        self.chk_heap
            .as_ref()
            .expect("invalid memory address or nil pointer dereference")
    }

    // glue: e.chkHeap (a nil pointer dereference panics in Go)
    fn heap_mut(&mut self) -> &mut TopNChunkHeap {
        self.chk_heap
            .as_mut()
            .expect("invalid memory address or nil pointer dereference")
    }

    // glue: e.spillHelper (a nil pointer dereference panics in Go)
    fn spill_helper(&self) -> &Arc<TopNSpillHelper> {
        self.spill_helper
            .as_ref()
            .expect("invalid memory address or nil pointer dereference")
    }

    // glue: helper accessor for TestKillSignalInTopN
    pub(crate) fn spill_helper_for_test(&self) -> &Arc<TopNSpillHelper> {
        self.spill_helper()
    }

    // glue: helper to initialize compare funcs & key columns for TestKillSignalInTopN
    pub(crate) fn init_sort_keys_for_test(&mut self) -> Result<(), Error> {
        let eval_ctx = self.sort_expr_eval_ctx();
        self.sort.init_compare_funcs(eval_ctx.as_ref())?;
        self.sort.build_key_columns()
    }

    // glue: helper accessor for TestKillSignalInTopN
    pub(crate) fn child_for_test(&self) -> &dyn Executor {
        self.child()
    }

    // glue: helper accessor for TestKillSignalInTopN
    pub(crate) fn child_mut_for_test(&mut self) -> &mut dyn Executor {
        self.child_mut()
    }

    #[cfg(test)]
    pub(crate) fn set_enable_tmp_storage_on_oom_for_test(&mut self, enabled: bool) {
        self.enable_tmp_storage_override = Some(enabled);
    }

    #[cfg(test)]
    pub(crate) fn spill_file_count_for_test(&self) -> usize {
        self.spill_helper().sorted_rows_in_disk().len()
    }

    /// Go recovers a panic of the load and sends it to the result channel; no panic is
    /// recovered here (mapping rule M-PANIC). `executeTopN` runs inline before returning to
    /// prepare the pull-driven output state.
    // go: TopNExec.fetchChunks L2 (executeTopN runs inline to build heap / finish spill stage, then Next streams output [M-GO, M-PANIC])
    async fn fetch_chunks(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        if self.limit.count == 0 {
            self.finish_output_and_retire();
            return Ok(());
        }

        if !self.rank_info.truncate_key_exprs.is_empty() {
            if let Err(err) = self.load_chunks_until_total_limit_for_rank_top_n(ctx).await {
                self.finish_output_and_retire();
                return Err(err);
            }

            // Go runs it on a goroutine; here it runs inline (see the file comment).
            self.execute_rank_top_n(ctx).await;
        } else {
            if let Err(err) = self.load_chunks_until_total_limit(ctx).await {
                self.finish_output_and_retire();
                return Err(err);
            }
            if let Err(err) = self.execute_top_n(ctx).await {
                self.finish_output_and_retire();
                return Err(err);
            }
        }

        Ok(())
    }

    // go: TopNExec.initBeforeLoadingChunks L1 [M-IFACE]
    fn init_before_loading_chunks(&mut self) -> Result<(), Error> {
        let eval_ctx = self.sort_expr_eval_ctx();
        self.sort.init_compare_funcs(eval_ctx.as_ref())?;

        self.sort.build_key_columns()?;

        if !self.rank_info.truncate_key_exprs.is_empty() {
            let rank_info = &mut self.rank_info;
            rank_info.truncate_key_count = rank_info.truncate_key_exprs.len();
            rank_info.truncate_field_collators = Vec::with_capacity(rank_info.truncate_key_count);
            rank_info.truncate_field_types = Vec::with_capacity(rank_info.truncate_key_count);
            rank_info.truncate_key_col_idxs = Vec::with_capacity(rank_info.truncate_key_count);
            for i in 0..rank_info.truncate_key_exprs.len() {
                let field_type = rank_info.truncate_key_exprs[i]
                    .get_type(eval_ctx.as_ref())
                    .into_owned();
                match field_type.get_type() {
                    mysql::TypeVarchar
                    | mysql::TypeVarString
                    | mysql::TypeString
                    | mysql::TypeBlob
                    | mysql::TypeTinyBlob
                    | mysql::TypeMediumBlob
                    | mysql::TypeLongBlob => {
                        let collate_name = field_type.get_collate();
                        rank_info
                            .truncate_field_collators
                            .push(Some(get_collator(collate_name)));
                    }
                    _ => rank_info.truncate_field_collators.push(None),
                }
                rank_info.truncate_field_types.push(field_type);

                match rank_info.truncate_key_exprs[i].as_ref() {
                    Expr::Column(col) => rank_info.truncate_key_col_idxs.push(col.index as usize),
                    _ => {
                        return Err(tidb_base::errors::new_no_stack_error(
                            "Get unexpected expression",
                        ));
                    }
                }
            }
        }

        let ret_types = self.ret_field_types().to_vec();
        let init_cap = self.init_cap();
        let max_chunk_size = self.max_chunk_size();
        let keys = self.sort.sort_keys();
        let mem_tracker = Arc::clone(
            self.sort
                .mem_tracker
                .as_ref()
                .expect("Open made the tracker"),
        );
        let total_limit = self.limit.offset.saturating_add(self.limit.count);
        let idx = usize::try_from(self.limit.offset).unwrap_or(usize::MAX);
        self.heap_mut().init(
            &ret_types,
            init_cap,
            max_chunk_size,
            keys,
            &mem_tracker,
            total_limit,
            idx,
            &ret_types,
        )
    }

    /// The evaluation context of the session (Go's `e.Ctx().GetExprCtx().GetEvalCtx()`).
    // glue: e.Ctx().GetExprCtx().GetEvalCtx() (kept by the sort executor)
    fn sort_expr_eval_ctx(&self) -> tidb_sessionctx::exprctx::EvalContextRef {
        self.sort.expr_ctx().get_eval_ctx()
    }

    // go: TopNExec.loadChunksUntilTotalLimit L2 (failpoint TopNRandomFail not ported: no failpoints; the list's error is returned [M-INT, M-MEM])
    async fn load_chunks_until_total_limit(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        self.init_before_loading_chunks()?;

        let max_chk = self.max_chunk_size().max(0) as usize;
        while (self.heap().chunks().len() as u64) < self.heap().total_limit {
            let mut src_chk = try_new_cache_chunk(self.child());
            // adjust required rows by total limit
            let remaining = self
                .heap()
                .total_limit
                .saturating_sub(self.heap().chunks().len() as u64);
            let required = usize::try_from(remaining)
                .unwrap_or(usize::MAX)
                .min(max_chk) as isize;
            src_chk.set_required_rows(required, max_chk);
            exec::next(ctx, self.child_mut(), &mut src_chk).await?;
            if src_chk.num_rows() == 0 {
                break;
            }
            self.heap_mut().chunks_mut().add(src_chk)?;
            if self.spill_helper().is_spill_needed() {
                self.is_spill_triggered_in_stage1_for_test = true;
                break;
            }
            inject_top_n_random_fail(1);
        }

        self.heap_mut().init_ptrs()
    }

    // go: TopNExec.loadChunksUntilTotalLimitForRankTopN L2 (failpoint TopNRandomFail not ported: no failpoints; the list's error is returned [M-MEM])
    async fn load_chunks_until_total_limit_for_rank_top_n(
        &mut self,
        ctx: &ExecCtx,
    ) -> Result<(), Error> {
        self.init_before_loading_chunks()?;

        let mut need_more_chunks = true;
        while (self.heap().chunks().len() as u64) < self.heap().total_limit || need_more_chunks {
            let mut src_chk = try_new_cache_chunk(self.child());
            exec::next(ctx, self.child_mut(), &mut src_chk).await?;
            if src_chk.num_rows() == 0 {
                break;
            }

            let end_idx = self.find_end_idx(&src_chk)?;

            if end_idx < src_chk.num_rows() {
                src_chk.truncate_to(end_idx);

                // Truncation means that we have found the end row
                // and unnecessary to receive more chunks
                need_more_chunks = false;
            }

            if src_chk.num_rows() > 0 {
                self.heap_mut().chunks_mut().add(src_chk)?;
            }
        }

        self.heap_mut().init_ptrs()
    }

    // go: TopNExec.getPrefixKeys L1 [M-ERR]
    fn get_prefix_keys(&self, row: Row<'_>) -> Result<Vec<TruncateKey>, Error> {
        let rank_info = &self.rank_info;
        let mut tmp_datum = Datum::default();
        let mut prefix_keys = Vec::with_capacity(rank_info.truncate_key_count);
        for i in 0..rank_info.truncate_field_collators.len() {
            if row.is_null(rank_info.truncate_key_col_idxs[i]) {
                prefix_keys.push(TruncateKey {
                    val: Vec::new(),
                    is_null: true,
                });
                continue;
            }
            if rank_info.truncate_key_prefix_char_counts[i] == -1 {
                let type_ctx = self
                    .type_ctx
                    .as_ref()
                    .expect("Open took the type context of a rank top-n");
                let (_, bytes) = encode_hash_chunk_row_idx(
                    type_ctx,
                    row,
                    &rank_info.truncate_field_types[i],
                    rank_info.truncate_key_col_idxs[i],
                )?;
                prefix_keys.push(TruncateKey {
                    val: bytes.into_owned(),
                    is_null: false,
                });
            } else {
                let Some(collator) = rank_info.truncate_field_collators[i] else {
                    return Err(Error::plain(format!("Get nil collator at idx {i}")));
                };
                let key = row.get_string(rank_info.truncate_key_col_idxs[i]);
                tmp_datum.set_value(
                    GoValue::String(key.to_vec()),
                    &rank_info.truncate_field_types[i],
                );
                cut_datum_by_prefix_len(
                    &mut tmp_datum,
                    rank_info.truncate_key_prefix_char_counts[i],
                    &rank_info.truncate_field_types[i],
                );
                prefix_keys.push(TruncateKey {
                    val: collator.key(tmp_datum.get_string()),
                    is_null: false,
                });
            }
        }
        Ok(prefix_keys)
    }

    // go: TopNExec.findEndIdx L1 [M-ERR]
    fn find_end_idx(&mut self, chk: &Chunk) -> Result<usize, Error> {
        let mut idx: isize = 0;
        let row_cnt = chk.num_rows() as isize;
        let saved_row_count = self.heap().chunks().len() as isize;
        let total_limit = self.heap().total_limit as isize;

        let total_recv_row_cnt = saved_row_count + row_cnt;
        if total_recv_row_cnt <= total_limit {
            // Fast path
            if total_recv_row_cnt == total_limit {
                self.rank_info.prev_truncate_keys =
                    self.get_prefix_keys(chk.get_row((row_cnt - 1) as usize))?;
            }
            return Ok(row_cnt as usize);
        }

        if saved_row_count < total_limit {
            idx = total_limit - saved_row_count;
            self.rank_info.prev_truncate_keys =
                self.get_prefix_keys(chk.get_row((idx - 1) as usize))?;
        }

        // Now, len(e.prevPrefixKeys) must be greater than 0 when we reach to here

        let last_row_prefix_keys = self.get_prefix_keys(chk.get_row((row_cnt - 1) as usize))?;

        if last_row_prefix_keys == self.rank_info.prev_truncate_keys {
            // Fast path: if the last row in the chunk is equal to the current prefix key,
            // we can skip check and keep the whole chunk
            return Ok(row_cnt as usize);
        }

        // Rows in the input chunk are ordered by the same sort key.
        // So rows with the same truncate key are contiguous and we can
        // binary search the first row whose truncate key differs.
        let (mut left, mut right) = (idx, row_cnt);
        while left < right {
            let mid = left + (right - left) / 2;
            let current_prefix_keys = self.get_prefix_keys(chk.get_row(mid as usize))?;
            if current_prefix_keys == self.rank_info.prev_truncate_keys {
                left = mid + 1;
            } else {
                right = mid;
            }
        }
        Ok(left as usize)
    }

    // go: TopNExec.executeTopNWhenNoSpillTriggered L2 (failpoint TopNRandomFail not ported: no failpoints; the heap's errors are returned [M-MEM])
    async fn execute_top_n_when_no_spill_triggered(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        if self.spill_helper().is_spill_needed() {
            self.is_spill_triggered_in_stage2_for_test = true;
            return Ok(());
        }

        let mut child_row_chk = try_new_cache_chunk(self.child());
        loop {
            if self.spill_helper().is_spill_needed() {
                self.is_spill_triggered_in_stage2_for_test = true;
                return Ok(());
            }

            exec::next(ctx, self.child_mut(), &mut child_row_chk).await?;

            if child_row_chk.num_rows() == 0 {
                break;
            }

            self.heap_mut().process_chk(&child_row_chk)?;

            if self.heap().chunks().len() > self.heap().row_ptrs.len() * topNCompactionFactor {
                let ret_types = self.ret_field_types().to_vec();
                let init_cap = self.init_cap();
                let max_chunk_size = self.max_chunk_size();
                self.heap_mut()
                    .do_compaction(&ret_types, init_cap, max_chunk_size)?;
            }
            inject_top_n_random_fail(10);
        }

        let chk_heap = self.heap_mut();
        let mut row_ptrs = std::mem::take(&mut chk_heap.row_ptrs);
        sort(&mut row_ptrs, |&a, &b| {
            chk_heap.key_columns_compare(a, b) < 0
        });
        chk_heap.row_ptrs = row_ptrs;
        chk_heap.is_sorted = true;
        Ok(())
    }

    // go: TopNExec.spillRemainingRowsWhenNeeded L2 (offloads spill onto BlockingPool [N3 §3.6])
    async fn spill_remaining_rows_when_needed(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        if self.spill_helper().is_spill_triggered() {
            let helper = Arc::clone(self.spill_helper());
            return helper.spill_async(ctx, self.final_detach.clone()).await;
        }
        Ok(())
    }

    // go: TopNExec.checkSpillAndExecute L2 (async WaitGroup + BlockingPool offload [N3 §3.6])
    async fn check_spill_and_execute(
        &mut self,
        ctx: &ExecCtx,
        syncer: &WaitGroup,
        finish_ch: &mut FinishCh,
        err_rx: &mut mpsc::Receiver<RowWithError<RowHandle>>,
    ) -> Result<(), Error> {
        if self.spill_helper().is_spill_needed() {
            // Wait for all currently dispatched chunks to finish before locking worker heaps,
            // waking immediately if a worker reports an error or finish_ch closes.
            tokio::select! {
                biased;
                _ = finish_ch.closed() => return Ok(()),
                opt = err_rx.recv() => {
                    if let Some(RowWithError { err: Some(err), .. }) = opt {
                        return Err(err);
                    }
                    return Ok(());
                }
                _ = syncer.wait() => {}
            }
            if let Ok(r) = err_rx.try_recv()
                && let Some(err) = r.err
            {
                return Err(err);
            }
            let helper = Arc::clone(self.spill_helper());
            return helper.spill_async(ctx, self.final_detach.clone()).await;
        }
        Ok(())
    }

    /// The fetcher of the spill stage: reads remaining child chunks, dispatches them to
    /// concurrent [`TopNWorker`]s, triggers `check_spill_and_execute` whenever memory exceeds
    /// quota, and flushes remaining worker heaps on EOF.
    // go: TopNExec.fetchChunksFromChild L2 (runs on executor task with async WaitGroup & Notify backpressure [M-GO, M-CH, N3 §3.6])
    async fn fetch_chunks_from_child(
        &mut self,
        ctx: &ExecCtx,
        syncer: &Arc<WaitGroup>,
        err_rx: &mut mpsc::Receiver<RowWithError<RowHandle>>,
    ) -> Result<(), Error> {
        let mut finish_ch = FinishCh::from_sender(
            self.finish_ch
                .as_ref()
                .expect("Open made the finish channel"),
        );

        loop {
            if let Ok(r) = err_rx.try_recv()
                && let Some(err) = r.err
            {
                return Err(err);
            }
            if !self
                .spill_helper()
                .wait_for_spill_done(&mut finish_ch)
                .await
            {
                return Ok(());
            }

            let mut chk = try_new_cache_chunk(self.child());
            exec::next(ctx, self.child_mut(), &mut chk).await?;

            if chk.num_rows() == 0 {
                break;
            }

            syncer.add(1);
            let done = DoneGuard(Arc::clone(syncer));
            let Some(tx) = self.chunk_channel_tx.as_ref() else {
                return Ok(());
            };
            tokio::select! {
                biased;
                _ = finish_ch.closed() => return Ok(()),
                opt = err_rx.recv() => {
                    if let Some(RowWithError { err: Some(err), .. }) = opt {
                        return Err(err);
                    }
                    return Ok(());
                }
                res = tx.send((chk, done)) => {
                    if res.is_err() {
                        if let Ok(r) = err_rx.try_recv()
                            && let Some(err) = r.err
                        {
                            return Err(err);
                        }
                        return Ok(());
                    }
                }
            }

            inject_top_n_random_fail(10);

            self.check_spill_and_execute(ctx, syncer, &mut finish_ch, err_rx)
                .await?;
        }

        // Wait for all workers to finish processing dispatched chunks, waking immediately on
        // worker error/panic or close, then spill remaining heaps.
        tokio::select! {
            biased;
            _ = finish_ch.closed() => return Ok(()),
            opt = err_rx.recv() => {
                if let Some(RowWithError { err: Some(err), .. }) = opt {
                    return Err(err);
                }
                return Ok(());
            }
            _ = syncer.wait() => {}
        }
        if let Ok(r) = err_rx.try_recv()
            && let Some(err) = r.err
        {
            return Err(err);
        }
        self.spill_remaining_rows_when_needed(ctx).await
    }

    /// Spill the heap which is in TopN executor via `BlockingPool::spawn_blocking`.
    // go: TopNExec.spillTopNExecHeap L2 (offloads spillHeap onto BlockingPool with pre-spawn ResetGuard [N3 §3.6])
    async fn spill_top_n_exec_heap(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        let chk_heap = self
            .chk_heap
            .take()
            .expect("invalid memory address or nil pointer dereference");
        let helper = Arc::clone(self.spill_helper());
        let (chk_heap, res) = helper
            .spill_main_heap_async(ctx, chk_heap, self.final_detach.clone())
            .await?;
        self.chk_heap = Some(chk_heap);
        res
    }

    // go: TopNExec.executeTopNWhenSpillTriggered L2 (spawns TopNWorker tasks on ExecCtx spawner and runs fetch_chunks_from_child on executor task [M-GO, M-CH, N3 §3.6])
    async fn execute_top_n_when_spill_triggered(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        // idx needs to be set to 0 as we need to spill all data (including offset prefix).
        self.heap_mut().idx = 0;
        self.spill_top_n_exec_heap(ctx).await?;

        let concurrency = self.spill_helper().worker_heaps().len().max(1);
        let (chunk_tx, chunk_rx) = mpsc::channel::<(Chunk, DoneGuard)>(concurrency);
        let shared_rx: SharedTopNChunkChannel = Arc::new(AsyncMutex::new(chunk_rx));
        let (err_tx, mut err_rx) = mpsc::channel::<RowWithError<RowHandle>>(concurrency + 1);
        let syncer = Arc::new(WaitGroup::new());
        let workers_waiter = Arc::new(WaitGroup::new());

        let ret_types = self.ret_field_types().to_vec();
        let init_cap = self.init_cap();
        let max_chunk_size = self.max_chunk_size();
        let total_limit = self.limit.offset.saturating_add(self.limit.count);
        let keys = self.sort.sort_keys();
        let mem_tracker = Arc::clone(
            self.sort
                .mem_tracker
                .as_ref()
                .expect("Open made the memory tracker"),
        );
        let finish_tx = self
            .finish_ch
            .as_ref()
            .expect("Open made the finish channel");
        let spill_helper = Arc::clone(self.spill_helper());
        let worker_heaps = spill_helper.worker_heaps().to_vec();
        let share = self.final_detach.clone();
        let spawner = Spawner::new(ctx)?;

        // Pre-initialize all workers before spawning any task so an init_worker() error never
        // leaves already-spawned workers running.
        let mut workers = Vec::with_capacity(worker_heaps.len());
        for (i, chk_heap) in worker_heaps.into_iter().enumerate() {
            let worker = new_top_n_worker(
                i,
                Arc::clone(&shared_rx),
                err_tx.clone(),
                FinishCh::from_sender(finish_tx),
                chk_heap,
                Arc::clone(&mem_tracker),
                Arc::clone(&spill_helper),
                ret_types.clone(),
                init_cap,
                max_chunk_size,
                total_limit,
                keys.clone(),
            );
            worker.init_worker()?;
            workers.push(worker);
        }
        drop(err_tx);

        self.chunk_channel_tx = Some(chunk_tx);
        for mut worker in workers {
            let handle = spawner.run_in(
                &workers_waiter,
                "topn spill worker",
                OwnedTask::new(async move { worker.run().await }, share.clone()),
            );
            self.worker_tasks.push(handle);
        }

        let fetch_res = self
            .fetch_chunks_from_child(ctx, &syncer, &mut err_rx)
            .await;

        // Always close chunk channel, wake workers on error, join tasks, and drain leftover chunks.
        self.chunk_channel_tx = None;
        if fetch_res.is_err()
            && let Some(tx) = &self.finish_ch
        {
            let _ = tx.send(true);
        }
        workers_waiter.wait().await;
        let mut join_err: Option<Error> = None;
        for h in self.worker_tasks.drain(..) {
            if let Err(e) = h.await {
                join_err.get_or_insert_with(|| {
                    Error::plain(format!("a task of the topn spill did not complete: {e}"))
                });
            }
        }
        {
            let mut rx = shared_rx.lock().await;
            while rx.try_recv().is_ok() {}
        }

        fetch_res?;
        if let Some(err) = join_err {
            return Err(err);
        }
        if let Ok(r) = err_rx.try_recv()
            && let Some(err) = r.err
        {
            return Err(err);
        }
        Ok(())
    }

    /// Runs on the executor's task (Go: a goroutine started by `fetchChunks`) to finish heap
    /// construction and optional spill stage, then arms the pull-driven output cursor.
    // go: TopNExec.executeTopN L2 (builds heap / runs spill stage inline, then arms pull-driven generateTopNResults [M-GO, M-CH, M-PANIC])
    async fn execute_top_n(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        heap::init(self.heap_mut());
        while self.heap().row_ptrs.len() as u64 > self.heap().total_limit {
            // The number of rows we loaded may exceed total limit, remove greatest rows by Pop.
            heap::pop(self.heap_mut());
        }

        self.execute_top_n_when_no_spill_triggered(ctx).await?;

        if self.spill_helper().is_spill_needed() {
            self.execute_top_n_when_spill_triggered(ctx).await?;
        }

        self.generate_top_n_results(ctx).await
    }

    /// Runs on the executor's task (Go: a goroutine started by `fetchChunks`); the result
    /// queue is closed when it returns, as Go's deferred `close`.
    ///
    /// The loaded rows run to the end of the limit row's prefix group, which can be the whole
    /// table, so the one `slices.SortFunc` of Go would run without a checkpoint (N3-A1 §3.1
    /// item 5). Up to [`RANK_TOP_N_ROWS_PER_BATCH`] rows are sorted as Go does; more are
    /// sorted in batches with a checkpoint after each and merged (`sort_rank_top_n_rows`), and
    /// the kill error of a checkpoint goes to the result queue.
    // go: TopNExec.executeRankTopN L2 (runs inline, no recover; more rows than one batch are sorted in batches and merged with checkpoints, spec §8.2 [M-GO, M-CH, M-PANIC, M-KILL])
    async fn execute_rank_top_n(&mut self, ctx: &ExecCtx) {
        // The input rows are prefix-ordered, it's
        // unnecessary to receive more chunks as we
        // have received all chunks now.
        if let Err(err) = self.sort_rank_top_n_rows(ctx).await {
            self.result_channel.push_back(RowWithError {
                row: None,
                err: Some(err),
            });
            self.finish_output_and_retire();
            return;
        }

        let limit = usize::try_from(self.heap().total_limit).unwrap_or(usize::MAX);
        self.heap_mut().row_ptrs.truncate(limit);
        self.retire_spill_action();
        if self.heap().idx >= self.heap().row_ptrs.len() {
            self.finish_output_and_retire();
        } else {
            self.output_state = TopNOutputState::RankInMemory;
        }
    }

    /// `slices.SortFunc(e.chkHeap.rowPtrs, e.chkHeap.keyColumnsCompare)` of
    /// `executeRankTopN`, with checkpoints. Up to one batch of rows: Go's sort (the same
    /// pdqsort). More: each batch of [`RANK_TOP_N_ROWS_PER_BATCH`] rows is sorted with a
    /// checkpoint after it (as the parallel sort's batches, #371), then the sorted batches are
    /// merged (a row of an earlier batch first among equal keys) with a checkpoint every
    /// [`MERGE_CHECKPOINT_STRIDE`] rows, until the `totalLimit` rows `executeRankTopN` can emit
    /// (`rowPtrs` keeps only those). Rows with equal sort keys may then come in another order
    /// than Go's single sort (spec §8.4).
    // glue: N3-A1 §3.1 item 5 (the checkpoints of the rank top-n's sort, spec §8.2)
    async fn sort_rank_top_n_rows(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        let mut row_ptrs = std::mem::take(&mut self.heap_mut().row_ptrs);
        if row_ptrs.len() <= RANK_TOP_N_ROWS_PER_BATCH {
            let chk_heap = self.heap();
            sort(&mut row_ptrs, |&a, &b| {
                chk_heap.key_columns_compare(a, b) < 0
            });
            self.heap_mut().row_ptrs = row_ptrs;
            return Ok(());
        }

        let mut runs: Vec<&[RowPtr]> = Vec::new();
        for batch in row_ptrs.chunks_mut(RANK_TOP_N_ROWS_PER_BATCH) {
            let chk_heap = self.heap();
            sort(batch, |&a, &b| chk_heap.key_columns_compare(a, b) < 0);
            ctx.checkpoint().await?;
        }
        for batch in row_ptrs.chunks(RANK_TOP_N_ROWS_PER_BATCH) {
            runs.push(batch);
        }

        let want = (self.heap().total_limit).min(row_ptrs.len() as u64) as usize;
        let mut merged = Vec::with_capacity(want);
        let mut cursors = vec![0usize; runs.len()];
        let mut stride = CheckpointStride::new(MERGE_CHECKPOINT_STRIDE);
        while merged.len() < want {
            stride.checkpoint(ctx).await?;
            let chk_heap = self.heap();
            let mut min_run: Option<usize> = None;
            for (r, run) in runs.iter().enumerate() {
                let Some(&ptr) = run.get(cursors[r]) else {
                    continue;
                };
                match min_run {
                    Some(m) if chk_heap.key_columns_compare(ptr, runs[m][cursors[m]]) >= 0 => {}
                    _ => min_run = Some(r),
                }
            }
            let m = min_run.expect("fewer rows than totalLimit are left in the batches");
            merged.push(runs[m][cursors[m]]);
            cursors[m] += 1;
        }
        self.heap_mut().row_ptrs = merged;
        Ok(())
    }

    /// Streams up to `req.required_rows() - req.num_rows()` rows from the in-memory sorted heap
    /// into `req`. Returns `true` when spill is triggered mid-output (at `idx % 10 == 0`).
    // go: TopNExec.generateTopNResultsWhenNoSpillTriggered L2 (streams directly into req chunk; checks isSpillNeeded every 10 rows [M-CH])
    fn generate_top_n_results_when_no_spill_triggered(&mut self, req: &mut Chunk) -> bool {
        let row_ptr_num = self.heap().row_ptrs.len();
        while !req.is_full() && self.heap().idx < row_ptr_num {
            let idx = self.heap().idx;
            if idx.is_multiple_of(10) && self.spill_helper().is_spill_needed() {
                return true;
            }
            let ptr = self.heap().row_ptrs[idx];
            let row = self.heap().chunks().get_row(ptr);
            req.append_row(row);
            self.heap_mut().idx += 1;
        }
        false
    }

    /// Initializes the `MultiWayMerger<DiskSource>` state for multi-file spilled output.
    // go: TopNExec.generateResultWithMultiWayMerge L2 (batched BlockingPool-offloaded DiskSource k-way merge [M-CH, N3 §3.6])
    async fn generate_result_with_multi_way_merge(
        &mut self,
        ctx: &ExecCtx,
        offset: u64,
        limit: u64,
    ) -> Result<(), Error> {
        let sorted_rows_in_disk = self.spill_helper().sorted_rows_in_disk();
        let source = DiskSource {
            sorted_rows_in_disk,
            cursors: Vec::new(),
        };
        let mut merger = new_multi_way_merger(source, self.sort.sort_keys());
        let (merger, init_res) = spawn_spill_blocking(ctx, move || {
            let r = merger.init();
            (merger, r)
        })
        .await?;
        init_res?;
        // All remaining rows live on disk; retire the spill action and clear any residual heap.
        if let Some(chk_heap) = self.chk_heap.as_mut() {
            let _ = chk_heap.clear();
        }
        self.retire_spill_action();
        self.output_state = TopNOutputState::MultiWayMerge {
            merger: Some(merger),
            output_row_num: 0,
            offset,
            limit,
        };
        Ok(())
    }

    /// GenerateTopNResultsWhenSpillOnlyOnce generates all results from a single spilled
    /// `DataInDiskByChunks` into `result_channel` (public for Go parity tests
    /// `InitTopNExecForTest` / `GetResultForTest`).
    // go: TopNExec.GenerateTopNResultsWhenSpillOnlyOnce L2 (pushes RowHandle into result_channel for direct test callers [M-ROW, M-CH])
    pub fn generate_top_n_results_when_spill_only_once(&mut self) -> Result<(), Error> {
        let in_disk = Arc::clone(&self.spill_helper().sorted_rows_in_disk()[0]);
        let chunk_num = in_disk.num_chunks();
        let mut skipped_row_num = 0u64;
        let offset = self.limit.offset;
        let finish_closed = self.finish_ch.as_ref().is_some_and(|tx| *tx.borrow());
        for i in 0..chunk_num {
            let chk = Arc::new(in_disk.get_chunk(i)?);
            inject_top_n_random_fail(10);

            let row_num = chk.num_rows();
            let mut j = 0usize;
            if !self.in_memory_then_spill_flag && skipped_row_num < offset {
                let row_num_need_skip = offset - skipped_row_num;
                if (row_num as u64) <= row_num_need_skip {
                    skipped_row_num += row_num as u64;
                    continue;
                }
                j += row_num_need_skip as usize;
                skipped_row_num += row_num_need_skip;
            }

            while j < row_num {
                if finish_closed {
                    return Ok(());
                }
                let phys_idx = chk.get_row(j).idx();
                self.result_channel.push_back(RowWithError {
                    row: Some(RowHandle::new(Arc::clone(&chk), phys_idx)),
                    err: None,
                });
                j += 1;
            }
        }
        Ok(())
    }

    // go: TopNExec.generateTopNResultsWhenSpillTriggered L2 (selects single-file SpillOnlyOnce cursor vs multi-file MultiWayMerge cursor [M-CH, N3 §3.6])
    async fn generate_top_n_results_when_spill_triggered(
        &mut self,
        ctx: &ExecCtx,
    ) -> Result<(), Error> {
        let disks = self.spill_helper().sorted_rows_in_disk();
        let in_disk_num = disks.len();
        if in_disk_num == 0 {
            panic!("inDiskNum can't be 0 when we generate result with spill triggered");
        }

        if in_disk_num == 1 {
            // All remaining rows live on disk; retire the spill action and clear any residual heap.
            if let Some(chk_heap) = self.chk_heap.as_mut() {
                let _ = chk_heap.clear();
            }
            self.retire_spill_action();
            self.output_state = TopNOutputState::SpillOnlyOnce {
                in_disk: disks.into_iter().next().expect("in_disk_num == 1"),
                next_chk_idx: 0,
                cur_chk: None,
                cur_row_idx: 0,
                skipped_row_num: 0,
            };
            return Ok(());
        }

        let offset = self.limit.offset;
        let limit = self.limit.offset.saturating_add(self.limit.count);
        self.generate_result_with_multi_way_merge(ctx, offset, limit)
            .await
    }

    // go: TopNExec.generateTopNResults L2 (arms InMemory or Spilled output cursor; mid-output spill is handled lazily during Next [M-CH])
    async fn generate_top_n_results(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        if !self.spill_helper().is_spill_triggered() {
            if self.heap().idx >= self.heap().row_ptrs.len() {
                self.finish_output_and_retire();
            } else {
                self.output_state = TopNOutputState::InMemory;
            }
            return Ok(());
        }
        self.generate_top_n_results_when_spill_triggered(ctx).await
    }

    // glue: pulls up to req capacity from SpillOnlyOnce cursor via BlockingPool
    async fn fill_from_spill_only_once(
        &mut self,
        ctx: &ExecCtx,
        req: &mut Chunk,
    ) -> Result<(), Error> {
        let in_memory_then_spill = self.in_memory_then_spill_flag;
        let offset = self.limit.offset;
        loop {
            if req.is_full() {
                return Ok(());
            }
            let (in_disk, next_chk_idx, cur_chk, cur_row_idx, skipped_row_num) =
                match &mut self.output_state {
                    TopNOutputState::SpillOnlyOnce {
                        in_disk,
                        next_chk_idx,
                        cur_chk,
                        cur_row_idx,
                        skipped_row_num,
                    } => (in_disk, next_chk_idx, cur_chk, cur_row_idx, skipped_row_num),
                    _ => return Ok(()),
                };

            if let Some(chk) = cur_chk.as_ref() {
                let row_num = chk.num_rows();
                while *cur_row_idx < row_num && !req.is_full() {
                    req.append_row(chk.get_row(*cur_row_idx));
                    *cur_row_idx += 1;
                }
                if *cur_row_idx >= row_num {
                    *cur_chk = None;
                    *cur_row_idx = 0;
                }
                continue;
            }

            let chunk_num = in_disk.num_chunks();
            if *next_chk_idx >= chunk_num {
                self.finish_output_and_retire();
                return Ok(());
            }

            let disk_clone = Arc::clone(in_disk);
            let idx = *next_chk_idx;
            *next_chk_idx += 1;
            let chk = spawn_spill_blocking(ctx, move || disk_clone.get_chunk(idx)).await??;
            inject_top_n_random_fail(10);

            let row_num = chk.num_rows();
            let mut j = 0usize;
            if !in_memory_then_spill && *skipped_row_num < offset {
                let row_num_need_skip = offset - *skipped_row_num;
                if (row_num as u64) <= row_num_need_skip {
                    *skipped_row_num += row_num as u64;
                    continue;
                }
                j += row_num_need_skip as usize;
                *skipped_row_num += row_num_need_skip;
            }
            if j < row_num {
                *cur_chk = Some(Arc::new(chk));
                *cur_row_idx = j;
            }
        }
    }

    // glue: pulls up to req capacity from MultiWayMerge<DiskSource> in one BlockingPool batch
    async fn fill_from_multi_way_merge(
        &mut self,
        ctx: &ExecCtx,
        req: &mut Chunk,
    ) -> Result<(), Error> {
        let need = req.required_rows().saturating_sub(req.num_rows());
        if need == 0 {
            return Ok(());
        }

        let (mut merger, mut output_row_num, offset, limit) = match &mut self.output_state {
            TopNOutputState::MultiWayMerge {
                merger,
                output_row_num,
                offset,
                limit,
            } => {
                let Some(m) = merger.take() else {
                    self.finish_output_and_retire();
                    return Ok(());
                };
                (m, *output_row_num, *offset, *limit)
            }
            _ => return Ok(()),
        };

        let (merger, output_row_num, finished, batch_res) = spawn_spill_blocking(ctx, move || {
            let mut rows = Vec::with_capacity(need);
            let mut done = false;
            while rows.len() < need {
                if output_row_num >= limit {
                    done = true;
                    break;
                }
                match merger.next() {
                    Ok(Some(row)) => {
                        if output_row_num >= offset {
                            rows.push(row);
                        }
                        output_row_num += 1;
                    }
                    Ok(None) => {
                        done = true;
                        break;
                    }
                    Err(err) => return (merger, output_row_num, true, Err(err)),
                }
            }
            (merger, output_row_num, done, Ok(rows))
        })
        .await?;

        if finished {
            self.finish_output_and_retire();
        } else {
            self.output_state = TopNOutputState::MultiWayMerge {
                merger: Some(merger),
                output_row_num,
                offset,
                limit,
            };
        }

        for row in batch_res? {
            req.append_row(row.row());
        }
        Ok(())
    }

    /// IsSpillTriggeredForTest shows if spill is triggered, used for test.
    // go: TopNExec.IsSpillTriggeredForTest L1
    pub fn is_spill_triggered_for_test(&self) -> bool {
        self.spill_helper().is_spill_triggered()
    }

    /// GetIsSpillTriggeredInStage1ForTest shows if spill is triggered in stage 1, only used
    /// for test.
    // go: TopNExec.GetIsSpillTriggeredInStage1ForTest L1
    pub fn get_is_spill_triggered_in_stage1_for_test(&self) -> bool {
        self.is_spill_triggered_in_stage1_for_test
    }

    /// GetIsSpillTriggeredInStage2ForTest shows if spill is triggered in stage 2, only used
    /// for test.
    // go: TopNExec.GetIsSpillTriggeredInStage2ForTest L1
    pub fn get_is_spill_triggered_in_stage2_for_test(&self) -> bool {
        self.is_spill_triggered_in_stage2_for_test
    }

    /// GetInMemoryThenSpillFlagForTest shows if results are in memory before they are
    /// spilled, only used for test.
    // go: TopNExec.GetInMemoryThenSpillFlagForTest L1
    pub fn get_in_memory_then_spill_flag_for_test(&self) -> bool {
        self.in_memory_then_spill_flag
    }

    /// Drains any active Stage-2 workers, in-flight `BlockingPool` spills, spill actions, heaps,
    /// and trackers from a previous `Open`. Shared by `Close` and reopen-without-`Close`.
    // glue: shared async teardown for TopNExec::Close and reopen-without-Close
    async fn cleanup_open_state(&mut self) -> Option<Error> {
        let mut first_err: Option<Error> = None;

        if let Some(finish_tx) = self.finish_ch.take() {
            let _ = finish_tx.send(true);
        }
        self.chunk_channel_tx = None;
        for h in self.worker_tasks.drain(..) {
            if let Err(e) = h.await {
                first_err.get_or_insert_with(|| {
                    Error::plain(format!("a task of the topn spill did not complete: {e}"))
                });
            }
        }

        self.retire_spill_action();

        self.result_channel.clear();
        self.close_result_channel();
        self.output_state = TopNOutputState::Done;
        self.interrupted = false;

        if let Some(spill_helper) = self.spill_helper.take() {
            spill_helper.wait_for_in_spilling_finish().await;
            for wh in spill_helper.worker_heaps() {
                if let Err(e) = wh.lock().clear() {
                    first_err.get_or_insert(e);
                }
            }
            spill_helper.close();
        }

        if let Some(mut chk_heap) = self.chk_heap.take()
            && let Err(e) = chk_heap.clear()
        {
            first_err.get_or_insert(e);
        }

        self.sort.final_detach = None;
        if let Some(detach) = self.final_detach.take() {
            if let Err(e) = detach.zero_and_detach() {
                self.sort.final_detach = Some(Arc::clone(&detach));
                self.final_detach = Some(detach);
                first_err.get_or_insert(e);
            }
        } else if let Some(mem_tracker) = &self.sort.mem_tracker
            && let Err(e) = mem_tracker.replace_bytes_used(0)
        {
            first_err.get_or_insert(e);
        }

        first_err
    }

    /// SetTruncateKeyMetasForTest sets truncate key fields for testing the RankTopN path.
    // go: TopNExec.SetTruncateKeyMetasForTest L1
    pub fn set_truncate_key_metas_for_test(
        &mut self,
        truncate_key_exprs: Vec<ExprRef>,
        truncate_key_char_counts: Vec<isize>,
    ) {
        self.rank_info.truncate_key_exprs = truncate_key_exprs;
        self.rank_info.truncate_key_prefix_char_counts = truncate_key_char_counts;
    }

    // glue: e.Children(0)
    fn child(&self) -> &dyn Executor {
        self.sort.base.base.meta.all_children()[0].as_ref()
    }

    // glue: e.Children(0)
    fn child_mut(&mut self) -> &mut dyn Executor {
        self.sort.base.base.meta.children(0).as_mut()
    }
}

/// injectTopNRandomFail: the failpoint `TopNRandomFail` is not ported (no failpoints).
// go: injectTopNRandomFail L2 (failpoint TopNRandomFail not ported: no failpoints)
pub(crate) fn inject_top_n_random_fail(_trigger_factor: i32) {}

/// InitTopNExecForTest initializes a `TopNExec` for single-spill unit tests.
// go: InitTopNExecForTest L2 (populates TopNSpillHelper with Arc<DataInDiskByChunks>)
pub fn init_top_n_exec_for_test(
    topn_exec: &mut TopNExec,
    offset: u64,
    sorted_rows_in_disk: Arc<DataInDiskByChunks>,
) {
    topn_exec.in_memory_then_spill_flag = false;
    let (tx, _rx) = new_finish_ch();
    topn_exec.finish_ch = Some(tx);
    topn_exec.result_channel = VecDeque::new();
    topn_exec.result_channel_closed = false;
    topn_exec.limit.offset = offset;
    topn_exec.spill_helper = Some(Arc::new(TopNSpillHelper::new_for_test_with_disk(
        sorted_rows_in_disk,
    )));
}

/// GetResultForTest drains `result_channel` and returns column-0 `i64` values.
// go: GetResultForTest L1 [M-CH]
pub fn get_result_for_test(topn_exec: &mut TopNExec) -> Vec<i64> {
    topn_exec.close_result_channel();
    let mut result = Vec::with_capacity(topn_exec.result_channel.len());
    while let Some(row) = topn_exec.result_channel.pop_front() {
        if let Some(handle) = row.row {
            result.push(handle.row().get_int64(0));
        }
    }
    result
}

#[async_trait]
impl Executor for TopNExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*sortexec.TopNExec"
    }

    // glue: M-SELF (Go struct embedding)
    fn base(&self) -> &BaseExecutorV2 {
        &self.sort.base.base
    }
    // glue: M-SELF (Go struct embedding)
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.sort.base.base
    }

    /// Open implements the Executor Open interface.
    // go: TopNExec.Open L2 (registers TopNSpillAction on session_mem_tracker with FinalDetach; cleans up prior state on reopen-without-Close)
    async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        if self.finish_ch.is_some()
            || self.spill_helper.is_some()
            || self.spill_action.is_some()
            || self.final_detach.is_some()
        {
            let _ = self.cleanup_open_state().await;
        }

        if !self.rank_info.truncate_key_prefix_char_counts.is_empty() {
            self.type_ctx = Some(ctx.stmt.type_ctx());
        }

        let mem_tracker = new_tracker(self.sort.base.base.meta.id(), -1);
        if let Some(stmt_tracker) = &ctx.stmt.mem_tracker {
            mem_tracker.attach_to(stmt_tracker)?;
        }
        self.sort.mem_tracker = Some(Arc::clone(&mem_tracker));

        self.sort.fetched = false;
        self.interrupted = false;
        self.output_state = TopNOutputState::NotStarted;
        self.worker_tasks.clear();
        self.chunk_channel_tx = None;

        let mut chk_heap = TopNChunkHeap::default();
        chk_heap.mem_tracker = Some(Arc::clone(&mem_tracker));
        self.chk_heap = Some(chk_heap);
        self.heap_mut().idx = 0;

        let (finish_tx, finish_rx) = new_finish_ch();
        self.finish_ch = Some(finish_tx);
        self.result_channel = VecDeque::new();
        self.result_channel_closed = false;
        self.in_memory_then_spill_flag = false;
        self.is_spill_triggered_in_stage1_for_test = false;
        self.is_spill_triggered_in_stage2_for_test = false;

        let mut detach_trackers = vec![Arc::clone(&mem_tracker)];
        #[cfg(test)]
        let enable_tmp_storage = self
            .enable_tmp_storage_override
            .unwrap_or_else(|| EnableTmpStorageOnOOM.load(Ordering::SeqCst));
        #[cfg(not(test))]
        let enable_tmp_storage = EnableTmpStorageOnOOM.load(Ordering::SeqCst);

        if enable_tmp_storage {
            let disk_tracker = new_tracker(self.sort.base.base.meta.id(), -1);
            if let Some(stmt_tracker) = &ctx.stmt.disk_tracker {
                disk_tracker.attach_to(stmt_tracker)?;
            }
            detach_trackers.push(Arc::clone(&disk_tracker));
            self.sort.disk_tracker = Some(Arc::clone(&disk_tracker));

            let concurrency = self.concurrency.max(1) as usize;
            let mut worker_heaps: Vec<SharedTopNHeap> = Vec::with_capacity(concurrency);
            for _ in 0..concurrency {
                worker_heaps.push(Arc::new(Mutex::new(TopNChunkHeap::default())));
            }

            let helper = Arc::new(new_top_n_spiller_helper(
                Some(finish_rx),
                Some(Arc::clone(&mem_tracker)),
                Some(disk_tracker),
                self.ret_field_types().to_vec(),
                self.max_chunk_size().max(1) as usize,
                worker_heaps,
                Some(Arc::clone(&ctx.killer)),
                self.sort.file_name_prefix_for_test.clone(),
            ));
            let action = TopNSpillAction::new(&helper);
            let reg_tracker = ctx
                .session_mem_tracker()
                .or_else(|| ctx.stmt.mem_tracker.clone());
            if let Some(sess_tracker) = reg_tracker {
                sess_tracker
                    .fallback_old_and_set_new_action(Some(Arc::clone(&action) as ActionRef));
                self.session_mem_tracker = Some(sess_tracker);
            }
            self.spill_action = Some(action);
            self.spill_helper = Some(helper);
        } else {
            self.sort.disk_tracker = None;
            self.spill_action = None;
            self.session_mem_tracker = None;
            self.spill_helper = Some(Arc::new(new_top_n_spiller_helper(
                None,
                None,
                None,
                Vec::new(),
                0,
                Vec::new(),
                None,
                String::new(),
            )));
        }

        let detach = Arc::new(FinalDetach::new(detach_trackers, None));
        self.sort.final_detach = Some(Arc::clone(&detach));
        self.final_detach = Some(detach);
        exec::open(ctx, self.child_mut()).await
    }

    /// Next implements the Executor Next interface. See Go's comment for the procedure of
    /// topn when spill is triggered.
    // go: TopNExec.Next L2 (pull-driven streaming across InMemory, SpillOnlyOnce, and MultiWayMerge with interrupted-future guard [M-CH, N3 §3.6])
    async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if self.interrupted {
            return Err(errors::new(
                "TopNExec::next called after interrupted execution",
            ));
        }

        if !self.sort.fetched {
            self.sort.fetched = true;
            self.interrupted = true;
            let res = self.fetch_chunks(ctx).await;
            self.interrupted = false;
            res?;
        }

        // Drain any pre-queued errors or test rows from `result_channel`.
        while !req.is_full() {
            let Some(row) = self.result_channel.pop_front() else {
                break;
            };
            if let Some(err) = row.err {
                return Err(err);
            }
            let handle = row.row.expect("a result row without an error has a row");
            req.append_row(handle.row());
        }
        if req.is_full() {
            return Ok(());
        }

        match self.output_state {
            TopNOutputState::NotStarted | TopNOutputState::Done => Ok(()),
            TopNOutputState::RankInMemory => {
                let row_ptr_num = self.heap().row_ptrs.len();
                while !req.is_full() && self.heap().idx < row_ptr_num {
                    let ptr = self.heap().row_ptrs[self.heap().idx];
                    let row = self.heap().chunks().get_row(ptr);
                    req.append_row(row);
                    self.heap_mut().idx += 1;
                }
                if self.heap().idx >= row_ptr_num {
                    self.finish_output_and_retire();
                }
                Ok(())
            }
            TopNOutputState::InMemory => {
                let spill_triggered = self.generate_top_n_results_when_no_spill_triggered(req);
                if spill_triggered {
                    self.interrupted = true;
                    let spill_res = self.spill_top_n_exec_heap(ctx).await;
                    self.interrupted = false;
                    spill_res?;

                    self.in_memory_then_spill_flag = true;
                    if self.spill_helper().is_spill_triggered() {
                        self.interrupted = true;
                        let arm_res = self.generate_top_n_results_when_spill_triggered(ctx).await;
                        self.interrupted = false;
                        arm_res?;

                        self.interrupted = true;
                        let fill_res = self.fill_from_spill_only_once(ctx, req).await;
                        self.interrupted = false;
                        fill_res?;
                    } else {
                        self.finish_output_and_retire();
                    }
                    return Ok(());
                }

                if self.heap().idx >= self.heap().row_ptrs.len() {
                    self.finish_output_and_retire();
                }
                Ok(())
            }
            TopNOutputState::SpillOnlyOnce { .. } => {
                self.interrupted = true;
                let res = self.fill_from_spill_only_once(ctx, req).await;
                self.interrupted = false;
                res
            }
            TopNOutputState::MultiWayMerge { .. } => {
                self.interrupted = true;
                let res = self.fill_from_multi_way_merge(ctx, req).await;
                self.interrupted = false;
                res
            }
        }
    }

    /// Close implements the Executor Close interface.
    // go: TopNExec.Close L2 (records first_err across all cleanup steps; signals finish_ch, joins workers, awaits in-flight BlockingPool spills, closes spill files, and detaches trackers via FinalDetach [M-CH, N3 §3.5])
    async fn close(&mut self) -> Result<(), Error> {
        // `e.finishCh == nil` means that `Open` is not called.
        if self.finish_ch.is_none() {
            return exec::close(self.child_mut()).await;
        }

        let mut first_err = self.cleanup_open_state().await;

        if let Err(e) = exec::close(self.child_mut()).await {
            first_err.get_or_insert(e);
        }

        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}

impl Drop for TopNExec {
    // glue: RAII Drop cleans up finish_ch, spill_action, chk_heap, and spill_helper while leaving shared FinalDetach intact on both TopNExec (last field) and embedded SortExec
    fn drop(&mut self) {
        if let Some(tx) = self.finish_ch.take() {
            let _ = tx.send(true);
        }
        self.chunk_channel_tx = None;
        for h in self.worker_tasks.drain(..) {
            h.abort();
        }
        self.retire_spill_action();
        self.output_state = TopNOutputState::Done;
        self.chk_heap = None;
        if let Some(helper) = self.spill_helper.take() {
            helper.close();
        }
    }
}
