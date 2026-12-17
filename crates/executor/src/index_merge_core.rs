//! go-file: pkg/executor/index_merge_reader.go
//!
//! Pure synchronous core algorithms and runtime stats for `IndexMergeReaderExecutor` (D12.11).
//!
//! Every algorithmic piece that does not touch async channels or TiKV RPCs lives here so it can
//! be tested directly by `govec` (`indexmerge` domain) and unit tests without network I/O:
//! - [`IndexMergeRuntimeStat`] (`TpIndexMergeRunTimeStats = 13`)
//! - [`pushed_limit_counting_down`]
//! - [`ExtractHandlesCore`] (partial worker batching, `pushedLimit`, handle decoding, `idxRows`)
//! - [`UnionProcessCore`] (unordered union deduplication + `pushedLimit`)
//! - [`OrderByUnionCore`] (ordered union top-K heap + `pruneTableWorkerTaskIdxRows` + `#988` fix)
//! - [`IntersectionShardCore`] (`MemAwareHandleMap` per-partition counting + `consumeMemDelta`)
//! - [`IntersectionLimitCore`] (intersection `pushedLimit` countdown & early stop)
//! - [`TableTaskReorderCore`] (`keepOrder` row reorder via `handleCols` + row-count check)

use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::mem::size_of;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use tidb_base::Error;
use tidb_base::gostd::sort as gosort;
use tidb_base::gostd::time::duration_string;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::compare::{CompareFunc, get_compare_func};
use tidb_chunk::row::RowHandle;
use tidb_execdetails::execdetails::{RuntimeStats, TpIndexMergeRunTimeStats};
use tidb_expression::Schema;
use tidb_kv::key::{
    Handle, HandleMap, MemAwareHandleMap, new_handle_map, new_mem_aware_handle_map,
    new_partition_handle,
};
use tidb_memory::tracker::Tracker;
use tidb_model::ExtraPhysTblID;
use tidb_parser::types::FieldType;
use tidb_planner::core::physical_plans::PushedDownLimit;
use tidb_planner::util::byitem::ByItems;
use tidb_planner::util::handle_cols::HandleCols;
use tidb_sessionctx::stmtctx::StatementContext;

// ============================================================================
// IndexMergeRuntimeStat
// ============================================================================

/// IndexMergeRuntimeStat records runtime statistics for `IndexMergeReaderExecutor`.
#[derive(Debug)]
pub struct IndexMergeRuntimeStat {
    pub index_merge_process: AtomicI64,
    pub fetch_idx_time: AtomicI64,
    pub wait_time: AtomicI64,
    pub fetch_row: AtomicI64,
    pub table_task_num: AtomicI64,
    pub concurrency: isize,
}

impl IndexMergeRuntimeStat {
    // glue: constructor for IndexMergeRuntimeStat
    pub fn new(concurrency: isize) -> Self {
        Self {
            index_merge_process: AtomicI64::new(0),
            fetch_idx_time: AtomicI64::new(0),
            wait_time: AtomicI64::new(0),
            fetch_row: AtomicI64::new(0),
            table_task_num: AtomicI64::new(0),
            concurrency,
        }
    }
}

impl RuntimeStats for IndexMergeRuntimeStat {
    // go: IndexMergeRuntimeStat.String L1
    fn string(&self) -> String {
        let mut buf = String::new();
        let fetch_idx = self.fetch_idx_time.load(Ordering::Relaxed);
        let merge_proc = self.index_merge_process.load(Ordering::Relaxed);
        let fetch_row = self.fetch_row.load(Ordering::Relaxed);
        let wait_time = self.wait_time.load(Ordering::Relaxed);
        let table_task_num = self.table_task_num.load(Ordering::Relaxed);

        if fetch_idx != 0 {
            let _ = write!(
                buf,
                "index_task:{{fetch_handle:{}",
                duration_string(fetch_idx)
            );
            if merge_proc != 0 {
                let _ = write!(buf, ", merge:{}", duration_string(merge_proc));
            }
            buf.push('}');
        }
        if fetch_row != 0 {
            if !buf.is_empty() {
                buf.push(',');
            }
            let _ = write!(
                buf,
                " table_task:{{num:{}, concurrency:{}, fetch_row:{}, wait_time:{}}}",
                table_task_num,
                self.concurrency,
                duration_string(fetch_row),
                duration_string(wait_time),
            );
        }
        buf
    }

    // go: IndexMergeRuntimeStat.Clone L1
    fn clone_stats(&self) -> Box<dyn RuntimeStats> {
        Box::new(Self {
            index_merge_process: AtomicI64::new(self.index_merge_process.load(Ordering::Relaxed)),
            fetch_idx_time: AtomicI64::new(self.fetch_idx_time.load(Ordering::Relaxed)),
            wait_time: AtomicI64::new(self.wait_time.load(Ordering::Relaxed)),
            fetch_row: AtomicI64::new(self.fetch_row.load(Ordering::Relaxed)),
            table_task_num: AtomicI64::new(self.table_task_num.load(Ordering::Relaxed)),
            concurrency: self.concurrency,
        })
    }

    // go: IndexMergeRuntimeStat.Merge L1
    fn merge(&mut self, other: &dyn RuntimeStats) {
        let Some(tmp) = other.as_any().downcast_ref::<IndexMergeRuntimeStat>() else {
            return;
        };
        self.index_merge_process.fetch_add(
            tmp.index_merge_process.load(Ordering::Relaxed),
            Ordering::Relaxed,
        );
        self.fetch_idx_time.fetch_add(
            tmp.fetch_idx_time.load(Ordering::Relaxed),
            Ordering::Relaxed,
        );
        self.fetch_row
            .fetch_add(tmp.fetch_row.load(Ordering::Relaxed), Ordering::Relaxed);
        // go-bug: pkg/executor/index_merge_reader.go:2100 writes `e.WaitTime += e.WaitTime`
        // (doubling self instead of adding tmp.WaitTime). Kept L1 for Go parity (#990).
        let cur_wait = self.wait_time.load(Ordering::Relaxed);
        self.wait_time
            .store(cur_wait.wrapping_add(cur_wait), Ordering::Relaxed);
        self.table_task_num.fetch_add(
            tmp.table_task_num.load(Ordering::Relaxed),
            Ordering::Relaxed,
        );
    }

    // go: IndexMergeRuntimeStat.Tp L1
    fn tp(&self) -> i64 {
        TpIndexMergeRunTimeStats
    }

    // glue: type assertion support
    fn as_any(&self) -> &dyn Any {
        self
    }
}

// ============================================================================
// pushedLimitCountingDown
// ============================================================================

/// Applies a mutable `PushedDownLimit` window to a batch of handles.
/// Returns `(skip_batch, remaining_handles)`.
// go: pushedLimitCountingDown L1
pub fn pushed_limit_counting_down(
    pushed_limit: &mut PushedDownLimit,
    mut handles: Vec<Handle>,
) -> (bool, Vec<Handle>) {
    let fhs_len = handles.len() as u64;
    if fhs_len <= pushed_limit.offset {
        pushed_limit.offset -= fhs_len;
        return (true, Vec::new());
    }
    if pushed_limit.offset > 0 {
        handles.drain(..(pushed_limit.offset as usize));
        pushed_limit.offset = 0;
    }
    let fhs_len = handles.len() as u64;
    if fhs_len > pushed_limit.count {
        handles.truncate(pushed_limit.count as usize);
    }
    pushed_limit.count -= pushed_limit.count.min(fhs_len);
    (false, handles)
}

// ============================================================================
// ExtractHandlesCore
// ============================================================================

/// Shared pure-sync batch-size, `pushedLimit`, and handle-extraction state for
/// `partialIndexWorker.extractTaskHandles` and `partialTableWorker.extractTaskHandles`.
#[derive(Debug, Clone)]
pub struct ExtractHandlesCore {
    pub batch_size: usize,
    pub max_batch_size: usize,
    pub max_chunk_size: usize,
    pub scanned_keys: u64,
    pub pushed_limit: Option<PushedDownLimit>,
}

impl ExtractHandlesCore {
    // glue: constructor for ExtractHandlesCore
    pub fn new(
        batch_size: usize,
        max_batch_size: usize,
        max_chunk_size: usize,
        pushed_limit: Option<PushedDownLimit>,
    ) -> Self {
        Self {
            batch_size,
            max_batch_size,
            max_chunk_size,
            scanned_keys: 0,
            pushed_limit,
        }
    }

    /// Computes how many rows to request in the next `Next()` call for the current batch.
    /// Returns `None` if the batch is already full or `pushed_limit` has been exhausted.
    // glue: next required rows calculation for extractTaskHandles
    pub fn next_required_rows(&self, current_handles_len: usize) -> Option<usize> {
        if current_handles_len >= self.batch_size {
            return None;
        }
        let mut required_rows = self.batch_size - current_handles_len;
        if let Some(limit) = self.pushed_limit {
            let total = limit.offset.saturating_add(limit.count);
            if total <= self.scanned_keys {
                return None;
            }
            let remaining = (total - self.scanned_keys).min(usize::MAX as u64) as usize;
            required_rows = required_rows.min(remaining);
        }
        Some(required_rows)
    }

    /// Extracts handles from one fetched chunk, enforcing `pushed_limit` and optionally
    /// appending the consumed prefix into `ret_chk` (used when `ORDER BY` is active).
    // glue: chunk handle extraction step shared by partialIndexWorker and partialTableWorker
    pub fn extract_from_chunk(
        &mut self,
        chk: &Chunk,
        handle_cols: &HandleCols,
        stmt_ctx: &StatementContext,
        need_partition_handle: bool,
        handles: &mut Vec<Handle>,
        ret_chk: Option<&mut Chunk>,
    ) -> Result<(), Error> {
        let num_rows = chk.num_rows();
        let mut chunk_row_offset = 0usize;
        while chunk_row_offset < num_rows {
            if let Some(limit) = self.pushed_limit {
                self.scanned_keys = self.scanned_keys.saturating_add(1);
                if self.scanned_keys > limit.offset.saturating_add(limit.count) {
                    break;
                }
            }
            let row = chk.get_row(chunk_row_offset);
            let handle = if need_partition_handle {
                Handle::Partition(handle_cols.build_partition_handle_from_index_row(stmt_ctx, row)?)
            } else {
                handle_cols.build_handle_from_index_row(stmt_ctx, row)?
            };
            handles.push(handle);
            chunk_row_offset += 1;
        }
        if let Some(dst) = ret_chk
            && chunk_row_offset > 0
        {
            dst.append(chk, 0, chunk_row_offset);
        }
        Ok(())
    }

    /// Doubles `batch_size` up to `max_batch_size` after filling a full batch.
    // glue: batchSize doubling at end of extractTaskHandles
    pub fn grow_batch_size(&mut self) {
        self.batch_size = self.batch_size.saturating_mul(2).min(self.max_batch_size);
    }
}

// ============================================================================
// UnionProcessCore (unordered union)
// ============================================================================

/// Pure synchronous state for `indexMergeProcessWorker.fetchLoopUnion`.
pub struct UnionProcessCore {
    h_map: HandleMap<bool>,
    pushed_limit: Option<PushedDownLimit>,
    partition_table_mode: bool,
    mem_tracker: Option<Arc<Tracker>>,
}

impl UnionProcessCore {
    // glue: constructor for UnionProcessCore
    pub fn new(
        pushed_limit: Option<PushedDownLimit>,
        partition_table_mode: bool,
        mem_tracker: Option<Arc<Tracker>>,
    ) -> Self {
        Self {
            h_map: new_handle_map(),
            pushed_limit,
            partition_table_mode,
            mem_tracker,
        }
    }

    // glue: returns true when pushed_limit has reached 0 remaining rows
    pub fn is_done(&self) -> bool {
        self.pushed_limit.is_some_and(|l| l.count == 0)
    }

    /// Deduplicates one incoming batch of handles and applies `pushedLimit` if present.
    /// Returns `Ok(None)` if the batch produced no surviving handles (or all were skipped by OFFSET).
    // go-part: indexMergeProcessWorker.fetchLoopUnion
    pub fn process_batch(
        &mut self,
        handles: Vec<Handle>,
        partition_id: Option<i64>,
    ) -> Result<Option<Vec<Handle>>, Error> {
        if let Some(tracker) = &self.mem_tracker {
            tracker.consume((handles.capacity().saturating_mul(8)) as i64)?;
        }
        let mut fhs = Vec::with_capacity(8);
        for mut h in handles {
            if self.partition_table_mode && !matches!(h, Handle::Partition(_)) {
                let pid = partition_id.ok_or_else(|| {
                    Error::plain(
                        "IndexMergeReaderExecutor: partitionTableMode enabled without partition_id",
                    )
                })?;
                h = Handle::Partition(new_partition_handle(pid, h));
            }
            if self.h_map.get(&h).is_none() {
                self.h_map.set(&h, true);
                fhs.push(h);
            }
        }
        if fhs.is_empty() {
            return Ok(None);
        }
        if let Some(limit) = &mut self.pushed_limit {
            let (skip, res) = pushed_limit_counting_down(limit, fhs);
            if skip {
                return Ok(None);
            }
            fhs = res;
        }
        Ok(Some(fhs))
    }
}

// ============================================================================
// OrderByUnionCore (ordered union + heap + pruneTableWorkerTaskIdxRows)
// ============================================================================

/// Coordinates of one candidate handle inside `OrderByUnionCore::task_map`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RowIdx {
    pub partial_id: usize,
    pub task_id: usize,
    pub row_id: usize,
}

/// Stored batch payload retained by `OrderByUnionCore` until the top-K handles are materialized.
#[derive(Debug)]
pub struct OrderByTask {
    pub handles: Vec<Handle>,
    pub idx_rows: Chunk,
}

/// Outcome of pushing one incoming partial task into [`OrderByUnionCore`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OrderByPushOutcome {
    /// Continue accepting tasks from partial workers.
    Continue,
    /// Every partial plan has already produced a row worse than the heap cutoff; remaining
    /// incoming tasks can be drained and ignored.
    AllUseless,
}

/// One ordered output batch produced by [`OrderByUnionCore::finish`].
pub struct OrderedHandleBatch {
    pub handles: Vec<Handle>,
    pub index_order: HandleMap<usize>,
}

/// Projects a table-scan partial task's `idx_rows` chunk down to only the columns referenced by
/// `by_items`, in `by_items` order.
// go: indexMergeProcessWorker.pruneTableWorkerTaskIdxRows L1
pub fn prune_table_worker_task_idx_rows(idx_rows: &Chunk, by_item_col_idxs: &[usize]) -> Chunk {
    idx_rows.prune(by_item_col_idxs)
}

/// Pure synchronous top-K merge heap for `indexMergeProcessWorker.fetchLoopUnionWithOrderBy`.
///
/// Fixes Go TiDB v8.5.8 `NewHandleHeap` (`pkg/executor/index_merge_reader.go:1077`, `#988`),
/// which capped `requiredCnt = min(1024, Count + Offset)` and silently dropped rows whenever
/// `OFFSET + COUNT > 1024`. Here pre-allocation is capped at `min(1024, required_cnt)` while the
/// logical top-K limit is the full `offset.saturating_add(count)` and every heap entry, handle,
/// and index chunk is charged to `mem_tracker`.
pub struct OrderByUnionCore {
    /// `None` means unbounded (need all handles); `Some(n)` keeps at most `n` best handles.
    required_cnt: Option<u64>,
    pushed_limit: Option<PushedDownLimit>,
    num_partial_plans: usize,
    distinct_handles: HandleMap<bool>,
    task_map: HashMap<usize, Vec<OrderByTask>>,
    useless_map: HashSet<usize>,
    heap_idx: Vec<RowIdx>,
    compare_funcs: Vec<CompareFunc>,
    by_items_desc: Vec<bool>,
    mem_tracker: Option<Arc<Tracker>>,
}

impl OrderByUnionCore {
    // go: indexMergeProcessWorker.NewHandleHeap L2 (fixes #988: caps only pre-alloc at 1024, keeps full required_cnt bounded by mem_tracker)
    pub fn new(
        by_items: &[ByItems],
        key_types: &[&FieldType],
        pushed_limit: Option<PushedDownLimit>,
        num_partial_plans: usize,
        mem_tracker: Option<Arc<Tracker>>,
    ) -> Result<Self, Error> {
        if by_items.len() != key_types.len() {
            return Err(Error::plain(format!(
                "OrderByUnionCore: by_items len {} != key_types len {}",
                by_items.len(),
                key_types.len()
            )));
        }
        let mut compare_funcs = Vec::with_capacity(by_items.len());
        let mut by_items_desc = Vec::with_capacity(by_items.len());
        for (item, tp) in by_items.iter().zip(key_types.iter()) {
            let cmp = get_compare_func(tp).ok_or_else(|| {
                Error::plain(format!(
                    "OrderByUnionCore: unsupported compare type {:?}",
                    tp.get_type()
                ))
            })?;
            compare_funcs.push(cmp);
            by_items_desc.push(item.desc);
        }
        let required_cnt = pushed_limit.map(|l| l.offset.saturating_add(l.count));
        // Pre-allocate up to 1024 to avoid upfront OOM on huge LIMIT, while preserving the exact
        // logical limit (`required_cnt`) constrained dynamically by `mem_tracker` (#988).
        let pre_alloc = required_cnt.map_or(0, |c| c.min(1024) as usize);
        Ok(Self {
            required_cnt,
            pushed_limit,
            num_partial_plans,
            distinct_handles: new_handle_map(),
            task_map: HashMap::new(),
            useless_map: HashSet::new(),
            heap_idx: Vec::with_capacity(pre_alloc),
            compare_funcs,
            by_items_desc,
            mem_tracker,
        })
    }

    // go: handleHeap.Len L1
    pub fn heap_len(&self) -> usize {
        self.heap_idx.len()
    }

    // go: handleHeap.Less L1
    fn heap_less(&self, i: usize, j: usize) -> bool {
        let a = self.heap_idx[i];
        let b = self.heap_idx[j];
        let row_i = self.task_map[&a.partial_id][a.task_id]
            .idx_rows
            .get_row(a.row_id);
        let row_j = self.task_map[&b.partial_id][b.task_id]
            .idx_rows
            .get_row(b.row_id);
        for (col_idx, cmp_fn) in self.compare_funcs.iter().enumerate() {
            let mut cmp = cmp_fn(row_i, col_idx, row_j, col_idx);
            if !self.by_items_desc[col_idx] {
                cmp = -cmp;
            }
            if cmp < 0 {
                return true;
            } else if cmp > 0 {
                return false;
            }
        }
        false
    }

    // go: handleHeap.Swap L1
    fn heap_swap(&mut self, i: usize, j: usize) {
        self.heap_idx.swap(i, j);
    }

    // go: handleHeap.Push L2 (propagates memory tracker quota error)
    fn heap_push(&mut self, item: RowIdx) -> Result<(), Error> {
        self.heap_idx.push(item);
        if let Some(tracker) = &self.mem_tracker {
            tracker.consume(size_of::<RowIdx>() as i64)?;
        }
        let mut idx = self.heap_idx.len() - 1;
        while idx > 0 {
            let parent = (idx - 1) / 2;
            if self.heap_less(idx, parent) {
                self.heap_swap(idx, parent);
                idx = parent;
            } else {
                break;
            }
        }
        Ok(())
    }

    // go: handleHeap.Pop L1
    fn heap_pop(&mut self) -> RowIdx {
        let last = self.heap_idx.len() - 1;
        self.heap_swap(0, last);
        let ret = self.heap_idx.pop().expect("heap_pop on empty heap");
        if let Some(tracker) = &self.mem_tracker {
            let _ = tracker.consume(-(size_of::<RowIdx>() as i64));
        }
        let n = self.heap_idx.len();
        let mut idx = 0usize;
        loop {
            let left = 2 * idx + 1;
            if left >= n {
                break;
            }
            let right = left + 1;
            let mut smallest = left;
            if right < n && self.heap_less(right, left) {
                smallest = right;
            }
            if self.heap_less(smallest, idx) {
                self.heap_swap(idx, smallest);
                idx = smallest;
            } else {
                break;
            }
        }
        ret
    }

    /// Ingests one ordered task from partial worker `partial_plan_id`.
    /// `idx_rows` must already have `by_items` columns leading (for table-scan partial plans,
    /// call [`prune_table_worker_task_idx_rows`] first).
    // go-part: indexMergeProcessWorker.fetchLoopUnionWithOrderBy
    pub fn push_task(
        &mut self,
        partial_plan_id: usize,
        handles: Vec<Handle>,
        idx_rows: Chunk,
    ) -> Result<OrderByPushOutcome, Error> {
        if self.useless_map.contains(&partial_plan_id) {
            return Ok(if self.useless_map.len() == self.num_partial_plans {
                OrderByPushOutcome::AllUseless
            } else {
                OrderByPushOutcome::Continue
            });
        }
        let idx_rows_mem = idx_rows.memory_usage();
        let tasks = self.task_map.entry(partial_plan_id).or_default();
        let task_id = tasks.len();
        let num_handles = handles.len();
        tasks.push(OrderByTask { handles, idx_rows });

        let mut truncated_to: Option<usize> = None;
        for row_id in 0..num_handles {
            let h = self.task_map[&partial_plan_id][task_id].handles[row_id].clone();
            let h_mem = h.mem_usage() as i64;
            if self.distinct_handles.get(&h).is_none() {
                self.distinct_handles.set(&h, true);
                let pushed = RowIdx {
                    partial_id: partial_plan_id,
                    task_id,
                    row_id,
                };
                self.heap_push(pushed)?;
                if let Some(req_cnt) = self.required_cnt
                    && (self.heap_idx.len() as u64) > req_cnt
                {
                    let top = self.heap_pop();
                    if top == pushed {
                        self.useless_map.insert(partial_plan_id);
                        truncated_to = Some(row_id);
                        break;
                    }
                }
            }
            if let Some(tracker) = &self.mem_tracker {
                tracker.consume(h_mem)?;
            }
        }
        if let Some(cut) = truncated_to
            && let Some(t) = self
                .task_map
                .get_mut(&partial_plan_id)
                .and_then(|v| v.get_mut(task_id))
        {
            t.handles.truncate(cut);
        }
        if let Some(tracker) = &self.mem_tracker {
            tracker.consume(idx_rows_mem)?;
        }
        if self.useless_map.len() == self.num_partial_plans {
            Ok(OrderByPushOutcome::AllUseless)
        } else {
            Ok(OrderByPushOutcome::Continue)
        }
    }

    /// Materializes the surviving handles in final `ORDER BY` order, applies `OFFSET`, and
    /// splits into `batch_size` lookup tasks with `index_order` maps.
    // go-part: indexMergeProcessWorker.fetchLoopUnionWithOrderBy
    pub fn finish(mut self, batch_size: usize) -> Vec<OrderedHandleBatch> {
        let mut need_count = self.heap_idx.len();
        if let Some(limit) = self.pushed_limit {
            let off = limit.offset.min(usize::MAX as u64) as usize;
            need_count = need_count.saturating_sub(off);
        }
        if need_count == 0 {
            return Vec::new();
        }
        let mut fhs: Vec<Option<Handle>> = vec![None; need_count];
        for slot in (0..need_count).rev() {
            let idx = self.heap_pop();
            fhs[slot] =
                Some(self.task_map[&idx.partial_id][idx.task_id].handles[idx.row_id].clone());
        }
        let mut fhs: Vec<Handle> = fhs.into_iter().map(|h| h.expect("handle filled")).collect();
        let batch_size = batch_size.max(1);
        let mut out = Vec::with_capacity(fhs.len() / batch_size + 1);
        let mut start = 0usize;
        while start < fhs.len() {
            let end = (start + batch_size).min(fhs.len());
            let slice = fhs[start..end].to_vec();
            let mut index_order = new_handle_map();
            for (i, h) in slice.iter().enumerate() {
                index_order.set(h, i);
            }
            out.push(OrderedHandleBatch {
                handles: slice,
                index_order,
            });
            start = end;
        }
        // Explicitly drop remaining entries so no stale memory references linger.
        fhs.clear();
        out
    }
}

// ============================================================================
// IntersectionShardCore & IntersectionLimitCore
// ============================================================================

/// Pure synchronous state for one `intersectionProcessWorker` shard.
pub struct IntersectionShardCore {
    handle_maps_per_worker: HashMap<usize, MemAwareHandleMap<i64>>,
    num_partial_plans: usize,
    batch_size: usize,
    has_global_index: bool,
    partition_id_map: HashMap<i64, usize>,
    row_delta: i64,
    map_usage_delta: i64,
    mem_tracker: Option<Arc<Tracker>>,
}

impl IntersectionShardCore {
    // glue: constructor for IntersectionShardCore
    pub fn new(
        num_partial_plans: usize,
        batch_size: usize,
        mem_tracker: Option<Arc<Tracker>>,
        has_global_index: bool,
        partition_id_map: HashMap<i64, usize>,
    ) -> Self {
        Self {
            handle_maps_per_worker: HashMap::new(),
            num_partial_plans,
            batch_size: batch_size.max(1),
            has_global_index,
            partition_id_map,
            row_delta: 0,
            map_usage_delta: 0,
            mem_tracker,
        }
    }

    // go: intersectionProcessWorker.consumeMemDelta L1
    pub fn consume_mem_delta(&mut self) -> Result<(), Error> {
        let bytes = self
            .map_usage_delta
            .saturating_add(self.row_delta.saturating_mul(size_of::<i64>() as i64));
        self.map_usage_delta = 0;
        self.row_delta = 0;
        if let Some(tracker) = &self.mem_tracker {
            tracker.consume(bytes)?;
        }
        Ok(())
    }

    /// Accumulates handles for one partition index (`par_tbl_idx`).
    ///
    /// When `has_global_index` is true, matches Go `index_merge_reader.go:1443-1454`:
    /// - `Handle::Partition(ph)` whose `partition_id` exists in `partition_id_map` routes into
    ///   that partition's bucket; otherwise falls through to the current task bucket (L1).
    /// - Non-partition handles from local partial plans are wrapped with `task_partition_id`
    ///   (returning an error if `task_partition_id` is missing instead of silently dropping rows).
    // go: intersectionProcessWorker.doIntersectionPerPartition L2 (sync core split across add_task and finish)
    pub fn add_task(
        &mut self,
        par_tbl_idx: usize,
        task_partition_id: Option<i64>,
        handles: &[Handle],
    ) -> Result<(), Error> {
        self.handle_maps_per_worker
            .entry(par_tbl_idx)
            .or_insert_with(new_mem_aware_handle_map);
        let mut bucket_idx = par_tbl_idx;
        let mut map_delta: i64 = 0;
        let mut row_delta: i64 = 0;
        for h in handles {
            let owned_h: Option<Handle> = if self.has_global_index {
                match h {
                    Handle::Partition(ph) => {
                        if let Some(&v) = self.partition_id_map.get(&ph.partition_id) {
                            bucket_idx = v;
                        }
                        None
                    }
                    _ => {
                        let pid = task_partition_id.ok_or_else(|| {
                            Error::plain(
                                "IntersectionShardCore::add_task: missing partition table ID for local handle with global index",
                            )
                        })?;
                        Some(Handle::Partition(new_partition_handle(pid, h.clone())))
                    }
                }
            } else {
                None
            };
            let key = owned_h.as_ref().unwrap_or(h);
            let h_map = self
                .handle_maps_per_worker
                .entry(bucket_idx)
                .or_insert_with(new_mem_aware_handle_map);
            if let Some(&cnt) = h_map.get(key) {
                let _ = h_map.set(key, cnt + 1);
            } else {
                map_delta = map_delta
                    .saturating_add(h_map.set(key, 1))
                    .saturating_add(key.extra_mem_size() as i64);
                row_delta += 1;
            }
        }
        self.map_usage_delta = self.map_usage_delta.saturating_add(map_delta);
        self.row_delta = self.row_delta.saturating_add(row_delta);
        if self.row_delta >= self.batch_size as i64 {
            self.consume_mem_delta()?;
        }
        Ok(())
    }

    /// Flushes remaining memory accounting, filters handles whose count equals `num_partial_plans`,
    /// and chunks each partition's surviving handles by `batch_size`.
    // go-part: intersectionProcessWorker.doIntersectionPerPartition
    pub fn finish(mut self) -> Result<Vec<(usize, Vec<Handle>)>, Error> {
        if self.row_delta > 0 {
            self.consume_mem_delta()?;
        }
        let target = self.num_partial_plans as i64;
        let mut part_keys: Vec<usize> = self.handle_maps_per_worker.keys().copied().collect();
        part_keys.sort_unstable();
        let mut tasks = Vec::new();
        for par_tbl_idx in part_keys {
            let h_map = &self.handle_maps_per_worker[&par_tbl_idx];
            let mut intersected = Vec::new();
            h_map.range(|h, &cnt| {
                if cnt == target {
                    intersected.push(h.clone());
                }
                true
            });
            let mut start = 0usize;
            while start < intersected.len() {
                let end = (start + self.batch_size).min(intersected.len());
                tasks.push((par_tbl_idx, intersected[start..end].to_vec()));
                start = end;
            }
        }
        Ok(tasks)
    }
}

/// Outcome of applying `IntersectionLimitCore` to one intersected batch.
#[derive(Debug)]
pub enum IntersectionLimitOutcome {
    /// `pushedLimit.Count == 0`: stop collecting and notify shards via `limit_done`.
    LimitReached,
    /// Entire batch fell within `pushedLimit.Offset`: drop it and wait for next batch.
    Skip,
    /// Forward the sliced handles downstream.
    Emit(Vec<Handle>),
}

/// Pure synchronous state for `intersectionCollectWorker.doIntersectionLimitAndDispatch`.
#[derive(Debug, Clone)]
pub struct IntersectionLimitCore {
    pushed_limit: PushedDownLimit,
}

impl IntersectionLimitCore {
    // glue: constructor for IntersectionLimitCore
    pub fn new(pushed_limit: PushedDownLimit) -> Self {
        Self { pushed_limit }
    }

    // go: intersectionCollectWorker.doIntersectionLimitAndDispatch L2 (sync core counting pushedLimit offset/count)
    pub fn apply(&mut self, handles: Vec<Handle>) -> IntersectionLimitOutcome {
        if self.pushed_limit.count == 0 {
            return IntersectionLimitOutcome::LimitReached;
        }
        let (skip, res) = pushed_limit_counting_down(&mut self.pushed_limit, handles);
        if skip {
            IntersectionLimitOutcome::Skip
        } else {
            IntersectionLimitOutcome::Emit(res)
        }
    }
}

// ============================================================================
// TableTaskReorderCore
// ============================================================================

/// Reorders fetched table rows to match `index_order` when `keep_order` is set, and enforces
/// Go's row-count consistency check when `table_plans_len == 1`.
// go-part: indexMergeTableScanWorker.executeTask
#[allow(clippy::too_many_arguments)]
pub fn reorder_and_verify_table_task_rows(
    rows: &mut [RowHandle],
    handle_cols: &HandleCols,
    stmt_ctx: &StatementContext,
    schema: &Schema,
    partition_table_mode: bool,
    keep_order: bool,
    index_order: Option<&HandleMap<usize>>,
    handle_cnt: usize,
    table_plans_len: usize,
) -> Result<(), Error> {
    if keep_order {
        let index_order = index_order.ok_or_else(|| {
            Error::plain("IndexMergeReaderExecutor: keep_order enabled without index_order")
        })?;
        let physical_table_id_idx = schema
            .columns
            .iter()
            .position(|c| c.id == ExtraPhysTblID as i64);
        let mut row_idx = Vec::with_capacity(rows.len());
        for rh in rows.iter() {
            let row = rh.row();
            let mut handle = handle_cols.build_handle(stmt_ctx, row)?;
            if partition_table_mode && let Some(pid_idx) = physical_table_id_idx {
                handle = Handle::Partition(new_partition_handle(row.get_int64(pid_idx), handle));
            }
            let pos = index_order.get(&handle).copied().unwrap_or(0);
            row_idx.push(pos);
        }
        let n = rows.len();
        if n > 1 {
            let mut order: Vec<usize> = (0..n).collect();
            gosort::sort(&mut order, |&a, &b| row_idx[a] < row_idx[b]);
            let mut inv = vec![0usize; n];
            for (pos, &orig) in order.iter().enumerate() {
                inv[orig] = pos;
            }
            for i in 0..n {
                while inv[i] != i {
                    let target = inv[i];
                    rows.swap(i, target);
                    inv.swap(i, target);
                }
            }
        }
    }

    if handle_cnt != rows.len() && table_plans_len == 1 {
        return Err(Error::plain(format!(
            "handle count {} isn't equal to value count {}",
            handle_cnt,
            rows.len()
        )));
    }
    Ok(())
}

// ============================================================================
// Unit tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_base::mysql::TypeLonglong;
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::{Column, Expr};
    use tidb_kv::key::IntHandle;
    use tidb_memory::action::PanicOnExceed;
    use tidb_memory::tracker::new_tracker;
    use tidb_types::field_type::new_field_type;

    fn int_handle(v: i64) -> Handle {
        Handle::Int(IntHandle(v))
    }

    fn int_ft() -> FieldType {
        new_field_type(TypeLonglong)
    }

    fn make_int_by_item(desc: bool) -> ByItems {
        let col = Column {
            ret_type: Arc::new(int_ft()),
            ..Column::default()
        };
        ByItems {
            expr: Arc::new(Expr::Column(col)),
            desc,
        }
    }

    fn make_i64_chunk(vals: &[i64]) -> Chunk {
        let tps = vec![Arc::new(int_ft())];
        let mut chk = new_chunk_with_capacity(&tps, vals.len().max(1));
        for &v in vals {
            chk.append_int64(0, v);
        }
        chk
    }

    #[test]
    fn runtime_stat_format_clone_merge_and_tp() {
        let mut s1 = IndexMergeRuntimeStat::new(5);
        s1.fetch_idx_time.store(1_000_000, Ordering::Relaxed); // 1ms
        s1.index_merge_process.store(500_000, Ordering::Relaxed); // 500µs
        s1.fetch_row.store(2_000_000, Ordering::Relaxed); // 2ms
        s1.wait_time.store(300_000, Ordering::Relaxed); // 300µs
        s1.table_task_num.store(3, Ordering::Relaxed);
        assert_eq!(s1.tp(), TpIndexMergeRunTimeStats);
        assert_eq!(
            s1.string(),
            "index_task:{fetch_handle:1ms, merge:500µs}, table_task:{num:3, concurrency:5, fetch_row:2ms, wait_time:300µs}"
        );

        let cloned = s1.clone_stats();
        assert_eq!(cloned.string(), s1.string());

        let s2 = IndexMergeRuntimeStat::new(5);
        s2.fetch_idx_time.store(2_000_000, Ordering::Relaxed);
        s2.index_merge_process.store(250_000, Ordering::Relaxed);
        s2.fetch_row.store(4_000_000, Ordering::Relaxed);
        s2.wait_time.store(9_000_000, Ordering::Relaxed);
        s2.table_task_num.store(2, Ordering::Relaxed);

        s1.merge(&s2);
        // L1 parity (#990): wait_time doubles s1.wait_time (300µs -> 600µs), ignoring s2.wait_time.
        assert_eq!(s1.wait_time.load(Ordering::Relaxed), 600_000);
        assert_eq!(s1.fetch_idx_time.load(Ordering::Relaxed), 3_000_000);
        assert_eq!(s1.index_merge_process.load(Ordering::Relaxed), 750_000);
        assert_eq!(s1.fetch_row.load(Ordering::Relaxed), 6_000_000);
        assert_eq!(s1.table_task_num.load(Ordering::Relaxed), 5);
    }

    #[test]
    fn order_by_union_core_preserves_over_1024_rows_regression_988() {
        // Regression test for #988: Go v8.5.8 NewHandleHeap caps requiredCnt at min(1024, offset+count),
        // silently truncating LIMIT 1200, LIMIT 100 OFFSET 1000, and LIMIT 10 OFFSET 1024.
        let ft = int_ft();
        let by_items = [make_int_by_item(false)];

        // Case 1: LIMIT 1200 across two partial plans with overlapping handles.
        {
            let mut core = OrderByUnionCore::new(
                &by_items,
                &[&ft],
                Some(PushedDownLimit {
                    offset: 0,
                    count: 1200,
                }),
                2,
                None,
            )
            .unwrap();
            let p0_vals: Vec<i64> = (0..1500).step_by(2).collect(); // 0, 2, ..., 1498 (750 rows)
            let p1_vals: Vec<i64> = (0..1500).collect(); // 0, 1, ..., 1499 (1500 rows, overlaps evens)
            let p0_handles: Vec<Handle> = p0_vals.iter().map(|&v| int_handle(v)).collect();
            let p1_handles: Vec<Handle> = p1_vals.iter().map(|&v| int_handle(v)).collect();
            core.push_task(0, p0_handles, make_i64_chunk(&p0_vals))
                .unwrap();
            core.push_task(1, p1_handles, make_i64_chunk(&p1_vals))
                .unwrap();
            let batches = core.finish(500);
            let got: Vec<i64> = batches
                .into_iter()
                .flat_map(|b| b.handles.into_iter().map(|h| h.int_value()))
                .collect();
            assert_eq!(got.len(), 1200);
            let expected: Vec<i64> = (0..1200).collect();
            assert_eq!(got, expected);
        }

        // Case 2: LIMIT 100 OFFSET 1000 (Go returns only 24 rows; must return 100 rows 1000..1100).
        {
            let mut core = OrderByUnionCore::new(
                &by_items,
                &[&ft],
                Some(PushedDownLimit {
                    offset: 1000,
                    count: 100,
                }),
                1,
                None,
            )
            .unwrap();
            let vals: Vec<i64> = (0..1500).collect();
            let handles: Vec<Handle> = vals.iter().map(|&v| int_handle(v)).collect();
            core.push_task(0, handles, make_i64_chunk(&vals)).unwrap();
            let got: Vec<i64> = core
                .finish(200)
                .into_iter()
                .flat_map(|b| b.handles.into_iter().map(|h| h.int_value()))
                .collect();
            let expected: Vec<i64> = (1000..1100).collect();
            assert_eq!(got, expected);
        }

        // Case 3: LIMIT 10 OFFSET 1024 (Go returns 0 rows; must return 10 rows 1024..1034).
        {
            let mut core = OrderByUnionCore::new(
                &by_items,
                &[&ft],
                Some(PushedDownLimit {
                    offset: 1024,
                    count: 10,
                }),
                1,
                None,
            )
            .unwrap();
            let vals: Vec<i64> = (0..1200).collect();
            let handles: Vec<Handle> = vals.iter().map(|&v| int_handle(v)).collect();
            core.push_task(0, handles, make_i64_chunk(&vals)).unwrap();
            let got: Vec<i64> = core
                .finish(100)
                .into_iter()
                .flat_map(|b| b.handles.into_iter().map(|h| h.int_value()))
                .collect();
            let expected: Vec<i64> = (1024..1034).collect();
            assert_eq!(got, expected);
        }
    }

    #[test]
    fn order_by_union_core_tracks_memory_and_enforces_quota_over_1024() {
        let ft = int_ft();
        let by_items = [make_int_by_item(false)];

        // Verify positive memory consumption tracked for >1024 heap entries.
        let tracker = new_tracker(1, -1);
        let mut core = OrderByUnionCore::new(
            &by_items,
            &[&ft],
            Some(PushedDownLimit {
                offset: 0,
                count: 2000,
            }),
            1,
            Some(Arc::clone(&tracker)),
        )
        .unwrap();
        let vals: Vec<i64> = (0..2000).collect();
        let handles: Vec<Handle> = vals.iter().map(|&v| int_handle(v)).collect();
        core.push_task(0, handles, make_i64_chunk(&vals)).unwrap();
        let expected_heap_bytes = (2000 * size_of::<RowIdx>()) as i64;
        assert!(
            tracker.bytes_consumed() >= expected_heap_bytes,
            "bytes_consumed={} should cover at least {} heap bytes",
            tracker.bytes_consumed(),
            expected_heap_bytes
        );

        // Verify tight memory quota rejects unbounded growth cleanly via Err (8175) instead of OOM.
        let strict_tracker = new_tracker(2, 4096);
        let killer = tidb_memory::sqlkiller::SqlKiller::new();
        strict_tracker.set_action_on_exceed(Some(PanicOnExceed::new(Some(Arc::clone(&killer)), 1)));
        let mut strict_core = OrderByUnionCore::new(
            &by_items,
            &[&ft],
            Some(PushedDownLimit {
                offset: 0,
                count: 5000,
            }),
            1,
            Some(Arc::clone(&strict_tracker)),
        )
        .unwrap();
        let big_vals: Vec<i64> = (0..5000).collect();
        let big_handles: Vec<Handle> = big_vals.iter().map(|&v| int_handle(v)).collect();
        let err = strict_core.push_task(0, big_handles, make_i64_chunk(&big_vals));
        assert!(
            err.is_err(),
            "expected MemoryTracker quota error when heap + handles exceed 4 KiB"
        );
    }

    #[test]
    fn union_and_intersection_cores_handle_dedup_counts_and_limits() {
        // Union dedup + OFFSET 1 COUNT 2.
        let mut union_core = UnionProcessCore::new(
            Some(PushedDownLimit {
                offset: 1,
                count: 2,
            }),
            false,
            None,
        );
        let b1 = union_core
            .process_batch(vec![int_handle(10), int_handle(10)], None)
            .unwrap();
        assert!(b1.is_none()); // 1 unique handle skipped by offset=1
        let b2 = union_core
            .process_batch(
                vec![
                    int_handle(10),
                    int_handle(20),
                    int_handle(30),
                    int_handle(40),
                ],
                None,
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            b2.iter().map(|h| h.int_value()).collect::<Vec<_>>(),
            vec![20, 30]
        );
        assert!(union_core.is_done());

        // Intersection shard across 2 partial plans + limit collector.
        let mut shard = IntersectionShardCore::new(2, 2, None, false, HashMap::new());
        shard
            .add_task(0, None, &[int_handle(1), int_handle(2), int_handle(3)])
            .unwrap();
        shard
            .add_task(0, None, &[int_handle(2), int_handle(3), int_handle(4)])
            .unwrap();
        let batches = shard.finish().unwrap();
        let mut got: Vec<i64> = batches
            .into_iter()
            .flat_map(|(_, hs)| hs.into_iter().map(|h| h.int_value()))
            .collect();
        got.sort_unstable();
        assert_eq!(got, vec![2, 3]);

        let mut lim = IntersectionLimitCore::new(PushedDownLimit {
            offset: 1,
            count: 1,
        });
        assert!(matches!(
            lim.apply(vec![int_handle(1)]),
            IntersectionLimitOutcome::Skip
        ));
        match lim.apply(vec![int_handle(2), int_handle(3)]) {
            IntersectionLimitOutcome::Emit(hs) => {
                assert_eq!(
                    hs.iter().map(|h| h.int_value()).collect::<Vec<_>>(),
                    vec![2]
                );
            }
            other => panic!("expected Emit([2]), got {other:?}"),
        }
        assert!(matches!(
            lim.apply(vec![int_handle(4)]),
            IntersectionLimitOutcome::LimitReached
        ));
    }

    #[test]
    fn intersection_shard_global_index_routing_and_missing_pid_error() {
        let mut pid_map = HashMap::new();
        pid_map.insert(101i64, 0usize);
        pid_map.insert(102i64, 1usize);

        // 1. Global partial plan emits Handle::Partition across pids 101 & 102 (plus an unmapped
        //    pid 999 which falls through to the task's own bucket per Go L1, count=1 < 2 so excluded);
        //    local partial plan emits plain int handles per partition with task_partition_id.
        let mut shard = IntersectionShardCore::new(2, 4, None, true, pid_map.clone());
        shard
            .add_task(
                0,
                None,
                &[
                    Handle::Partition(new_partition_handle(101, int_handle(10))),
                    Handle::Partition(new_partition_handle(102, int_handle(20))),
                    Handle::Partition(new_partition_handle(999, int_handle(99))),
                ],
            )
            .unwrap();
        shard
            .add_task(0, Some(101), &[int_handle(10), int_handle(11)])
            .unwrap();
        shard
            .add_task(1, Some(102), &[int_handle(20), int_handle(21)])
            .unwrap();
        let batches = shard.finish().unwrap();
        let mut got: Vec<(usize, i64, i64)> = batches
            .into_iter()
            .flat_map(|(par_idx, hs)| {
                hs.into_iter().map(move |h| match h {
                    Handle::Partition(ph) => (par_idx, ph.partition_id, ph.handle.int_value()),
                    other => panic!("expected PartitionHandle, got {other:?}"),
                })
            })
            .collect();
        got.sort_unstable();
        assert_eq!(got, vec![(0, 101, 10), (1, 102, 20)]);

        // 2. Missing task_partition_id for a non-partition handle returns an explicit error.
        let mut shard_err = IntersectionShardCore::new(2, 4, None, true, pid_map);
        let err = shard_err.add_task(0, None, &[int_handle(1)]).unwrap_err();
        assert!(
            err.to_string().contains("missing partition table ID"),
            "unexpected error: {err}"
        );
    }
}
