//! go-file: pkg/executor/join/index_lookup_join.go
//!
//! The core of `IndexLookUpJoin` (CLAUDE.md rule 14; spec `specs/D12.7-index-join-exec/spec.md`
//! §4.2): the synchronous part of the outer worker, the inner workers and the main thread.
//! It holds no channel and spawns nothing; the shell (`index_lookup_join.rs`) keeps Go's
//! goroutines and channels and calls it.
//!
//! - Outer worker: the part of `buildTask` after the outer rows are read (the outer filter and
//!   the encoded key chunks), [`finish_outer_task`].
//! - Inner worker: [`InnerWorkerCore`] — `constructLookupContent`, `constructDatumLookupKey`,
//!   `sortAndDedupLookUpContents`, `buildLookUpMap`, `hasNullInJoinKey`. Building and reading
//!   the inner executor (`fetchInnerResults`) is in the shell.
//! - Main thread: [`IndexLookUpJoinCore`] — `lookUpMatchedInners` and one iteration of
//!   `Next`'s loop. The matched inner rows of the current outer row are kept as `RowPtr`s and
//!   the `Iterator4Slice` is rebuilt over the rest when a `Next` resumes (L2).
//!
//! A task ([`LookUpJoinTask`]) moves from the outer worker to an inner worker and then to the
//! main thread (spec §4.4); Go shares one pointer between them.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicIsize, Ordering};
use std::time::Instant;

use tidb_base::Error;
use tidb_base::mvmap::MVMap;
use tidb_base::terror;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::iterator::{Iterator, new_iterator4_slice};
use tidb_chunk::list::{List, RowPtr, new_list as chunk_new_list};
use tidb_chunk::row::Row;
use tidb_codec::codec;
use tidb_execdetails::execdetails::{RuntimeStats, TpIndexLookUpJoinRuntimeStats, format_duration};
use tidb_expression::ExprRef;
use tidb_expression::chunk_executor::vectorized_filter;
use tidb_expression::eval::RpnState;
use tidb_expression::expression::EvalState;
use tidb_memory::tracker::Tracker;
use tidb_parser::types::FieldType;
use tidb_planner::core::index_join_path::ColWithCmpFuncManager;
use tidb_planner::ranger::ranger::cut_datum_by_prefix_len;
use tidb_sessionctx::exprctx::EvalContextRef;
use tidb_sessionctx::ranger::Range;
use tidb_sessionctx::stmtctx::StatementContext;
use tidb_types::collate::Collator;
use tidb_types::datum::{Datum, estimated_mem_usage};
use tidb_types::errors::{ErrOverflow, ErrTruncated, ErrWarnDataOutOfRange, ErrWrongValue};
use tidb_types::field_type::new_field_type;

use super::joiner::Joiner;
use crate::internal::exec::executor::Executor;

/// The lookup key and the hash key of an outer row (`dLookupKey`, `dHashKey`).
pub type LookupKeys = (Vec<Datum>, Vec<Datum>);

/// OuterCtx is the outer ctx used in index lookup join
#[derive(Clone, Debug, Default)]
pub struct OuterCtx {
    /// Go's `[]*types.FieldType`: shared, so each fetch hands the allocator the same types.
    pub row_types: Vec<Arc<FieldType>>,
    pub key_cols: Vec<usize>,
    pub hash_types: Vec<FieldType>,
    pub hash_cols: Vec<usize>,
    pub filter: Vec<ExprRef>,
}

/// InnerCtx is the inner side ctx used in index lookup join
///
/// Go's `ReaderBuilder` is in the shell (`IndexLookUpJoin::reader_builder`): building the
/// inner executor is asynchronous.
#[derive(Clone, Default)]
pub struct InnerCtx {
    pub row_types: Vec<FieldType>,
    pub key_cols: Arc<[usize]>,
    /// the original ID in its table, used by dynamic partition pruning
    pub key_col_ids: Arc<[i64]>,
    pub key_collators: Vec<&'static dyn Collator>,
    pub hash_types: Vec<FieldType>,
    pub hash_cols: Vec<usize>,
    pub hash_collators: Vec<&'static dyn Collator>,
    pub col_lens: Vec<isize>,
    pub has_prefix_col: bool,
}

/// IndexJoinLookUpContent is the content used in index lookup join
///
/// `row` borrows the task's outer rows (Go keeps a `chunk.Row` into the same list).
#[derive(Clone, Debug)]
pub struct IndexJoinLookUpContent<'a> {
    pub keys: Vec<Datum>,
    pub row: Row<'a>,
    pub key_cols: Arc<[usize]>,
    /// the original ID in its table, used by dynamic partition pruning
    pub key_col_ids: Arc<[i64]>,
}

/// lookUpJoinTask: a batch of outer rows and what the inner worker found for them.
///
/// `doneCh` is the shell's (the task moves to the main thread with its result, spec §4.4);
/// `matchedInners` are `RowPtr`s into `innerResult` (M-ROW).
pub struct LookUpJoinTask {
    pub outer_result: List,
    /// `nil` (no outer filter) is `None`.
    pub outer_match: Option<Vec<Vec<bool>>>,

    pub inner_result: Option<List>,
    pub encoded_lookup_keys: Vec<Chunk>,
    pub lookup_map: MVMap,
    pub matched_inners: Vec<RowPtr>,
    pub inner_exec: Option<Box<dyn Executor>>,

    pub cursor: RowPtr,
    pub has_match: bool,
    pub has_null: bool,

    /// track memory usage.
    pub mem_tracker: Arc<Tracker>,
}

/// newList creates a new List to buffer current executor's result.
// go: newList L1
pub fn new_list(e: &dyn Executor) -> List {
    chunk_new_list(
        e.ret_field_types().iter().map(|f| (**f).clone()).collect(),
        e.init_cap().max(0) as usize,
        e.max_chunk_size().max(0) as usize,
    )
}

/// What the outer filter reads from the session (N2): `ow.ctx.GetExprCtx().GetEvalCtx()` and
/// `EnableVectorizedExpression`.
#[derive(Clone)]
pub struct OuterFilterCtx {
    pub eval_ctx: EvalContextRef,
    pub enable_vectorized_expression: bool,
}

/// The end of `buildTask` once the outer rows are read: the outer filter of each chunk and
/// the chunks of encoded lookup keys. On error the task is kept by the caller (Go returns it
/// with the error, to send the error through it).
// go-part: outerWorker.buildTask L2 (after the read loop, which is in the shell: the outer filter and the encoded key chunks; the outer chunks are read from the list mutably for VectorizedFilter)
pub fn finish_outer_task(
    task: &mut LookUpJoinTask,
    outer_ctx: &OuterCtx,
    fctx: &OuterFilterCtx,
    outer_exec: &dyn Executor,
) -> Result<(), Error> {
    let num_chks = task.outer_result.num_chunks();
    if !outer_ctx.filter.is_empty() {
        let mut outer_match_all = vec![Vec::new(); num_chks];
        let st = EvalState::new();
        let mut rpn = RpnState::default();
        for (i, slot) in outer_match_all.iter_mut().enumerate() {
            let chk = task.outer_result.get_chunk_mut(i);
            let outer_match: Vec<bool> = Vec::with_capacity(chk.num_rows());
            task.mem_tracker.consume(outer_match.capacity() as i64)?;
            *slot = vectorized_filter(
                &*fctx.eval_ctx,
                &st,
                &mut rpn,
                fctx.enable_vectorized_expression,
                &outer_ctx.filter,
                chk,
                outer_match,
            )?;
        }
        task.outer_match = Some(outer_match_all);
    }
    let blob = [Arc::new(new_field_type(tidb_base::mysql::TypeBlob))];
    task.encoded_lookup_keys = (0..num_chks)
        .map(|i| {
            let n = task.outer_result.get_chunk(i).num_rows() as isize;
            outer_exec.base().alloc.new_chunk_with_capacity(&blob, n, n)
        })
        .collect();
    Ok(())
}

/// The part of `innerWorker` without the channels: the contexts, the worker's copy of the
/// index ranges and of the compare filters, its tracker, and the statement context it reads.
pub struct InnerWorkerCore {
    pub inner_ctx: Arc<InnerCtx>,
    pub outer_ctx: Arc<OuterCtx>,

    pub index_ranges: Vec<Range>,
    pub next_col_compare_filters: Option<ColWithCmpFuncManager>,
    pub key_off2_idx_off: Arc<[isize]>,
    /// `0`: no limit (only the incremental lookup of index hash join sets it).
    pub max_fetch_size: usize,
    pub stats: Option<Arc<IndexLookUpJoinRuntimeStats>>,
    pub mem_tracker: Arc<Tracker>,

    /// `iw.ctx.GetSessionVars().StmtCtx`.
    pub stmt: Arc<StatementContext>,
    /// The evaluation state of `BuildRangesByRow` (N4 §3.4).
    pub eval_state: EvalState,
}

/// Whether `err` is `terr` (Go `terror.ErrorEqual`).
// glue: terror.ErrorEqual with a registered error
fn error_is(err: &Error, terr: &Error) -> bool {
    terror::error_equal(Some(err), Some(terr))
}

impl InnerWorkerCore {
    /// The lookup contents of a task's outer rows; also fills the task's encoded lookup keys.
    // go: innerWorker.constructLookupContent L2 (the task's fields are passed apart: the contents borrow the outer rows [M-ROW])
    pub fn construct_lookup_content<'a>(
        &self,
        outer_result: &'a List,
        outer_match: Option<&[Vec<bool>]>,
        encoded_lookup_keys: &mut [Chunk],
        task_mem_tracker: &Arc<Tracker>,
    ) -> Result<Vec<IndexJoinLookUpContent<'a>>, Error> {
        let start = self.stats.as_ref().map(|_| Instant::now());
        let ret = self.construct_lookup_content_body(
            outer_result,
            outer_match,
            encoded_lookup_keys,
            task_mem_tracker,
        );
        if let (Some(stats), Some(start)) = (&self.stats, start) {
            stats.inner_worker.task.fetch_add(1, Ordering::SeqCst);
            stats
                .inner_worker
                .construct
                .fetch_add(start.elapsed().as_nanos() as i64, Ordering::SeqCst);
        }
        ret
    }

    /// The body of `constructLookupContent` under its deferred statistics.
    // glue: the body of constructLookupContent under its defer (M-DEFER)
    fn construct_lookup_content_body<'a>(
        &self,
        outer_result: &'a List,
        outer_match: Option<&[Vec<bool>]>,
        encoded_lookup_keys: &mut [Chunk],
        task_mem_tracker: &Arc<Tracker>,
    ) -> Result<Vec<IndexJoinLookUpContent<'a>>, Error> {
        let mut lookup_contents = Vec::with_capacity(outer_result.len());
        let mut key_buf: Vec<u8> = Vec::with_capacity(64);
        let tz = self.stmt.time_zone();
        for (chk_idx, encoded_keys) in encoded_lookup_keys.iter_mut().enumerate() {
            let chk = outer_result.get_chunk(chk_idx);
            let num_rows = chk.num_rows();
            for row_idx in 0..num_rows {
                let keys = match self.construct_datum_lookup_key(
                    outer_result,
                    outer_match,
                    chk_idx,
                    row_idx,
                ) {
                    Ok(keys) => keys,
                    Err(err) => {
                        if error_is(&err, &ErrWrongValue) {
                            // We ignore rows with invalid datetime.
                            encoded_keys.append_null(0);
                            continue;
                        }
                        return Err(err);
                    }
                };
                if row_idx == 0 {
                    let d_lookup_key: &[Datum] = keys.as_ref().map_or(&[], |(l, _)| l);
                    self.mem_tracker
                        .consume(estimated_mem_usage(d_lookup_key, num_rows as isize))?;
                }
                let Some((mut d_lookup_key, d_hash_key)) = keys else {
                    // Append null to make lookUpKeys the same length as Outer Result.
                    encoded_keys.append_null(0);
                    continue;
                };
                key_buf.clear();
                if let Err(err) = codec::encode_key(&tz, &mut key_buf, &d_hash_key)
                    && let Err(err) = self.stmt.handle_error(err)
                {
                    if error_is(&err, &ErrWrongValue) {
                        // we ignore rows with invalid datetime
                        encoded_keys.append_null(0);
                        continue;
                    }
                    return Err(err);
                }
                // Store the encoded lookup key in chunk, so we can use it to lookup the matched inners directly.
                encoded_keys.append_bytes(0, &key_buf);
                if self.inner_ctx.has_prefix_col {
                    for (i, &outer_offset) in self.key_off2_idx_off.iter().enumerate() {
                        // If it's a prefix column. Try to fix it.
                        let join_key_col_prefix_len =
                            self.inner_ctx.col_lens[outer_offset as usize];
                        if join_key_col_prefix_len != tidb_parser::types::UnspecifiedLength {
                            cut_datum_by_prefix_len(
                                &mut d_lookup_key[i],
                                join_key_col_prefix_len,
                                &self.inner_ctx.row_types[self.inner_ctx.key_cols[i]],
                            );
                        }
                    }
                    // dLookUpKey is sorted and deduplicated at sortAndDedupLookUpContents.
                    // So we don't need to do it here.
                }
                lookup_contents.push(IndexJoinLookUpContent {
                    keys: d_lookup_key,
                    row: chk.get_row(row_idx),
                    key_cols: Arc::clone(&self.inner_ctx.key_cols),
                    key_col_ids: Arc::clone(&self.inner_ctx.key_col_ids),
                });
            }
        }

        for chk in encoded_lookup_keys.iter() {
            task_mem_tracker.consume(chk.memory_usage())?;
        }
        Ok(self.sort_and_dedup_lookup_contents(lookup_contents))
    }

    /// The lookup key and the hash key of an outer row; `None` (Go's `nil, nil`) when the row
    /// cannot match.
    // go: innerWorker.constructDatumLookupKey L2 (the task's fields are passed apart; the two nil keys are None)
    pub fn construct_datum_lookup_key(
        &self,
        outer_result: &List,
        outer_match: Option<&[Vec<bool>]>,
        chk_idx: usize,
        row_idx: usize,
    ) -> Result<Option<LookupKeys>, Error> {
        if let Some(outer_match) = outer_match
            && !outer_match[chk_idx][row_idx]
        {
            return Ok(None);
        }
        let outer_row = outer_result.get_chunk(chk_idx).get_row(row_idx);
        let tc = self.stmt.type_ctx_ref();
        let key_len = self.inner_ctx.key_cols.len();
        let mut d_lookup_key = Vec::with_capacity(key_len);
        let mut d_hash_key = Vec::with_capacity(self.inner_ctx.hash_cols.len());
        for (i, &hash_col) in self.outer_ctx.hash_cols.iter().enumerate() {
            let mut outer_value =
                outer_row.get_datum(hash_col, &self.outer_ctx.row_types[hash_col]);
            // Join-on-condition can be promised to be equal-condition in
            // IndexNestedLoopJoin, thus the Filter will always be false if
            // outerValue is null, and we don't need to lookup it.
            if outer_value.is_null() {
                return Ok(None);
            }
            let inner_col_type = &self.inner_ctx.row_types[self.inner_ctx.hash_cols[i]];
            let (inner_value, err) = outer_value.convert_to(tc, inner_col_type);
            if let Err(err) = err
                && !(error_is(&err, &ErrTruncated)
                    && (inner_col_type.get_type() == tidb_base::mysql::TypeSet
                        || inner_col_type.get_type() == tidb_base::mysql::TypeEnum))
            {
                // If the converted outerValue overflows or invalid to innerValue, we don't need to lookup it.
                if error_is(&err, &ErrOverflow) || error_is(&err, &ErrWarnDataOutOfRange) {
                    return Ok(None);
                }
                return Err(err);
            }
            let (cmp, err) =
                outer_value.compare(tc, &inner_value, self.inner_ctx.hash_collators[i]);
            err?;
            if cmp != 0 {
                // If the converted outerValue is not equal to the origin outerValue, we don't need to lookup it.
                return Ok(None);
            }
            if i < key_len {
                d_lookup_key.push(inner_value.clone());
            }
            d_hash_key.push(inner_value);
        }
        Ok(Some((d_lookup_key, d_hash_key)))
    }

    // go: innerWorker.sortAndDedupLookUpContents L1
    pub fn sort_and_dedup_lookup_contents<'a>(
        &self,
        mut lookup_contents: Vec<IndexJoinLookUpContent<'a>>,
    ) -> Vec<IndexJoinLookUpContent<'a>> {
        if lookup_contents.len() < 2 {
            return lookup_contents;
        }
        let sc = &*self.stmt;
        let ctors = &self.inner_ctx.key_collators;
        let ncf = self.next_col_compare_filters.as_ref();
        lookup_contents.sort_by(|i, j| {
            let cmp = compare_row(sc, &i.keys, &j.keys, ctors);
            let Some(ncf) = ncf.filter(|_| cmp == 0) else {
                return cmp.cmp(&0);
            };
            ncf.compare_row(i.row, j.row).cmp(&0)
        });
        let mut de_duped_lookup_keys = Vec::with_capacity(lookup_contents.len());
        let mut iter = lookup_contents.into_iter();
        de_duped_lookup_keys.push(iter.next().expect("at least two contents"));
        for content in iter {
            let prev = de_duped_lookup_keys.last().expect("not empty");
            let cmp = compare_row(sc, &content.keys, &prev.keys, ctors);
            if cmp != 0 || ncf.is_some_and(|ncf| ncf.compare_row(content.row, prev.row) != 0) {
                de_duped_lookup_keys.push(content);
            }
        }
        de_duped_lookup_keys
    }

    /// The lookup map of a task's inner rows: the encoded hash key to the row's `RowPtr`.
    // go: innerWorker.buildLookUpMap L2 (the task's fields are passed apart)
    pub fn build_lookup_map(
        &self,
        inner_result: &List,
        lookup_map: &mut MVMap,
    ) -> Result<(), Error> {
        let start = self.stats.as_ref().map(|_| Instant::now());
        let ret = self.build_lookup_map_body(inner_result, lookup_map);
        if let (Some(stats), Some(start)) = (&self.stats, start) {
            stats
                .inner_worker
                .build
                .fetch_add(start.elapsed().as_nanos() as i64, Ordering::SeqCst);
        }
        ret
    }

    /// The body of `buildLookUpMap` under its deferred statistics.
    // glue: the body of buildLookUpMap under its defer (M-DEFER)
    fn build_lookup_map_body(
        &self,
        inner_result: &List,
        lookup_map: &mut MVMap,
    ) -> Result<(), Error> {
        let mut key_buf: Vec<u8> = Vec::with_capacity(64);
        let tz = self.stmt.time_zone();
        for i in 0..inner_result.num_chunks() {
            let chk = inner_result.get_chunk(i);
            for j in 0..chk.num_rows() {
                let inner_row = chk.get_row(j);
                if self.has_null_in_join_key(inner_row) {
                    continue;
                }

                key_buf.clear();
                for &key_col in &self.inner_ctx.hash_cols {
                    let d = inner_row.get_datum(key_col, &self.inner_ctx.row_types[key_col]);
                    if let Err(err) = codec::encode_key(&tz, &mut key_buf, std::slice::from_ref(&d))
                    {
                        self.stmt.handle_error(err)?;
                    }
                }
                let row_ptr = RowPtr {
                    chk_idx: i as u32,
                    row_idx: j as u32,
                };
                lookup_map.put(&key_buf, &row_ptr_to_bytes(row_ptr));
            }
        }
        Ok(())
    }

    // go: innerWorker.hasNullInJoinKey L1
    pub fn has_null_in_join_key(&self, row: Row<'_>) -> bool {
        for &ordinal in &self.inner_ctx.hash_cols {
            if row.is_null(ordinal) {
                return true;
            }
        }
        false
    }
}

/// `*(*chunk.RowPtr)(unsafe.Pointer(&valBuf[0])) = rowPtr`: the 8 bytes of a `RowPtr` as Go
/// lays it out (`ChkIdx`, `RowIdx`, little endian on amd64 / arm64).
// glue: unsafe.Pointer write of chunk.RowPtr into a byte slice
pub fn row_ptr_to_bytes(p: RowPtr) -> [u8; 8] {
    let mut b = [0u8; 8];
    b[..4].copy_from_slice(&p.chk_idx.to_le_bytes());
    b[4..].copy_from_slice(&p.row_idx.to_le_bytes());
    b
}

/// `*(*chunk.RowPtr)(unsafe.Pointer(&b[0]))`: the `RowPtr` of [`row_ptr_to_bytes`].
// glue: unsafe.Pointer read of chunk.RowPtr from a byte slice
pub fn row_ptr_from_bytes(b: &[u8]) -> RowPtr {
    RowPtr {
        chk_idx: u32::from_le_bytes(b[..4].try_into().expect("8 bytes")),
        row_idx: u32::from_le_bytes(b[4..8].try_into().expect("8 bytes")),
    }
}

// go: compareRow L1
pub fn compare_row(
    sc: &StatementContext,
    left: &[Datum],
    right: &[Datum],
    ctors: &[&'static dyn Collator],
) -> isize {
    let tc = sc.type_ctx_ref();
    for idx in 0..left.len() {
        let (cmp, err) = left[idx].compare(tc, &right[idx], ctors[idx]);
        // We only compare rows with the same type, no error to return.
        terror::log(err.err().as_ref());
        if cmp > 0 {
            return 1;
        } else if cmp < 0 {
            return -1;
        }
    }
    0
}

/// The main thread's part of `IndexLookUpJoin`: the joiner and the inner iterator's place.
pub struct IndexLookUpJoinCore {
    pub joiner: Box<dyn Joiner>,
    /// `innerIter`: `None` is Go's nil iterator; otherwise the number of the current outer
    /// row's matched inner rows already passed (the iterator's `Current`).
    inner_iter: Option<usize>,
    pub stats: Option<Arc<IndexLookUpJoinRuntimeStats>>,
}

impl IndexLookUpJoinCore {
    /// The core over `joiner`.
    // glue: constructor (Go struct literal fields of IndexLookUpJoin)
    pub fn new(joiner: Box<dyn Joiner>) -> IndexLookUpJoinCore {
        IndexLookUpJoinCore {
            joiner,
            inner_iter: None,
            stats: None,
        }
    }

    /// Forgets the inner iterator (a new execution).
    // glue: e.innerIter of a reopened executor
    pub fn reset_iter(&mut self) {
        self.inner_iter = None;
    }

    /// `e.innerIter == nil || e.innerIter.Current() == e.innerIter.End()`.
    // glue: Iterator4Slice.Current() == End() on the kept position
    fn iter_at_end(&self, task: &LookUpJoinTask) -> bool {
        self.inner_iter
            .is_none_or(|pos| pos >= task.matched_inners.len())
    }

    /// The inner rows that match the outer row at `row_ptr`, as `RowPtr`s in
    /// `task.matched_inners` (Go reuses `e.innerPtrBytes` for the map's values, M-POOL).
    ///
    /// Deviation from Go v8.5.8 (#770, ruling R53, constitution art. 9.3): an outer row the
    /// outer filter rejected (`outerMatch == false`) matches no inner row, so `join_one_step`
    /// sends it to `on_miss_match` (NULL-padded for a LEFT OUTER join, unmatched for the
    /// semi joins), as `IndexNestedLoopHashJoin` does (`buildHashTableForOuterResult` skips
    /// it). Go looks the row up by its encoded key, a NULL whose bytes are empty; with zero
    /// equal join keys every inner row's encoded key is empty too, so Go joins the rejected
    /// row with every inner row. With join keys an inner key is never empty and nothing
    /// changes.
    // go: IndexLookUpJoin.lookUpMatchedInners L2 (the matched rows are RowPtrs [M-ROW]; innerPtrBytes is not reused [M-POOL]; a row rejected by the outer filter matches nothing, #770 / R53)
    pub fn look_up_matched_inners(task: &mut LookUpJoinTask, row_ptr: RowPtr) {
        task.matched_inners.clear();
        if let Some(outer_match) = &task.outer_match
            && !outer_match[row_ptr.chk_idx as usize][row_ptr.row_idx as usize]
        {
            return;
        }
        let outer_key = task.encoded_lookup_keys[row_ptr.chk_idx as usize]
            .get_row(row_ptr.row_idx as usize)
            .get_bytes(0);
        let inner_ptr_bytes = task.lookup_map.get(outer_key, Vec::new());

        for b in inner_ptr_bytes {
            task.matched_inners.push(row_ptr_from_bytes(b));
        }
    }

    /// One iteration of `Next`'s loop on the current task: match the current outer row with
    /// (the rest of) its inner rows, and move to the next outer row when they are all passed.
    /// The shell calls it until `req` is full or the task is done.
    // go-part: IndexLookUpJoin.Next L2 (one iteration of the loop after getFinishedTask; the iterator is rebuilt from the kept position [M-ROW])
    pub fn join_one_step(
        &mut self,
        task: &mut LookUpJoinTask,
        req: &mut Chunk,
    ) -> Result<(), Error> {
        let start_time = Instant::now();
        if self.iter_at_end(task) {
            let cursor = task.cursor;
            Self::look_up_matched_inners(task, cursor);
            self.inner_iter = Some(0);
        }

        let outer_row = task.outer_result.get_row(task.cursor);
        let pos = self.inner_iter.unwrap_or(0);
        if pos < task.matched_inners.len() {
            let inner_result = task
                .inner_result
                .as_ref()
                .expect("a task with matched inner rows has its inner result");
            let rows: Vec<Row<'_>> = task.matched_inners[pos..]
                .iter()
                .map(|p| inner_result.get_row(*p))
                .collect();
            let mut inner_iter = new_iterator4_slice(rows);
            inner_iter.begin();
            let (matched, is_null) =
                self.joiner
                    .try_to_match_inners(outer_row, &mut inner_iter, req)?;
            self.inner_iter = Some(pos + inner_iter.position());
            task.has_match = task.has_match || matched;
            task.has_null = task.has_null || is_null;
        }
        if self.iter_at_end(task) {
            if !task.has_match {
                let outer_row = task.outer_result.get_row(task.cursor);
                self.joiner.on_miss_match(task.has_null, outer_row, req);
            }
            task.cursor.row_idx += 1;
            if task.cursor.row_idx as usize
                == task
                    .outer_result
                    .get_chunk(task.cursor.chk_idx as usize)
                    .num_rows()
            {
                task.cursor.chk_idx += 1;
                task.cursor.row_idx = 0;
            }
            task.has_match = false;
            task.has_null = false;
        }
        if let Some(stats) = &self.stats {
            stats
                .probe
                .fetch_add(start_time.elapsed().as_nanos() as i64, Ordering::SeqCst);
        }
        Ok(())
    }
}

/// `int(task.cursor.ChkIdx) < task.outerResult.NumChunks()`: the task has outer rows left.
// glue: the first condition of getFinishedTask
pub fn task_has_rows_left(task: &LookUpJoinTask) -> bool {
    (task.cursor.chk_idx as usize) < task.outer_result.num_chunks()
}

/// innerWorkerRuntimeStats: the counters are added atomically by the inner workers.
#[derive(Debug, Default)]
pub struct InnerWorkerRuntimeStats {
    pub total_time: AtomicI64,
    pub task: AtomicI64,
    pub construct: AtomicI64,
    pub fetch: AtomicI64,
    pub build: AtomicI64,
    pub join: AtomicI64,
}

impl InnerWorkerRuntimeStats {
    /// A copy of the values.
    // glue: Go struct copy of innerWorkerRuntimeStats
    fn snapshot(&self) -> InnerWorkerRuntimeStats {
        let l = |a: &AtomicI64| AtomicI64::new(a.load(Ordering::SeqCst));
        InnerWorkerRuntimeStats {
            total_time: l(&self.total_time),
            task: l(&self.task),
            construct: l(&self.construct),
            fetch: l(&self.fetch),
            build: l(&self.build),
            join: l(&self.join),
        }
    }
}

/// indexLookUpJoinRuntimeStats (also index hash join's).
#[derive(Debug, Default)]
pub struct IndexLookUpJoinRuntimeStats {
    /// Go's `int`, set by `startWorkers` after `Open` made the stats.
    pub concurrency: AtomicIsize,
    pub probe: AtomicI64,
    pub inner_worker: InnerWorkerRuntimeStats,
}

impl IndexLookUpJoinRuntimeStats {
    /// A copy of the values (the body of Go's `Clone`).
    // glue: Go struct copy of indexLookUpJoinRuntimeStats
    pub fn snapshot(&self) -> IndexLookUpJoinRuntimeStats {
        IndexLookUpJoinRuntimeStats {
            concurrency: AtomicIsize::new(self.concurrency.load(Ordering::SeqCst)),
            probe: AtomicI64::new(self.probe.load(Ordering::SeqCst)),
            inner_worker: self.inner_worker.snapshot(),
        }
    }
}

impl RuntimeStats for IndexLookUpJoinRuntimeStats {
    // go: indexLookUpJoinRuntimeStats.String L1
    fn string(&self) -> String {
        let mut buf = String::with_capacity(16);
        let iw = &self.inner_worker;
        let l = |a: &AtomicI64| a.load(Ordering::SeqCst);
        if l(&iw.total_time) > 0 {
            buf.push_str("inner:{total:");
            buf.push_str(&format_duration(l(&iw.total_time)));
            buf.push_str(", concurrency:");
            let concurrency = self.concurrency.load(Ordering::SeqCst);
            if concurrency > 0 {
                buf.push_str(&concurrency.to_string());
            } else {
                buf.push_str("OFF");
            }
            buf.push_str(", task:");
            buf.push_str(&l(&iw.task).to_string());
            buf.push_str(", construct:");
            buf.push_str(&format_duration(l(&iw.construct)));
            buf.push_str(", fetch:");
            buf.push_str(&format_duration(l(&iw.fetch)));
            buf.push_str(", build:");
            buf.push_str(&format_duration(l(&iw.build)));
            if l(&iw.join) > 0 {
                buf.push_str(", join:");
                buf.push_str(&format_duration(l(&iw.join)));
            }
            buf.push('}');
        }
        if l(&self.probe) > 0 {
            buf.push_str(", probe:");
            buf.push_str(&format_duration(l(&self.probe)));
        }
        buf
    }

    // go: indexLookUpJoinRuntimeStats.Clone L1
    fn clone_stats(&self) -> Box<dyn RuntimeStats> {
        Box::new(self.snapshot())
    }

    // go: indexLookUpJoinRuntimeStats.Merge L1
    fn merge(&mut self, rs: &dyn RuntimeStats) {
        let Some(tmp) = rs.as_any().downcast_ref::<IndexLookUpJoinRuntimeStats>() else {
            return;
        };
        let add = |a: &AtomicI64, b: &AtomicI64| {
            a.fetch_add(b.load(Ordering::SeqCst), Ordering::SeqCst);
        };
        add(&self.probe, &tmp.probe);
        add(&self.inner_worker.total_time, &tmp.inner_worker.total_time);
        add(&self.inner_worker.task, &tmp.inner_worker.task);
        add(&self.inner_worker.construct, &tmp.inner_worker.construct);
        add(&self.inner_worker.fetch, &tmp.inner_worker.fetch);
        add(&self.inner_worker.build, &tmp.inner_worker.build);
        add(&self.inner_worker.join, &tmp.inner_worker.join);
    }

    /// Tp implements the RuntimeStats interface.
    // go: indexLookUpJoinRuntimeStats.Tp L1
    fn tp(&self) -> i64 {
        TpIndexLookUpJoinRuntimeStats
    }

    // glue: type assertion support
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}
