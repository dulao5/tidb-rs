//! go-file: pkg/executor/join/index_lookup_hash_join.go
//!
//! The core of `IndexNestedLoopHashJoin` (CLAUDE.md rule 14; spec
//! `specs/D12.7-index-join-exec/spec.md` §4.5): the synchronous part of an inner worker —
//! the hash table over a task's outer rows, the probe with the inner rows, and both join
//! orders. It holds no channel and spawns nothing; the shell (`index_lookup_hash_join.rs`)
//! keeps Go's goroutines and channels.
//!
//! Go's join loops send a full result chunk to a channel and take a new one in the middle of
//! the loop. Here they are resumable: a step returns [`JoinStep::Full`] when the chunk is full,
//! keeping its place in the worker's cursor; the shell sends the chunk, takes a new one and
//! calls the step again (L2, as hash join v1's core, D12.6 spec §4.2).

// Go names for package-level constants (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use tidb_base::Error;
use tidb_base::gostd::fnv;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::iterator::{Iterator as _, new_iterator4_slice};
use tidb_chunk::list::{List, RowPtr};
use tidb_chunk::row::Row;
use tidb_codec::codec;
use tidb_memory::TrackedAlloc;
use tidb_memory::tracker::new_tracker;
use tidb_sessionctx::stmtctx::StatementContext;

use super::hash_table_v1::{BaseHashTable, UnsafeHashTable, new_unsafe_hash_table};
use super::index_lookup_join_core::{
    IndexLookUpJoinRuntimeStats, InnerCtx, LookUpJoinTask, OuterCtx,
};
use super::joiner::{Joiner, OuterRowStatusFlag, joiner_type};

/// numResChkHold indicates the number of resource chunks that an inner worker
/// holds at the same time.
/// It's used in 2 cases individually:
///  1. IndexMergeJoin
///  2. IndexNestedLoopHashJoin:
///     It's used when IndexNestedLoopHashJoin.KeepOuterOrder is true.
///     Otherwise, there will be at most `concurrency` resource chunks throughout
///     the execution of IndexNestedLoopHashJoin.
pub const numResChkHold: usize = 4;

pub const maxRowsPerFetch: usize = 4096;

/// The data of an `indexHashJoinTask` (its error and its `resultCh` are the shell's).
pub struct IndexHashJoinTask {
    pub lookup: Box<LookUpJoinTask>,
    pub outer_row_status: Vec<Vec<OuterRowStatusFlag>>,
    pub lookup_map: Option<UnsafeHashTable>,
    pub keep_outer_order: bool,
    /// matchedInnerRowPtrs is only valid when the outer order needs to be
    /// promised. Otherwise, it will be empty.
    /// len(matchedInnerRowPtrs) equals to
    /// lookUpJoinTask.outerResult.NumChunks(), and the elements of every
    /// matchedInnerRowPtrs[chkIdx][rowIdx] indicates the matched inner row ptrs
    /// of the corresponding outer row.
    pub matched_inner_row_ptrs: Vec<Vec<Vec<RowPtr>>>,
}

/// The task's data after the outer rows are read (the part of
/// `indexHashJoinOuterWorker.buildTask` after `outerWorker.buildTask`).
// go-part: indexHashJoinOuterWorker.buildTask L1 (the allocation of the task's matching state; resultCh is the shell's)
pub fn new_index_hash_join_task(
    lookup: Box<LookUpJoinTask>,
    keep_outer_order: bool,
) -> IndexHashJoinTask {
    let mut matched_inner_row_ptrs = Vec::new();
    if keep_outer_order {
        matched_inner_row_ptrs = (0..lookup.outer_result.num_chunks())
            .map(|i| vec![Vec::new(); lookup.outer_result.get_chunk(i).num_rows()])
            .collect();
    }
    let num_chks = lookup.outer_result.num_chunks();
    let outer_row_status = (0..num_chks)
        .map(|i| {
            vec![OuterRowStatusFlag::OuterRowUnmatched; lookup.outer_result.get_chunk(i).num_rows()]
        })
        .collect();
    IndexHashJoinTask {
        lookup,
        outer_row_status,
        lookup_map: None,
        keep_outer_order,
        matched_inner_row_ptrs,
    }
}

/// What a join step ended with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinStep {
    /// The result chunk is full: the shell sends it, takes a new one and calls again.
    Full,
    /// The step's loop is done.
    Done,
}

/// Where `doJoinUnordered` is.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum UnorderedPhase {
    /// The loop over the inner rows.
    #[default]
    Probe,
    /// The `OnMissMatch` loop over the outer rows.
    MissMatch,
}

/// The place of a resumable `doJoinUnordered`.
#[derive(Debug, Default)]
struct UnorderedCursor {
    phase: UnorderedPhase,
    /// The next inner row to probe.
    next_inner: RowPtr,
    /// The inner row being matched, its matched outer rows and how many of them are passed
    /// (`joinMatchedInnerRow2Chunk`'s `cursor`).
    current: Option<(RowPtr, Vec<RowPtr>, usize)>,
    /// The next outer row of the `OnMissMatch` loop.
    miss: RowPtr,
}

/// The place of a resumable `doJoinInOrder`.
#[derive(Debug, Default)]
struct OrderedCursor {
    /// The matched inner row pointers are collected (step 1 is done).
    collected: bool,
    /// The outer row being joined.
    outer: RowPtr,
    /// Inside the outer row's loop: how many matched inner rows are passed.
    in_row: Option<usize>,
    has_matched: bool,
    has_null: bool,
}

/// The synchronous state of an `indexHashJoinInnerWorker`: its joiner, the hash, the key
/// buffer and the joiner's status buffer, and the place of the current join loop.
pub struct IndexHashJoinInnerCore {
    pub joiner: Box<dyn Joiner>,
    pub outer_ctx: Arc<OuterCtx>,
    pub inner_ctx: Arc<InnerCtx>,
    /// `iw.ctx.GetSessionVars().StmtCtx` (the type context of the hash).
    pub stmt: Arc<StatementContext>,
    pub stats: Option<Arc<IndexLookUpJoinRuntimeStats>>,
    /// `iw.lookup.Finished`.
    pub finished: Arc<AtomicBool>,
    /// `h` of `indexHashJoinInnerWorker.run` (`fnv.New64()`).
    h: fnv::Sum64,
    join_key_buf: Vec<u8>,
    outer_row_status: Vec<OuterRowStatusFlag>,
    /// The buffer of the matched outer row pointers of the last probed inner row, reused by
    /// the next probe (Go allocates the slice per inner row).
    matched_ptr_buf: Vec<RowPtr>,
    /// The (empty) buffer of the matched outer rows passed to `TryToMatchOuters`, reused.
    matched_rows_buf: Vec<Row<'static>>,
    unordered: UnorderedCursor,
    ordered: OrderedCursor,
}

/// Empties a row buffer for reuse beyond its rows' lifetime: the rows are dropped and
/// the in-place collect keeps the allocation (same layout). Keeping the allocation is a
/// compiler optimization, not a guarantee: if it stops applying, this stays correct and
/// only allocates again.
// glue: buffer reuse (Go reallocates the matched rows slice per inner row)
fn recycle_rows(mut rows: Vec<Row<'_>>) -> Vec<Row<'static>> {
    rows.clear();
    rows.into_iter().map(|_| Row::default()).collect()
}

/// The inner worker's core.
// go-part: IndexNestedLoopHashJoin.newInnerWorker L1 (joinKeyBuf and outerRowStatus; h is made by run)
pub fn new_index_hash_join_inner_core(
    joiner: Box<dyn Joiner>,
    outer_ctx: Arc<OuterCtx>,
    inner_ctx: Arc<InnerCtx>,
    stmt: Arc<StatementContext>,
    stats: Option<Arc<IndexLookUpJoinRuntimeStats>>,
    finished: Arc<AtomicBool>,
    max_chunk_size: usize,
) -> IndexHashJoinInnerCore {
    IndexHashJoinInnerCore {
        joiner,
        outer_ctx,
        inner_ctx,
        stmt,
        stats,
        finished,
        h: fnv::new64(),
        join_key_buf: vec![0u8; 1],
        outer_row_status: Vec::with_capacity(max_chunk_size),
        matched_ptr_buf: Vec::new(),
        matched_rows_buf: Vec::new(),
        unordered: UnorderedCursor::default(),
        ordered: OrderedCursor::default(),
    }
}

impl IndexHashJoinInnerCore {
    /// Forgets the place of the join loops (a new call of `doJoinUnordered` /
    /// `doJoinInOrder`).
    // glue: the loops' local variables of a new call
    pub fn reset_cursors(&mut self) {
        self.unordered = UnorderedCursor::default();
        self.ordered = OrderedCursor::default();
    }

    /// Builds the task's hash table over its outer rows. Go panics with the hash error's
    /// message (recovered by the caller into an error); here it is returned and the shell
    /// makes the same error.
    // go: indexHashJoinInnerWorker.buildHashTableForOuterResult L2 (the hash error is returned, not panicked; the task's fields are passed apart; the table's memory is not tracked, as in Go; failpoints not ported [M-PANIC])
    pub fn build_hash_table_for_outer_result(
        &mut self,
        outer_result: &List,
        outer_match: Option<&[Vec<bool>]>,
        lookup_map: &mut Option<UnsafeHashTable>,
    ) -> Result<(), Error> {
        let start = self.stats.as_ref().map(|_| Instant::now());
        let ret = self.build_hash_table_body(outer_result, outer_match, lookup_map);
        if let (Some(stats), Some(start)) = (&self.stats, start) {
            stats
                .inner_worker
                .build
                .fetch_add(start.elapsed().as_nanos() as i64, Ordering::SeqCst);
        }
        ret
    }

    /// The body of `buildHashTableForOuterResult` under its deferred statistics.
    // glue: the body of buildHashTableForOuterResult under its defer (M-DEFER)
    fn build_hash_table_body(
        &mut self,
        outer_result: &List,
        outer_match: Option<&[Vec<bool>]>,
        lookup_map: &mut Option<UnsafeHashTable>,
    ) -> Result<(), Error> {
        let mut buf = [0u8; 1];
        let num_chks = outer_result.num_chunks();
        // newUnsafeHashTable: Go does not track the table's memory; its allocator accounts
        // in a tracker of its own, attached to nothing.
        let alloc = TrackedAlloc::new(new_tracker(-1, -1));
        let lookup_map = lookup_map.insert(new_unsafe_hash_table(outer_result.len(), &alloc));
        let tc = self.stmt.type_ctx_ref();
        for chk_idx in 0..num_chks {
            let chk = outer_result.get_chunk(chk_idx);
            let num_rows = chk.num_rows();
            if self.finished.load(Ordering::SeqCst) {
                return Ok(());
            }
            'outer: for row_idx in 0..num_rows {
                if let Some(outer_match) = outer_match
                    && !outer_match[chk_idx][row_idx]
                {
                    continue;
                }
                let row = chk.get_row(row_idx);
                let hash_col_idx = &self.outer_ctx.hash_cols;
                for &i in hash_col_idx {
                    if row.is_null(i) {
                        continue 'outer;
                    }
                }
                self.h.reset();
                codec::hash_chunk_row(
                    tc,
                    &mut self.h,
                    row,
                    &self.outer_ctx.hash_types,
                    hash_col_idx,
                    &mut buf,
                )?;
                let row_ptr = RowPtr {
                    chk_idx: chk_idx as u32,
                    row_idx: row_idx as u32,
                };
                lookup_map.put(self.h.sum64(), row_ptr);
            }
        }
        Ok(())
    }

    /// The outer rows whose hash keys equal the inner row's, as `RowPtr`s (Go also returns
    /// the rows; the callers take them from the pointers).
    // go: indexHashJoinInnerWorker.getMatchedOuterRows L2 (only the RowPtrs are returned, in the reused buffer of the previous probe; the task's fields are passed apart [M-ROW])
    fn get_matched_outer_rows(
        &mut self,
        inner_row: Row<'_>,
        outer_result: &List,
        lookup_map: &UnsafeHashTable,
        outer_row_status: &[Vec<OuterRowStatusFlag>],
    ) -> Result<Vec<RowPtr>, Error> {
        let tc = self.stmt.type_ctx_ref();
        self.h.reset();
        codec::hash_chunk_row(
            tc,
            &mut self.h,
            inner_row,
            &self.inner_ctx.hash_types,
            &self.inner_ctx.hash_cols,
            &mut self.join_key_buf,
        )?;
        let mut matched_outer_entry = lookup_map.get(self.h.sum64());
        let mut matched_row_ptr = std::mem::take(&mut self.matched_ptr_buf);
        matched_row_ptr.clear();
        if matched_outer_entry.is_nil() {
            return Ok(matched_row_ptr);
        }
        let join_type = joiner_type(self.joiner.as_ref());
        let is_semi_join = join_type.is_semi_join();
        while !matched_outer_entry.is_nil() {
            let entry = lookup_map.entry(matched_outer_entry);
            matched_outer_entry = entry.next;
            let ptr = entry.ptr;
            let outer_row = outer_result.get_row(ptr);
            let ok = codec::equal_chunk_row(
                tc,
                inner_row,
                &self.inner_ctx.hash_types,
                &self.inner_ctx.hash_cols,
                outer_row,
                &self.outer_ctx.hash_types,
                &self.outer_ctx.hash_cols,
            )?;
            if !ok
                || (outer_row_status[ptr.chk_idx as usize][ptr.row_idx as usize]
                    == OuterRowStatusFlag::OuterRowMatched
                    && is_semi_join)
            {
                continue;
            }
            matched_row_ptr.push(ptr);
        }
        Ok(matched_row_ptr)
    }

    /// Joins the inner row being matched (kept in the cursor with its matched outer rows)
    /// into `chk`. Returns [`JoinStep::Full`] when `chk` is full (the shell sends it to the
    /// result channel and takes a new chunk), keeping the place.
    // go: indexHashJoinInnerWorker.joinMatchedInnerRow2Chunk L2 (resumable: the matched rows and the cursor are kept across a full chunk; getMatchedOuterRows is called by the caller; the send is the shell's [M-CH])
    fn join_matched_inner_row2_chunk(
        &mut self,
        t: &mut JoinTaskRefs<'_>,
        chk: &mut Chunk,
    ) -> Result<JoinStep, Error> {
        let Some((inner_ptr, matched_outer_row_ptr, mut cursor)) = self.unordered.current.take()
        else {
            return Ok(JoinStep::Done);
        };
        let inner_row = t.inner_result.get_row(inner_ptr);
        while cursor < matched_outer_row_ptr.len() {
            let mut rows: Vec<Row<'_>> = std::mem::take(&mut self.matched_rows_buf);
            rows.extend(
                matched_outer_row_ptr[cursor..]
                    .iter()
                    .map(|p| t.outer_result.get_row(*p)),
            );
            let mut iter = new_iterator4_slice(rows);
            iter.begin();
            let status_buf = std::mem::take(&mut self.outer_row_status);
            self.outer_row_status = self
                .joiner
                .try_to_match_outers(&mut iter, inner_row, chk, status_buf)?;
            self.matched_rows_buf = recycle_rows(iter.into_rows());
            for &status in &self.outer_row_status {
                let RowPtr { chk_idx, row_idx } = matched_outer_row_ptr[cursor];
                let s = &mut t.outer_row_status[chk_idx as usize][row_idx as usize];
                if status == OuterRowStatusFlag::OuterRowMatched
                    || *s == OuterRowStatusFlag::OuterRowUnmatched
                {
                    *s = status;
                }
                cursor += 1;
            }
            if chk.is_full() {
                self.unordered.current = Some((inner_ptr, matched_outer_row_ptr, cursor));
                return Ok(JoinStep::Full);
            }
        }
        self.matched_ptr_buf = matched_outer_row_ptr;
        Ok(JoinStep::Done)
    }

    /// One run of `doJoinUnordered` until `chk` is full or the loops end: the probe with
    /// every inner row of the task, then — once the inner executor is done — `OnMissMatch`
    /// for the outer rows without a match. The `bool` says whether the `OnMissMatch` loop
    /// is reached (the shell's error when it cannot take a new chunk differs).
    // go-part: indexHashJoinInnerWorker.doJoinUnordered L2 (the loops, resumable at a full chunk; the sends, the new chunks and the statistics are the shell's [M-CH])
    pub fn do_join_unordered_step(
        &mut self,
        t: &mut JoinTaskRefs<'_>,
        chk: &mut Chunk,
    ) -> Result<(JoinStep, bool), Error> {
        if self.unordered.phase == UnorderedPhase::Probe {
            loop {
                if self.join_matched_inner_row2_chunk(t, chk)? == JoinStep::Full {
                    return Ok((JoinStep::Full, false));
                }
                // iter.Next() over the inner result (Iterator4List skips empty chunks).
                let mut next = self.unordered.next_inner;
                while (next.chk_idx as usize) < t.inner_result.num_chunks()
                    && next.row_idx as usize
                        >= t.inner_result.num_rows_of_chunk(next.chk_idx as usize)
                {
                    next.chk_idx += 1;
                    next.row_idx = 0;
                }
                if next.chk_idx as usize >= t.inner_result.num_chunks() {
                    break;
                }
                self.unordered.next_inner = RowPtr {
                    chk_idx: next.chk_idx,
                    row_idx: next.row_idx + 1,
                };
                let row = t.inner_result.get_row(next);
                let matched = self.get_matched_outer_rows(
                    row,
                    t.outer_result,
                    t.lookup_map,
                    t.outer_row_status,
                )?;
                if matched.is_empty() {
                    self.matched_ptr_buf = matched;
                    continue;
                }
                self.unordered.current = Some((next, matched, 0));
            }
            if !t.inner_exec_done {
                return Ok((JoinStep::Done, false));
            }
            self.unordered.phase = UnorderedPhase::MissMatch;
        }
        // Only when innerExec is finished, we can call OnMissMatch for the unmatched outer rows.
        while (self.unordered.miss.chk_idx as usize) < t.outer_row_status.len() {
            let chk_idx = self.unordered.miss.chk_idx as usize;
            let outer_chk = t.outer_result.get_chunk(chk_idx);
            while (self.unordered.miss.row_idx as usize) < t.outer_row_status[chk_idx].len() {
                let row_idx = self.unordered.miss.row_idx as usize;
                self.unordered.miss.row_idx += 1;
                let val = t.outer_row_status[chk_idx][row_idx];
                if val == OuterRowStatusFlag::OuterRowMatched {
                    continue;
                }
                self.joiner.on_miss_match(
                    val == OuterRowStatusFlag::OuterRowHasNull,
                    outer_chk.get_row(row_idx),
                    chk,
                );
                if chk.is_full() {
                    return Ok((JoinStep::Full, true));
                }
            }
            self.unordered.miss.chk_idx += 1;
            self.unordered.miss.row_idx = 0;
        }
        Ok((JoinStep::Done, true))
    }

    /// Adds the inner row's pointer to the matched inner rows of each outer row it matches.
    // go: indexHashJoinInnerWorker.collectMatchedInnerPtrs4OuterRows L1
    fn collect_matched_inner_ptrs4_outer_rows(
        &mut self,
        inner_row: Row<'_>,
        inner_row_ptr: RowPtr,
        t: &mut JoinTaskRefs<'_>,
    ) -> Result<(), Error> {
        let matched_outer_row_idx = self.get_matched_outer_rows(
            inner_row,
            t.outer_result,
            t.lookup_map,
            t.outer_row_status,
        )?;
        for &outer_row_ptr in &matched_outer_row_idx {
            let (chk_idx, row_idx) = (outer_row_ptr.chk_idx, outer_row_ptr.row_idx);
            t.matched_inner_row_ptrs[chk_idx as usize][row_idx as usize].push(inner_row_ptr);
        }
        self.matched_ptr_buf = matched_outer_row_idx;
        Ok(())
    }

    /// One run of `doJoinInOrder` until `chk` is full or the join is done:
    ///  1. collect all the matched inner row ptrs for every outer row
    ///  2. do the join work
    ///     2.1 collect all the matched inner rows using the collected ptrs for every outer row
    ///     2.2 call TryToMatchInners for every outer row
    ///     2.3 call OnMissMatch when no inner rows are matched
    // go-part: indexHashJoinInnerWorker.doJoinInOrder L2 (the loops, resumable at a full chunk; the deferred send and the new chunks are the shell's [M-CH]; failpoint not ported)
    pub fn do_join_in_order_step(
        &mut self,
        t: &mut JoinTaskRefs<'_>,
        chk: &mut Chunk,
    ) -> Result<JoinStep, Error> {
        if !self.ordered.collected {
            let inner_result = t.inner_result;
            for i in 0..inner_result.num_chunks() {
                let inner_chk = inner_result.get_chunk(i);
                for j in 0..inner_chk.num_rows() {
                    let row = inner_chk.get_row(j);
                    let ptr = RowPtr {
                        chk_idx: i as u32,
                        row_idx: j as u32,
                    };
                    self.collect_matched_inner_ptrs4_outer_rows(row, ptr, t)?;
                }
            }
            self.ordered.collected = true;
        }
        let cur = &mut self.ordered;
        while (cur.outer.chk_idx as usize) < t.matched_inner_row_ptrs.len() {
            let chk_idx = cur.outer.chk_idx as usize;
            let inner_row_ptrs4_chk = &t.matched_inner_row_ptrs[chk_idx];
            while (cur.outer.row_idx as usize) < inner_row_ptrs4_chk.len() {
                let outer_row_idx = cur.outer.row_idx as usize;
                let outer_row = t.outer_result.get_chunk(chk_idx).get_row(outer_row_idx);
                let inner_row_ptrs = &inner_row_ptrs4_chk[outer_row_idx];
                let mut pos = match cur.in_row {
                    Some(pos) => pos,
                    None => {
                        cur.has_matched = false;
                        cur.has_null = false;
                        0
                    }
                };
                while pos < inner_row_ptrs.len() {
                    let matched_inner_rows: Vec<Row<'_>> = inner_row_ptrs[pos..]
                        .iter()
                        .map(|p| t.inner_result.get_row(*p))
                        .collect();
                    let mut iter = new_iterator4_slice(matched_inner_rows);
                    iter.begin();
                    let (matched, is_null) =
                        self.joiner.try_to_match_inners(outer_row, &mut iter, chk)?;
                    pos += iter.position();
                    cur.has_matched = matched || cur.has_matched;
                    cur.has_null = is_null || cur.has_null;
                    if chk.is_full() {
                        cur.in_row = Some(pos);
                        return Ok(JoinStep::Full);
                    }
                }
                if !cur.has_matched {
                    self.joiner.on_miss_match(cur.has_null, outer_row, chk);
                }
                cur.in_row = None;
                cur.outer.row_idx += 1;
            }
            cur.outer.chk_idx += 1;
            cur.outer.row_idx = 0;
        }
        Ok(JoinStep::Done)
    }
}

/// The parts of an `indexHashJoinTask` the join loops read and write, borrowed apart (the
/// shell keeps the lookup contents, which borrow the outer rows, across the loops).
pub struct JoinTaskRefs<'t> {
    pub outer_result: &'t List,
    pub inner_result: &'t List,
    /// `task.innerExec == nil`: the inner executor is read to its end.
    pub inner_exec_done: bool,
    pub lookup_map: &'t UnsafeHashTable,
    pub outer_row_status: &'t mut [Vec<OuterRowStatusFlag>],
    pub matched_inner_row_ptrs: &'t mut [Vec<Vec<RowPtr>>],
}
