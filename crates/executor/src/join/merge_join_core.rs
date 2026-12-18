//! go-file: pkg/executor/join/merge_join.go
//!
//! The core of `MergeJoinExec` (CLAUDE.md rule 14; spec `specs/D12.8-merge-join/spec.md`
//! §4.2): the group fetching of both sides, the key comparison and the match-and-join loop of
//! `Next`, as synchronous, resumable steps. It reads no child: where Go calls
//! `fetchNextChunk` (or `fetchNextInnerGroup` / `fetchNextOuterGroup` from `Next`), a step
//! returns and the shell (`merge_join.rs`) reads the child into the table's chunk, then calls
//! the step again.
//!
//! Mapping:
//! - Go's `groupRowsIter` and `childChunkIter` (an `Iterator4Chunk` over the child chunk, an
//!   `iterator4RowContainer`, or a `multiIterator` of both) are kept as their position,
//!   [`GroupRowsIter`]; an iterator borrowing the rows ([`GroupRows`]) is made from it where
//!   Go uses the iterator (M-ROW: no iterator borrowing a chunk is kept across calls). The
//!   rows it visits, and in which order, are Go's (spec §4.3).
//! - `groupRowsSelected` is copied into the child chunk's `Sel` (Go shares the slice).
//! - The session values the tables read (`EnableVectorizedExpression`, the evaluation
//!   context, `MaxChunkSize`) are in [`MergeJoinCtx`] (N2, M-CTX).

use std::sync::Arc;

use tidb_base::Error;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::iterator::Iterator;
use tidb_chunk::list::{List, RowPtr};
use tidb_chunk::row::Row;
use tidb_chunk::row_container::{RowContainer, new_row_container};
use tidb_expression::builtin_compare::CompareFunc;
use tidb_expression::chunk_executor::vectorized_filter;
use tidb_expression::eval::RpnState;
use tidb_expression::expression::EvalState;
use tidb_expression::{Column, Expr, ExprRef};
use tidb_memory::tracker::{LabelForInnerTable, LabelForOuterTable, Tracker, new_tracker};
use tidb_sessionctx::exprctx::EvalContextRef;

use super::joiner::Joiner;
use crate::internal::exec::executor::{self as exec, Executor};
use crate::internal::vecgroupchecker::VecGroupChecker;
use crate::internal::vecgroupchecker::vec_group_checker::new_vec_group_checker;

/// Go: the table is used after `finish` set the field to nil.
const FINISHED: &str = "invalid memory address or nil pointer dereference";

/// What the merge join reads from the session and from its executor while it runs (N2):
/// `Ctx().GetExprCtx().GetEvalCtx()`, `GetSessionVars().EnableVectorizedExpression` and the
/// executor's `MaxChunkSize()`.
#[derive(Clone)]
pub struct MergeJoinCtx {
    pub eval_ctx: EvalContextRef,
    pub enable_vectorized_expression: bool,
    pub max_chunk_size: usize,
}

/// The result of a resumable group step.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GroupStep {
    /// The step is done (Go returns).
    Done,
    /// Go calls `fetchNextChunk` here: the shell reads the child into the table's chunk and
    /// calls the step again.
    NeedChunk,
}

/// Where `Next` stopped for the shell.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NextStep {
    /// `Next` returns.
    Done,
    /// Go calls `InnerTable.fetchNextInnerGroup` here.
    FetchInnerGroup,
    /// Go calls `OuterTable.fetchNextOuterGroup` here with these required rows.
    FetchOuterGroup(isize),
}

/// Where `fetchNextInnerGroup` resumes (its `goto` and its second loop).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum InnerGroupPhase {
    /// The `fetchNext:` label.
    #[default]
    FetchNext,
    /// The condition of the second loop (`for !t.executed && t.groupChecker.IsExhausted()`).
    SameKeyLoop { is_empty: bool },
    /// In the second loop, after `fetchNextChunk`.
    AfterFetch { is_empty: bool },
}

/// Where `Next`'s loop resumes after the shell fetched a group.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum NextPhase {
    /// The top of `for !req.IsFull()`.
    #[default]
    LoopTop,
    /// After the inner group check (and fetch).
    CheckOuter,
    /// After `fetchNextOuterGroup`: `if e.OuterTable.executed { return nil }`.
    AfterOuterFetch,
    /// The comparison and the join of the two groups.
    Body,
}

/// The position of Go's `groupRowsIter` over the rows of a group: first the row container's
/// chunks (the inner side's group that spans chunks), then the child chunk with its `Sel`
/// (module doc).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GroupRowsIter {
    /// How many of the row container's chunks the group covers (`NumChunks()` when it was made).
    rc_chunks: usize,
    /// Whether the child chunk follows them (`len(t.groupRowsSelected) != 0` for the inner
    /// side, always for the outer side).
    with_child: bool,
    /// The current row: (chunk of the group, row in the chunk); `None` is the end (not begun,
    /// past the end or `ReachEnd`).
    cur: Option<(usize, usize)>,
}

impl GroupRowsIter {
    /// An iterator over `rc_chunks` chunks of the row container, then the child chunk when
    /// `with_child`; not begun (its `Current` is the end).
    // glue: the constructors of groupRowsIter (NewIterator4Chunk, NewIterator4RowContainer, NewMultiIterator), kept as a position (module doc)
    pub fn new(rc_chunks: usize, with_child: bool) -> GroupRowsIter {
        GroupRowsIter {
            rc_chunks,
            with_child,
            cur: None,
        }
    }

    /// `Current() == End()`.
    // glue: groupRowsIter.Current() == groupRowsIter.End()
    pub fn at_end(&self) -> bool {
        self.cur.is_none()
    }

    /// `ReachEnd()`.
    // glue: groupRowsIter.ReachEnd()
    pub fn reach_end(&mut self) {
        self.cur = None;
    }
}

/// Go's `groupRowsIter` with the rows it iterates: a [`GroupRowsIter`] position over the row
/// container's in-memory list snapshot (until SP8 wires MergeJoin spill) and the child chunk.
pub struct GroupRows<'a, 'c> {
    rc: Option<&'a List>,
    chk: &'a Chunk,
    it: &'c mut GroupRowsIter,
}

impl<'a, 'c> GroupRows<'a, 'c> {
    /// The iterator at position `it` over `rc` (`None` for the outer side) and `chk`.
    // glue: groupRowsIter over its rows (module doc)
    pub fn new(
        rc: Option<&'a List>,
        chk: &'a Chunk,
        it: &'c mut GroupRowsIter,
    ) -> GroupRows<'a, 'c> {
        GroupRows { rc, chk, it }
    }

    /// The number of rows of chunk `c` of the group.
    // glue: NumRowsOfChunk / NumRows of the group's chunks
    fn rows_of(&self, c: usize) -> usize {
        if c < self.it.rc_chunks {
            return self.rc.map_or(0, |rc| rc.num_rows_of_chunk(c));
        }
        if c == self.it.rc_chunks && self.it.with_child {
            return self.chk.num_rows();
        }
        0
    }

    /// The first row at or after chunk `c` (Go's iterators move to the next non-empty one).
    // glue: the chunk step of iterator4RowContainer.Next / multiIterator.Next
    fn first_from(&self, mut c: usize) -> Option<(usize, usize)> {
        let n = self.it.rc_chunks + usize::from(self.it.with_child);
        while c < n {
            if self.rows_of(c) > 0 {
                return Some((c, 0));
            }
            c += 1;
        }
        None
    }

    /// The row at a position. MergeJoin does not spill before SP8, so the in-memory snapshot
    /// serves all group rows directly.
    // glue: iterator4RowContainer.Current / Iterator4Chunk.Current at a position
    fn row_at(&self, (c, r): (usize, usize)) -> Row<'a> {
        if c < self.it.rc_chunks {
            return self
                .rc
                .map(|rc| {
                    rc.get_row(RowPtr {
                        chk_idx: c as u32,
                        row_idx: r as u32,
                    })
                })
                .unwrap_or_default();
        }
        self.chk.get_row(r)
    }
}

impl<'a> Iterator<'a> for GroupRows<'a, '_> {
    // glue: groupRowsIter.Begin (Iterator4Chunk / iterator4RowContainer / multiIterator)
    fn begin(&mut self) -> Row<'a> {
        self.it.cur = self.first_from(0);
        self.current()
    }

    // glue: groupRowsIter.Next (Iterator4Chunk / iterator4RowContainer / multiIterator)
    fn next(&mut self) -> Row<'a> {
        if let Some((c, r)) = self.it.cur {
            self.it.cur = if r + 1 < self.rows_of(c) {
                Some((c, r + 1))
            } else {
                self.first_from(c + 1)
            };
        }
        self.current()
    }

    // glue: groupRowsIter.Len
    fn len(&self) -> usize {
        let n = self.it.rc_chunks + usize::from(self.it.with_child);
        (0..n).map(|c| self.rows_of(c)).sum()
    }

    // glue: groupRowsIter.Current
    fn current(&self) -> Row<'a> {
        match self.it.cur {
            Some(pos) => self.row_at(pos),
            None => self.end(),
        }
    }

    // glue: groupRowsIter.ReachEnd
    fn reach_end(&mut self) {
        self.it.reach_end();
    }

    // glue: groupRowsIter.Error (the row container never spills)
    fn error(&self) -> Option<&Error> {
        None
    }
}

/// MergeJoinTable is used for merge join
pub struct MergeJoinTable {
    pub(crate) inited: bool,
    pub is_inner: bool,
    pub child_index: usize,
    pub join_keys: Vec<Arc<Column>>,
    pub filters: Vec<ExprRef>,
    /// The join keys as expressions (the `items` of `init`, the arguments of `compare`).
    pub(crate) key_exprs: Vec<ExprRef>,

    pub(crate) executed: bool,
    /// `nil` after `finish` is `None`.
    pub(crate) child_chunk: Option<Chunk>,
    pub(crate) group_checker: Option<VecGroupChecker>,
    pub(crate) group_rows_selected: Vec<usize>,
    /// The buffer of the last selection set on the child chunk, reused for the next one.
    spare_sel: Option<Vec<usize>>,
    /// `groupRowsIter` and `childChunkIter` (module doc).
    pub(crate) group_rows_iter: GroupRowsIter,

    /// for inner table, an unbroken group may refer many chunks
    pub(crate) row_container: Option<RowContainer>,
    /// In-memory `List` snapshot for the current inner group (bridging `GroupRows` before SP8).
    pub(crate) rc_snapshot: Option<Arc<List>>,

    /// for outer table, save result of filters
    pub(crate) filters_selected: Vec<bool>,

    pub(crate) mem_tracker: Option<Arc<Tracker>>,

    /// Where `fetchNextInnerGroup` resumes.
    phase: InnerGroupPhase,
    /// The evaluation state of the join keys and the filters (N4 §3.4).
    eval_state: EvalState,
    rpn: RpnState,
}

/// The fields of Go's `&join.MergeJoinTable{ChildIndex, JoinKeys, Filters}` (buildMergeJoin).
// glue: the MergeJoinTable composite literal
pub fn new_merge_join_table(
    child_index: usize,
    join_keys: Vec<Arc<Column>>,
    filters: Vec<ExprRef>,
) -> MergeJoinTable {
    let key_exprs = join_keys
        .iter()
        .map(|c| Expr::Column((**c).clone()).into_ref())
        .collect();
    MergeJoinTable {
        inited: false,
        is_inner: false,
        child_index,
        join_keys,
        filters,
        key_exprs,
        executed: false,
        child_chunk: None,
        group_checker: None,
        group_rows_selected: Vec::new(),
        spare_sel: None,
        group_rows_iter: GroupRowsIter::default(),
        row_container: None,
        rc_snapshot: None,
        filters_selected: Vec::new(),
        mem_tracker: None,
        phase: InnerGroupPhase::FetchNext,
        eval_state: EvalState::default(),
        rpn: RpnState::default(),
    }
}

impl MergeJoinTable {
    /// `child` is the executor's child `ChildIndex`; `exec_mem_tracker` / `exec_disk_tracker`
    /// are the executor's trackers. Go's `Consume` panics when the quota is exceeded; the
    /// error is returned after the fields are set, so that `finish` releases what was
    /// consumed.
    // go: MergeJoinTable.init L2 (the session values from MergeJoinCtx [M-CTX]; no spill action is registered, see the comment; no failpoint)
    pub fn init(
        &mut self,
        child: &dyn Executor,
        ctx: &MergeJoinCtx,
        exec_mem_tracker: &Arc<Tracker>,
        exec_disk_tracker: &Arc<Tracker>,
    ) -> Result<(), Error> {
        let child_chunk = exec::try_new_cache_chunk(child);
        // t.childChunkIter = chunk.NewIterator4Chunk(t.childChunk): part of groupRowsIter.

        let items: Vec<ExprRef> = self.key_exprs.clone();
        let vec_enabled = ctx.enable_vectorized_expression;
        self.group_checker = Some(new_vec_group_checker(
            Arc::clone(&ctx.eval_ctx),
            vec_enabled,
            items,
        ));
        // t.groupRowsIter = chunk.NewIterator4Chunk(t.childChunk): not begun.
        self.group_rows_iter = GroupRowsIter::new(0, true);

        let mem_tracker = if self.is_inner {
            let rc = new_row_container(
                exec::ret_types(child)
                    .iter()
                    .map(|f| (**f).clone())
                    .collect(),
                child_chunk.capacity(),
            );
            rc.get_mem_tracker().attach_to(exec_mem_tracker)?;
            rc.get_mem_tracker().set_label(LabelForInnerTable)?;
            rc.get_disk_tracker().attach_to(exec_disk_tracker)?;
            rc.get_disk_tracker().set_label(LabelForInnerTable)?;
            // glue: blocked-by:D01.10 (if variable.EnableTmpStorageOnOOM.Load(): the session memory tracker's FallbackOldAndSetNewAction(rowContainer.ActionSpill()); the spill is not ported and, as for the hash join (plan §9.1 decision 2, R51), no spill action is registered: a statement over its quota is cancelled with 8175 as when the spill is disabled; spec D12.8 §6 item 1)
            self.row_container = Some(rc);
            new_tracker(LabelForInnerTable, -1)
        } else {
            self.filters_selected = Vec::with_capacity(ctx.max_chunk_size);
            new_tracker(LabelForOuterTable, -1)
        };

        mem_tracker.attach_to(exec_mem_tracker)?;
        self.inited = true;
        let consumed = mem_tracker.consume(child_chunk.memory_usage());
        self.mem_tracker = Some(mem_tracker);
        self.child_chunk = Some(child_chunk);
        consumed
    }

    /// Go dereferences the nil chunk and tracker when `finish` runs a second time (a second
    /// `Close`) and panics; here the released fields are skipped.
    // go: MergeJoinTable.finish L2 (a second call skips the released fields instead of panicking; no failpoint)
    pub fn finish(&mut self) -> Result<(), Error> {
        if !self.inited {
            return Ok(());
        }
        if let (Some(t), Some(chk)) = (&self.mem_tracker, &self.child_chunk) {
            // Releasing memory never runs an action.
            let _ = t.consume(-chk.memory_usage());
        }

        self.rc_snapshot = None;
        if self.is_inner
            && let Some(rc) = &mut self.row_container
        {
            rc.close()?;
        }

        self.executed = false;
        self.child_chunk = None;
        self.group_checker = None;
        self.group_rows_selected = Vec::new();
        self.group_rows_iter = GroupRowsIter::default();
        self.row_container = None;
        self.filters_selected = Vec::new();
        self.mem_tracker = None;
        Ok(())
    }

    // go: MergeJoinTable.selectNextGroup L1
    fn select_next_group(&mut self) {
        self.group_rows_selected.clear();
        let (begin, end) = self
            .group_checker
            .as_mut()
            .expect(FINISHED)
            .get_next_group();
        if self.is_inner
            && self.has_null_in_join_key(self.child_chunk.as_ref().expect(FINISHED).get_row(begin))
        {
            return;
        }

        for i in begin..end {
            self.group_rows_selected.push(i);
        }
        // Go's chunk shares the slice; the port copies it into the buffer of the previous
        // selection (no allocation per group).
        let chk = self.child_chunk.as_mut().expect(FINISHED);
        let mut sel = chk
            .take_sel()
            .or_else(|| self.spare_sel.take())
            .unwrap_or_default();
        sel.clear();
        sel.extend_from_slice(&self.group_rows_selected);
        chk.set_sel(Some(sel));
    }

    /// `t.groupChecker.IsExhausted()`.
    // glue: t.groupChecker.IsExhausted()
    fn group_checker_exhausted(&self) -> bool {
        self.group_checker.as_ref().expect(FINISHED).is_exhausted()
    }

    /// `t.groupRowsIter.Begin()`.
    // glue: t.groupRowsIter.Begin()
    fn begin_group_rows(&mut self) {
        let chk = self.child_chunk.as_ref().expect(FINISHED);
        GroupRows::new(self.rc_snapshot.as_deref(), chk, &mut self.group_rows_iter).begin();
    }

    /// Whether the current row of the group is the end (`groupRowsIter.Current() ==
    /// groupRowsIter.End()`).
    // glue: groupRowsIter.Current() == groupRowsIter.End()
    pub fn group_rows_at_end(&self) -> bool {
        self.group_rows_iter.at_end()
    }

    /// The current row of the group (`groupRowsIter.Current()`).
    // glue: groupRowsIter.Current()
    fn current_group_row(&self) -> Row<'_> {
        let mut it = self.group_rows_iter;
        let chk = self.child_chunk.as_ref().expect(FINISHED);
        GroupRows::new(self.rc_snapshot.as_deref(), chk, &mut it).current()
    }

    /// The beginning of `fetchNextInnerGroup`, before the `fetchNext:` label. The shell then
    /// calls [`MergeJoinTable::fetch_next_inner_group`] until it returns `Done`.
    // go-part: MergeJoinTable.fetchNextInnerGroup L1 (the statements before the fetchNext label)
    pub fn start_inner_group(&mut self) -> Result<(), Error> {
        // SetSel(nil), keeping the buffer for the next group's selection.
        if let Some(sel) = self.child_chunk.as_mut().expect(FINISHED).take_sel() {
            self.spare_sel = Some(sel);
        }
        self.rc_snapshot = None;
        self.row_container.as_mut().expect(FINISHED).reset()?;
        self.phase = InnerGroupPhase::FetchNext;
        Ok(())
    }

    /// The rest of `fetchNextInnerGroup`, from the `fetchNext:` label: returns `NeedChunk`
    /// where Go calls `fetchNextChunk` (the shell reads the child into `child_chunk` and calls
    /// this again), `Done` where Go returns.
    // go: MergeJoinTable.fetchNextInnerGroup L2 (resumable at fetchNextChunk, which the shell runs; the goto and the second loop are phases)
    pub fn fetch_next_inner_group(&mut self) -> Result<GroupStep, Error> {
        loop {
            match self.phase {
                InnerGroupPhase::FetchNext => {
                    if self.executed && self.group_checker_exhausted() {
                        // Ensure iter at the end, since sel of childChunk has been cleared.
                        self.group_rows_iter.reach_end();
                        return Ok(GroupStep::Done);
                    }

                    let mut is_empty = true;
                    // For inner table, rows have null in join keys should be skip by selectNextGroup.
                    while is_empty && !self.group_checker_exhausted() {
                        self.select_next_group();
                        is_empty = self.group_rows_selected.is_empty();
                    }
                    self.phase = InnerGroupPhase::SameKeyLoop { is_empty };
                }
                InnerGroupPhase::SameKeyLoop { is_empty } => {
                    // For inner table, all the rows have the same join keys should be put into one group.
                    if !self.executed && self.group_checker_exhausted() {
                        if !is_empty {
                            self.hand_over_child_chunk()?;
                        }
                        self.phase = InnerGroupPhase::AfterFetch { is_empty };
                        return Ok(GroupStep::NeedChunk);
                    }
                    if let Some(step) = self.end_inner_group(is_empty) {
                        return Ok(step);
                    }
                }
                InnerGroupPhase::AfterFetch { is_empty } => {
                    if self.executed {
                        // break
                        if let Some(step) = self.end_inner_group(is_empty) {
                            return Ok(step);
                        }
                        continue;
                    }

                    let chk = self.child_chunk.as_ref().expect(FINISHED);
                    let is_first_group_same_as_prev = self
                        .group_checker
                        .as_mut()
                        .expect(FINISHED)
                        .split_into_groups(&self.eval_state, chk)?;
                    if is_first_group_same_as_prev && !is_empty {
                        self.select_next_group();
                    }
                    self.phase = InnerGroupPhase::SameKeyLoop { is_empty };
                }
            }
        }
    }

    /// Group is not empty, hand over the management of childChunk to t.RowContainer.
    ///
    /// The chunk moves into the row container (Go keeps a pointer to it); its memory is
    /// released from the table's tracker also when `Add` fails, as the chunk is gone then.
    // go-part: MergeJoinTable.fetchNextInnerGroup L1 (the hand-over of the child chunk in the second loop)
    fn hand_over_child_chunk(&mut self) -> Result<(), Error> {
        let chk = self.child_chunk.take().expect(FINISHED);
        let mem = chk.memory_usage();
        let rc = self.row_container.as_mut().expect(FINISHED);
        let added = rc.add(chk);
        let t = self.mem_tracker.as_ref().expect(FINISHED);
        // Releasing memory never runs an action.
        let _ = t.consume(-mem);
        added?;
        self.group_rows_selected = Vec::new();

        let new_chk = rc.alloc_chunk()?;
        // t.childChunkIter = chunk.NewIterator4Chunk(t.childChunk): part of groupRowsIter.
        let consumed = t.consume(new_chk.memory_usage());
        self.child_chunk = Some(new_chk);
        consumed
    }

    /// After the second loop: `if isEmpty { goto fetchNext }`, else the group's iterator
    /// over the row container and the child chunk. `None` is the `goto`.
    // go-part: MergeJoinTable.fetchNextInnerGroup L1 (after the second loop)
    fn end_inner_group(&mut self, is_empty: bool) -> Option<GroupStep> {
        if is_empty {
            self.phase = InnerGroupPhase::FetchNext;
            return None;
        }

        // iterate all data in t.RowContainer and t.childChunk
        let rc = self.row_container.as_ref().expect(FINISHED);
        let rc_chunks = rc.num_chunks();
        self.rc_snapshot = rc.snapshot_in_memory();
        self.group_rows_iter = GroupRowsIter::new(rc_chunks, !self.group_rows_selected.is_empty());
        self.begin_group_rows();
        Some(GroupStep::Done)
    }

    /// `fetchNextOuterGroup` up to `fetchNextChunk`: `NeedChunk` when Go reads the child
    /// (the shell reads it, then calls [`MergeJoinTable::fetch_next_outer_group_after_fetch`]).
    // go: MergeJoinTable.fetchNextOuterGroup L2 (resumable at fetchNextChunk, which the shell runs)
    pub fn fetch_next_outer_group(
        &mut self,
        ctx: &MergeJoinCtx,
        is_outer_join: bool,
        required_rows: isize,
    ) -> Result<GroupStep, Error> {
        if self.executed && self.group_checker_exhausted() {
            return Ok(GroupStep::Done);
        }

        if !self.executed && self.group_checker_exhausted() {
            // It's hard to calculate selectivity if there is any filter or it's inner join,
            // so we just push the requiredRows down when it's outer join and has no filter.
            if is_outer_join && self.filters.is_empty() {
                self.child_chunk
                    .as_mut()
                    .expect(FINISHED)
                    .set_required_rows(required_rows, ctx.max_chunk_size);
            }
            return Ok(GroupStep::NeedChunk);
        }

        self.select_next_group();
        self.begin_group_rows();
        Ok(GroupStep::Done)
    }

    /// The rest of `fetchNextOuterGroup` after `fetchNextChunk` returned without error.
    // go-part: MergeJoinTable.fetchNextOuterGroup L1 (after fetchNextChunk; VectorizedFilter takes the chunk, not childChunkIter)
    pub fn fetch_next_outer_group_after_fetch(&mut self, ctx: &MergeJoinCtx) -> Result<(), Error> {
        if self.executed {
            return Ok(());
        }

        // t.childChunkIter.Begin(): VectorizedFilter reads the chunk.
        let chk = self.child_chunk.as_mut().expect(FINISHED);
        self.filters_selected = vectorized_filter(
            &*ctx.eval_ctx,
            &self.eval_state,
            &mut self.rpn,
            ctx.enable_vectorized_expression,
            &self.filters,
            chk,
            std::mem::take(&mut self.filters_selected),
        )?;

        self.group_checker
            .as_mut()
            .expect(FINISHED)
            .split_into_groups(&self.eval_state, chk)?;

        self.select_next_group();
        self.begin_group_rows();
        Ok(())
    }

    // go: MergeJoinTable.hasNullInJoinKey L1
    fn has_null_in_join_key(&self, row: Row<'_>) -> bool {
        for col in &self.join_keys {
            let ordinal = col.index as usize;
            if row.is_null(ordinal) {
                return true;
            }
        }
        false
    }
}

/// The algorithm state of `MergeJoinExec` (module doc): Go's fields other than the
/// `BaseExecutor` and the executor's trackers, which are in the shell.
pub struct MergeJoinCore {
    pub compare_funcs: Vec<CompareFunc>,
    pub joiner: Box<dyn Joiner>,
    pub is_outer_join: bool,
    pub desc: bool,

    pub inner_table: MergeJoinTable,
    pub outer_table: MergeJoinTable,

    pub(crate) has_match: bool,
    pub(crate) has_null: bool,

    pub ctx: MergeJoinCtx,
    /// The evaluation state of the join keys in `compare` (N4 §3.4).
    eval_state: EvalState,
    /// Where `Next` resumes.
    phase: NextPhase,
}

/// The fields of Go's `&join.MergeJoinExec{...}` literal other than the `BaseExecutor`
/// (buildMergeJoin).
// glue: the MergeJoinExec composite literal
pub fn new_merge_join_core(
    compare_funcs: Vec<CompareFunc>,
    joiner: Box<dyn Joiner>,
    is_outer_join: bool,
    desc: bool,
    inner_table: MergeJoinTable,
    outer_table: MergeJoinTable,
    ctx: MergeJoinCtx,
) -> MergeJoinCore {
    MergeJoinCore {
        compare_funcs,
        joiner,
        is_outer_join,
        desc,
        inner_table,
        outer_table,
        has_match: false,
        has_null: false,
        ctx,
        eval_state: EvalState::default(),
        phase: NextPhase::LoopTop,
    }
}

/// What the body of `Next`'s loop ends with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BodyEnd {
    /// `continue` or the end of the iteration.
    Continue,
    /// `return nil`.
    Return,
}

impl MergeJoinCore {
    /// Propagates the correlated-column evaluation state into the merge join core, its joiner,
    /// and both merge tables (N4 §3.4).
    // glue: N4 §3.4 correlated evaluation state propagation into MergeJoinCore
    pub fn set_eval_state(&mut self, st: EvalState) {
        self.joiner.set_eval_state(st.clone());
        self.inner_table.eval_state = st.clone();
        self.outer_table.eval_state = st.clone();
        self.eval_state = st;
    }

    /// The start of a `Next` call (after `req.Reset()`).
    // glue: the entry of MergeJoinExec.Next's loop (the phase of the resumable core)
    pub fn begin_next(&mut self) {
        self.phase = NextPhase::LoopTop;
    }

    /// `Next`'s loop up to the next group fetch: the shell runs the fetch and calls this
    /// again, until it returns `Done`.
    ///
    /// Note the inner group collects all identical keys in a group across multiple chunks, but the outer group just covers
    /// the identical keys within a chunk, so identical keys may cover more than one chunk.
    // go-part: MergeJoinExec.Next L1 (the loop; the shell runs fetchNextInnerGroup / fetchNextOuterGroup where it returns; no failpoint)
    pub fn next_step(&mut self, req: &mut Chunk) -> Result<NextStep, Error> {
        loop {
            match self.phase {
                NextPhase::LoopTop => {
                    if req.is_full() {
                        return Ok(NextStep::Done);
                    }
                    // failpoint.Inject("ConsumeRandomPanic", nil): not ported.
                    self.phase = NextPhase::CheckOuter;
                    if self.inner_table.group_rows_at_end() {
                        return Ok(NextStep::FetchInnerGroup);
                    }
                }
                NextPhase::CheckOuter => {
                    if self.outer_table.group_rows_at_end() {
                        self.phase = NextPhase::AfterOuterFetch;
                        return Ok(NextStep::FetchOuterGroup(
                            req.required_rows() as isize - req.num_rows() as isize,
                        ));
                    }
                    self.phase = NextPhase::Body;
                }
                NextPhase::AfterOuterFetch => {
                    if self.outer_table.executed {
                        self.phase = NextPhase::LoopTop;
                        return Ok(NextStep::Done);
                    }
                    self.phase = NextPhase::Body;
                }
                NextPhase::Body => {
                    self.phase = NextPhase::LoopTop;
                    if self.next_body(req)? == BodyEnd::Return {
                        return Ok(NextStep::Done);
                    }
                }
            }
        }
    }

    /// The comparison of the two groups and their join, the body of `Next`'s loop after the
    /// group fetches.
    // go-part: MergeJoinExec.Next L1 (the loop body after the group fetches)
    fn next_body(&mut self, req: &mut Chunk) -> Result<BodyEnd, Error> {
        let desc = self.desc;
        let mut cmp_result: isize = -1;
        if desc {
            cmp_result = 1;
        }
        if !self.inner_table.group_rows_at_end() {
            let outer_row = self.outer_table.current_group_row();
            let inner_row = self.inner_table.current_group_row();
            cmp_result = self.compare(outer_row, inner_row)?;
        }
        // the inner group falls behind
        if (cmp_result > 0 && !desc) || (cmp_result < 0 && desc) {
            self.inner_table.group_rows_iter.reach_end();
            return Ok(BodyEnd::Continue);
        }

        let MergeJoinCore {
            joiner,
            inner_table,
            outer_table,
            has_match,
            has_null,
            ..
        } = self;
        let outer_chk = outer_table.child_chunk.as_ref().expect(FINISHED);
        let mut outer_iter = GroupRows::new(None, outer_chk, &mut outer_table.group_rows_iter);
        // the Outer group falls behind
        if (cmp_result < 0 && !desc) || (cmp_result > 0 && desc) {
            let mut row = outer_iter.current();
            while row != outer_iter.end() && !req.is_full() {
                joiner.on_miss_match(false, row, req);
                row = outer_iter.next();
            }
            return Ok(BodyEnd::Continue);
        }

        let filters_selected = &outer_table.filters_selected;
        let inner_chk = inner_table.child_chunk.as_ref().expect(FINISHED);
        let mut inner_iter = GroupRows::new(
            inner_table.rc_snapshot.as_deref(),
            inner_chk,
            &mut inner_table.group_rows_iter,
        );
        let mut row = outer_iter.current();
        while row != outer_iter.end() && !req.is_full() {
            if !filters_selected[row.idx()] {
                joiner.on_miss_match(false, row, req);
                row = outer_iter.next();
                continue;
            }
            // compare each Outer item with each inner item
            // the inner maybe not exhausted at one time
            while inner_iter.current() != inner_iter.end() {
                let (matched, is_null) = joiner.try_to_match_inners(row, &mut inner_iter, req)?;
                *has_match = *has_match || matched;
                *has_null = *has_null || is_null;
                if req.is_full() {
                    if inner_iter.current() == inner_iter.end() {
                        break;
                    }
                    return Ok(BodyEnd::Return);
                }
            }

            if !*has_match {
                joiner.on_miss_match(*has_null, row, req);
            }
            *has_match = false;
            *has_null = false;
            inner_iter.begin();
            row = outer_iter.next();
        }
        Ok(BodyEnd::Continue)
    }

    // go: MergeJoinExec.compare L1 [M-CTX]
    fn compare(&self, outer_row: Row<'_>, inner_row: Row<'_>) -> Result<isize, Error> {
        let outer_join_keys = &self.outer_table.key_exprs;
        let inner_join_keys = &self.inner_table.key_exprs;
        for i in 0..outer_join_keys.len() {
            let (cmp, _) = self.compare_funcs[i].call(
                &*self.ctx.eval_ctx,
                &self.eval_state,
                &outer_join_keys[i],
                &inner_join_keys[i],
                outer_row,
                inner_row,
            )?;

            if cmp != 0 {
                return Ok(cmp as isize);
            }
        }
        Ok(0)
    }
}
