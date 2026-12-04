//! go-file: pkg/executor/join/joiner.go
//!
//! The joiners of hash join v1: they join an outer row with matched inner rows (or the
//! reverse when the hash table is built on the outer side), evaluate the other join
//! conditions and output the unmatched outer rows (spec `specs/D12.6-hash-join/spec.md` §4.8).
//!
//! Five join types are ported: inner, left outer, right outer, semi and anti semi. The
//! LeftOuterSemi / AntiLeftOuterSemi joiners and the null-aware ones belong to the slice
//! VS-Subquery: `NewJoiner` returns a `blocked` error for them.
//!
//! Mapping:
//! - `Joiner` is a trait (M-IFACE); `JoinerType`'s type switch is the trait method
//!   [`Joiner::join_type`].
//! - Go's `sessionctx.Context` is not kept (N2): [`JoinerCtx`] holds what the joiners read
//!   from it (M-CTX). Each joiner owns its evaluation state (`EvalState`, `RpnState`, N4 §3.4).
//! - The condition expressions are immutable `Arc<Expr>`s: `Clone` shares them (Go clones
//!   them, M-EXPR, L2).
//! - `defaultInner` is kept as the `MutRow` it is made from (Go keeps its `Row`); `Clone`
//!   clones the `MutRow` (Go: `Row.CopyConstruct`).

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_chunk::chunk::{self, Chunk};
use tidb_chunk::chunk_util::{
    copy_selected_join_rows_direct, copy_selected_join_rows_with_same_outer_rows,
};
use tidb_chunk::iterator::Iterator;
use tidb_chunk::mutrow::{MutRow, mut_row_from_types};
use tidb_chunk::row::Row;
use tidb_expression::ExprRef;
use tidb_expression::chunk_executor::{vectorized_filter, vectorized_filter_consider_null};
use tidb_expression::eval::RpnState;
use tidb_expression::expression::{EvalState, eval_bool};
use tidb_parser::types::FieldType;
use tidb_planner::logicalop::logical_join::JoinType;
use tidb_sessionctx::exprctx::EvalContextRef;
use tidb_types::datum::Datum;

/// What the joiners read from Go's `sessionctx.Context` (N2, M-CTX).
#[derive(Clone)]
pub struct JoinerCtx {
    /// `ctx.GetExprCtx().GetEvalCtx()`.
    pub eval_ctx: EvalContextRef,
    /// `ctx.GetSessionVars().EnableVectorizedExpression`.
    pub enable_vectorized_expression: bool,
    /// `ctx.GetSessionVars().InitChunkSize`.
    pub init_chunk_size: usize,
    /// `ctx.GetSessionVars().MaxChunkSize`.
    pub max_chunk_size: usize,
}

impl std::fmt::Debug for JoinerCtx {
    // glue: Debug
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JoinerCtx")
            .field(
                "enable_vectorized_expression",
                &self.enable_vectorized_expression,
            )
            .field("max_chunk_size", &self.max_chunk_size)
            .finish()
    }
}

/// Joiner is used to generate join results according to the join type.
/// A typical instruction flow is:
///
/// ```text
/// hasMatch, HasNull := false, false
/// for innerIter.Current() != innerIter.End() {
///     matched, isNull, err := j.TryToMatchInners(outer, innerIter, chk)
///     // handle err
///     hasMatch = hasMatch || matched
///     HasNull = HasNull || isNull
/// }
/// if !hasMatch {
///     j.OnMissMatch(HasNull, outer, chk)
/// }
/// ```
///
/// NOTE: This interface is **not** thread-safe.
/// TODO: unit test
/// for all join type
///  1. no filter, no inline projection
///  2. no filter, inline projection
///  3. no filter, inline projection to empty column
///  4. filter, no inline projection
///  5. filter, inline projection
///  6. filter, inline projection to empty column
pub trait Joiner: Send {
    /// TryToMatchInners tries to join an outer row with a batch of inner rows. When
    /// 'inners.Len != 0' but all the joined rows are filtered, the outer row is
    /// considered unmatched. Otherwise, the outer row is matched and some joined
    /// rows are appended to `chk`. The size of `chk` is limited to MaxChunkSize.
    /// Note that when the outer row is considered unmatched, we need to differentiate
    /// whether the join conditions return null or false, because that matters for
    /// AntiSemiJoin/LeftOuterSemiJoin/AntiLeftOuterSemiJoin, and the result is reflected
    /// by the second return value; for other join types, we always return false.
    ///
    /// NOTE: Callers need to call this function multiple times to consume all
    /// the inner rows for an outer row, and determine whether the outer row can be
    /// matched.
    ///
    /// The `NAAJType` variadic argument (null-aware joiners, VS-Subquery) is not ported.
    // glue: Go interface method
    fn try_to_match_inners<'a>(
        &mut self,
        outer: Row<'a>,
        inners: &mut dyn Iterator<'a>,
        chk: &mut Chunk,
    ) -> Result<(bool, bool), Error>;

    /// TryToMatchOuters tries to join a batch of outer rows with one inner row.
    /// It's used when the join is an outer join and the hash table is built
    /// using the outer side.
    // glue: Go interface method
    fn try_to_match_outers<'a>(
        &mut self,
        outer: &mut dyn Iterator<'a>,
        inner: Row<'a>,
        chk: &mut Chunk,
        outer_row_status: Vec<OuterRowStatusFlag>,
    ) -> Result<Vec<OuterRowStatusFlag>, Error>;

    /// OnMissMatch operates on the unmatched outer row according to the join
    /// type. An outer row can be considered miss matched if:
    ///   1. it can not pass the filter on the outer table side.
    ///   2. there is no inner row with the same join key.
    ///   3. all the joined rows can not pass the filter on the join result.
    ///
    /// On these conditions, the caller calls this function to handle the
    /// unmatched outer rows according to the current join type:
    ///   1. 'SemiJoin': ignores the unmatched outer row.
    ///   2. 'AntiSemiJoin': appends the unmatched outer row to the result buffer.
    ///   3. 'LeftOuterSemiJoin': concats the unmatched outer row with 0 and
    ///      appends it to the result buffer.
    ///   4. 'AntiLeftOuterSemiJoin': concats the unmatched outer row with 1 and
    ///      appends it to the result buffer.
    ///   5. 'LeftOuterJoin': concats the unmatched outer row with a row of NULLs
    ///      and appends it to the result buffer.
    ///   6. 'RightOuterJoin': concats the unmatched outer row with a row of NULLs
    ///      and appends it to the result buffer.
    ///   7. 'InnerJoin': ignores the unmatched outer row.
    ///
    /// Note that, for LeftOuterSemiJoin, AntiSemiJoin and AntiLeftOuterSemiJoin,
    /// we need to know the reason of outer row being treated as unmatched:
    /// whether the join condition returns false, or returns null, because
    /// it decides if this outer row should be outputted, hence we have a `hasNull`
    /// parameter passed to `OnMissMatch`.
    // glue: Go interface method
    fn on_miss_match(&mut self, has_null: bool, outer: Row<'_>, chk: &mut Chunk);

    /// isSemiJoinWithoutCondition returns if it's a semi join and has no condition.
    /// If true, at most one matched row is needed to match inners, which can optimize a lot when
    /// there are a lot of matched rows.
    // glue: Go interface method
    fn is_semi_join_without_condition(&self) -> bool;

    /// Clone deep copies a Joiner.
    // glue: Go interface method
    fn clone_joiner(&self) -> Box<dyn Joiner>;

    /// The case of `JoinerType`'s type switch this joiner matches (M-IFACE).
    // glue: M-IFACE (type switch of JoinerType)
    fn join_type(&self) -> JoinType;
}

/// JoinerType returns the join type of a Joiner.
// go: JoinerType L2 (the type switch is a trait method [M-IFACE])
pub fn joiner_type(j: &dyn Joiner) -> JoinType {
    j.join_type()
}

/// NewJoiner create a joiner
///
/// The LeftOuterSemi / AntiLeftOuterSemi joiners and the null-aware ones (VS-Subquery) are
/// a `blocked` error; Go's final `panic` for an unknown join type is an internal error.
#[allow(clippy::too_many_arguments)]
// go: NewJoiner L2 (session values from JoinerCtx [M-CTX]; LeftOuterSemi, AntiLeftOuterSemi and null-aware joiners are blocked-by:D12.6 (VS-Subquery); returns an error where Go panics)
pub fn new_joiner(
    ctx: &JoinerCtx,
    join_type: JoinType,
    outer_is_right: bool,
    default_inner: &[Datum],
    filter: Vec<ExprRef>,
    lhs_col_types: &[FieldType],
    rhs_col_types: &[FieldType],
    children_used: Option<&[Vec<usize>; 2]>,
    is_na: bool,
) -> Result<Box<dyn Joiner>, Error> {
    let mut base = BaseJoiner {
        ctx: ctx.clone(),
        conditions: filter,
        default_inner: None,
        outer_is_right,
        chk: None,
        shallow_row: None,
        selected: Vec::with_capacity(chunk::InitialCapacity),
        is_null: Vec::with_capacity(chunk::InitialCapacity),
        max_chunk_size: ctx.max_chunk_size,
        l_used: None,
        r_used: None,
        eval_state: EvalState::new(),
        rpn: RpnState::default(),
    };
    if let Some(children_used) = children_used {
        base.l_used = Some(Arc::from(children_used[0].as_slice()));
        base.r_used = Some(Arc::from(children_used[1].as_slice()));
        let l_used: Vec<i64> = children_used[0].iter().map(|&i| i as i64).collect();
        let r_used: Vec<i64> = children_used[1].iter().map(|&i| i as i64).collect();
        tidb_base::log_debug!("InlineProjection",
            "lUsed" => &l_used[..], "rUsed" => &r_used[..],
            "lCount" => lhs_col_types.len(), "rCount" => rhs_col_types.len());
    }
    if join_type == JoinType::LeftOuterJoin || join_type == JoinType::RightOuterJoin {
        let inner_col_types = if !outer_is_right {
            rhs_col_types
        } else {
            lhs_col_types
        };
        base.init_default_inner(inner_col_types, default_inner);
    }
    // shallowRowType may be different with the output columns because output columns may
    // be pruned inline, while the shallow row should not be because each column may need
    // be used in filter.
    let mut shallow_row_type: Vec<FieldType> =
        Vec::with_capacity(lhs_col_types.len() + rhs_col_types.len());
    shallow_row_type.extend_from_slice(lhs_col_types);
    shallow_row_type.extend_from_slice(rhs_col_types);
    match join_type {
        JoinType::SemiJoin => {
            base.shallow_row = Some(mut_row_from_types(&shallow_row_type));
            Ok(Box::new(SemiJoiner { base }))
        }
        JoinType::AntiSemiJoin => {
            base.shallow_row = Some(mut_row_from_types(&shallow_row_type));
            if is_na {
                return Err(blocked("D12.6", "null-aware anti semi join (VS-Subquery)"));
            }
            Ok(Box::new(AntiSemiJoiner { base }))
        }
        JoinType::LeftOuterSemiJoin => Err(blocked("D12.6", "left outer semi join (VS-Subquery)")),
        JoinType::AntiLeftOuterSemiJoin => {
            Err(blocked("D12.6", "anti left outer semi join (VS-Subquery)"))
        }
        JoinType::LeftOuterJoin | JoinType::RightOuterJoin | JoinType::InnerJoin => {
            if !base.conditions.is_empty() {
                base.chk = Some(chunk::new(
                    &shallow_row_type,
                    ctx.init_chunk_size,
                    ctx.max_chunk_size,
                ));
            }
            match join_type {
                JoinType::LeftOuterJoin => Ok(Box::new(LeftOuterJoiner { base })),
                JoinType::RightOuterJoin => Ok(Box::new(RightOuterJoiner { base })),
                _ => Ok(Box::new(InnerJoiner { base })),
            }
        }
        #[allow(unreachable_patterns)]
        _ => Err(Error::plain("unsupported join type in func NewJoiner()")),
    }
}

/// outerRowStatusFlag is used to indicate the status of an outer row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OuterRowStatusFlag {
    OuterRowUnmatched = 0,
    OuterRowMatched = 1,
    OuterRowHasNull = 2,
}

pub struct BaseJoiner {
    ctx: JoinerCtx,
    conditions: Vec<ExprRef>,
    /// `defaultInner` (`None` is Go's empty row).
    default_inner: Option<MutRow>,
    outer_is_right: bool,
    chk: Option<Chunk>,
    shallow_row: Option<MutRow>,
    selected: Vec<bool>,
    is_null: Vec<bool>,
    #[allow(dead_code)] // Go keeps it too; no reader in the ported joiners
    max_chunk_size: usize,

    /// lUsed/rUsed show which columns are used by father for left child and right child.
    /// NOTE:
    /// 1. every columns are used if lUsed/rUsed is nil.
    /// 2. no columns are used if lUsed/rUsed is not nil but the size of lUsed/rUsed is 0.
    ///
    /// Immutable after `NewJoiner`: shared by clones (`Arc`).
    l_used: Option<Arc<[usize]>>,
    r_used: Option<Arc<[usize]>>,

    /// The evaluation state of the conditions (N4 §3.4).
    eval_state: EvalState,
    rpn: RpnState,
}

impl BaseJoiner {
    // go: baseJoiner.initDefaultInner L1
    fn init_default_inner(&mut self, inner_types: &[FieldType], default_inner: &[Datum]) {
        let mut mutable_row = mut_row_from_types(inner_types);
        mutable_row.set_datums(&default_inner[..inner_types.len()]);
        self.default_inner = Some(mutable_row);
    }

    // go: baseJoiner.makeJoinRowToChunk L1
    fn make_join_row_to_chunk(
        chk: &mut Chunk,
        lhs: Row<'_>,
        rhs: Row<'_>,
        l_used: Option<&[usize]>,
        r_used: Option<&[usize]>,
    ) {
        // Call AppendRow() first to increment the virtual rows.
        // Fix: https://github.com/pingcap/tidb/issues/5771
        let l_wide = chk.append_row_by_col_idxs(lhs, l_used);
        chk.append_partial_row_by_col_idxs(l_wide, rhs, r_used);
    }

    /// makeShallowJoinRow shallow copies `inner` and `outer` into `shallowRow`.
    /// It should not consider `j.lUsed` and `j.rUsed`, because the columns which
    /// need to be used in `j.conditions` may not exist in outputs.
    // go: baseJoiner.makeShallowJoinRow L1
    fn make_shallow_join_row(&mut self, is_right_join: bool, inner: Row<'_>, outer: Row<'_>) {
        let (mut inner, mut outer) = (inner, outer);
        if !is_right_join {
            std::mem::swap(&mut inner, &mut outer);
        }
        let shallow_row = self
            .shallow_row
            .as_mut()
            .expect("NewJoiner made the shallow row");
        shallow_row.shallow_copy_partial_row(0, inner);
        shallow_row.shallow_copy_partial_row(inner.len(), outer);
    }

    /// `evalBool(conditions, shallowRow.ToRow())`.
    // glue: expression.EvalBool on the shallow row with the joiner's evaluation state (N4)
    fn eval_conditions_on_shallow_row(&self) -> Result<(bool, bool), Error> {
        let row = self
            .shallow_row
            .as_ref()
            .expect("NewJoiner made the shallow row")
            .to_row();
        eval_bool(&*self.ctx.eval_ctx, &self.eval_state, &self.conditions, row)
    }

    /// filter is used to filter the result constructed by tryToMatchInners, the result is
    /// built by one outer row and multiple inner rows. The returned bool value
    /// indicates whether the outer row matches any inner rows.
    ///
    /// The input is the joiner's own `chk` (Go passes it in).
    // go: baseJoiner.filter L2 (the input is the joiner's chk)
    fn filter(
        &mut self,
        output: &mut Chunk,
        outer_col_len: usize,
        l_used: Option<&[usize]>,
        r_used: Option<&[usize]>,
    ) -> Result<bool, Error> {
        let input = self.chk.as_mut().expect("NewJoiner made the chunk");
        self.selected = vectorized_filter(
            &*self.ctx.eval_ctx,
            &self.eval_state,
            &mut self.rpn,
            self.ctx.enable_vectorized_expression,
            &self.conditions,
            input,
            std::mem::take(&mut self.selected),
        )?;
        let mut input: &Chunk = input;
        let mut inner_col_offset = 0usize;
        let mut outer_col_offset = input.num_cols() - outer_col_len;
        let mut inner_col_len = input.num_cols() - outer_col_len;
        let mut outer_col_len = outer_col_len;
        if !self.outer_is_right {
            inner_col_offset = outer_col_len;
            outer_col_offset = 0;
        }
        let pruned;
        if l_used.is_some() || r_used.is_some() {
            let l_used = l_used.unwrap_or_default();
            let r_used = r_used.unwrap_or_default();
            let mut l_size = outer_col_offset;
            if !self.outer_is_right {
                l_size = inner_col_offset;
            }
            let mut used = Vec::with_capacity(l_used.len() + r_used.len());
            used.extend_from_slice(l_used);
            for &r in r_used {
                used.push(r + l_size);
            }
            pruned = input.prune(&used);
            input = &pruned;

            inner_col_offset = 0;
            outer_col_offset = l_used.len();
            inner_col_len = l_used.len();
            outer_col_len = r_used.len();
            if !self.outer_is_right {
                inner_col_offset = l_used.len();
                outer_col_offset = 0;
                std::mem::swap(&mut inner_col_len, &mut outer_col_len);
            }
        }
        copy_selected_join_rows_with_same_outer_rows(
            input,
            inner_col_offset,
            inner_col_len,
            outer_col_offset,
            outer_col_len,
            &self.selected,
            output,
        )
    }

    /// filterAndCheckOuterRowStatus is used to filter the result constructed by
    /// tryToMatchOuters, the result is built by multiple outer rows and one inner
    /// row. The returned outerRowStatusFlag slice value indicates the status of
    /// each outer row (matched/unmatched/hasNull).
    ///
    /// The input is the joiner's own `chk` (Go passes it in).
    // go: baseJoiner.filterAndCheckOuterRowStatus L2 (the input is the joiner's chk)
    fn filter_and_check_outer_row_status(
        &mut self,
        output: &mut Chunk,
        inner_cols_len: usize,
        mut outer_row_status: Vec<OuterRowStatusFlag>,
        l_used: Option<&[usize]>,
        r_used: Option<&[usize]>,
    ) -> Result<Vec<OuterRowStatusFlag>, Error> {
        let input = self.chk.as_mut().expect("NewJoiner made the chunk");
        let (selected, is_null) = vectorized_filter_consider_null(
            &*self.ctx.eval_ctx,
            &self.eval_state,
            &mut self.rpn,
            self.ctx.enable_vectorized_expression,
            &self.conditions,
            input,
            std::mem::take(&mut self.selected),
            Some(std::mem::take(&mut self.is_null)),
        )?;
        self.selected = selected;
        self.is_null = is_null.unwrap_or_default();
        for (i, status) in outer_row_status
            .iter_mut()
            .enumerate()
            .take(self.selected.len())
        {
            if self.is_null[i] {
                *status = OuterRowStatusFlag::OuterRowHasNull;
            } else if !self.selected[i] {
                *status = OuterRowStatusFlag::OuterRowUnmatched;
            }
        }

        let mut input: &Chunk = input;
        let pruned;
        if l_used.is_some() || r_used.is_some() {
            let l_used = l_used.unwrap_or_default();
            let r_used = r_used.unwrap_or_default();
            let mut l_size = inner_cols_len;
            if !self.outer_is_right {
                l_size = input.num_cols() - inner_cols_len;
            }
            let mut used = Vec::with_capacity(l_used.len() + r_used.len());
            used.extend_from_slice(l_used);
            for &r in r_used {
                used.push(r + l_size);
            }
            pruned = input.prune(&used);
            input = &pruned;
        }
        copy_selected_join_rows_direct(input, &self.selected, output)?;
        Ok(outer_row_status)
    }

    /// Clone deep copies a baseJoiner.
    // go: baseJoiner.Clone L2 (the conditions and lUsed / rUsed are shared Arcs [M-EXPR]; defaultInner is the cloned MutRow)
    fn clone_base(&self) -> BaseJoiner {
        let mut base = BaseJoiner {
            ctx: self.ctx.clone(),
            conditions: Vec::with_capacity(self.conditions.len()),
            default_inner: None,
            outer_is_right: self.outer_is_right,
            chk: None,
            shallow_row: None,
            max_chunk_size: self.max_chunk_size,
            selected: Vec::with_capacity(self.selected.len()),
            is_null: Vec::with_capacity(self.is_null.len()),
            l_used: None,
            r_used: None,
            eval_state: self.eval_state.clone(),
            rpn: RpnState::default(),
        };
        for con in &self.conditions {
            base.conditions.push(Arc::clone(con));
        }
        if let Some(chk) = &self.chk {
            base.chk = Some(chk.copy_construct());
        } else {
            base.shallow_row = self.shallow_row.as_ref().map(MutRow::clone_row);
        }
        if let Some(default_inner) = &self.default_inner {
            base.default_inner = Some(default_inner.clone_row());
        }
        if let Some(l_used) = &self.l_used {
            base.l_used = Some(Arc::clone(l_used));
        }
        if let Some(r_used) = &self.r_used {
            base.r_used = Some(Arc::clone(r_used));
        }
        base
    }

    /// The rows of the matched (inner) side for an outer row: `chk` or, with conditions, the
    /// joiner's `chk` reset (the common head of the outer and inner joiners' `TryToMatch*`).
    // glue: `chkForJoin := chk; if len(j.conditions) > 0 { j.chk.Reset(); chkForJoin = j.chk ... }`
    fn chk_for_join<'c>(&'c mut self, chk: &'c mut Chunk) -> &'c mut Chunk {
        if self.conditions.is_empty() {
            chk
        } else {
            let own = self.chk.as_mut().expect("NewJoiner made the chunk");
            own.reset();
            own
        }
    }

    /// `lUsed, rUsed` for the rows appended to `chkForJoin` (`nil` with conditions) and for
    /// the filter (`nil` without).
    // glue: the lUsed / rUsed choice of the outer and inner joiners' TryToMatch*
    #[allow(clippy::type_complexity)]
    fn used_cols(&self) -> (Option<Arc<[usize]>>, Option<Arc<[usize]>>, bool) {
        (
            self.l_used.clone(),
            self.r_used.clone(),
            !self.conditions.is_empty(),
        )
    }
}

/// `chk.RequiredRows() - chk.NumRows()` (an `int` in Go).
// glue: Go int arithmetic
fn num_to_append(chk: &Chunk) -> isize {
    chk.required_rows() as isize - chk.num_rows() as isize
}

pub struct SemiJoiner {
    base: BaseJoiner,
}

impl Joiner for SemiJoiner {
    // go: semiJoiner.TryToMatchInners L1
    fn try_to_match_inners<'a>(
        &mut self,
        outer: Row<'a>,
        inners: &mut dyn Iterator<'a>,
        chk: &mut Chunk,
    ) -> Result<(bool, bool), Error> {
        if inners.is_empty() {
            return Ok((false, false));
        }

        if self.base.conditions.is_empty() {
            chk.append_row_by_col_idxs(outer, self.base.l_used.as_deref()); // TODO: need test numVirtualRow
            inners.reach_end();
            return Ok((true, false));
        }

        let mut inner = inners.current();
        while inner != inners.end() {
            self.base
                .make_shallow_join_row(self.base.outer_is_right, inner, outer);

            // For SemiJoin, we can safely treat null result of join conditions as false,
            // so we ignore the nullness returned by EvalBool here.
            let (matched, _) = self.base.eval_conditions_on_shallow_row()?;
            if matched {
                chk.append_row_by_col_idxs(outer, self.base.l_used.as_deref());
                inners.reach_end();
                return Ok((true, false));
            }
            inner = inners.next();
        }
        if let Some(err) = inners.error() {
            return Err(err.clone());
        }
        Ok((false, false))
    }

    // go: semiJoiner.TryToMatchOuters L1
    fn try_to_match_outers<'a>(
        &mut self,
        outers: &mut dyn Iterator<'a>,
        inner: Row<'a>,
        chk: &mut Chunk,
        mut outer_row_status: Vec<OuterRowStatusFlag>,
    ) -> Result<Vec<OuterRowStatusFlag>, Error> {
        outer_row_status.clear();
        let mut outer = outers.current();
        let mut num_to_append = num_to_append(chk);
        if self.base.conditions.is_empty() {
            while outer != outers.end() && num_to_append > 0 {
                chk.append_row_by_col_idxs(outer, self.base.l_used.as_deref());
                outer_row_status.push(OuterRowStatusFlag::OuterRowMatched);
                outer = outers.next();
                num_to_append -= 1;
            }
            return Ok(outer_row_status);
        }
        let mut outer = outers.current();
        while outer != outers.end() && num_to_append > 0 {
            self.base
                .make_shallow_join_row(self.base.outer_is_right, inner, outer);
            let (matched, _) = self.base.eval_conditions_on_shallow_row()?;
            if matched {
                outer_row_status.push(OuterRowStatusFlag::OuterRowMatched);
                chk.append_row_by_col_idxs(outer, self.base.l_used.as_deref());
            } else {
                outer_row_status.push(OuterRowStatusFlag::OuterRowUnmatched);
            }
            outer = outers.next();
            num_to_append -= 1;
        }
        if let Some(err) = outers.error() {
            return Err(err.clone());
        }
        Ok(outer_row_status)
    }

    // go: semiJoiner.OnMissMatch L1
    fn on_miss_match(&mut self, _has_null: bool, _outer: Row<'_>, _chk: &mut Chunk) {}

    // go: semiJoiner.isSemiJoinWithoutCondition L1
    fn is_semi_join_without_condition(&self) -> bool {
        self.base.conditions.is_empty()
    }

    // go: semiJoiner.Clone L1
    fn clone_joiner(&self) -> Box<dyn Joiner> {
        Box::new(SemiJoiner {
            base: self.base.clone_base(),
        })
    }

    // glue: M-IFACE (JoinerType case *semiJoiner)
    fn join_type(&self) -> JoinType {
        JoinType::SemiJoin
    }
}

pub struct AntiSemiJoiner {
    base: BaseJoiner,
}

impl Joiner for AntiSemiJoiner {
    /// tryToMatchInners implements joiner interface.
    // go: antiSemiJoiner.TryToMatchInners L1
    fn try_to_match_inners<'a>(
        &mut self,
        outer: Row<'a>,
        inners: &mut dyn Iterator<'a>,
        _chk: &mut Chunk,
    ) -> Result<(bool, bool), Error> {
        if inners.is_empty() {
            return Ok((false, false));
        }

        if self.base.conditions.is_empty() {
            inners.reach_end();
            return Ok((true, false));
        }

        let mut has_null = false;
        let mut inner = inners.current();
        while inner != inners.end() {
            self.base
                .make_shallow_join_row(self.base.outer_is_right, inner, outer);

            let (matched, is_null) = self.base.eval_conditions_on_shallow_row()?;
            if matched {
                inners.reach_end();
                return Ok((true, false));
            }
            has_null = has_null || is_null;
            inner = inners.next();
        }
        if let Some(err) = inners.error() {
            return Err(err.clone());
        }
        Ok((false, has_null))
    }

    // go: antiSemiJoiner.TryToMatchOuters L1
    fn try_to_match_outers<'a>(
        &mut self,
        outers: &mut dyn Iterator<'a>,
        inner: Row<'a>,
        chk: &mut Chunk,
        mut outer_row_status: Vec<OuterRowStatusFlag>,
    ) -> Result<Vec<OuterRowStatusFlag>, Error> {
        outer_row_status.clear();
        let mut num_to_append = num_to_append(chk);
        if self.base.conditions.is_empty() {
            while outers.current() != outers.end() {
                outer_row_status.push(OuterRowStatusFlag::OuterRowMatched);
                outers.next();
            }
            return Ok(outer_row_status);
        }
        let mut outer = outers.current();
        while outer != outers.end() && num_to_append > 0 {
            self.base
                .make_shallow_join_row(self.base.outer_is_right, inner, outer);
            let (matched, is_null) = self.base.eval_conditions_on_shallow_row()?;
            if matched {
                outer_row_status.push(OuterRowStatusFlag::OuterRowMatched);
            } else if is_null {
                outer_row_status.push(OuterRowStatusFlag::OuterRowHasNull);
            } else {
                outer_row_status.push(OuterRowStatusFlag::OuterRowUnmatched);
            }
            outer = outers.next();
            num_to_append -= 1;
        }
        if let Some(err) = outers.error() {
            return Err(err.clone());
        }
        Ok(outer_row_status)
    }

    // go: antiSemiJoiner.OnMissMatch L1
    fn on_miss_match(&mut self, has_null: bool, outer: Row<'_>, chk: &mut Chunk) {
        if !has_null {
            chk.append_row_by_col_idxs(outer, self.base.l_used.as_deref());
        }
    }

    // go: antiSemiJoiner.isSemiJoinWithoutCondition L1
    fn is_semi_join_without_condition(&self) -> bool {
        self.base.conditions.is_empty()
    }

    // go: antiSemiJoiner.Clone L1
    fn clone_joiner(&self) -> Box<dyn Joiner> {
        Box::new(AntiSemiJoiner {
            base: self.base.clone_base(),
        })
    }

    // glue: M-IFACE (JoinerType case *antiSemiJoiner)
    fn join_type(&self) -> JoinType {
        JoinType::AntiSemiJoin
    }
}

pub struct LeftOuterJoiner {
    base: BaseJoiner,
}

impl Joiner for LeftOuterJoiner {
    /// tryToMatchInners implements joiner interface.
    // go: leftOuterJoiner.TryToMatchInners L1
    fn try_to_match_inners<'a>(
        &mut self,
        outer: Row<'a>,
        inners: &mut dyn Iterator<'a>,
        chk: &mut Chunk,
    ) -> Result<(bool, bool), Error> {
        if inners.is_empty() {
            return Ok((false, false));
        }
        let (l_used, r_used, has_cond) = self.base.used_cols();
        let (l_used_join, r_used_join) = if has_cond {
            (None, None)
        } else {
            (l_used.as_deref(), r_used.as_deref())
        };
        let mut num_to_append = num_to_append(chk);
        {
            let chk_for_join = self.base.chk_for_join(chk);
            while inners.current() != inners.end() && num_to_append > 0 {
                BaseJoiner::make_join_row_to_chunk(
                    chk_for_join,
                    outer,
                    inners.current(),
                    l_used_join,
                    r_used_join,
                );
                inners.next();
                num_to_append -= 1;
            }
        }
        if let Some(err) = inners.error() {
            return Err(err.clone());
        }
        if !has_cond {
            return Ok((true, false));
        }

        // reach here, chkForJoin is j.chk
        let matched = self
            .base
            .filter(chk, outer.len(), l_used.as_deref(), r_used.as_deref())?;
        Ok((matched, false))
    }

    // go: leftOuterJoiner.TryToMatchOuters L1
    fn try_to_match_outers<'a>(
        &mut self,
        outers: &mut dyn Iterator<'a>,
        inner: Row<'a>,
        chk: &mut Chunk,
        mut outer_row_status: Vec<OuterRowStatusFlag>,
    ) -> Result<Vec<OuterRowStatusFlag>, Error> {
        let (l_used, r_used, has_cond) = self.base.used_cols();
        let (l_used_join, r_used_join) = if has_cond {
            (None, None)
        } else {
            (l_used.as_deref(), r_used.as_deref())
        };
        let num_to_append = num_to_append(chk);
        let mut cursor = 0isize;
        {
            let chk_for_join = self.base.chk_for_join(chk);
            let mut outer = outers.current();
            while outer != outers.end() && cursor < num_to_append {
                BaseJoiner::make_join_row_to_chunk(
                    chk_for_join,
                    outer,
                    inner,
                    l_used_join,
                    r_used_join,
                );
                outer = outers.next();
                cursor += 1;
            }
        }
        if let Some(err) = outers.error() {
            return Err(err.clone());
        }
        outer_row_status.clear();
        for _ in 0..cursor {
            outer_row_status.push(OuterRowStatusFlag::OuterRowMatched);
        }
        if !has_cond {
            return Ok(outer_row_status);
        }
        // reach here, chkForJoin is j.chk
        self.base.filter_and_check_outer_row_status(
            chk,
            inner.len(),
            outer_row_status,
            l_used.as_deref(),
            r_used.as_deref(),
        )
    }

    /// onMissMatch implements joiner interface.
    // go: leftOuterJoiner.OnMissMatch L1
    fn on_miss_match(&mut self, _has_null: bool, outer: Row<'_>, chk: &mut Chunk) {
        let l_wide = chk.append_row_by_col_idxs(outer, self.base.l_used.as_deref());
        let default_inner = self
            .base
            .default_inner
            .as_ref()
            .expect("NewJoiner made the default inner row");
        chk.append_partial_row_by_col_idxs(
            l_wide,
            default_inner.to_row(),
            self.base.r_used.as_deref(),
        );
    }

    // go: leftOuterJoiner.isSemiJoinWithoutCondition L1
    fn is_semi_join_without_condition(&self) -> bool {
        false
    }

    // go: leftOuterJoiner.Clone L1
    fn clone_joiner(&self) -> Box<dyn Joiner> {
        Box::new(LeftOuterJoiner {
            base: self.base.clone_base(),
        })
    }

    // glue: M-IFACE (JoinerType case *leftOuterJoiner)
    fn join_type(&self) -> JoinType {
        JoinType::LeftOuterJoin
    }
}

pub struct RightOuterJoiner {
    base: BaseJoiner,
}

impl Joiner for RightOuterJoiner {
    /// tryToMatchInners implements joiner interface.
    // go: rightOuterJoiner.TryToMatchInners L1
    fn try_to_match_inners<'a>(
        &mut self,
        outer: Row<'a>,
        inners: &mut dyn Iterator<'a>,
        chk: &mut Chunk,
    ) -> Result<(bool, bool), Error> {
        if inners.is_empty() {
            return Ok((false, false));
        }
        let (l_used, r_used, has_cond) = self.base.used_cols();
        let (l_used_join, r_used_join) = if has_cond {
            (None, None)
        } else {
            (l_used.as_deref(), r_used.as_deref())
        };
        let mut num_to_append = num_to_append(chk);
        {
            let chk_for_join = self.base.chk_for_join(chk);
            while inners.current() != inners.end() && num_to_append > 0 {
                BaseJoiner::make_join_row_to_chunk(
                    chk_for_join,
                    inners.current(),
                    outer,
                    l_used_join,
                    r_used_join,
                );
                inners.next();
                num_to_append -= 1;
            }
        }
        if let Some(err) = inners.error() {
            return Err(err.clone());
        }
        if !has_cond {
            return Ok((true, false));
        }

        // reach here, chkForJoin is j.chk
        let matched = self
            .base
            .filter(chk, outer.len(), l_used.as_deref(), r_used.as_deref())?;
        Ok((matched, false))
    }

    /// Go does not check the iterator's error here (the other joiners do).
    // go: rightOuterJoiner.TryToMatchOuters L1
    fn try_to_match_outers<'a>(
        &mut self,
        outers: &mut dyn Iterator<'a>,
        inner: Row<'a>,
        chk: &mut Chunk,
        mut outer_row_status: Vec<OuterRowStatusFlag>,
    ) -> Result<Vec<OuterRowStatusFlag>, Error> {
        let (l_used, r_used, has_cond) = self.base.used_cols();
        let (l_used_join, r_used_join) = if has_cond {
            (None, None)
        } else {
            (l_used.as_deref(), r_used.as_deref())
        };
        let num_to_append = num_to_append(chk);
        let mut cursor = 0isize;
        {
            let chk_for_join = self.base.chk_for_join(chk);
            let mut outer = outers.current();
            while outer != outers.end() && cursor < num_to_append {
                BaseJoiner::make_join_row_to_chunk(
                    chk_for_join,
                    inner,
                    outer,
                    l_used_join,
                    r_used_join,
                );
                outer = outers.next();
                cursor += 1;
            }
        }

        outer_row_status.clear();
        for _ in 0..cursor {
            outer_row_status.push(OuterRowStatusFlag::OuterRowMatched);
        }
        if !has_cond {
            return Ok(outer_row_status);
        }
        // reach here, chkForJoin is j.chk
        self.base.filter_and_check_outer_row_status(
            chk,
            inner.len(),
            outer_row_status,
            l_used.as_deref(),
            r_used.as_deref(),
        )
    }

    /// onMissMatch implements joiner interface.
    // go: rightOuterJoiner.OnMissMatch L1
    fn on_miss_match(&mut self, _has_null: bool, outer: Row<'_>, chk: &mut Chunk) {
        let default_inner = self
            .base
            .default_inner
            .as_ref()
            .expect("NewJoiner made the default inner row");
        let l_wide =
            chk.append_row_by_col_idxs(default_inner.to_row(), self.base.l_used.as_deref());
        chk.append_partial_row_by_col_idxs(l_wide, outer, self.base.r_used.as_deref());
    }

    // go: rightOuterJoiner.isSemiJoinWithoutCondition L1
    fn is_semi_join_without_condition(&self) -> bool {
        false
    }

    // go: rightOuterJoiner.Clone L1
    fn clone_joiner(&self) -> Box<dyn Joiner> {
        Box::new(RightOuterJoiner {
            base: self.base.clone_base(),
        })
    }

    // glue: M-IFACE (JoinerType case *rightOuterJoiner)
    fn join_type(&self) -> JoinType {
        JoinType::RightOuterJoin
    }
}

pub struct InnerJoiner {
    base: BaseJoiner,
}

impl Joiner for InnerJoiner {
    /// tryToMatchInners implements joiner interface.
    // go: innerJoiner.TryToMatchInners L1
    fn try_to_match_inners<'a>(
        &mut self,
        outer: Row<'a>,
        inners: &mut dyn Iterator<'a>,
        chk: &mut Chunk,
    ) -> Result<(bool, bool), Error> {
        if inners.is_empty() {
            return Ok((false, false));
        }
        let (l_used, r_used, has_cond) = self.base.used_cols();
        let (l_used_join, r_used_join) = if has_cond {
            (None, None)
        } else {
            (l_used.as_deref(), r_used.as_deref())
        };
        let outer_is_right = self.base.outer_is_right;
        let mut num_to_append = num_to_append(chk);
        {
            let chk_for_join = self.base.chk_for_join(chk);
            let mut inner = inners.current();
            while inner != inners.end() && num_to_append > 0 {
                if outer_is_right {
                    BaseJoiner::make_join_row_to_chunk(
                        chk_for_join,
                        inner,
                        outer,
                        l_used_join,
                        r_used_join,
                    );
                } else {
                    BaseJoiner::make_join_row_to_chunk(
                        chk_for_join,
                        outer,
                        inner,
                        l_used_join,
                        r_used_join,
                    );
                }
                inner = inners.next();
                num_to_append -= 1;
            }
        }
        if let Some(err) = inners.error() {
            return Err(err.clone());
        }
        if !has_cond {
            return Ok((true, false));
        }

        // reach here, chkForJoin is j.chk
        let matched = self
            .base
            .filter(chk, outer.len(), l_used.as_deref(), r_used.as_deref())?;
        Ok((matched, false))
    }

    // go: innerJoiner.TryToMatchOuters L1
    fn try_to_match_outers<'a>(
        &mut self,
        outers: &mut dyn Iterator<'a>,
        inner: Row<'a>,
        chk: &mut Chunk,
        mut outer_row_status: Vec<OuterRowStatusFlag>,
    ) -> Result<Vec<OuterRowStatusFlag>, Error> {
        let (l_used, r_used, has_cond) = self.base.used_cols();
        let (l_used_join, r_used_join) = if has_cond {
            (None, None)
        } else {
            (l_used.as_deref(), r_used.as_deref())
        };
        let outer_is_right = self.base.outer_is_right;
        let num_to_append = num_to_append(chk);
        let mut cursor = 0isize;
        {
            let chk_for_join = self.base.chk_for_join(chk);
            let mut outer = outers.current();
            while outer != outers.end() && cursor < num_to_append {
                if outer_is_right {
                    BaseJoiner::make_join_row_to_chunk(
                        chk_for_join,
                        inner,
                        outer,
                        l_used_join,
                        r_used_join,
                    );
                } else {
                    BaseJoiner::make_join_row_to_chunk(
                        chk_for_join,
                        outer,
                        inner,
                        l_used_join,
                        r_used_join,
                    );
                }
                outer = outers.next();
                cursor += 1;
            }
        }
        if let Some(err) = outers.error() {
            return Err(err.clone());
        }
        outer_row_status.clear();
        for _ in 0..cursor {
            outer_row_status.push(OuterRowStatusFlag::OuterRowMatched);
        }
        if !has_cond {
            return Ok(outer_row_status);
        }
        // reach here, chkForJoin is j.chk
        self.base.filter_and_check_outer_row_status(
            chk,
            inner.len(),
            outer_row_status,
            l_used.as_deref(),
            r_used.as_deref(),
        )
    }

    // go: innerJoiner.OnMissMatch L1
    fn on_miss_match(&mut self, _has_null: bool, _outer: Row<'_>, _chk: &mut Chunk) {}

    // go: innerJoiner.isSemiJoinWithoutCondition L1
    fn is_semi_join_without_condition(&self) -> bool {
        false
    }

    // go: innerJoiner.Clone L1
    fn clone_joiner(&self) -> Box<dyn Joiner> {
        Box::new(InnerJoiner {
            base: self.base.clone_base(),
        })
    }

    // glue: M-IFACE (JoinerType case *innerJoiner, the default)
    fn join_type(&self) -> JoinType {
        JoinType::InnerJoin
    }
}
