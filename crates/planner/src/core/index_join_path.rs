//! go-file: pkg/planner/core/index_join_path.go
//!
//! The access path of the inner side of an index join (VS-Join work item VSJ-05a,
//! `specs/D10.3-physical-join/spec.md` §11): for each access path of the inner DataSource,
//! which join keys and which pushed-down eq / in conditions can build the ranges of the
//! inner scan, the template ranges the executor fills per outer row, and the column manager
//! of the comparisons on the next index column (`ColWithCmpFuncManager`).
//!
//! - Go's `ranger.MutableRanges` of an index join (`ranger.Ranges` or
//!   `*mutableIndexJoinRange`) is the enum [`IndexJoinRanges`] (`M-IFACE`): the
//!   `ranger::MutableRanges` trait rebuilds with a `dyn PlanContext`, while the rebuild of an
//!   index join range needs the planner's context (`indexJoinPathBuild`).
//! - Go's `*util.AccessPath` pointers into the DataSource's paths are `Arc`s of a copy taken
//!   once per path (`getBestIndexJoinPathResult`); `indexJoinInfo` is shared read-only, as
//!   Go shares the pointer.
//! - `ColWithCmpFuncManager` is shared by the index join candidates built from one path, as
//!   Go shares the pointer; `ResolveIndices` changes a plan's own copy (`Arc::make_mut`).
//! - The template ranges of `appendTailTemplateRange` hold the binary collator where Go
//!   appends a nil collator: a Rust range has no nil collator (spec §11.8, known differences).
//! - `sc.MemTracker.Consume` returns the tracker's kill error where Go panics with it
//!   (`Tracker::consume`, N3 3.4).

use std::fmt::Write as _;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::errors::RedactLogDisable;
use tidb_base::mysql;
use tidb_chunk::Row;
use tidb_chunk::compare::{CompareFunc as ChunkCompareFunc, get_compare_func};
use tidb_expression::ast_funcs as ast;
use tidb_expression::collation::check_and_derive_collation_from_exprs;
use tidb_expression::constant::Constant;
use tidb_expression::constant_fold::maybe_over_optimized4_plan_cache;
use tidb_expression::scalar_function::new_function;
use tidb_expression::util::extract_columns;
use tidb_expression::{Column, EvalState, Expr, ExprRef, Schema, new_schema};
use tidb_memory::sqlkiller::is_runtime_kill_or_oom_error;
use tidb_parser::types::{ETInt, UnspecifiedLength};
use tidb_sessionctx::ranger::context::RangerContext;
use tidb_sessionctx::ranger::types::{Range, Ranges, ranges_mem_usage};
use tidb_statistics::table::PseudoVersion;
use tidb_types::collate;
use tidb_types::datum::{Datum, EmptyDatumSize, estimated_mem_usage};
use tidb_types::etc::is_string;
use tidb_types::field_type::new_field_type;

use crate::base::LogicalPlan;
use crate::cardinality::ndv::estimate_cols_ndv_with_matched_len;
use crate::core::find_best_task::{
    CandidatePath, compare_candidates, get_index_candidate_for_index_join,
};
use crate::logicalop::{DataSource, LogicalJoin};
use crate::planctx::PlanCtx;
use crate::property::{PhysicalProperty, StatsInfo};
use crate::ranger::detacher::{
    append_conditions_if_not_exist, detach_conds_for_column, extract_eq_and_in_condition,
};
use crate::ranger::ranger::{append_ranges2_point_ranges, build_column_range};
use crate::util::path::AccessPath;

/// The `ranger.MutableRanges` of an index join: Go's interface over `ranger.Ranges` and
/// `*mutableIndexJoinRange` (module doc).
#[derive(Clone, Debug)]
pub enum IndexJoinRanges {
    /// `ranger.Ranges`.
    Ranges(Ranges),
    /// `*mutableIndexJoinRange`.
    Mutable(MutableIndexJoinRange),
}

impl Default for IndexJoinRanges {
    /// Go's `ranger.Ranges{}` (`constructIndexJoin`'s "empty range").
    // glue: ranger.Ranges{}
    fn default() -> Self {
        IndexJoinRanges::Ranges(Vec::new())
    }
}

impl IndexJoinRanges {
    /// Range returns the underlying range values.
    // glue: dispatch (Go ranger.MutableRanges.Range)
    pub fn range(&self) -> &[Range] {
        match self {
            IndexJoinRanges::Ranges(r) => r,
            IndexJoinRanges::Mutable(m) => m.range(),
        }
    }

    /// Rebuild rebuilds the underlying ranges again (`Ranges.Rebuild` does nothing).
    // glue: dispatch (Go ranger.MutableRanges.Rebuild)
    pub fn rebuild(&mut self, ctx: &PlanCtx<'_>) -> Result<(), Error> {
        match self {
            IndexJoinRanges::Ranges(_) => Ok(()),
            IndexJoinRanges::Mutable(m) => m.rebuild(ctx),
        }
    }

    /// CloneForPlanCache clones the MutableRanges for plan cache.
    // glue: dispatch (Go ranger.MutableRanges.CloneForPlanCache)
    pub fn clone_for_plan_cache(&self) -> IndexJoinRanges {
        match self {
            IndexJoinRanges::Ranges(r) => {
                IndexJoinRanges::Ranges(r.iter().map(Range::clone_range).collect())
            }
            IndexJoinRanges::Mutable(m) => IndexJoinRanges::Mutable(m.clone_for_plan_cache()),
        }
    }
}

/// mutableIndexJoinRange is designed for IndexJoin plan in the Plan Cache.
/// Before reusing a cached IndexJoin plan from the Plan Cache, we have to
/// first update the ranges of the IndexJoin plan according to the current parameters.
/// mutableIndexJoinRanges stores all necessary information to rebuild the ranges of an IndexJoin plan.
#[derive(Clone, Debug)]
pub struct MutableIndexJoinRange {
    /// ranges.
    pub ranges: Ranges,
    /// rangeInfo.
    pub range_info: String,

    /// read-only
    pub index_join_info: Arc<IndexJoinPathInfo>,
    /// read-only
    pub path: Arc<AccessPath>,
}

impl MutableIndexJoinRange {
    // go: mutableIndexJoinRange.CloneForPlanCache L1
    pub fn clone_for_plan_cache(&self) -> MutableIndexJoinRange {
        MutableIndexJoinRange {
            ranges: self.ranges.iter().map(Range::clone_range).collect(),
            range_info: self.range_info.clone(),
            index_join_info: Arc::clone(&self.index_join_info),
            path: Arc::clone(&self.path),
        }
    }

    // go: mutableIndexJoinRange.Range L1
    pub fn range(&self) -> &[Range] {
        &self.ranges
    }

    // go: mutableIndexJoinRange.Rebuild L1 [M-CTX]
    pub fn rebuild(&mut self, sctx: &PlanCtx<'_>) -> Result<(), Error> {
        let (result, empty) = index_join_path_build(sctx, &self.path, &self.index_join_info, true)?;
        if empty {
            // empty ranges are dangerous for plan-cache, it's better to optimize the whole plan again in this case
            return Err(tidb_base::errors::new(
                "failed to rebuild range: empty range".to_owned(),
            ));
        }
        let result =
            result.expect("runtime error: invalid memory address or nil pointer dereference");
        let new_ranges = result.chosen_ranges.range();
        if self.ranges.len() != new_ranges.len()
            || (!self.ranges.is_empty() && self.ranges[0].width() != new_ranges[0].width())
        {
            // some access conditions cannot be used to calculate the range after parameters change, return an error in this case for safety.
            return Err(tidb_base::errors::new(
                "failed to rebuild range: range width changed".to_owned(),
            ));
        }
        self.range_info =
            index_join_path_range_info(sctx, &self.index_join_info.outer_join_keys, &result);
        self.ranges = result.chosen_ranges.range().to_vec();
        Ok(())
    }
}

/// indexJoinPathResult records necessary information if we build IndexJoin on this chosen access path (or index).
#[derive(Clone, Debug)]
pub struct IndexJoinPathResult {
    /// the chosen access path (or index)
    pub chosen_path: Arc<AccessPath>,
    /// the candidate representation of the chosen path, used for SkylinePruning
    pub candidate: CandidatePath,
    /// expressions used to access this index
    pub chosen_access: Vec<ExprRef>,
    /// remaining expressions after accessing this index
    pub chosen_remained: Vec<ExprRef>,
    /// the ranges used to access this index
    pub chosen_ranges: IndexJoinRanges,
    /// the number of columns used on this index, `t1.a=t2.a and t1.b=t2.b` can use 2 columns of index t1(a, b, c)
    pub used_cols_len: usize,
    /// the estimated NDV of the used columns on this index, the NDV of `t1(a, b)`
    pub used_cols_ndv: f64,
    /// idxOff2KeyOff.
    pub idx_off2_key_off: Vec<isize>,
    /// lastColManager.
    pub last_col_manager: Option<Arc<ColWithCmpFuncManager>>,
}

/// indexJoinPathInfo records necessary information to build IndexJoin.
#[derive(Debug)]
pub struct IndexJoinPathInfo {
    /// joinOtherConditions.
    pub join_other_conditions: Vec<ExprRef>,
    /// outerJoinKeys.
    pub outer_join_keys: Vec<Arc<Column>>,
    /// innerJoinKeys.
    pub inner_join_keys: Vec<Arc<Column>>,
    /// innerSchema.
    pub inner_schema: Schema,
    /// innerPushedConditions.
    pub inner_pushed_conditions: Vec<ExprRef>,
    /// innerStats.
    pub inner_stats: Option<Arc<StatsInfo>>,
}

/// indexJoinPathTmp records temporary information when building IndexJoin.
#[derive(Debug, Default)]
pub struct IndexJoinPathTmp {
    /// curPossibleUsedKeys.
    pub cur_possible_used_keys: Vec<Arc<Column>>,
    /// curNotUsedIndexCols.
    pub cur_not_used_index_cols: Vec<Arc<Column>>,
    /// curNotUsedColLens.
    pub cur_not_used_col_lens: Vec<isize>,
    /// Store the corresponding innerKeys offset of each column in the current path, reset by "resetContextForIndex()"
    pub cur_idx_off2_key_off: Vec<isize>,
}

/// indexJoinTmpRange.
#[derive(Debug, Default)]
pub struct IndexJoinTmpRange {
    /// ranges.
    pub ranges: Ranges,
    /// emptyRange.
    pub empty_range: bool,
    /// keyCntInRange.
    pub key_cnt_in_range: usize,
    /// eqAndInCntInRange.
    pub eq_and_in_cnt_in_range: usize,
    /// nextColInRange.
    pub next_col_in_range: bool,
    /// extraColInRange.
    pub extra_col_in_range: bool,
    /// err.
    pub err: Option<Error>,
}

/// indexJoinPathNewMutableRange creates a mutableIndexJoinRange.
/// See more info in the comments of mutableIndexJoinRange.
// go: indexJoinPathNewMutableRange L1 [M-CTX]
pub fn index_join_path_new_mutable_range(
    sctx: &PlanCtx<'_>,
    index_join_info: &Arc<IndexJoinPathInfo>,
    related_exprs: &[ExprRef],
    ranges: Ranges,
    path: &Arc<AccessPath>,
) -> IndexJoinRanges {
    // if the plan-cache is enabled and these ranges depend on some parameters, we have to rebuild these ranges after changing parameters
    if maybe_over_optimized4_plan_cache(&*sctx.expr_ctx, related_exprs) {
        // assume that path, innerKeys and outerKeys will not be modified in the follow-up process
        return IndexJoinRanges::Mutable(MutableIndexJoinRange {
            ranges,
            range_info: String::new(),
            index_join_info: Arc::clone(index_join_info),
            path: Arc::clone(path),
        });
    }
    IndexJoinRanges::Ranges(ranges)
}

/// Returns Go's `(lastColPos, newAccesses, newRemained)`.
// go: indexJoinPathUpdateTmpRange L1 [M-CTX]
pub fn index_join_path_update_tmp_range(
    sctx: &PlanCtx<'_>,
    build_tmp: &mut IndexJoinPathTmp,
    temp_range_res: &IndexJoinTmpRange,
    accesses: Vec<ExprRef>,
    remained: Vec<ExprRef>,
) -> (usize, Vec<ExprRef>, Vec<ExprRef>) {
    let last_col_pos = temp_range_res.key_cnt_in_range + temp_range_res.eq_and_in_cnt_in_range;
    build_tmp
        .cur_possible_used_keys
        .truncate(temp_range_res.key_cnt_in_range);
    for i in last_col_pos..build_tmp.cur_idx_off2_key_off.len() {
        build_tmp.cur_idx_off2_key_off[i] = -1;
    }
    let new_accesses = accesses[..temp_range_res.eq_and_in_cnt_in_range].to_vec();
    let new_remained = append_conditions_if_not_exist(
        &*sctx.eval_ctx(),
        remained,
        &accesses[temp_range_res.eq_and_in_cnt_in_range..],
    );
    (last_col_pos, new_accesses, new_remained)
}

/// The error of a temporary range (`tempRangeRes.err`).
// glue: Go's (nil, emptyRange, err) return of indexJoinPathBuild
fn tmp_range_failed(t: IndexJoinTmpRange) -> Result<(Option<IndexJoinPathResult>, bool), Error> {
    match t.err {
        Some(err) => Err(err),
        None => Ok((None, t.empty_range)),
    }
}

/// indexJoinPathBuild tries to build an index join on this specified access path.
/// The result is recorded in the *indexJoinPathResult, see more info in that structure.
///
/// Returns Go's `(result, emptyRange)`; Go's `err` is the `Err`. A non-nil `err` comes
/// with `emptyRange` false in Go (the temporary range of an error has no empty flag).
// go: indexJoinPathBuild L1 [M-CTX]
pub fn index_join_path_build(
    sctx: &PlanCtx<'_>,
    path: &Arc<AccessPath>,
    index_join_info: &Arc<IndexJoinPathInfo>,
    rebuild_mode: bool,
) -> Result<(Option<IndexJoinPathResult>, bool), Error> {
    if path.idx_cols.is_empty() {
        return Ok((None, false));
    }
    let mut accesses: Vec<ExprRef> = Vec::with_capacity(path.idx_cols.len());
    let mut build_tmp =
        index_join_path_tmp_init(sctx, index_join_info, &path.idx_cols, &path.idx_col_lens);
    let Some((not_key_eq_and_in, mut remained, range_filter_candidates)) =
        index_join_path_find_useful_eq_in(sctx, index_join_info, &build_tmp)?
    else {
        return Ok((None, true));
    };
    let (not_key_eq_and_in, remained_eq_and_in) =
        index_join_path_remove_useless_eq_in(&mut build_tmp, &path.idx_cols, not_key_eq_and_in);
    let matched_key_cnt = build_tmp.cur_possible_used_keys.len();
    // If no join key is matched while join keys actually are not empty. We don't choose index join for now.
    if matched_key_cnt == 0 && !index_join_info.inner_join_keys.is_empty() {
        return Ok((None, false));
    }
    accesses.extend(not_key_eq_and_in.iter().map(Arc::clone));
    remained = append_conditions_if_not_exist(&*sctx.eval_ctx(), remained, &remained_eq_and_in);
    let mut last_col_pos = matched_key_cnt + not_key_eq_and_in.len();
    // There should be some equal conditions. But we don't need that there must be some join key in accesses here.
    // A more strict check is applied later.
    if last_col_pos == 0 {
        return Ok((None, false));
    }
    let mut range_max_size = sctx.vars.range_max_size;
    if rebuild_mode {
        // When rebuilding ranges for plan cache, we don't restrict range mem limit.
        range_max_size = 0;
    }
    // If all the index columns are covered by eq/in conditions, we don't need to consider other conditions anymore.
    if last_col_pos == path.idx_cols.len() {
        // If there's no join key matching index column, then choosing hash join is always a better idea.
        // e.g. select * from t1, t2 where t2.a=1 and t2.b=1. And t2 has index(a, b).
        //      If we don't have the following check, TiDB will build index join for this case.
        if matched_key_cnt == 0 {
            return Ok((None, false));
        }
        remained.extend(range_filter_candidates);
        let temp_range_res = index_join_path_build_tmp_range(
            sctx,
            &build_tmp,
            matched_key_cnt,
            &not_key_eq_and_in,
            &[],
            false,
            range_max_size,
        );
        if temp_range_res.err.is_some()
            || temp_range_res.empty_range
            || temp_range_res.key_cnt_in_range == 0
        {
            return tmp_range_failed(temp_range_res);
        }
        (last_col_pos, accesses, remained) = index_join_path_update_tmp_range(
            sctx,
            &mut build_tmp,
            &temp_range_res,
            accesses,
            remained,
        );
        let mutable_range = index_join_path_new_mutable_range(
            sctx,
            index_join_info,
            &accesses,
            temp_range_res.ranges,
            path,
        );
        let ret = index_join_path_construct_result(
            sctx,
            index_join_info,
            &build_tmp,
            mutable_range,
            path,
            accesses,
            remained,
            None,
            last_col_pos,
        );
        return Ok((Some(ret), false));
    }
    let last_possible_col = Arc::clone(&path.idx_cols[last_col_pos]);
    let mut last_col_manager = ColWithCmpFuncManager {
        target_col: Some(Arc::clone(&last_possible_col)),
        col_length: path.idx_col_lens[last_col_pos],
        affected_col_schema: Some(new_schema(Vec::new())),
        ..Default::default()
    };
    let last_col_access = index_join_path_build_col_manager(
        index_join_info,
        &last_possible_col,
        &mut last_col_manager,
    );
    // If the column manager holds no expression, then we fallback to find whether there're useful normal filters
    if last_col_access.is_empty() {
        // If there's no join key matching index column, then choosing hash join is always a better idea.
        // e.g. select * from t1, t2 where t2.a=1 and t2.b=1 and t2.c > 10 and t2.c < 20. And t2 has index(a, b, c).
        //      If we don't have the following check, TiDB will build index join for this case.
        if matched_key_cnt == 0 {
            return Ok((None, false));
        }
        let rctx = sctx.ranger_ctx();
        let (mut col_accesses, mut col_remained) =
            detach_conds_for_column(&rctx, &range_filter_candidates, &last_possible_col);
        let mut next_col_range: Ranges = Vec::new();
        if !col_accesses.is_empty() {
            let col_remained2;
            (next_col_range, col_accesses, col_remained2) = build_column_range(
                col_accesses,
                &rctx,
                last_possible_col.get_type(),
                path.idx_col_lens[last_col_pos],
                range_max_size,
            )?;
            if !col_remained2.is_empty() {
                col_remained.extend(col_remained2);
                next_col_range = Vec::new();
            }
        }
        let temp_range_res = index_join_path_build_tmp_range(
            sctx,
            &build_tmp,
            matched_key_cnt,
            &not_key_eq_and_in,
            &next_col_range,
            false,
            range_max_size,
        );
        if temp_range_res.err.is_some()
            || temp_range_res.empty_range
            || temp_range_res.key_cnt_in_range == 0
        {
            return tmp_range_failed(temp_range_res);
        }
        (last_col_pos, accesses, remained) = index_join_path_update_tmp_range(
            sctx,
            &mut build_tmp,
            &temp_range_res,
            accesses,
            remained,
        );
        // update accesses and remained by colAccesses and colRemained.
        remained.extend(col_remained);
        if temp_range_res.next_col_in_range {
            if path.idx_col_lens[last_col_pos] != UnspecifiedLength {
                remained.extend(col_accesses.iter().map(Arc::clone));
            }
            accesses.extend(col_accesses);
            last_col_pos += 1;
        } else {
            remained.extend(col_accesses);
        }
        let mutable_range = index_join_path_new_mutable_range(
            sctx,
            index_join_info,
            &accesses,
            temp_range_res.ranges,
            path,
        );
        let ret = index_join_path_construct_result(
            sctx,
            index_join_info,
            &build_tmp,
            mutable_range,
            path,
            accesses,
            remained,
            None,
            last_col_pos,
        );
        return Ok((Some(ret), false));
    }
    let temp_range_res = index_join_path_build_tmp_range(
        sctx,
        &build_tmp,
        matched_key_cnt,
        &not_key_eq_and_in,
        &[],
        true,
        range_max_size,
    );
    if temp_range_res.err.is_some() || temp_range_res.empty_range {
        return tmp_range_failed(temp_range_res);
    }
    (last_col_pos, accesses, remained) =
        index_join_path_update_tmp_range(sctx, &mut build_tmp, &temp_range_res, accesses, remained);

    remained.extend(range_filter_candidates);
    let last_col_manager = if temp_range_res.extra_col_in_range {
        accesses.extend(last_col_access);
        last_col_pos += 1;
        Some(Arc::new(last_col_manager))
    } else {
        if temp_range_res.key_cnt_in_range == 0 {
            return Ok((None, false));
        }
        None
    };
    let mutable_range = index_join_path_new_mutable_range(
        sctx,
        index_join_info,
        &accesses,
        temp_range_res.ranges,
        path,
    );
    let ret = index_join_path_construct_result(
        sctx,
        index_join_info,
        &build_tmp,
        mutable_range,
        path,
        accesses,
        remained,
        last_col_manager,
        last_col_pos,
    );
    Ok((Some(ret), false))
}

/// indexJoinPathCompare compares these 2 index join paths and returns whether the current is better than the base.
// go: indexJoinPathCompare L1 [M-CTX]
pub fn index_join_path_compare(
    ds: &DataSource,
    sctx: &PlanCtx<'_>,
    best: Option<&IndexJoinPathResult>,
    current: Option<&IndexJoinPathResult>,
) -> bool {
    // Notice that there may be the cases like `t1.a = t2.a and b > 2 and b < 1`, so ranges can be nil though the conditions are valid.
    // Obviously when the range is nil, we don't need index join.
    let Some(current) = current else {
        return false;
    };
    if current.chosen_ranges.range().is_empty() {
        return false;
    }
    let Some(best) = best else {
        return true;
    };

    // reuse Skyline pruning to compare the index join paths.
    let prop = PhysicalProperty {
        expected_cnt: f64::MAX,
        ..Default::default()
    }; // default property without any requirement
    let prefer_range = sctx.vars.get_allow_prefer_range_scan();

    let (cmp_result, _) = compare_candidates(
        sctx,
        ds.statistic_table.as_deref(),
        &prop,
        &current.candidate,
        &best.candidate,
        prefer_range,
    );
    if cmp_result == 1 {
        return true;
    } else if cmp_result == -1 {
        return false;
    }
    // cmpResult == 0, go on to use NDV to compare.

    // We choose the index by the NDV of the used columns, the larger the better.
    // If NDVs are same, we choose index which uses more columns.
    // Note that these 2 heuristic rules are too simple to cover all cases,
    // since the NDV of outer join keys are not considered, and the detached access conditions
    // may contain expressions like `t1.a > t2.a`. It's pretty hard to evaluate the join selectivity
    // of these non-column-equal conditions, so I prefer to keep these heuristic rules simple at least for now.
    if current.used_cols_ndv < best.used_cols_ndv
        || (current.used_cols_ndv == best.used_cols_ndv
            && current.used_cols_len <= best.used_cols_len)
    {
        return false;
    }
    true
}

/// indexJoinPathConstructResult constructs the index join path result.
// go: indexJoinPathConstructResult L1 [M-CTX]
#[allow(clippy::too_many_arguments)]
pub fn index_join_path_construct_result(
    sctx: &PlanCtx<'_>,
    index_join_info: &IndexJoinPathInfo,
    build_tmp: &IndexJoinPathTmp,
    ranges: IndexJoinRanges,
    path: &Arc<AccessPath>,
    accesses: Vec<ExprRef>,
    remained: Vec<ExprRef>,
    last_col_manager: Option<Arc<ColWithCmpFuncManager>>,
    used_cols_len: usize,
) -> IndexJoinPathResult {
    let mut inner_ndv = 0.0;
    if let Some(stats) = &index_join_info.inner_stats
        && stats.stats_version != PseudoVersion
    {
        (inner_ndv, _) = estimate_cols_ndv_with_matched_len(
            &path.idx_cols[..used_cols_len],
            &index_join_info.inner_schema,
            stats,
        );
    }
    let idx_off2_key_off = build_tmp.cur_idx_off2_key_off.clone();
    IndexJoinPathResult {
        chosen_path: Arc::clone(path),
        candidate: get_index_candidate_for_index_join(sctx, path, used_cols_len),
        used_cols_len: ranges.range()[0].low_val.len(),
        used_cols_ndv: inner_ndv,
        chosen_ranges: ranges,
        chosen_access: accesses,
        chosen_remained: remained,
        idx_off2_key_off,
        last_col_manager,
    }
}

/// `sc.MemTracker.Consume(bytes)` when the statement has a memory tracker (module doc).
// glue: StatementContext.MemTracker.Consume (Go panics where this returns the error)
fn consume_stmt_mem(sctx: &PlanCtx<'_>, bytes: i64) -> Result<(), Error> {
    match &sctx.vars.stmt_ctx().mem_tracker {
        Some(t) => t.consume(bytes),
        None => Ok(()),
    }
}

/// Go's deferred `sc.MemTracker.Consume` of `indexJoinPathBuildTmpRange`: the tracker's
/// error becomes the result's error (Go panics with it).
// go-part: indexJoinPathBuildTmpRange (the deferred Consume)
fn build_tmp_range_defer(sctx: &PlanCtx<'_>, mut res: IndexJoinTmpRange) -> IndexJoinTmpRange {
    if !res.ranges.is_empty()
        && let Err(e) = consume_stmt_mem(
            sctx,
            2 * estimated_mem_usage(&res.ranges[0].low_val, res.ranges.len() as isize),
        )
    {
        res.err = Some(e);
    }
    res
}

// go: indexJoinPathBuildTmpRange L1 [M-CTX]
pub fn index_join_path_build_tmp_range(
    sctx: &PlanCtx<'_>,
    build_tmp: &IndexJoinPathTmp,
    matched_key_cnt: usize,
    eq_and_in_funcs: &[ExprRef],
    next_col_range: &[Range],
    have_extra_col: bool,
    range_max_size: i64,
) -> IndexJoinTmpRange {
    let mut res = IndexJoinTmpRange::default();
    let record_fallback = || {
        sctx.vars
            .stmt_ctx()
            .range_fallback_handler
            .record_range_fallback(range_max_size)
    };
    let point_length = matched_key_cnt + eq_and_in_funcs.len();
    let mut ranges: Ranges = vec![Range::default()];
    let rctx = sctx.ranger_ctx();
    let (mut i, mut j) = (0usize, 0usize);
    while i + j < point_length {
        if build_tmp.cur_idx_off2_key_off[i + j] != -1 {
            // This position is occupied by join key.
            let fallback;
            (ranges, fallback) = append_tail_template_range(ranges, range_max_size);
            if fallback {
                record_fallback();
                res.ranges = ranges;
                res.key_cnt_in_range = i;
                res.eq_and_in_cnt_in_range = j;
                return build_tmp_range_defer(sctx, res);
            }
            i += 1;
        } else {
            let exprs = vec![Arc::clone(&eq_and_in_funcs[j])];
            let (one_column_ran, _, remained) = match build_column_range(
                exprs,
                &rctx,
                build_tmp.cur_not_used_index_cols[j].get_type(),
                build_tmp.cur_not_used_col_lens[j],
                range_max_size,
            ) {
                Ok(r) => r,
                Err(err) => {
                    return build_tmp_range_defer(
                        sctx,
                        IndexJoinTmpRange {
                            err: Some(err),
                            ..Default::default()
                        },
                    );
                }
            };
            if one_column_ran.is_empty() {
                return build_tmp_range_defer(
                    sctx,
                    IndexJoinTmpRange {
                        empty_range: true,
                        ..Default::default()
                    },
                );
            }
            if let Err(e) = consume_stmt_mem(
                sctx,
                2 * estimated_mem_usage(&one_column_ran[0].low_val, one_column_ran.len() as isize),
            ) {
                return IndexJoinTmpRange {
                    err: Some(e),
                    ..Default::default()
                };
            }
            if !remained.is_empty() {
                res.ranges = ranges;
                res.key_cnt_in_range = i;
                res.eq_and_in_cnt_in_range = j;
                return build_tmp_range_defer(sctx, res);
            }
            let fallback;
            (ranges, fallback) =
                append_ranges2_point_ranges(ranges, &one_column_ran, range_max_size);
            if fallback {
                record_fallback();
                res.ranges = ranges;
                res.key_cnt_in_range = i;
                res.eq_and_in_cnt_in_range = j;
                return build_tmp_range_defer(sctx, res);
            }
            j += 1;
        }
    }
    if !next_col_range.is_empty() {
        let fallback;
        (ranges, fallback) = append_ranges2_point_ranges(ranges, next_col_range, range_max_size);
        if fallback {
            record_fallback();
        }
        res.ranges = ranges;
        res.key_cnt_in_range = matched_key_cnt;
        res.eq_and_in_cnt_in_range = eq_and_in_funcs.len();
        res.next_col_in_range = !fallback;
        return build_tmp_range_defer(sctx, res);
    }
    if have_extra_col {
        let fallback;
        (ranges, fallback) = append_tail_template_range(ranges, range_max_size);
        if fallback {
            record_fallback();
        }
        res.ranges = ranges;
        res.key_cnt_in_range = matched_key_cnt;
        res.eq_and_in_cnt_in_range = eq_and_in_funcs.len();
        res.extra_col_in_range = !fallback;
        return build_tmp_range_defer(sctx, res);
    }
    res.ranges = ranges;
    res.key_cnt_in_range = matched_key_cnt;
    res.eq_and_in_cnt_in_range = eq_and_in_funcs.len();
    build_tmp_range_defer(sctx, res)
}

/// indexJoinPathRangeInfo generates the range information for the index join path.
// go: indexJoinPathRangeInfo L1 [M-CTX]
pub fn index_join_path_range_info(
    sctx: &PlanCtx<'_>,
    outer_join_keys: &[Arc<Column>],
    index_join_result: &IndexJoinPathResult,
) -> String {
    let mut buffer = String::from("[");
    let mut is_first = true;
    for (idx_off, &key_off) in index_join_result.idx_off2_key_off.iter().enumerate() {
        if key_off == -1 {
            continue;
        }
        if !is_first {
            buffer.push(' ');
        } else {
            is_first = false;
        }
        let _ = write!(
            buffer,
            "eq({}, {})",
            String::from_utf8_lossy(&index_join_result.chosen_path.idx_cols[idx_off].to_string()),
            String::from_utf8_lossy(&outer_join_keys[key_off as usize].to_string())
        );
    }
    let ectx = sctx.eval_ctx();
    // It is to build the range info which is used in explain. It is necessary to redact the range info.
    let redact = &sctx.vars.enable_redact_log;
    for access in &index_join_result.chosen_access {
        if !is_first {
            buffer.push(' ');
        } else {
            is_first = false;
        }
        buffer.push_str(&String::from_utf8_lossy(
            &access.string_with_ctx(&*ectx, redact),
        ));
    }
    buffer.push(']');
    buffer
}

/// Reset the 'curIdxOff2KeyOff', 'curNotUsedIndexCols' and 'curNotUsedColLens' by innerKeys and idxCols
///
/// ```text
/// For each idxCols,
///   If column can be found in innerKeys
///     save offset of innerKeys in 'curIdxOff2KeyOff'
///   Else,
///     save -1 in 'curIdxOff2KeyOff'
/// ```
///
/// For example, innerKeys[t1.a, t1.sum_b, t1.c], idxCols [a, b, c]
/// 'curIdxOff2KeyOff' = [0, -1, 2]
///
/// Go logs an error when the collation cannot be derived and then reads the nil result
/// (a nil pointer dereference); so does this.
// go: indexJoinPathTmpInit L1 [M-CTX]
pub fn index_join_path_tmp_init(
    sctx: &PlanCtx<'_>,
    index_join_info: &IndexJoinPathInfo,
    idx_cols: &[Arc<Column>],
    col_lens: &[isize],
) -> IndexJoinPathTmp {
    let tmp_schema = new_schema(index_join_info.inner_join_keys.clone());
    let mut build_tmp = IndexJoinPathTmp {
        cur_idx_off2_key_off: vec![0; idx_cols.len()],
        cur_not_used_index_cols: Vec::with_capacity(idx_cols.len()),
        cur_not_used_col_lens: Vec::with_capacity(idx_cols.len()),
        ..Default::default()
    };
    for (i, idx_col) in idx_cols.iter().enumerate() {
        build_tmp.cur_idx_off2_key_off[i] = tmp_schema.column_index(idx_col);
        if build_tmp.cur_idx_off2_key_off[i] >= 0 {
            let outer_key =
                &index_join_info.outer_join_keys[build_tmp.cur_idx_off2_key_off[i] as usize];
            // Don't use the join columns if their collations are unmatched and the new collation is enabled.
            if collate::new_collation_enabled()
                && is_string(idx_col.ret_type.get_type())
                && is_string(outer_key.ret_type.get_type())
            {
                let et = match check_and_derive_collation_from_exprs(
                    &*sctx.expr_ctx,
                    "equal",
                    ETInt,
                    &[
                        Arc::new(Expr::Column(Column::clone(idx_col))),
                        Arc::new(Expr::Column(Column::clone(outer_key))),
                    ],
                ) {
                    Ok(et) => et,
                    Err(_) => {
                        tidb_base::log_error!(
                            "Unexpected error happened during constructing index join"
                        );
                        panic!("runtime error: invalid memory address or nil pointer dereference");
                    }
                };
                if !collate::compatible_collate(
                    idx_col.get_static_type().get_collate(),
                    &et.collation,
                ) {
                    build_tmp.cur_idx_off2_key_off[i] = -1;
                }
            }
            continue;
        }
        build_tmp.cur_not_used_index_cols.push(Arc::clone(idx_col));
        build_tmp.cur_not_used_col_lens.push(col_lens[i]);
    }
    build_tmp
}

/// indexJoinPathFindUsefulEQIn analyzes the PushedDownConds held by inner child and split them to three parts.
/// usefulEqOrInFilters is the continuous eq/in conditions on current unused index columns.
/// remainedEqOrIn is part of usefulEqOrInFilters, which needs to be evaluated again in selection.
/// remainingRangeCandidates is the other conditions for future use.
///
/// Go's `emptyRange` is `Ok(None)`; `Err` is the boundary of `ExtractEqAndInCondition`.
// go: indexJoinPathFindUsefulEQIn L2 (Ok(None) for the empty range, as ExtractEqAndInCondition)
#[allow(clippy::type_complexity)]
pub fn index_join_path_find_useful_eq_in(
    sctx: &PlanCtx<'_>,
    index_join_info: &IndexJoinPathInfo,
    build_tmp: &IndexJoinPathTmp,
) -> Result<Option<(Vec<ExprRef>, Vec<ExprRef>, Vec<ExprRef>)>, Error> {
    // Extract the eq/in functions of possible join key.
    // you can see the comment of ExtractEqAndInCondition to get the meaning of the second return value.
    let res = extract_eq_and_in_condition(
        &sctx.ranger_ctx(),
        &index_join_info.inner_pushed_conditions,
        &build_tmp.cur_not_used_index_cols,
        &build_tmp.cur_not_used_col_lens,
    )?;
    Ok(res.map(
        |(useful_eq_or_in_filters, remained_eq_or_in, remaining_range_candidates, _)| {
            (
                useful_eq_or_in_filters,
                remained_eq_or_in,
                remaining_range_candidates,
            )
        },
    ))
}

/// indexJoinPathBuildColManager analyze the `OtherConditions` of join to see whether there're some filters can be used in manager.
/// The returned value is just for outputting explain information
// go: indexJoinPathBuildColManager L1
pub fn index_join_path_build_col_manager(
    index_join_info: &IndexJoinPathInfo,
    next_col: &Column,
    cwc: &mut ColWithCmpFuncManager,
) -> Vec<ExprRef> {
    let mut last_col_accesses: Vec<ExprRef> = Vec::new();
    'loop_other_conds: for filter in &index_join_info.join_other_conditions {
        let Expr::ScalarFunction(sf) = &**filter else {
            continue;
        };
        if !(sf.func_name.l == ast::LE
            || sf.func_name.l == ast::LT
            || sf.func_name.l == ast::GE
            || sf.func_name.l == ast::GT)
        {
            continue;
        }
        let func_name;
        let another_arg;
        if let Expr::Column(l_col) = &*sf.get_args()[0]
            && l_col.equal_col(next_col)
        {
            another_arg = Arc::clone(&sf.get_args()[1]);
            func_name = sf.func_name.l.clone();
        } else if let Expr::Column(r_col) = &*sf.get_args()[1]
            && r_col.equal_col(next_col)
        {
            another_arg = Arc::clone(&sf.get_args()[0]);
            // The column manager always build expression in the form of col op arg1.
            // So we need use the symmetric one of the current function.
            func_name = symmetric_op(&sf.func_name.l).to_owned();
        } else {
            continue;
        }
        let affected_cols = extract_columns(&another_arg);
        if affected_cols.is_empty() {
            continue;
        }
        for col in &affected_cols {
            if index_join_info.inner_schema.contains(col) {
                continue 'loop_other_conds;
            }
        }
        last_col_accesses.push(Arc::clone(filter));
        cwc.append_new_expr(&func_name, another_arg, &affected_cols);
    }
    last_col_accesses
}

/// indexJoinPathRemoveUselessEQIn removes the useless eq/in conditions. It's designed for the following case:
///
/// ```text
/// t1 join t2 on t1.a=t2.a and t1.c=t2.c where t1.b > t2.b-10 and t1.b < t2.b+10 there's index(a, b, c) on t1.
/// In this case the curIdxOff2KeyOff is [0 -1 1] and the notKeyEqAndIn is [].
/// It's clearly that the column c cannot be used to access data. So we need to remove it and reset the IdxOff2KeyOff to
/// [0 -1 -1].
/// So that we can use t1.a=t2.a and t1.b > t2.b-10 and t1.b < t2.b+10 to build ranges then access data.
/// ```
// go: indexJoinPathRemoveUselessEQIn L1
pub fn index_join_path_remove_useless_eq_in(
    build_tmp: &mut IndexJoinPathTmp,
    idx_cols: &[Arc<Column>],
    mut not_key_eq_and_in: Vec<ExprRef>,
) -> (Vec<ExprRef>, Vec<ExprRef>) {
    build_tmp.cur_possible_used_keys = Vec::with_capacity(idx_cols.len());
    let mut not_key_col_pos = 0usize;
    for idx_col_pos in 0..idx_cols.len() {
        if build_tmp.cur_idx_off2_key_off[idx_col_pos] != -1 {
            build_tmp
                .cur_possible_used_keys
                .push(Arc::clone(&idx_cols[idx_col_pos]));
            continue;
        }
        if not_key_col_pos < not_key_eq_and_in.len()
            && build_tmp.cur_not_used_index_cols[not_key_col_pos].equal_col(&idx_cols[idx_col_pos])
        {
            not_key_col_pos += 1;
            continue;
        }
        for i in idx_col_pos + 1..idx_cols.len() {
            build_tmp.cur_idx_off2_key_off[i] = -1;
        }
        let remained: Vec<ExprRef> = not_key_eq_and_in.split_off(not_key_col_pos);
        return (not_key_eq_and_in, remained);
    }
    (not_key_eq_and_in, Vec::new())
}

/// getBestIndexJoinPathResult tries to iterate all possible access paths of the inner child and builds
/// index join path for each access path. It returns the best index join path result and the mapping.
///
/// Go logs the error of `indexJoinPathBuild` and tries the next path. Two kinds of `Err`
/// are not Go errors and abort the statement instead, as in Go: the kill / OOM error of the
/// statement's memory tracker (Go's `sc.MemTracker.Consume` panics with it, N3 3.4) and a
/// boundary stub (`blocked`).
// go: getBestIndexJoinPathResult L1 [M-CTX]
pub fn get_best_index_join_path_result(
    join: &LogicalJoin,
    sctx: &PlanCtx<'_>,
    inner_child: &DataSource,
    inner_join_keys: &[Arc<Column>],
    outer_join_keys: &[Arc<Column>],
    check_path_valid: &dyn Fn(&AccessPath) -> bool,
) -> Result<Option<(IndexJoinPathResult, Vec<isize>)>, Error> {
    let index_join_info = Arc::new(IndexJoinPathInfo {
        join_other_conditions: join.other_conditions.clone(),
        outer_join_keys: outer_join_keys.to_vec(),
        inner_join_keys: inner_join_keys.to_vec(),
        inner_pushed_conditions: inner_child.pushed_down_conds.clone(),
        inner_schema: inner_child.schema(&sctx.arena).clone_schema(),
        inner_stats: inner_child.base.plan.stats_info().cloned(),
    });
    let mut best_result: Option<IndexJoinPathResult> = None;
    for path in &inner_child.possible_access_paths {
        if check_path_valid(path) {
            let path = Arc::new(path.clone());
            let result = match index_join_path_build(sctx, &path, &index_join_info, false) {
                Ok((_, true)) => return Ok(None),
                Ok((result, false)) => result,
                Err(err)
                    if tidb_base::blocked::blocked_by(&err).is_some()
                        || is_runtime_kill_or_oom_error(&err) =>
                {
                    return Err(err);
                }
                Err(err) => {
                    tidb_base::log_warn!("build index join failed", "error" => &err);
                    continue;
                }
            };
            if index_join_path_compare(inner_child, sctx, best_result.as_ref(), result.as_ref()) {
                best_result = result;
            }
        }
    }
    let Some(best_result) = best_result else {
        return Ok(None);
    };
    let mut key_off2_idx_off = vec![-1isize; inner_join_keys.len()];
    for (idx_off, &key_off) in best_result.idx_off2_key_off.iter().enumerate() {
        if key_off != -1 {
            key_off2_idx_off[key_off as usize] = idx_off as isize;
        }
    }
    Ok(Some((best_result, key_off2_idx_off)))
}

/// ColWithCmpFuncManager is used in index join to handle the column with compare functions(>=, >, <, <=).
/// It stores the compare functions and build ranges in execution phase.
#[derive(Clone, Default)]
pub struct ColWithCmpFuncManager {
    /// TargetCol.
    pub target_col: Option<Arc<Column>>,
    /// colLength.
    pub col_length: isize,
    /// OpType.
    pub op_type: Vec<String>,
    /// opArg.
    pub op_arg: Vec<ExprRef>,
    /// TmpConstant.
    pub tmp_constant: Vec<Arc<Constant>>,
    /// affectedColSchema.
    pub affected_col_schema: Option<Schema>,
    /// compareFuncs. `None` is Go's nil function (a type without a compare function).
    pub compare_funcs: Vec<Option<Arc<ChunkCompareFunc>>>,
}

impl std::fmt::Debug for ColWithCmpFuncManager {
    // glue: Debug through Go's String
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.string())
    }
}

/// `size.SizeOfFunc`.
const SIZE_OF_FUNC: i64 = 8;
/// `unsafe.Sizeof(ColWithCmpFuncManager{})` on 64-bit Go: two pointers, an int, four slices.
const EMPTY_COL_WITH_CMP_FUNC_MANAGER_SIZE: i64 = 8 + 8 + 24 * 4 + 8;

impl ColWithCmpFuncManager {
    /// Copy clones the ColWithCmpFuncManager.
    // go: ColWithCmpFuncManager.Copy L1
    pub fn copy(&self) -> ColWithCmpFuncManager {
        ColWithCmpFuncManager {
            target_col: self.target_col.as_ref().map(|c| Arc::new(Column::clone(c))),
            col_length: self.col_length,
            op_type: self.op_type.clone(),
            op_arg: crate::util::misc::clone_exprs(&self.op_arg),
            tmp_constant: crate::util::misc::clone_constants(&self.tmp_constant),
            affected_col_schema: self.affected_col_schema.as_ref().map(Schema::clone_schema),
            compare_funcs: self.compare_funcs.clone(),
        }
    }

    // go: ColWithCmpFuncManager.appendNewExpr L1
    pub fn append_new_expr(&mut self, op_name: &str, arg: ExprRef, affected_cols: &[Arc<Column>]) {
        let target = self
            .target_col
            .as_ref()
            .expect("runtime error: invalid memory address or nil pointer dereference");
        self.op_type.push(op_name.to_owned());
        self.op_arg.push(arg);
        self.tmp_constant.push(Arc::new(Constant::new(
            Datum::default(),
            (*target.ret_type).clone(),
        )));
        let schema = self
            .affected_col_schema
            .as_mut()
            .expect("runtime error: invalid memory address or nil pointer dereference");
        for col in affected_cols {
            if schema.contains(col) {
                continue;
            }
            self.compare_funcs
                .push(get_compare_func(&col.ret_type).map(Arc::new));
            schema.append([Arc::clone(col)]);
        }
    }

    /// CompareRow compares the rows for deduplicate.
    // go: ColWithCmpFuncManager.CompareRow L1
    pub fn compare_row(&self, lhs: Row<'_>, rhs: Row<'_>) -> isize {
        let schema = self
            .affected_col_schema
            .as_ref()
            .expect("runtime error: invalid memory address or nil pointer dereference");
        for (i, col) in schema.columns.iter().enumerate() {
            let f = self.compare_funcs[i]
                .as_ref()
                .expect("runtime error: invalid memory address or nil pointer dereference");
            let ret = f(lhs, col.index as usize, rhs, col.index as usize);
            if ret != 0 {
                return ret;
            }
        }
        0
    }

    /// BuildRangesByRow will build range of the given row. It will eval each function's arg then call BuildRange.
    ///
    /// `st` is the evaluation state of the row (correlated values, N4 §3.4). Go writes the
    /// value into the shared `TmpConstant[i]`; here `TmpConstant[i]` is replaced by a new
    /// constant holding it, which the built expression holds as Go's does.
    // go: ColWithCmpFuncManager.BuildRangesByRow L1 [M-CTX]
    pub fn build_ranges_by_row(
        &mut self,
        ctx: &RangerContext,
        st: &EvalState,
        row: Row<'_>,
    ) -> Result<Ranges, Error> {
        let target = Arc::clone(
            self.target_col
                .as_ref()
                .expect("runtime error: invalid memory address or nil pointer dereference"),
        );
        let mut exprs: Vec<ExprRef> = Vec::with_capacity(self.op_type.len());
        let expr_ctx = &ctx.expr_ctx;
        for i in 0..self.op_type.len() {
            let constant_arg = self.op_arg[i].eval(&*expr_ctx.get_eval_ctx(), st, row)?;
            self.tmp_constant[i] = Arc::new(Constant::new(
                constant_arg,
                self.tmp_constant[i].ret_type.clone(),
            ));
            let new_expr = new_function(
                &**expr_ctx,
                &self.op_type[i],
                new_field_type(mysql::TypeTiny),
                vec![
                    Arc::new(Expr::Column(Column::clone(&target))),
                    Arc::new(Expr::Constant(Constant::clone(&self.tmp_constant[i]))),
                ],
            )?;
            exprs.push(new_expr); // nozero
        }
        // We already limit range mem usage when buildTemplateRange for inner table of IndexJoin in optimizer phase, so we
        // don't need and shouldn't limit range mem usage when we refill inner ranges during the execution phase.
        let (ranges, _, _) = build_column_range(exprs, ctx, target.get_type(), self.col_length, 0)?;
        Ok(ranges)
    }

    // go: ColWithCmpFuncManager.resolveIndices L1
    pub fn resolve_indices(&mut self, schema: &Schema) -> Result<(), Error> {
        for i in 0..self.op_arg.len() {
            self.op_arg[i] = self.op_arg[i].resolve_indices(schema)?;
        }
        Ok(())
    }

    /// String implements Stringer interface.
    // go: ColWithCmpFuncManager.String L1
    pub fn string(&self) -> String {
        let mut buffer = String::new();
        let target = self
            .target_col
            .as_ref()
            .map(|c| String::from_utf8_lossy(&c.to_string()).into_owned())
            .unwrap_or_else(|| "<nil>".to_owned());
        for i in 0..self.op_type.len() {
            let _ = write!(
                buffer,
                "{}({}, {})",
                self.op_type[i],
                target,
                String::from_utf8_lossy(&self.op_arg[i].string_with_ctx(
                    &**tidb_sessionctx::exprctx::EmptyParamValues,
                    RedactLogDisable
                ))
            );
            if i + 1 < self.op_type.len() {
                buffer.push(' ');
            }
        }
        buffer
    }

    /// MemoryUsage return the memory usage of ColWithCmpFuncManager
    // go: ColWithCmpFuncManager.MemoryUsage L1
    pub fn memory_usage(&self) -> i64 {
        let mut sum = EMPTY_COL_WITH_CMP_FUNC_MANAGER_SIZE
            + self.compare_funcs.capacity() as i64 * SIZE_OF_FUNC;
        if let Some(c) = &self.target_col {
            sum += c.memory_usage();
        }
        if let Some(s) = &self.affected_col_schema {
            sum += s.memory_usage();
        }

        for s in &self.op_type {
            sum += s.len() as i64;
        }
        for expr in &self.op_arg {
            sum += expr.memory_usage();
        }
        for cst in &self.tmp_constant {
            sum += cst.memory_usage();
        }
        sum
    }
}

/// appendTailTemplateRange appends empty datum for each range in originRanges.
/// rangeMaxSize is the max memory limit for ranges. O indicates no memory limit.
/// If the second return value is true, it means that the estimated memory after appending datums to originRanges exceeds
/// rangeMaxSize and the function rejects appending datums to originRanges.
///
/// Go appends a nil collator; a Rust range has none, the binary collator stands in (module
/// doc).
// go: appendTailTemplateRange L1
pub fn append_tail_template_range(
    mut origin_ranges: Ranges,
    range_max_size: i64,
) -> (Ranges, bool) {
    if range_max_size > 0
        && ranges_mem_usage(&origin_ranges) + (EmptyDatumSize * 2 + 16) * origin_ranges.len() as i64
            > range_max_size
    {
        return (origin_ranges, true);
    }
    for ran in &mut origin_ranges {
        ran.low_val.push(Datum::default());
        ran.high_val.push(Datum::default());
        ran.collators.push(collate::get_binary_collator());
    }
    (origin_ranges, false)
}

/// `symmetricOp`.
// glue: the map symmetricOp as a match (a Go package variable, not a function)
pub fn symmetric_op(op: &str) -> &'static str {
    match op {
        ast::LT => ast::GT,
        ast::GE => ast::LE,
        ast::GT => ast::LT,
        ast::LE => ast::GE,
        // A missing key of a Go map reads as "".
        _ => "",
    }
}
