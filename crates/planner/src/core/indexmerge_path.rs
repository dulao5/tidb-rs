//! go-file: pkg/planner/core/indexmerge_path.go
//!
//! Normal-index IndexMerge path generation (OR Union, AND Intersection, OR-in-AND fallback),
//! hint matching, and shared helpers (block `D10.7`, slice `IM1b`).
//!
//! Multi-valued index JSON predicates (`MEMBER OF`, `JSON_CONTAINS`, `JSON_OVERLAPS`) remain
//! behind a predicate-level `blocked-by:D08.10` boundary so ordinary non-JSON queries on tables
//! that happen to carry an MVIndex are never blocked (`specs/D10.7-index-merge/spec.md` §1.3).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_base::kv;
use tidb_base::mysql::has_unsigned_flag;
use tidb_expr_pushdown::infer_pushdown::{can_exprs_push_down, push_down_exprs};
use tidb_expression::ast_funcs as ast;
use tidb_expression::constant_fold::maybe_over_optimized4_plan_cache;
use tidb_expression::expression::{
    compose_cnf_condition, compose_dnf_condition, flatten_dnf_conditions, split_cnf_items,
    split_dnf_items,
};
use tidb_expression::util::push_down_not;
use tidb_expression::{Column, Expr, ExprRef};
use tidb_model::TempTableLocal;
use tidb_sessionctx::ranger::types::has_full_range;
use tidb_statistics::HistColl;

pub use tidb_statistics::table::prepare_idx_cols_and_unwrap_array_type;

use crate::cardinality::selectivity::{calc_total_selectivity_for_mv_idx_path, selectivity};
use crate::core::cost::SelectionFactor;
use crate::core::indexmerge_unfinished_path::{
    generate_unfinished_index_merge_path_from_or_list,
    handle_top_level_and_list_and_gen_finished_path,
};
use crate::core::stats::{derive_index_path_stats, derive_table_path_stats, fill_index_path};
use crate::logicalop::DataSource;
use crate::planctx::PlanCtx;
use crate::util::AccessPath;
use crate::util::fixcontrol::{self, Fix52869};

/// `isMVIndexPath`: whether the path is a multi-valued index path.
// go: isMVIndexPath L1
pub(crate) fn is_mv_index_path(path: &AccessPath) -> bool {
    !path.is_table_path() && path.index.as_ref().is_some_and(|i| i.mv_index)
}

pub(crate) const UNSPECIFIED_FILTER_TP: i32 = 0;
pub(crate) const EQ_OR_IN_ON_NON_MV_COL_TP: i32 = 1;
pub(crate) const MULTI_VALUES_OR_ON_MV_COL_TP: i32 = 2;
#[allow(dead_code)]
pub(crate) const MULTI_VALUES_AND_ON_MV_COL_TP: i32 = 3;
pub(crate) const SINGLE_VALUE_ON_MV_COL_TP: i32 = 4;

fn expr_contains_mv_json_predicate(expr: &ExprRef) -> bool {
    match expr.as_ref() {
        Expr::ScalarFunction(sf) => {
            if matches!(
                sf.func_name.l.as_str(),
                ast::JSONMemberOf | ast::JSONContains | ast::JSONOverlaps
            ) {
                return true;
            }
            sf.get_args().iter().any(expr_contains_mv_json_predicate)
        }
        _ => false,
    }
}

/// generateIndexMergePath generates IndexMerge AccessPaths on this DataSource.
// go: generateIndexMergePath L1 [M-PLAN, M-CTX]
pub(crate) fn generate_index_merge_path(
    ds: &mut DataSource,
    ctx: &mut PlanCtx<'_>,
) -> Result<(), Error> {
    let mut warning_msg = String::new();
    let emit_hint_warning = |ds: &mut DataSource, ctx: &PlanCtx<'_>, msg: &str| {
        if !ds.index_merge_hints.is_empty() && !msg.is_empty() {
            ds.index_merge_hints.clear();
            ctx.vars
                .stmt_ctx()
                .append_warning(Error::plain(msg.to_owned()));
            tidb_base::log_debug!(msg);
        }
    };

    // Consider the IndexMergePath. Now, we just generate `IndexMergePath` in DNF case.
    // Use AllConds instead of PushedDownConds,
    // because we want to use IndexMerge even if some expr cannot be pushed to TiKV.
    // We will create new Selection for exprs that cannot be pushed in convertToIndexMergeScan.
    let mut index_merge_conds = Vec::with_capacity(ds.all_conds.len());
    for expr in &ds.all_conds {
        index_merge_conds.push(
            push_down_not(&*ctx.expr_ctx, expr)
                .expect("runtime error: invalid memory address or nil pointer dereference"),
        );
    }

    let session_and_stmt_permission = (ctx.vars.get_enable_index_merge()
        || !ds.index_merge_hints.is_empty())
        && !ctx.vars.stmt_ctx().stmt_hints.no_index_merge_hint;
    if !session_and_stmt_permission {
        warning_msg = "IndexMerge is inapplicable or disabled. Got no_index_merge hint or tidb_enable_index_merge is off.".to_owned();
        emit_hint_warning(ds, ctx, &warning_msg);
        return Ok(());
    }

    if ds.table_info.temp_table_type == TempTableLocal {
        warning_msg =
            "IndexMerge is inapplicable or disabled. Cannot use IndexMerge on temporary table."
                .to_owned();
        emit_hint_warning(ds, ctx, &warning_msg);
        return Ok(());
    }

    let regular_path_count = ds.possible_access_paths.len();
    match generate_index_merge4_normal_index(ds, ctx, regular_path_count, &index_merge_conds) {
        Ok(msg) => warning_msg = msg,
        Err(err) => {
            emit_hint_warning(ds, ctx, &warning_msg);
            return Err(err);
        }
    }
    if let Err(err) = generate_index_merge4_mv_index(ds, regular_path_count, &index_merge_conds) {
        emit_hint_warning(ds, ctx, &warning_msg);
        return Err(err);
    }
    let old_index_merge_count = ds.possible_access_paths.len();
    if let Err(err) =
        generate_index_merge4_composed_index(ds, ctx, regular_path_count, &index_merge_conds)
    {
        emit_hint_warning(ds, ctx, &warning_msg);
        return Err(err);
    }

    // Because index merge access paths are built from ds.AllConds, sometimes they can help us consider more filters than
    // the ds.stats, which is calculated from ds.PushedDownConds before this point.
    if ds.possible_access_paths.len() > regular_path_count
        && ds.all_conds.len() > ds.pushed_down_conds.len()
    {
        let mut max_row_count = 0.0_f64;
        for path in &ds.possible_access_paths[regular_path_count..] {
            max_row_count = max_row_count.max(path.count_after_access);
        }
        if ds
            .base
            .plan
            .stats_info()
            .is_some_and(|s| s.row_count > max_row_count)
            && let Some(table_stats) = ds.table_stats.as_ref()
        {
            let scaled = table_stats.scale_by_expect_cnt(max_row_count);
            ds.base.plan.set_stats(Some(scaled));
        }
    }

    // If without hints, it means that `enableIndexMerge` is true
    if !ds.index_merge_hints.is_empty() {
        if regular_path_count == ds.possible_access_paths.len() {
            if warning_msg.is_empty() {
                warning_msg = "IndexMerge is inapplicable".to_owned();
            }
            emit_hint_warning(ds, ctx, &warning_msg);
            return Ok(());
        }

        if ds.possible_access_paths.len() > old_index_merge_count {
            ds.possible_access_paths.drain(..old_index_merge_count);
        } else {
            ds.possible_access_paths.drain(..regular_path_count);
        }
    }

    // If there is a multi-valued index hint, remove all paths which don't use the specified index.
    clean_access_path_for_mv_index_hint(ds);
    emit_hint_warning(ds, ctx, &warning_msg);
    Ok(())
}

// go: generateNormalIndexPartialPaths4DNF L1 [M-PLAN, M-CTX]
pub(crate) fn generate_normal_index_partial_paths4_dnf(
    ds: &mut DataSource,
    ctx: &mut PlanCtx<'_>,
    dnf_items: &[ExprRef],
    candidate_paths: &[AccessPath],
) -> Result<(Vec<AccessPath>, bool, Vec<bool>), Error> {
    let mut paths = Vec::with_capacity(dnf_items.len());
    let mut used_map = vec![false; dnf_items.len()];
    let filtered_candidates: Vec<AccessPath> = candidate_paths
        .iter()
        .filter(|path| !path.index.as_ref().is_some_and(|idx| idx.has_condition()))
        .map(AccessPath::clone_path)
        .collect();
    if filtered_candidates.is_empty() {
        return Ok((Vec::new(), false, used_map));
    }
    let mut need_selection = false;
    let push_down_ctx = ctx.push_down_ctx()?;
    for (offset, item) in dnf_items.iter().enumerate() {
        let cnf_items = split_cnf_items(item);
        let mut pushed_down_cnf_items = Vec::with_capacity(cnf_items.len());
        for cnf_item in &cnf_items {
            if can_exprs_push_down(&push_down_ctx, std::slice::from_ref(cnf_item), kv::TiKV) {
                pushed_down_cnf_items.push(Arc::clone(cnf_item));
            } else {
                need_selection = true;
            }
        }
        let item_paths =
            access_paths_for_conds(ds, ctx, &pushed_down_cnf_items, &filtered_candidates);
        if item_paths.is_empty() {
            return Ok((Vec::new(), false, used_map));
        }
        let Some(mut partial_path) = build_index_merge_partial_path(item_paths) else {
            return Ok((Vec::new(), false, used_map));
        };
        if !partial_path.table_filters.is_empty() {
            need_selection = true;
            partial_path.table_filters.clear();
        }
        if !partial_path.index_filters.is_empty()
            && !can_exprs_push_down(&push_down_ctx, &partial_path.index_filters, kv::TiKV)
        {
            need_selection = true;
            partial_path.index_filters.clear();
        }
        if maybe_over_optimized4_plan_cache(&*ctx.expr_ctx, &cnf_items) {
            need_selection = true;
        }
        used_map[offset] = true;
        paths.push(partial_path);
    }
    Ok((paths, need_selection, used_map))
}

/// generateIndexMergeOrPaths generates all possible IndexMergeOrPaths.
// go: generateIndexMergeOrPaths L1 [M-PLAN, M-CTX]
fn generate_index_merge_or_paths(
    ds: &mut DataSource,
    ctx: &mut PlanCtx<'_>,
    filters: &[ExprRef],
) -> Result<(), Error> {
    let used_index_count = ds.possible_access_paths.len();
    let base_candidates: Vec<AccessPath> = ds.possible_access_paths[..used_index_count]
        .iter()
        .map(AccessPath::clone_path)
        .collect();
    let push_down_ctx = ctx.push_down_ctx()?;
    for (k, cond) in filters.iter().enumerate() {
        let Expr::ScalarFunction(sf) = cond.as_ref() else {
            continue;
        };
        if sf.func_name.l != ast::LogicOr {
            continue;
        }
        let mut should_keep_current_filter = false;
        let mut partial_alternative_paths: Vec<Vec<AccessPath>> =
            Vec::with_capacity(used_index_count);
        let dnf_items = flatten_dnf_conditions(sf);
        for item in &dnf_items {
            let cnf_items = split_cnf_items(item);
            let mut pushed_down_cnf_items = Vec::with_capacity(cnf_items.len());
            for cnf_item in &cnf_items {
                if can_exprs_push_down(&push_down_ctx, std::slice::from_ref(cnf_item), kv::TiKV) {
                    pushed_down_cnf_items.push(Arc::clone(cnf_item));
                } else {
                    should_keep_current_filter = true;
                }
            }
            let item_paths =
                access_paths_for_conds(ds, ctx, &pushed_down_cnf_items, &base_candidates);
            if item_paths.is_empty() {
                partial_alternative_paths.clear();
                break;
            }
            partial_alternative_paths.push(item_paths);
        }
        if partial_alternative_paths.len() <= 1 {
            continue;
        }
        let mut index_map: HashSet<i64> = HashSet::with_capacity(1);
        let mut access_conds: Vec<ExprRef> = Vec::with_capacity(partial_alternative_paths.len());
        for one_alternative_set in &partial_alternative_paths {
            for one_alternative_path in one_alternative_set {
                if one_alternative_path.is_table_path() {
                    index_map.insert(-1);
                } else if let Some(idx) = &one_alternative_path.index {
                    index_map.insert(idx.id);
                }
            }
            let best_path = build_index_merge_partial_path(
                one_alternative_set
                    .iter()
                    .map(AccessPath::clone_path)
                    .collect(),
            )
            .expect("non-empty alternative set");
            let mut index_conds_for_p = best_path.access_conds;
            index_conds_for_p.extend(best_path.index_filters);
            if !index_conds_for_p.is_empty()
                && let Some(composed) = compose_cnf_condition(&*ctx.expr_ctx, &index_conds_for_p)
            {
                access_conds.push(composed);
            }
        }
        if index_map.len() == 1 {
            continue;
        }
        let access_dnf = compose_dnf_condition(&*ctx.expr_ctx, &access_conds);
        let sel = if let (Some(access_dnf), Some(table_stats)) =
            (access_dnf, ds.table_stats.as_ref())
        {
            match table_stats.hist_coll.as_deref() {
                Some(hist_coll) => match selectivity(ctx, hist_coll, &[access_dnf], &[]) {
                    Ok((s, _)) => s,
                    Err(err) if tidb_base::blocked::blocked_by(&err).is_some() => return Err(err),
                    Err(err) => {
                        tidb_base::log_debug!(
                            "something wrong happened, use the default selectivity",
                            "error" => &err
                        );
                        SelectionFactor
                    }
                },
                None => SelectionFactor,
            }
        } else {
            SelectionFactor
        };

        let mut possible_path = build_index_merge_or_path(
            filters,
            partial_alternative_paths,
            k,
            should_keep_current_filter,
        );
        let row_count = ds.table_stats.as_ref().map_or(0.0, |s| s.row_count);
        possible_path.count_after_access = sel * row_count;
        ds.possible_access_paths.push(possible_path);
    }
    generate_index_merge_or_paths_with_top_level_filters(ds, ctx, filters, &base_candidates)?;
    Ok(())
}

// go: generateIndexMergeOrPathsWithTopLevelFilters L1 [M-PLAN, M-CTX]
fn generate_index_merge_or_paths_with_top_level_filters(
    ds: &mut DataSource,
    ctx: &mut PlanCtx<'_>,
    filters: &[ExprRef],
    candidate_paths: &[AccessPath],
) -> Result<(), Error> {
    let normal_candidate_paths: Vec<AccessPath> = candidate_paths
        .iter()
        .filter(|path| !is_mv_index_path(path))
        .map(AccessPath::clone_path)
        .collect();
    if normal_candidate_paths.len() <= 1 {
        return Ok(());
    }

    for (current, filter) in filters.iter().enumerate() {
        let Expr::ScalarFunction(sf) = filter.as_ref() else {
            continue;
        };
        if sf.func_name.l != ast::LogicOr {
            continue;
        }
        let dnf_items = split_dnf_items(filter);
        if normal_or_index_merge_directly_usable(ds, ctx, &dnf_items, &normal_candidate_paths)? {
            continue;
        }
        let unfinished_path = generate_unfinished_index_merge_path_from_or_list(
            ds,
            ctx,
            &dnf_items,
            &normal_candidate_paths,
        )?;
        let finished_path = handle_top_level_and_list_and_gen_finished_path(
            ds,
            ctx,
            filters,
            current,
            &normal_candidate_paths,
            unfinished_path,
        )?;
        if let Some(finished) = finished_path
            && index_merge_uses_multiple_access_paths(&finished)
        {
            ds.possible_access_paths.push(finished);
        }
    }
    Ok(())
}

// go: normalORIndexMergeDirectlyUsable L1 [M-PLAN, M-CTX]
fn normal_or_index_merge_directly_usable(
    ds: &mut DataSource,
    ctx: &mut PlanCtx<'_>,
    dnf_items: &[ExprRef],
    candidate_paths: &[AccessPath],
) -> Result<bool, Error> {
    if dnf_items.len() <= 1 {
        return Ok(false);
    }
    let push_down_ctx = ctx.push_down_ctx()?;
    let mut index_map: HashSet<i64> = HashSet::new();
    for item in dnf_items {
        let cnf_items = split_cnf_items(item);
        let mut pushed_down_cnf_items = Vec::with_capacity(cnf_items.len());
        for cnf_item in &cnf_items {
            if can_exprs_push_down(&push_down_ctx, std::slice::from_ref(cnf_item), kv::TiKV) {
                pushed_down_cnf_items.push(Arc::clone(cnf_item));
            }
        }
        let item_paths = access_paths_for_conds(ds, ctx, &pushed_down_cnf_items, candidate_paths);
        if item_paths.is_empty() {
            return Ok(false);
        }
        for path in &item_paths {
            if path.is_table_path() {
                index_map.insert(-1);
            } else if let Some(idx) = &path.index {
                index_map.insert(idx.id);
            }
        }
    }
    Ok(index_map.len() > 1)
}

// go: indexMergeUsesMultipleAccessPaths L1
fn index_merge_uses_multiple_access_paths(path: &AccessPath) -> bool {
    let mut index_map: HashSet<i64> = HashSet::new();
    for partial_path in &path.partial_index_paths {
        if partial_path.is_table_path() {
            index_map.insert(-1);
        } else if let Some(idx) = &partial_path.index {
            index_map.insert(idx.id);
        }
    }
    index_map.len() > 1
}

/// isInIndexMergeHints returns true if the input index name is not excluded by the IndexMerge hints.
// go: isInIndexMergeHints L1
pub(crate) fn is_in_index_merge_hints(ds: &DataSource, name: &str) -> bool {
    if ds.index_merge_hints.is_empty() {
        return true;
    }
    for hint in &ds.index_merge_hints {
        let Some(ih) = hint.index_hint.as_deref() else {
            return true;
        };
        if ih.index_names.is_empty() {
            return true;
        }
        for hint_name in &ih.index_names {
            if name.eq_ignore_ascii_case(&hint_name.o) {
                return true;
            }
        }
    }
    false
}

/// indexMergeHintsHasSpecifiedIdx returns true if there's IndexMerge hint with specified index names.
// go: indexMergeHintsHasSpecifiedIdx L1
fn index_merge_hints_has_specified_idx(ds: &DataSource) -> bool {
    for hint in &ds.index_merge_hints {
        if hint
            .index_hint
            .as_deref()
            .is_some_and(|ih| !ih.index_names.is_empty())
        {
            return true;
        }
    }
    false
}

/// isSpecifiedInIndexMergeHints returns true if the input index name is specified in the IndexMerge hint.
// go: isSpecifiedInIndexMergeHints L1
fn is_specified_in_index_merge_hints(ds: &DataSource, name: &str) -> bool {
    for hint in &ds.index_merge_hints {
        let Some(ih) = hint.index_hint.as_deref() else {
            continue;
        };
        if ih.index_names.is_empty() {
            continue;
        }
        for hint_name in &ih.index_names {
            if name.eq_ignore_ascii_case(&hint_name.o) {
                return true;
            }
        }
    }
    false
}

/// accessPathsForConds generates all possible index paths for conditions.
// go: accessPathsForConds L1 [M-PLAN, M-CTX]
fn access_paths_for_conds(
    ds: &mut DataSource,
    ctx: &mut PlanCtx<'_>,
    conditions: &[ExprRef],
    candidate_paths: &[AccessPath],
) -> Vec<AccessPath> {
    let mut results: Vec<AccessPath> = Vec::with_capacity(candidate_paths.len());
    for path in candidate_paths {
        let mut new_path = AccessPath::default();
        if path.is_table_path() {
            if !is_in_index_merge_hints(ds, "primary") {
                continue;
            }
            if ds.table_info.is_common_handle {
                new_path.is_common_handle_path = true;
                new_path.index = path.index.clone();
            } else {
                new_path.is_int_handle_path = true;
            }
            if let Err(err) = derive_table_path_stats(ds, ctx, &mut new_path, conditions, true) {
                tidb_base::log_debug!("can not derive statistics of a path", "error" => &err);
                continue;
            }
            let mut unsigned_int_handle = false;
            if new_path.is_int_handle_path
                && ds.table_info.pk_is_handle
                && let Some(pk_col_info) = ds.table_info.get_pk_col_info()
            {
                unsigned_int_handle = has_unsigned_flag(pk_col_info.field_type.get_flag());
            }
            if has_full_range(&new_path.ranges, unsigned_int_handle) {
                continue;
            }
            if new_path.ranges.is_empty()
                || new_path.only_point_range(&ctx.vars.stmt_ctx().type_ctx())
            {
                results.clear();
                results.push(new_path);
                break;
            }
        } else {
            new_path.index = path.index.clone();
            let idx_name_l = new_path
                .index
                .as_ref()
                .map(|i| i.name.l.as_str())
                .unwrap_or("");
            if !is_in_index_merge_hints(ds, idx_name_l) {
                continue;
            }
            if let Err(err) = fill_index_path(ds, ctx, &mut new_path, conditions) {
                tidb_base::log_debug!("can not derive statistics of a path", "error" => &err);
                continue;
            }
            if let Err(err) = derive_index_path_stats(ds, ctx, &mut new_path, true) {
                tidb_base::log_debug!("can not derive statistics of a path", "error" => &err);
                continue;
            }
            if has_full_range(&new_path.ranges, false) {
                continue;
            }
            let is_unique = new_path.index.as_ref().is_some_and(|i| i.unique);
            if new_path.ranges.is_empty()
                || (new_path.only_point_range(&ctx.vars.stmt_ctx().type_ctx()) && is_unique)
            {
                results.clear();
                results.push(new_path);
                break;
            }
        }
        results.push(new_path);
    }
    results
}

/// buildIndexMergePartialPath chooses the best index path from all possible paths.
// go: buildIndexMergePartialPath L1
pub(crate) fn build_index_merge_partial_path(
    mut index_access_paths: Vec<AccessPath>,
) -> Option<AccessPath> {
    if index_access_paths.is_empty() {
        return None;
    }
    if index_access_paths.len() == 1 {
        return index_access_paths.pop();
    }
    let mut min_est_row_index = 0usize;
    let mut min_est_row = f64::MAX;
    for (i, path) in index_access_paths.iter().enumerate() {
        let mut rc = path.count_after_access;
        if !path.index_filters.is_empty() {
            rc = path.count_after_index;
        }
        if rc < min_est_row {
            min_est_row_index = i;
            min_est_row = rc;
        }
    }
    Some(index_access_paths.swap_remove(min_est_row_index))
}

/// buildIndexMergeOrPath generates one possible IndexMergePath.
// go: buildIndexMergeOrPath L1
fn build_index_merge_or_path(
    filters: &[ExprRef],
    partial_alternative_paths: Vec<Vec<AccessPath>>,
    current: usize,
    should_keep_current_filter: bool,
) -> AccessPath {
    let mut table_filters = Vec::with_capacity(filters.len().saturating_sub(1));
    table_filters.extend(filters[..current].iter().cloned());
    table_filters.extend(filters[current + 1..].iter().cloned());
    AccessPath {
        partial_alternative_index_paths: partial_alternative_paths,
        table_filters,
        keep_index_merge_or_source_filter: should_keep_current_filter,
        index_merge_or_source_filter: Some(Arc::clone(&filters[current])),
        ..Default::default()
    }
}

#[allow(dead_code)]
// go: generateNormalIndexPartialPath4And L1 [M-PLAN, M-CTX]
fn generate_normal_index_partial_path4_and(
    ds: &DataSource,
    ctx: &PlanCtx<'_>,
    normal_path_cnt: usize,
    used_access_map: Option<&mut HashMap<Vec<u8>, ExprRef>>,
) -> Result<Option<Vec<AccessPath>>, Error> {
    Ok(
        generate_index_merge_and_paths(ds, ctx, normal_path_cnt, used_access_map)?
            .map(|res| res.partial_index_paths),
    )
}

/// generateIndexMergeAndPaths generates IndexMerge paths for `AND` (intersection type IndexMerge).
// go: generateIndexMergeAndPaths L1 [M-PLAN, M-CTX]
fn generate_index_merge_and_paths(
    ds: &DataSource,
    ctx: &PlanCtx<'_>,
    normal_path_cnt: usize,
    mut used_access_map: Option<&mut HashMap<Vec<u8>, ExprRef>>,
) -> Result<Option<AccessPath>, Error> {
    if !index_merge_hints_has_specified_idx(ds) {
        return Ok(None);
    }
    let composed_with_mv_index = used_access_map.as_ref().is_some_and(|m| !m.is_empty());

    // 1. Collect partial paths from normal paths.
    let mut partial_paths: Vec<AccessPath> = Vec::new();
    for i in 0..normal_path_cnt {
        let original_path = &ds.possible_access_paths[i];
        if original_path.is_table_path() {
            continue;
        }
        let Some(idx) = original_path.index.as_ref() else {
            continue;
        };
        if idx.mv_index {
            continue;
        }
        if !is_specified_in_index_merge_hints(ds, &idx.name.l) {
            continue;
        }
        if has_full_range(&original_path.ranges, false) {
            continue;
        }
        if composed_with_mv_index && let Some(map) = used_access_map.as_deref_mut() {
            let mut contain_relation = true;
            for access in &original_path.access_conds {
                if !map.contains_key(access.hash_code()) {
                    contain_relation = false;
                    break;
                }
            }
            if contain_relation {
                continue;
            }
            for access in &original_path.access_conds {
                map.entry(access.hash_code().to_vec())
                    .or_insert_with(|| Arc::clone(access));
            }
        }
        partial_paths.push(original_path.clone_path());
    }
    if partial_paths.is_empty() {
        return Ok(None);
    }
    if partial_paths.len() == 1 && !composed_with_mv_index {
        return Ok(None);
    }

    // 2. Collect filters that can't be covered by the partial paths and deduplicate them.
    let mut final_filters: Vec<ExprRef> = Vec::new();
    let mut partial_filters: Vec<ExprRef> = Vec::with_capacity(partial_paths.len());
    let mut hash_code_set: HashSet<Vec<u8>> = HashSet::new();
    let push_down_ctx = ctx.push_down_ctx()?;
    for path in &mut partial_paths {
        let mut covered_conds: Vec<ExprRef> =
            Vec::with_capacity(path.access_conds.len() + path.index_filters.len());
        let mut not_covered_conds: Vec<ExprRef> =
            Vec::with_capacity(path.index_filters.len() + path.table_filters.len());
        covered_conds.extend(path.access_conds.iter().cloned());
        let mut kept_index_filters = Vec::with_capacity(path.index_filters.len());
        for cond in path.index_filters.drain(..) {
            if !can_exprs_push_down(&push_down_ctx, std::slice::from_ref(&cond), kv::TiKV) {
                not_covered_conds.push(cond);
            } else {
                covered_conds.push(Arc::clone(&cond));
                kept_index_filters.push(cond);
            }
        }
        path.index_filters = kept_index_filters;
        not_covered_conds.extend(path.table_filters.iter().cloned());

        let not_covered_hash_code_set: HashSet<Vec<u8>> = not_covered_conds
            .iter()
            .map(|c| c.hash_code().to_vec())
            .collect();
        for cond in &covered_conds {
            let hc = cond.hash_code();
            if !not_covered_hash_code_set.contains(hc) {
                hash_code_set.insert(hc.to_vec());
            }
        }

        final_filters.extend(not_covered_conds);
        partial_filters.extend(covered_conds);
    }

    let mut deduped_final_filters: Vec<ExprRef> = Vec::with_capacity(final_filters.len());
    for cond in final_filters {
        let hc = cond.hash_code().to_vec();
        if hash_code_set.insert(hc) {
            deduped_final_filters.push(cond);
        }
    }

    if maybe_over_optimized4_plan_cache(&*ctx.expr_ctx, &partial_filters) {
        deduped_final_filters.extend(partial_filters.iter().cloned());
    }

    // 3. Estimate the row count after partial paths.
    let sel = match ds
        .table_stats
        .as_ref()
        .and_then(|ts| ts.hist_coll.as_deref())
    {
        Some(hist_coll) => match selectivity(ctx, hist_coll, &partial_filters, &[]) {
            Ok((s, _)) => s,
            Err(err) if tidb_base::blocked::blocked_by(&err).is_some() => return Err(err),
            Err(err) => {
                tidb_base::log_debug!(
                    "something wrong happened, use the default selectivity",
                    "error" => &err
                );
                SelectionFactor
            }
        },
        None => SelectionFactor,
    };

    let row_count = ds.table_stats.as_ref().map_or(0.0, |s| s.row_count);
    Ok(Some(AccessPath {
        partial_index_paths: partial_paths,
        index_merge_is_intersection: true,
        table_filters: deduped_final_filters,
        count_after_access: sel * row_count,
        ..Default::default()
    }))
}

// go: generateIndexMerge4NormalIndex L1 [M-PLAN, M-CTX]
fn generate_index_merge4_normal_index(
    ds: &mut DataSource,
    ctx: &mut PlanCtx<'_>,
    regular_path_count: usize,
    index_merge_conds: &[ExprRef],
) -> Result<String, Error> {
    let is_possible_idx_merge = !index_merge_conds.is_empty() && ds.possible_access_paths.len() > 1;
    if !is_possible_idx_merge {
        return Ok(
            "IndexMerge is inapplicable or disabled. No available filter or available index."
                .to_owned(),
        );
    }

    let mut need_consider_index_merge = true;
    if ds.index_merge_hints.is_empty() {
        let skip_range_scan_check = fixcontrol::get_bool_with_default(
            &ctx.vars.state.optimizer_fix_control,
            Fix52869,
            true,
        );
        if !skip_range_scan_check {
            for path in &ds.possible_access_paths[1..] {
                if !path.access_conds.is_empty() {
                    need_consider_index_merge = false;
                    break;
                }
            }
        }
        if need_consider_index_merge {
            let warnings = ctx.vars.stmt_ctx().get_warnings();
            let extra_warnings = ctx.vars.stmt_ctx().get_extra_warnings();
            let (_, remaining) =
                push_down_exprs(&ctx.push_down_ctx()?, index_merge_conds, kv::UnSpecified);
            ctx.vars.stmt_ctx().set_warnings(warnings);
            ctx.vars.stmt_ctx().set_extra_warnings(extra_warnings);
            if !remaining.is_empty() {
                need_consider_index_merge = false;
            }
        }
    }

    if !need_consider_index_merge {
        return Ok("IndexMerge is inapplicable or disabled. ".to_owned());
    }

    // 1. Generate possible IndexMerge paths for `OR`.
    generate_index_merge_or_paths(ds, ctx, index_merge_conds)?;
    // 2. Generate possible IndexMerge paths for `AND`.
    if let Some(index_merge_and_path) =
        generate_index_merge_and_paths(ds, ctx, regular_path_count, None)?
    {
        ds.possible_access_paths.push(index_merge_and_path);
    }
    Ok(String::new())
}

/// Predicate-level boundary for MVIndex paths (`D08.10` JSON functions not ported):
/// returns `Ok(())` when no MVIndex exists or when no JSON MVIndex predicate is present,
/// so normal queries on tables with MVIndex are never blocked.
// go: generateIndexMerge4MVIndex L2 (predicate-level D08.10 boundary for JSON MVIndex predicates)
fn generate_index_merge4_mv_index(
    ds: &DataSource,
    regular_path_count: usize,
    index_merge_conds: &[ExprRef],
) -> Result<(), Error> {
    let has_mv_index = ds.possible_access_paths[..regular_path_count]
        .iter()
        .any(|p| {
            is_mv_index_path(p) && is_in_index_merge_hints(ds, &p.index.as_ref().unwrap().name.l)
        });
    if !has_mv_index {
        return Ok(());
    }
    if index_merge_conds
        .iter()
        .any(expr_contains_mv_json_predicate)
    {
        return Err(blocked("D08.10", "MVIndex JSON predicate"));
    }
    Ok(())
}

/// Composed MV + normal index merge path generator (`D08.10` predicate-level boundary).
// go: generateIndexMerge4ComposedIndex L2 (predicate-level D08.10 boundary for JSON MVIndex predicates)
fn generate_index_merge4_composed_index(
    ds: &mut DataSource,
    ctx: &mut PlanCtx<'_>,
    normal_path_cnt: usize,
    index_merge_conds: &[ExprRef],
) -> Result<(), Error> {
    if index_merge_conds.is_empty() || ds.possible_access_paths.len() <= 1 {
        return Ok(());
    }
    let mut mv_index_path_cnt = 0usize;
    let mut candidate_access_paths: Vec<AccessPath> =
        Vec::with_capacity(ds.possible_access_paths.len());
    for idx in 0..normal_path_cnt {
        let p = &ds.possible_access_paths[idx];
        let allowed = if p.is_table_path() {
            is_in_index_merge_hints(ds, "primary")
        } else {
            p.index
                .as_ref()
                .is_some_and(|i| is_in_index_merge_hints(ds, &i.name.l))
        };
        if !allowed {
            continue;
        }
        if is_mv_index_path(p) {
            mv_index_path_cnt += 1;
        }
        candidate_access_paths.push(p.clone_path());
    }
    if mv_index_path_cnt == 0 {
        return Ok(());
    }
    if index_merge_conds
        .iter()
        .any(expr_contains_mv_json_predicate)
    {
        return Err(blocked("D08.10", "MVIndex JSON predicate"));
    }
    // Non-JSON predicates on tables with MVIndex cannot produce MV partial paths
    // (checkAccessFilter4IdxCol returns (false, unspecified) on virtual array cols),
    // so composed path generation is a no-op here.
    let _ = (ctx, candidate_access_paths);
    Ok(())
}

/// buildPartialPathUp4MVIndex builds these partial paths up to a complete index merge path.
// go: buildPartialPathUp4MVIndex L1
pub(crate) fn build_partial_path_up4_mv_index(
    partial_paths: Vec<AccessPath>,
    is_intersection: bool,
    remaining_filters: Vec<ExprRef>,
    hist_coll: &HistColl,
) -> AccessPath {
    let sel = calc_total_selectivity_for_mv_idx_path(hist_coll, &partial_paths, is_intersection);
    AccessPath {
        partial_index_paths: partial_paths,
        index_merge_access_mv_index: true,
        index_merge_is_intersection: is_intersection,
        table_filters: remaining_filters,
        count_after_access: (hist_coll.realtime_count as f64) * sel,
        ..Default::default()
    }
}

/// cleanAccessPathForMVIndexHint removes all other access path if there is a multi-valued index hint,
/// and this hint has a valid path.
// go: cleanAccessPathForMVIndexHint L1
fn clean_access_path_for_mv_index_hint(ds: &mut DataSource) {
    let mut forced_mv_index: HashSet<i64> = HashSet::with_capacity(ds.possible_access_paths.len());
    for p in &ds.possible_access_paths {
        if !is_mv_index_path(p) || !p.forced {
            continue;
        }
        if let Some(idx) = &p.index {
            forced_mv_index.insert(idx.id);
        }
    }
    if forced_mv_index.is_empty() {
        return;
    }
    let valid_mv_paths: Vec<AccessPath> = ds
        .possible_access_paths
        .iter()
        .filter(|p| index_merge_contain_specific_index(p, &forced_mv_index))
        .map(AccessPath::clone_path)
        .collect();
    if !valid_mv_paths.is_empty() {
        ds.possible_access_paths = valid_mv_paths;
    }
}

/// indexMergeContainSpecificIndex checks whether the index merge path contains at least one index in `index_set`.
// go: indexMergeContainSpecificIndex L1
fn index_merge_contain_specific_index(path: &AccessPath, index_set: &HashSet<i64>) -> bool {
    if path.partial_index_paths.is_empty() {
        return false;
    }
    for p in &path.partial_index_paths {
        if !p.partial_index_paths.is_empty() && index_merge_contain_specific_index(p, index_set) {
            return true;
        }
        if let Some(idx) = &p.index
            && index_set.contains(&idx.id)
        {
            return true;
        }
    }
    false
}

/// checkAccessFilter4IdxCol checks whether `filter` can be used as an accessFilter to access `idx_col`.
// go: checkAccessFilter4IdxCol L2 (JSON MVIndex virtual-column branch returns blocked-by:D08.10)
pub(crate) fn check_access_filter4_idx_col(
    ctx: &PlanCtx<'_>,
    filter: &ExprRef,
    idx_col: &Column,
) -> Result<(bool, i32), Error> {
    let Expr::ScalarFunction(sf) = filter.as_ref() else {
        return Ok((false, UNSPECIFIED_FILTER_TP));
    };
    if idx_col.virtual_expr.is_some() {
        if matches!(
            sf.func_name.l.as_str(),
            ast::JSONMemberOf | ast::JSONContains | ast::JSONOverlaps
        ) {
            // glue: blocked-by:D08.10 (MVIndex JSON predicates in checkAccessFilter4IdxCol)
            return Err(blocked("D08.10", "MVIndex JSON predicate"));
        }
        return Ok((false, UNSPECIFIED_FILTER_TP));
    }

    let eval_ctx = ctx.eval_ctx();
    let idx_col_expr = Expr::Column(idx_col.clone());
    if sf.func_name.l == ast::In {
        let args = sf.get_args();
        if args.len() < 2 {
            return Ok((false, UNSPECIFIED_FILTER_TP));
        }
        let Expr::Column(_) = args[0].as_ref() else {
            return Ok((false, UNSPECIFIED_FILTER_TP));
        };
        if !args[0].equal(&*eval_ctx, &idx_col_expr) {
            return Ok((false, UNSPECIFIED_FILTER_TP));
        }
        for arg in &args[1..] {
            if !matches!(arg.as_ref(), Expr::Constant(_)) {
                return Ok((false, UNSPECIFIED_FILTER_TP));
            }
        }
        return Ok((true, EQ_OR_IN_ON_NON_MV_COL_TP));
    }
    if sf.func_name.l != ast::EQ {
        return Ok((false, UNSPECIFIED_FILTER_TP));
    }
    let args = sf.get_args();
    if args.len() < 2 {
        return Ok((false, UNSPECIFIED_FILTER_TP));
    }
    let arg_col = if matches!(args[0].as_ref(), Expr::Column(_))
        && matches!(args[1].as_ref(), Expr::Constant(_))
    {
        Some(&args[0])
    } else if matches!(args[1].as_ref(), Expr::Column(_))
        && matches!(args[0].as_ref(), Expr::Constant(_))
    {
        Some(&args[1])
    } else {
        None
    };
    let Some(arg_col) = arg_col else {
        return Ok((false, UNSPECIFIED_FILTER_TP));
    };
    if arg_col.equal(&*eval_ctx, &idx_col_expr) {
        return Ok((true, EQ_OR_IN_ON_NON_MV_COL_TP));
    }
    Ok((false, UNSPECIFIED_FILTER_TP))
}
