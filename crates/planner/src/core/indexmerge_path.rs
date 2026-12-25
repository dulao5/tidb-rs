//! go-file: pkg/planner/core/indexmerge_path.go
//!
//! IndexMerge path generation (normal-index OR Union / AND Intersection / OR-in-AND fallback,
//! multi-valued index DNF/CNF/composed paths), hint matching, and shared helpers (block `D10.7`).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::kv;
use tidb_base::mysql::{TypeTiny, has_unsigned_flag};
use tidb_chunk::Row;
use tidb_expr_pushdown::infer_pushdown::{can_exprs_push_down, push_down_exprs};
use tidb_expression::ast_funcs as ast;
use tidb_expression::builtin_cast::convert_json2_tp;
use tidb_expression::constant::Constant;
use tidb_expression::constant_fold::maybe_over_optimized4_plan_cache;
use tidb_expression::expression::{
    compose_cnf_condition, compose_dnf_condition, flatten_dnf_conditions, split_cnf_items,
    split_dnf_items,
};
use tidb_expression::scalar_function::new_function;
use tidb_expression::util::{is_immutable_func, push_down_not};
use tidb_expression::{Column, EvalState, Expr, ExprRef};
use tidb_model::{IndexInfo, TempTableLocal};
use tidb_parser::types::{ETJson, FieldType, UnspecifiedLength};
use tidb_sessionctx::exprctx::BuildContext;
use tidb_sessionctx::ranger::types::{full_range, has_full_range};
use tidb_statistics::HistColl;
use tidb_types::datum::{
    new_duration_datum, new_float64_datum, new_int_datum, new_string_datum, new_time_datum,
    new_uint_datum,
};
use tidb_types::field_type::new_field_type;
use tidb_types::json::{BinaryJSON, JSONTypeCodeArray, JSONValue};

pub use tidb_statistics::table::prepare_idx_cols_and_unwrap_array_type;

use crate::cardinality::selectivity::{calc_total_selectivity_for_mv_idx_path, selectivity};
use crate::core::cost::SelectionFactor;
use crate::core::find_best_task::split_index_filter_conditions;
use crate::core::indexmerge_unfinished_path::{
    generate_unfinished_index_merge_path_from_or_list,
    handle_top_level_and_list_and_gen_finished_path,
};
use crate::core::stats::{
    derive_index_path_stats, derive_table_path_stats, detach_cond_and_build_range_for_path,
    fill_index_path,
};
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
pub(crate) const MULTI_VALUES_AND_ON_MV_COL_TP: i32 = 3;
pub(crate) const SINGLE_VALUE_ON_MV_COL_TP: i32 = 4;

/// generateIndexMergePath generates IndexMerge AccessPaths on this DataSource.
// go: generateIndexMergePath L1 [M-PLAN, M-CTX]
pub(crate) fn generate_index_merge_path(
    ds: &mut DataSource,
    ctx: &mut PlanCtx<'_>,
) -> Result<(), Error> {
    let _trace_guard = if ctx.vars.stmt_ctx().enable_optimizer_debug_trace {
        Some(tidb_sessionctx::debugtrace::enter_context_common(
            ctx.vars.stmt_ctx(),
            "github.com/pingcap/tidb/pkg/planner/core.generateIndexMergePath",
        ))
    } else {
        None
    };
    let mut warning_msg = String::new();
    let emit_hint_warning = |ds: &mut DataSource, ctx: &PlanCtx<'_>, msg: &str| {
        if !ds.index_merge_hints.is_empty() && !msg.is_empty() {
            ds.index_merge_hints.clear();
            ctx.vars
                .stmt_ctx()
                .append_warning(tidb_base::errors::new_no_stack_error(msg.to_owned()));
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
    if let Err(err) =
        generate_index_merge4_mv_index(ds, ctx, regular_path_count, &index_merge_conds)
    {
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

type AccessCondMap = HashMap<Vec<u8>, ExprRef>;

/// generateMVIndexMergePartialPaths4And tries to find mv index merge partial paths from a
/// collection of CNF conditions.
// go: generateMVIndexMergePartialPaths4And L1 [M-PLAN, M-CTX]
fn generate_mv_index_merge_partial_paths4_and(
    ds: &DataSource,
    ctx: &PlanCtx<'_>,
    normal_path_cnt: usize,
    index_merge_conds: &[ExprRef],
    hist_coll: &HistColl,
) -> Result<(Vec<AccessPath>, AccessCondMap), Error> {
    // step1: collect all mv index paths
    let mut possible_mv_index_paths: Vec<&AccessPath> =
        Vec::with_capacity(ds.possible_access_paths.len());
    for idx in 0..normal_path_cnt {
        let p = &ds.possible_access_paths[idx];
        if !is_mv_index_path(p) {
            continue;
        }
        let Some(index) = p.index.as_ref() else {
            continue;
        };
        if !is_in_index_merge_hints(ds, &index.name.l) {
            continue;
        }
        possible_mv_index_paths.push(p);
    }

    // step2: mapping index merge conditions into possible mv index path
    let mut mv_and_partial_path: Vec<AccessPath> =
        Vec::with_capacity(possible_mv_index_paths.len());
    let mut used_access_conds_map: HashMap<Vec<u8>, ExprRef> =
        HashMap::with_capacity(index_merge_conds.len());

    struct Record {
        origin_offset: usize,
        paths: Vec<AccessPath>,
        count_after_access: f64,
    }
    // mm de-duplicates partial paths derived from the **same** accessFilters.
    let mut mm: HashMap<Vec<u8>, Record> = HashMap::new();

    for (idx, mv_path) in possible_mv_index_paths.iter().enumerate() {
        let Some(mv_index) = mv_path.index.as_ref() else {
            continue;
        };
        let (idx_cols, ok) = prepare_idx_cols_and_unwrap_array_type(
            &ds.table_info,
            mv_index,
            &ds.tbl_cols_by_id,
            true,
        );
        if !ok {
            continue;
        }
        let (mut access_filters, _, mv_col_offset, mv_filter_mutations) =
            collect_filters4_mv_index_mutations(ctx, index_merge_conds, &idx_cols);
        if access_filters.is_empty() {
            continue;
        }

        // Record all hashcodes before access_filters is mutated.
        let mut all_hash_codes: Vec<Vec<u8>> = Vec::with_capacity(
            (access_filters.len() + mv_filter_mutations.len()).saturating_sub(1),
        );
        for access_f in &access_filters {
            all_hash_codes.push(access_f.hash_code().to_vec());
        }
        for mv_f in mv_filter_mutations.iter().skip(1) {
            all_hash_codes.push(mv_f.hash_code().to_vec());
        }

        // Build index merge partial paths for every mutation combination of access filters.
        let mut partial_paths4_this_mv_index: Vec<AccessPath> = Vec::new();
        for mv_filter_mu in &mv_filter_mutations {
            access_filters[mv_col_offset as usize] = Arc::clone(mv_filter_mu);
            let res =
                build_partial_paths4_mv_index(ctx, &access_filters, &idx_cols, mv_index, hist_coll);
            let Some((partial_paths, is_intersection)) = (match res {
                Ok(v) => v,
                Err(err) => {
                    tidb_base::log_debug!(
                        "build index merge partial mv index paths failed",
                        "error" => &err
                    );
                    return Err(err);
                }
            }) else {
                continue;
            };
            if partial_paths.len() == 1 || is_intersection {
                for access_f in &access_filters {
                    used_access_conds_map
                        .insert(access_f.hash_code().to_vec(), Arc::clone(access_f));
                }
                partial_paths4_this_mv_index.extend(partial_paths);
            }
        }

        all_hash_codes.sort();
        let all_hash_codes_key: Vec<u8> = all_hash_codes.concat();
        let count_after_access = (hist_coll.realtime_count as f64)
            * calc_total_selectivity_for_mv_idx_path(
                hist_coll,
                &partial_paths4_this_mv_index,
                true,
            );
        match mm.get(&all_hash_codes_key) {
            None => {
                mm.insert(
                    all_hash_codes_key,
                    Record {
                        origin_offset: idx,
                        paths: partial_paths4_this_mv_index,
                        count_after_access,
                    },
                );
            }
            Some(rec) if rec.count_after_access > count_after_access => {
                mm.insert(
                    all_hash_codes_key,
                    Record {
                        origin_offset: idx,
                        paths: partial_paths4_this_mv_index,
                        count_after_access,
                    },
                );
            }
            Some(_) => {}
        }
    }

    let mut records_collection: Vec<Record> = mm.into_values().collect();
    records_collection.sort_by_key(|r| r.origin_offset);
    for one in records_collection {
        mv_and_partial_path.extend(one.paths);
    }
    Ok((mv_and_partial_path, used_access_conds_map))
}

/// generateIndexMergeOnDNF4MVIndex generates IndexMerge paths for MVIndex upon DNF filters.
// go: generateIndexMergeOnDNF4MVIndex L1 [M-PLAN, M-CTX]
fn generate_index_merge_on_dnf4_mv_index(
    ds: &mut DataSource,
    ctx: &mut PlanCtx<'_>,
    normal_path_cnt: usize,
    filters: &[ExprRef],
) -> Result<Vec<AccessPath>, Error> {
    let mut mv_index_paths: Vec<AccessPath> = Vec::new();
    for idx in 0..normal_path_cnt {
        if !is_mv_index_path(&ds.possible_access_paths[idx]) {
            continue;
        }
        let idx_name_l = ds.possible_access_paths[idx]
            .index
            .as_ref()
            .unwrap()
            .name
            .l
            .clone();
        if !is_in_index_merge_hints(ds, &idx_name_l) {
            continue;
        }
        let candidate = vec![ds.possible_access_paths[idx].clone_path()];
        for (current, filter) in filters.iter().enumerate() {
            let Expr::ScalarFunction(sf) = filter.as_ref() else {
                continue;
            };
            if sf.func_name.l != ast::LogicOr {
                continue;
            }
            let dnf_filters = split_dnf_items(filter);
            let unfinished = generate_unfinished_index_merge_path_from_or_list(
                ds,
                ctx,
                &dnf_filters,
                &candidate,
            )?;
            if let Some(finished) = handle_top_level_and_list_and_gen_finished_path(
                ds, ctx, filters, current, &candidate, unfinished,
            )? {
                mv_index_paths.push(finished);
            }
        }
    }
    Ok(mv_index_paths)
}

/// generateIndexMerge4ComposedIndex generates index path composed of multi indexes including
/// multivalued index from (`json_member_of` / `json_overlaps` / `json_contains`) and
/// single-valued index from normal indexes.
// go: generateIndexMerge4ComposedIndex L1 [M-PLAN, M-CTX]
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

    for (current, filter) in index_merge_conds.iter().enumerate() {
        // DNF path.
        let Expr::ScalarFunction(sf) = filter.as_ref() else {
            continue;
        };
        if sf.func_name.l != ast::LogicOr {
            continue;
        }
        let dnf_filters = split_dnf_items(filter);
        let unfinished = generate_unfinished_index_merge_path_from_or_list(
            ds,
            ctx,
            &dnf_filters,
            &candidate_access_paths,
        )?;
        let Some(finished) = handle_top_level_and_list_and_gen_finished_path(
            ds,
            ctx,
            index_merge_conds,
            current,
            &candidate_access_paths,
            unfinished,
        )?
        else {
            return Ok(());
        };

        let mut mv_index_partial_path_cnt = 0usize;
        let mut normal_index_partial_path_cnt = 0usize;
        for path in &finished.partial_index_paths {
            if is_mv_index_path(path) {
                mv_index_partial_path_cnt += 1;
            } else {
                normal_index_partial_path_cnt += 1;
            }
        }
        if mv_index_partial_path_cnt == 0
            || (mv_index_partial_path_cnt == 1 && normal_index_partial_path_cnt == 0)
        {
            return Ok(());
        }
        ds.possible_access_paths.push(finished);
        return Ok(());
    }

    // CNF path.
    let Some(hist_coll) = ds
        .table_stats
        .as_ref()
        .and_then(|s| s.hist_coll.as_ref())
        .map(Arc::clone)
    else {
        return Ok(());
    };
    let (mv_index_partial_paths, mut used_access_map) = generate_mv_index_merge_partial_paths4_and(
        ds,
        ctx,
        normal_path_cnt,
        index_merge_conds,
        &hist_coll,
    )?;
    if mv_index_partial_paths.is_empty() {
        return Ok(());
    }
    let normal_index_partial_paths = generate_normal_index_partial_path4_and(
        ds,
        ctx,
        normal_path_cnt,
        Some(&mut used_access_map),
    )?
    .unwrap_or_default();
    let composed = mv_index_partial_paths.len() > 1
        || (mv_index_partial_paths.len() == 1 && !normal_index_partial_paths.is_empty());
    if !composed {
        return Ok(());
    }

    let mut combined_partial_paths = normal_index_partial_paths;
    combined_partial_paths.extend(mv_index_partial_paths);
    if combined_partial_paths.is_empty() {
        return Ok(());
    }

    let mut remained_cnfs: Vec<ExprRef> = Vec::new();
    for cnf_item in index_merge_conds {
        if !used_access_map.contains_key(cnf_item.hash_code()) {
            remained_cnfs.push(Arc::clone(cnf_item));
        }
    }

    let mut cond_in_idx_filter: HashSet<Vec<u8>> = HashSet::with_capacity(remained_cnfs.len());
    for path in &mut combined_partial_paths {
        let (idx_filters, _) = split_index_filter_conditions(
            ds,
            ctx,
            &remained_cnfs,
            &path.full_idx_cols,
            &path.full_idx_col_lens,
        );
        for idx_filter in &idx_filters {
            cond_in_idx_filter.insert(idx_filter.hash_code().to_vec());
        }
        path.index_filters.extend(idx_filters);
    }

    let mut table_filters: Vec<ExprRef> = Vec::new();
    for cnf_item in &remained_cnfs {
        if !cond_in_idx_filter.contains(cnf_item.hash_code()) {
            table_filters.push(Arc::clone(cnf_item));
        }
    }

    let mvp =
        build_partial_path_up4_mv_index(combined_partial_paths, true, table_filters, &hist_coll);
    ds.possible_access_paths.push(mvp);
    Ok(())
}

/// generateIndexMerge4MVIndex generates paths for (`json_member_of` / `json_overlaps` /
/// `json_contains`) on multi-valued index.
// go: generateIndexMerge4MVIndex L1 [M-PLAN, M-CTX]
fn generate_index_merge4_mv_index(
    ds: &mut DataSource,
    ctx: &mut PlanCtx<'_>,
    normal_path_cnt: usize,
    filters: &[ExprRef],
) -> Result<(), Error> {
    let dnf_mv_index_paths =
        generate_index_merge_on_dnf4_mv_index(ds, ctx, normal_path_cnt, filters)?;
    ds.possible_access_paths.extend(dnf_mv_index_paths);

    let Some(hist_coll) = ds
        .table_stats
        .as_ref()
        .and_then(|s| s.hist_coll.as_ref())
        .map(Arc::clone)
    else {
        return Ok(());
    };

    for idx in 0..normal_path_cnt {
        if !is_mv_index_path(&ds.possible_access_paths[idx]) {
            continue;
        }
        let mv_index = Arc::clone(ds.possible_access_paths[idx].index.as_ref().unwrap());
        if !is_in_index_merge_hints(ds, &mv_index.name.l) {
            continue;
        }
        let (idx_cols, ok) = prepare_idx_cols_and_unwrap_array_type(
            &ds.table_info,
            &mv_index,
            &ds.tbl_cols_by_id,
            true,
        );
        if !ok {
            continue;
        }
        let (access_filters, remaining_filters, _) =
            collect_filters4_mv_index(ctx, filters, &idx_cols);
        if access_filters.is_empty() {
            continue;
        }
        let Some((mut partial_paths, is_intersection)) =
            build_partial_paths4_mv_index(ctx, &access_filters, &idx_cols, &mv_index, &hist_coll)?
        else {
            continue;
        };

        let (idx_filters, table_filters) = split_index_filter_conditions(
            ds,
            ctx,
            &remaining_filters,
            &partial_paths[0].full_idx_cols,
            &partial_paths[0].full_idx_col_lens,
        );
        for path in &mut partial_paths {
            path.index_filters.extend(idx_filters.iter().cloned());
        }
        ds.possible_access_paths
            .push(build_partial_path_up4_mv_index(
                partial_paths,
                is_intersection,
                table_filters,
                &hist_coll,
            ));
    }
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

/// buildPartialPaths4MVIndex builds partial paths by using these accessFilters upon this MVIndex.
/// Returns `Ok(None)` when Go returns `(nil, false, false, nil)`.
// go: buildPartialPaths4MVIndex L1 [M-CTX]
pub(crate) fn build_partial_paths4_mv_index(
    ctx: &PlanCtx<'_>,
    access_filters: &[ExprRef],
    idx_cols: &[Arc<Column>],
    mv_index: &Arc<IndexInfo>,
    hist_coll: &HistColl,
) -> Result<Option<(Vec<AccessPath>, bool)>, Error> {
    let eval_ctx = ctx.eval_ctx();

    let vir_col_id = idx_cols.iter().position(|c| {
        c.virtual_expr
            .as_ref()
            .is_some_and(|ve| ve.get_type(&*eval_ctx).is_array())
    });
    let Some(vir_col_id) = vir_col_id else {
        return Ok(None);
    };
    if access_filters.len() <= vir_col_id {
        return Ok(None);
    }

    let vir_col = &idx_cols[vir_col_id];
    let json_type = vir_col.get_type().array_type();
    let Some(target_json_path) = vir_col.virtual_expr.as_ref().and_then(unwrap_json_cast) else {
        return Ok(None);
    };

    let Expr::ScalarFunction(sf) = access_filters[vir_col_id].as_ref() else {
        return Ok(None);
    };
    let mut is_intersection = false;
    let vir_col_vals: Vec<ExprRef> = match sf.func_name.l.as_str() {
        ast::JSONMemberOf => {
            let Some(v) = unwrap_json_cast(&sf.get_args()[0]) else {
                return Ok(None);
            };
            vec![v]
        }
        ast::JSONContains => {
            is_intersection = true;
            let Some(vals) = json_array_expr2_exprs(
                &*ctx.expr_ctx,
                ast::JSONContains,
                &sf.get_args()[1],
                &json_type,
                true,
            ) else {
                return Ok(None);
            };
            if vals.is_empty() {
                return Ok(None);
            }
            vals
        }
        ast::JSONOverlaps => {
            let json_path_idx = if sf.get_args()[0].equal(&*eval_ctx, &target_json_path) {
                0
            } else if sf.get_args()[1].equal(&*eval_ctx, &target_json_path) {
                1
            } else {
                return Ok(None);
            };
            let Some(vals) = json_array_expr2_exprs(
                &*ctx.expr_ctx,
                ast::JSONOverlaps,
                &sf.get_args()[1 - json_path_idx],
                &json_type,
                true,
            ) else {
                return Ok(None);
            };
            if vals.is_empty() {
                return Ok(None);
            }
            vals
        }
        _ => return Ok(None),
    };

    let vir_col_tp = vir_col.get_type();
    for v in &vir_col_vals {
        if !is_safe_type_conversion4_mv_index_range(&v.get_type(&*eval_ctx), vir_col_tp) {
            return Ok(None);
        }
    }

    let mut partial_paths = Vec::with_capacity(vir_col_vals.len());
    for v in &vir_col_vals {
        let eq = new_function(
            &*ctx.expr_ctx,
            ast::EQ,
            new_field_type(TypeTiny),
            vec![Arc::new(Expr::Column((**vir_col).clone())), Arc::clone(v)],
        )?;
        let mut new_access_filters = access_filters.to_vec();
        new_access_filters[vir_col_id] = eq;

        let Some(partial_path) =
            build_partial_path4_mv_index(ctx, &new_access_filters, idx_cols, mv_index, hist_coll)?
        else {
            return Ok(None);
        };
        partial_paths.push(partial_path);
    }
    Ok(Some((partial_paths, is_intersection)))
}

/// isSafeTypeConversion4MVIndexRange checks whether it is safe to convert valType to mvIndexType
/// when building ranges for MVIndexes.
// go: isSafeTypeConversion4MVIndexRange L1
fn is_safe_type_conversion4_mv_index_range(
    val_type: &FieldType,
    mv_index_type: &FieldType,
) -> bool {
    val_type.eval_type() == mv_index_type.eval_type()
}

/// buildPartialPath4MVIndex builds a partial path on this MVIndex with these accessFilters.
// go: buildPartialPath4MVIndex L1 [M-CTX]
fn build_partial_path4_mv_index(
    ctx: &PlanCtx<'_>,
    access_filters: &[ExprRef],
    idx_cols: &[Arc<Column>],
    mv_index: &Arc<IndexInfo>,
    hist_coll: &HistColl,
) -> Result<Option<AccessPath>, Error> {
    let mut partial_path = AccessPath {
        index: Some(Arc::clone(mv_index)),
        ranges: full_range(),
        ..Default::default()
    };
    let idx_meta_cols = mv_index.columns.as_deref().unwrap_or(&[]);
    for (i, col) in idx_cols.iter().enumerate() {
        let mut length = idx_meta_cols[i].length;
        if length == col.ret_type.get_flen() {
            length = UnspecifiedLength;
        }
        partial_path.idx_cols.push(Arc::clone(col));
        partial_path.idx_col_lens.push(length);
        partial_path.full_idx_cols.push(Some(Arc::clone(col)));
        partial_path.full_idx_col_lens.push(length);
    }
    detach_cond_and_build_range_for_path(ctx, &mut partial_path, access_filters, hist_coll)?;
    if partial_path.access_conds.len() != access_filters.len()
        || !partial_path.table_filters.is_empty()
    {
        return Ok(None);
    }
    Ok(Some(partial_path))
}

/// collectFilters4MVIndex splits these filters into 2 parts where accessFilters can be used to
/// access this index directly.
// go: collectFilters4MVIndex L1 [M-CTX]
pub(crate) fn collect_filters4_mv_index(
    ctx: &PlanCtx<'_>,
    filters: &[ExprRef],
    idx_cols: &[Arc<Column>],
) -> (Vec<ExprRef>, Vec<ExprRef>, i32) {
    let mut access_filters: Vec<ExprRef> = Vec::new();
    let mut remaining_filters: Vec<ExprRef> = Vec::new();
    let mut access_tp = UNSPECIFIED_FILTER_TP;
    let mut used_as_access = vec![false; filters.len()];
    for col in idx_cols {
        let mut found = false;
        for (i, f) in filters.iter().enumerate() {
            if used_as_access[i] {
                continue;
            }
            let (ok, tp) = check_access_filter4_idx_col(ctx, f, col);
            if ok {
                access_filters.push(Arc::clone(f));
                used_as_access[i] = true;
                found = true;
                if access_tp == UNSPECIFIED_FILTER_TP || access_tp == EQ_OR_IN_ON_NON_MV_COL_TP {
                    access_tp = tp;
                }
                break;
            }
        }
        if !found {
            break;
        }
    }
    for (i, &used) in used_as_access.iter().enumerate() {
        if !used {
            remaining_filters.push(Arc::clone(&filters[i]));
        }
    }
    (access_filters, remaining_filters, access_tp)
}

/// CollectFilters4MVIndexMutations collects access filters and all MV-column filter mutations for
/// an MVIndex.
// go: CollectFilters4MVIndexMutations L1 [M-CTX]
pub fn collect_filters4_mv_index_mutations(
    ctx: &PlanCtx<'_>,
    filters: &[ExprRef],
    idx_cols: &[Arc<Column>],
) -> (Vec<ExprRef>, Vec<ExprRef>, isize, Vec<ExprRef>) {
    let eval_ctx = ctx.eval_ctx();
    let mut used_as_access = vec![false; filters.len()];
    let mut access_filters: Vec<ExprRef> = Vec::new();
    let mut remaining_filters: Vec<ExprRef> = Vec::new();
    let mut mv_filter_mutations: Vec<ExprRef> = Vec::with_capacity(1);
    let mut mv_col_offset: isize = -1;
    for (z, col) in idx_cols.iter().enumerate() {
        let mut found = false;
        for (i, f) in filters.iter().enumerate() {
            if used_as_access[i] {
                continue;
            }
            if check_access_filter4_idx_col(ctx, f, col).0 {
                if col
                    .virtual_expr
                    .as_ref()
                    .is_some_and(|ve| ve.get_type(&*eval_ctx).is_array())
                {
                    mv_filter_mutations.push(Arc::clone(f));
                    if mv_col_offset == -1 {
                        mv_col_offset = z as isize;
                        access_filters.push(Arc::clone(f));
                    }
                    used_as_access[i] = true;
                    found = true;
                    continue;
                }
                access_filters.push(Arc::clone(f));
                used_as_access[i] = true;
                found = true;
            }
        }
        if !found {
            break;
        }
    }
    for (i, &used) in used_as_access.iter().enumerate() {
        if !used {
            remaining_filters.push(Arc::clone(&filters[i]));
        }
    }
    (
        access_filters,
        remaining_filters,
        mv_col_offset,
        mv_filter_mutations,
    )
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
// go: checkAccessFilter4IdxCol L1 [M-CTX]
pub(crate) fn check_access_filter4_idx_col(
    ctx: &PlanCtx<'_>,
    filter: &ExprRef,
    idx_col: &Column,
) -> (bool, i32) {
    let Expr::ScalarFunction(sf) = filter.as_ref() else {
        return (false, UNSPECIFIED_FILTER_TP);
    };
    let eval_ctx = ctx.eval_ctx();
    if let Some(virtual_expr) = &idx_col.virtual_expr {
        let Some(target_json_path) = unwrap_json_cast(virtual_expr) else {
            return (false, UNSPECIFIED_FILTER_TP);
        };
        let json_type = idx_col.get_static_type().array_type();
        let (vir_col_vals, mut tp) = match sf.func_name.l.as_str() {
            ast::JSONMemberOf => {
                if !target_json_path.equal(&*eval_ctx, &sf.get_args()[1]) {
                    return (false, UNSPECIFIED_FILTER_TP);
                }
                let Some(v) = unwrap_json_cast(&sf.get_args()[0]) else {
                    return (false, UNSPECIFIED_FILTER_TP);
                };
                (vec![v], SINGLE_VALUE_ON_MV_COL_TP)
            }
            ast::JSONContains => {
                if !target_json_path.equal(&*eval_ctx, &sf.get_args()[0]) {
                    return (false, UNSPECIFIED_FILTER_TP);
                }
                let Some(vals) = json_array_expr2_exprs(
                    &*ctx.expr_ctx,
                    ast::JSONContains,
                    &sf.get_args()[1],
                    &json_type,
                    false,
                ) else {
                    return (false, UNSPECIFIED_FILTER_TP);
                };
                if vals.is_empty() {
                    return (false, UNSPECIFIED_FILTER_TP);
                }
                (vals, MULTI_VALUES_AND_ON_MV_COL_TP)
            }
            ast::JSONOverlaps => {
                let json_path_idx = if sf.get_args()[0].equal(&*eval_ctx, &target_json_path) {
                    0
                } else if sf.get_args()[1].equal(&*eval_ctx, &target_json_path) {
                    1
                } else {
                    return (false, UNSPECIFIED_FILTER_TP);
                };
                let Some(vals) = json_array_expr2_exprs(
                    &*ctx.expr_ctx,
                    ast::JSONOverlaps,
                    &sf.get_args()[1 - json_path_idx],
                    &json_type,
                    false,
                ) else {
                    return (false, UNSPECIFIED_FILTER_TP);
                };
                if vals.is_empty() {
                    return (false, UNSPECIFIED_FILTER_TP);
                }
                (vals, MULTI_VALUES_OR_ON_MV_COL_TP)
            }
            _ => return (false, UNSPECIFIED_FILTER_TP),
        };
        for v in &vir_col_vals {
            if !is_safe_type_conversion4_mv_index_range(
                &v.get_type(&*eval_ctx),
                idx_col.get_static_type(),
            ) {
                return (false, UNSPECIFIED_FILTER_TP);
            }
        }
        if (tp == MULTI_VALUES_OR_ON_MV_COL_TP || tp == MULTI_VALUES_AND_ON_MV_COL_TP)
            && vir_col_vals.len() == 1
        {
            tp = SINGLE_VALUE_ON_MV_COL_TP;
        }
        return (true, tp);
    }

    let idx_col_expr = Expr::Column(idx_col.clone());
    if sf.func_name.l == ast::In {
        let args = sf.get_args();
        if args.len() < 2 {
            return (false, UNSPECIFIED_FILTER_TP);
        }
        let Expr::Column(_) = args[0].as_ref() else {
            return (false, UNSPECIFIED_FILTER_TP);
        };
        if !args[0].equal(&*eval_ctx, &idx_col_expr) {
            return (false, UNSPECIFIED_FILTER_TP);
        }
        for arg in &args[1..] {
            if !matches!(arg.as_ref(), Expr::Constant(_)) {
                return (false, UNSPECIFIED_FILTER_TP);
            }
        }
        return (true, EQ_OR_IN_ON_NON_MV_COL_TP);
    }
    if sf.func_name.l != ast::EQ {
        return (false, UNSPECIFIED_FILTER_TP);
    }
    let args = sf.get_args();
    if args.len() < 2 {
        return (false, UNSPECIFIED_FILTER_TP);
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
        return (false, UNSPECIFIED_FILTER_TP);
    };
    if arg_col.equal(&*eval_ctx, &idx_col_expr) {
        return (true, EQ_OR_IN_ON_NON_MV_COL_TP);
    }
    (false, UNSPECIFIED_FILTER_TP)
}

/// jsonArrayExpr2Exprs converts a JsonArray expression to expression list:
/// `cast('[1, 2, 3]' as JSON)` --> `[1, 2, 3]`.
// go: jsonArrayExpr2Exprs L1
fn json_array_expr2_exprs(
    ctx: &dyn BuildContext,
    json_func_name: &str,
    json_array_expr: &ExprRef,
    target_type: &FieldType,
    check_for_skip_plan_cache: bool,
) -> Option<Vec<ExprRef>> {
    if check_for_skip_plan_cache
        && maybe_over_optimized4_plan_cache(ctx, std::slice::from_ref(json_array_expr))
    {
        ctx.set_skip_plan_cache(&format!(
            "{json_func_name} function with immutable parameters can affect index selection"
        ));
    }
    let eval_ctx = ctx.get_eval_ctx();
    if !is_immutable_func(json_array_expr)
        || json_array_expr.get_type(&*eval_ctx).eval_type() != ETJson
    {
        return None;
    }

    let Ok(Some(json_array)) =
        json_array_expr.eval_json(&*eval_ctx, &EvalState::new(), Row::default())
    else {
        return None;
    };
    if json_array.type_code != JSONTypeCodeArray {
        return json_value2_expr(&json_array, target_type).map(|single| vec![single]);
    }
    let count = json_array.get_elem_count();
    let mut exprs = Vec::with_capacity(count);
    for i in 0..count {
        let expr = json_value2_expr(&json_array.array_get_elem(i), target_type)?;
        exprs.push(expr);
    }
    Some(exprs)
}

// go: jsonValue2Expr L1
fn json_value2_expr(v: &BinaryJSON<'_>, target_type: &FieldType) -> Option<ExprRef> {
    let val = convert_json2_tp(v, target_type).ok()?;
    let datum = match val {
        JSONValue::String(s) => new_string_datum(s),
        JSONValue::Int64(i) => new_int_datum(i),
        JSONValue::Uint64(u) => new_uint_datum(u),
        JSONValue::Float64(f) => new_float64_datum(f),
        JSONValue::Time(t) => new_time_datum(t),
        JSONValue::Duration(d) => new_duration_datum(d),
        _ => return None,
    };
    Some(Arc::new(Expr::Constant(Constant::new(
        datum,
        target_type.clone(),
    ))))
}

// go: unwrapJSONCast L1
fn unwrap_json_cast(expr: &ExprRef) -> Option<ExprRef> {
    let Expr::ScalarFunction(sf) = expr.as_ref() else {
        return None;
    };
    if sf.func_name.l != ast::Cast || sf.get_static_type().eval_type() != ETJson {
        return None;
    }
    Some(Arc::clone(&sf.get_args()[0]))
}
