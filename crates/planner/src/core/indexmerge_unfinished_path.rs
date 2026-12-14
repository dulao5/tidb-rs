//! go-file: pkg/planner/core/indexmerge_unfinished_path.go
//!
//! Unfinished IndexMerge access path collection for top-level `AND` with nested `OR`
//! predicates (`... AND (... OR ... OR ...) AND ...`), shared between normal-index
//! fallback (`generateIndexMergeOrPathsWithTopLevelFilters`) and future MVIndex paths
//! (block `D10.7`, slice `IM1b`).

use std::sync::Arc;

use tidb_base::Error;
use tidb_expression::ExprRef;
use tidb_expression::expression::{compose_cnf_condition, split_cnf_items};
use tidb_model::IndexInfo;

use crate::core::indexmerge_path::{
    EQ_OR_IN_ON_NON_MV_COL_TP, MULTI_VALUES_OR_ON_MV_COL_TP, SINGLE_VALUE_ON_MV_COL_TP,
    build_partial_path_up4_mv_index, build_partial_paths4_mv_index, check_access_filter4_idx_col,
    collect_filters4_mv_index, generate_normal_index_partial_paths4_dnf, is_mv_index_path,
    prepare_idx_cols_and_unwrap_array_type,
};
use crate::logicalop::DataSource;
use crate::planctx::PlanCtx;
use crate::util::AccessPath;

/// unfinishedAccessPath is for collecting access filters for an access path.
#[derive(Clone, Debug, Default)]
pub(crate) struct UnfinishedAccessPath {
    index: Option<Arc<IndexInfo>>,
    access_filters: Vec<ExprRef>,
    idx_col_has_access_filter: Vec<bool>,
    inited_as_finished: bool,
    need_keep_filter: bool,
    index_merge_or_partial_paths: Vec<UnfinishedAccessPathList>,
}

type UnfinishedAccessPathList = Vec<Option<UnfinishedAccessPath>>;

/// generateUnfinishedIndexMergePathFromORList handles a list of filters connected by OR.
// go: generateUnfinishedIndexMergePathFromORList L1 [M-PLAN, M-CTX]
pub(crate) fn generate_unfinished_index_merge_path_from_or_list(
    ds: &mut DataSource,
    ctx: &mut PlanCtx<'_>,
    or_list: &[ExprRef],
    candidate_access_paths: &[AccessPath],
) -> Result<Option<UnfinishedAccessPath>, Error> {
    if or_list.len() < 2 {
        return Ok(None);
    }
    let mut unfinished_partial_paths = Vec::with_capacity(or_list.len());
    for single_filter in or_list {
        let Some(unfinished_path_list) =
            init_unfinished_paths_from_expr(ds, ctx, candidate_access_paths, single_filter)?
        else {
            return Ok(None);
        };
        unfinished_partial_paths.push(unfinished_path_list);
    }
    Ok(Some(UnfinishedAccessPath {
        index_merge_or_partial_paths: unfinished_partial_paths,
        ..Default::default()
    }))
}

/// initUnfinishedPathsFromExpr tries to collect access filters from `expr` for each candidate access path.
// go: initUnfinishedPathsFromExpr L1 [M-PLAN, M-CTX]
pub(crate) fn init_unfinished_paths_from_expr(
    ds: &mut DataSource,
    ctx: &mut PlanCtx<'_>,
    candidate_access_paths: &[AccessPath],
    expr: &ExprRef,
) -> Result<Option<UnfinishedAccessPathList>, Error> {
    let mut ret: Vec<Option<UnfinishedAccessPath>> =
        vec![Some(UnfinishedAccessPath::default()); candidate_access_paths.len()];
    for (i, path) in candidate_access_paths.iter().enumerate() {
        let slot = ret[i].as_mut().expect("just initialized");
        slot.index = path.index.clone();
        // case 1: try to use the previous logic to handle non-mv index
        if !is_mv_index_path(path) {
            let (paths, need_selection, used_map) = generate_normal_index_partial_paths4_dnf(
                ds,
                ctx,
                std::slice::from_ref(expr),
                std::slice::from_ref(path),
            )?;
            if used_map.len() == 1 && used_map[0] && paths.len() == 1 {
                slot.inited_as_finished = true;
                slot.access_filters = paths[0].access_conds.clone();
                slot.need_keep_filter = need_selection;
                if slot.access_filters.is_empty() {
                    slot.access_filters = vec![Arc::clone(expr)];
                }
                continue;
            }
        }
        // Skip table path only if it has no Index (e.g. int handle). For common handle (path.Index != nil),
        // the primary key has index columns, so we use the gradual filter collection below.
        if path.is_table_path() && !path.index.as_ref().is_some_and(|idx| idx.primary) {
            continue;
        }
        let Some(idx_info) = path.index.as_deref() else {
            continue;
        };
        let (idx_cols, ok) = prepare_idx_cols_and_unwrap_array_type(
            &ds.table_info,
            idx_info,
            &ds.tbl_cols_by_id,
            false,
        );
        if !ok {
            continue;
        }
        let cnf_items = split_cnf_items(expr);

        // case 2: try to use the previous logic to handle mv index
        if is_mv_index_path(path) {
            let (access_filters, remaining_filters, tp) =
                collect_filters4_mv_index(ctx, &cnf_items, &idx_cols);
            if !access_filters.is_empty()
                && (tp == MULTI_VALUES_OR_ON_MV_COL_TP || tp == SINGLE_VALUE_ON_MV_COL_TP)
            {
                slot.inited_as_finished = true;
                slot.access_filters = access_filters;
                slot.need_keep_filter = !remaining_filters.is_empty();
                continue;
            }
        }

        // case 3: collect access filters per index column
        slot.idx_col_has_access_filter = vec![false; idx_cols.len()];
        let mut collected_cnf_items = vec![false; cnf_items.len()];
        for (j, col) in idx_cols.iter().enumerate() {
            for (k, cnf_item) in cnf_items.iter().enumerate() {
                if collected_cnf_items[k] {
                    continue;
                }
                let (ok, tp) = check_access_filter4_idx_col(ctx, cnf_item, col);
                if ok
                    && (tp == EQ_OR_IN_ON_NON_MV_COL_TP
                        || tp == MULTI_VALUES_OR_ON_MV_COL_TP
                        || tp == SINGLE_VALUE_ON_MV_COL_TP)
                {
                    slot.access_filters.push(Arc::clone(cnf_item));
                    slot.idx_col_has_access_filter[j] = true;
                    collected_cnf_items[k] = true;
                    break;
                }
            }
        }
        slot.need_keep_filter = slot.need_keep_filter || collected_cnf_items.iter().any(|&c| !c);
    }

    let mut valid_cnt = 0usize;
    for slot in &mut ret {
        let keep = slot.as_ref().is_some_and(|p| {
            p.inited_as_finished || p.idx_col_has_access_filter.iter().any(|&b| b)
        });
        if !keep {
            *slot = None;
        } else {
            valid_cnt += 1;
        }
    }
    if valid_cnt == 0 {
        return Ok(None);
    }
    Ok(Some(ret))
}

/// handleTopLevelANDListAndGenFinishedPath collects access filters from top-level AND items,
/// merges them into `unfinished_index_merge_path`, and builds the finished `AccessPath`.
// go: handleTopLevelANDListAndGenFinishedPath L1 [M-PLAN, M-CTX]
pub(crate) fn handle_top_level_and_list_and_gen_finished_path(
    ds: &mut DataSource,
    ctx: &mut PlanCtx<'_>,
    all_conds: &[ExprRef],
    or_list_idx_in_all_conds: usize,
    candidate_access_paths: &[AccessPath],
    mut unfinished_index_merge_path: Option<UnfinishedAccessPath>,
) -> Result<Option<AccessPath>, Error> {
    for (i, cnf_item) in all_conds.iter().enumerate() {
        if i == or_list_idx_in_all_conds {
            continue;
        }
        let path_list_from_and_item =
            init_unfinished_paths_from_expr(ds, ctx, candidate_access_paths, cnf_item)?;
        unfinished_index_merge_path = merge_and_item_into_unfinished_index_merge_path(
            unfinished_index_merge_path,
            path_list_from_and_item,
        );
    }
    let Some(unfinished) = unfinished_index_merge_path else {
        return Ok(None);
    };
    build_into_access_path(
        ds,
        ctx,
        candidate_access_paths,
        &unfinished,
        all_conds,
        or_list_idx_in_all_conds,
    )
}

// go: mergeANDItemIntoUnfinishedIndexMergePath L1
fn merge_and_item_into_unfinished_index_merge_path(
    index_merge_path: Option<UnfinishedAccessPath>,
    path_list_from_and_item: Option<UnfinishedAccessPathList>,
) -> Option<UnfinishedAccessPath> {
    let mut index_merge_path = index_merge_path?;
    if index_merge_path.index_merge_or_partial_paths.is_empty() {
        return None;
    }
    let Some(path_list_from_and_item) = path_list_from_and_item else {
        return Some(index_merge_path);
    };
    for path_list_for_single_partial_path in &mut index_merge_path.index_merge_or_partial_paths {
        if path_list_for_single_partial_path.len() != path_list_from_and_item.len() {
            continue;
        }
        for (i, path_opt) in path_list_for_single_partial_path.iter_mut().enumerate() {
            let (Some(path), Some(and_path)) =
                (path_opt.as_mut(), path_list_from_and_item[i].as_ref())
            else {
                continue;
            };
            if and_path.inited_as_finished || and_path.idx_col_has_access_filter.iter().any(|&b| b)
            {
                path.access_filters
                    .extend(and_path.access_filters.iter().cloned());
            }
        }
    }
    Some(index_merge_path)
}

// go: buildIntoAccessPath L1 [M-PLAN, M-CTX]
fn build_into_access_path(
    ds: &mut DataSource,
    ctx: &mut PlanCtx<'_>,
    original_paths: &[AccessPath],
    index_merge_path: &UnfinishedAccessPath,
    all_conds: &[ExprRef],
    or_list_idx_in_all_conds: usize,
) -> Result<Option<AccessPath>, Error> {
    if index_merge_path.index_merge_or_partial_paths.is_empty() {
        return Ok(None);
    }
    let mut need_selection_global = false;
    let mut partial_paths: Vec<AccessPath> =
        Vec::with_capacity(index_merge_path.index_merge_or_partial_paths.len());

    for unfinished_path_list in &index_merge_path.index_merge_or_partial_paths {
        let mut best_paths: Vec<AccessPath> = Vec::new();
        let mut best_count_after_access = 0.0_f64;
        let mut best_need_selection = false;

        for (i, unfinished_opt) in unfinished_path_list.iter().enumerate() {
            let Some(unfinished_path) = unfinished_opt.as_ref() else {
                continue;
            };
            let (paths, mut need_selection) = if let Some(idx_info) =
                unfinished_path.index.as_ref().filter(|idx| idx.mv_index)
            {
                // case 1: mv index
                let (idx_cols, ok) = prepare_idx_cols_and_unwrap_array_type(
                    &ds.table_info,
                    idx_info,
                    &ds.tbl_cols_by_id,
                    true,
                );
                if !ok {
                    continue;
                }
                let (access_filters, remaining_filters, _) =
                    collect_filters4_mv_index(ctx, &unfinished_path.access_filters, &idx_cols);
                if access_filters.is_empty() {
                    continue;
                }
                let Some(hist_coll) = ds.table_stats.as_ref().and_then(|s| s.hist_coll.as_deref())
                else {
                    continue;
                };
                let Ok(Some((mv_paths, is_intersection))) = build_partial_paths4_mv_index(
                    ctx,
                    &access_filters,
                    &idx_cols,
                    idx_info,
                    hist_coll,
                ) else {
                    continue;
                };
                if is_intersection && mv_paths.len() > 1 {
                    continue;
                }
                (mv_paths, !remaining_filters.is_empty())
            } else {
                // case 2: non-mv index
                let Some(composed) =
                    compose_cnf_condition(&*ctx.expr_ctx, &unfinished_path.access_filters)
                else {
                    continue;
                };
                let (paths, need_selection, used_map) = generate_normal_index_partial_paths4_dnf(
                    ds,
                    ctx,
                    &[composed],
                    std::slice::from_ref(&original_paths[i]),
                )?;
                if paths.len() != 1 || used_map.iter().any(|&u| !u) {
                    continue;
                }
                (paths, need_selection)
            };
            need_selection = need_selection || unfinished_path.need_keep_filter;
            let mut max_count_after_access = -1.0_f64;
            for p in &paths {
                max_count_after_access = max_count_after_access.max(p.count_after_access);
            }
            if best_paths.is_empty() || best_count_after_access > max_count_after_access {
                best_paths = paths;
                best_count_after_access = max_count_after_access;
                best_need_selection = need_selection;
            }
        }
        if best_paths.is_empty() {
            return Ok(None);
        }
        partial_paths.extend(best_paths);
        need_selection_global = need_selection_global || best_need_selection;
    }

    let mut table_filter = all_conds.to_vec();
    if !need_selection_global {
        table_filter.remove(or_list_idx_in_all_conds);
    }

    let Some(hist_coll) = ds.table_stats.as_ref().and_then(|s| s.hist_coll.as_deref()) else {
        return Ok(None);
    };
    Ok(Some(build_partial_path_up4_mv_index(
        partial_paths,
        false,
        table_filter,
        hist_coll,
    )))
}
