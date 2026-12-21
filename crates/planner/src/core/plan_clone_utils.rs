//! go-file: pkg/planner/core/plan_clone_utils.go
//!
//! Logical-plan subtree cloning helpers (`D09.6` / `D10.9`) used by `CorrelateSolver` and
//! aggregation post-processing.

use std::sync::Arc;

use crate::arena::PlanId;
use crate::base::{LogicalKind, LogicalPlan};
use crate::logicalop::base_logical_plan::new_base_logical_plan;
use crate::logicalop::logical_aggregation::LogicalAggregation;
use crate::logicalop::logical_schema_producer::LogicalSchemaProducer;
use crate::logicalop::{
    DataSource, LogicalJoin, LogicalLimit, LogicalProjection, LogicalSelection, LogicalSort,
    LogicalTopN, LogicalUnionAll,
};
use crate::planctx::PlanCtx;
use crate::util::path::AccessPath;

/// `cloneLogicalSubtree` creates a shallow clone of the logical plan subtree, ensuring each node
/// has a fresh plan ID and independent mutable state (children, conditions, `all_conds`).
/// Immutable data (table info, column info, etc.) is shared.
///
/// Returns `Some(clone)` on success, or `None` if an unhandled operator type is encountered.
// go: cloneLogicalSubtree L1 [M-PLAN]
pub fn clone_logical_subtree(ctx: &mut PlanCtx<'_>, p: PlanId) -> Option<PlanId> {
    match ctx.arena.get(p).kind() {
        LogicalKind::DataSource => Some(clone_data_source(ctx, p)),
        LogicalKind::Join => clone_join(ctx, p),
        LogicalKind::Selection => clone_selection(ctx, p),
        LogicalKind::Projection => clone_projection(ctx, p),
        LogicalKind::Aggregation => clone_aggregation(ctx, p, &mut clone_logical_subtree),
        LogicalKind::Limit => clone_limit(ctx, p),
        LogicalKind::Sort => clone_sort(ctx, p),
        LogicalKind::TopN => clone_top_n(ctx, p),
        LogicalKind::UnionAll => clone_union_all(ctx, p),
        _ => None,
    }
}

// go: cloneWithChildren L1 [M-PLAN]
fn clone_with_children(ctx: &mut PlanCtx<'_>, p: PlanId) -> Option<Vec<PlanId>> {
    let orig_children: Vec<PlanId> = ctx.arena.get(p).children().to_vec();
    let mut children = Vec::with_capacity(orig_children.len());
    for child in orig_children {
        children.push(clone_logical_subtree(ctx, child)?);
    }
    Some(children)
}

// go: cloneDataSource L1 [M-PLAN]
fn clone_data_source(ctx: &mut PlanCtx<'_>, ds_id: PlanId) -> PlanId {
    let (
        tp,
        offset,
        orig_stats,
        schema,
        output_names,
        is_cluster_table,
        table,
        table_info,
        columns,
        db_name,
        table_as_name,
        pushed_down_conds,
        all_conds,
        possible_access_paths,
        all_possible_access_paths,
        partition_def_idx,
        physical_table_id,
        partition_names,
        handle_cols,
        un_mutable_handle_cols,
        tbl_cols,
        tbl_cols_by_id,
        common_handle_cols,
        common_handle_lens,
        prefer_store_type,
        prefer_partitions,
        sample_info,
        index_hints,
        index_merge_hints,
        is_for_update_read,
        contain_expr_prefix_uk,
        cols_requiring_full_len,
        cols_requiring_full_len_set,
        access_path_min_selectivity,
        interesting_columns,
        statistic_table,
        table_stats,
        tbl_col_hists,
    ) = {
        let ds = ctx
            .arena
            .downcast_ref::<DataSource>(ds_id)
            .expect("LogicalKind::DataSource");
        (
            ds.tp(),
            ds.query_block_offset(),
            ds.base.plan.stats_info().cloned(),
            ds.schema(&ctx.arena).clone_schema(),
            ds.sp.output_names_opt().cloned(),
            ds.is_cluster_table,
            ds.table.as_ref().map(Arc::clone),
            Arc::clone(&ds.table_info),
            ds.columns.clone(),
            ds.db_name.clone(),
            ds.table_as_name.clone(),
            ds.pushed_down_conds.clone(),
            ds.all_conds.clone(),
            ds.possible_access_paths
                .iter()
                .map(AccessPath::clone_path)
                .collect(),
            ds.all_possible_access_paths
                .iter()
                .map(AccessPath::clone_path)
                .collect(),
            ds.partition_def_idx,
            ds.physical_table_id,
            ds.partition_names.clone(),
            ds.handle_cols.clone(),
            ds.un_mutable_handle_cols.clone(),
            ds.tbl_cols.clone(),
            ds.tbl_cols_by_id.clone(),
            ds.common_handle_cols.clone(),
            ds.common_handle_lens.clone(),
            ds.prefer_store_type,
            ds.prefer_partitions.clone(),
            ds.sample_info.clone(),
            ds.index_hints.clone(),
            ds.index_merge_hints.clone(),
            ds.is_for_update_read,
            ds.contain_expr_prefix_uk,
            ds.cols_requiring_full_len.clone(),
            ds.cols_requiring_full_len_set,
            ds.access_path_min_selectivity,
            ds.interesting_columns.clone(),
            ds.statistic_table.clone(),
            ds.table_stats.clone(),
            ds.tbl_col_hists.clone(),
        )
    };

    let mut base = new_base_logical_plan(ctx, tp, offset);
    // Preserve original stats so DeriveStats returns early for DataSources that don't receive
    // correlated conditions.
    if let Some(stats) = orig_stats {
        base.plan.set_stats(Some(stats));
    }
    let mut sp = LogicalSchemaProducer::new(Some(schema));
    if let Some(names) = output_names {
        sp.set_output_names(names);
    }
    let clone = DataSource {
        base,
        sp,
        is_cluster_table,
        table,
        table_info,
        columns,
        db_name,
        table_as_name,
        pushed_down_conds,
        all_conds,
        possible_access_paths,
        all_possible_access_paths,
        partition_def_idx,
        physical_table_id,
        partition_names,
        handle_cols,
        un_mutable_handle_cols,
        tbl_cols,
        cached_part_names: std::sync::OnceLock::new(),
        tbl_cols_by_id,
        common_handle_cols,
        common_handle_lens,
        prefer_store_type,
        prefer_partitions,
        sample_info,
        index_hints,
        index_merge_hints,
        is_for_update_read,
        contain_expr_prefix_uk,
        cols_requiring_full_len,
        cols_requiring_full_len_set,
        access_path_min_selectivity,
        interesting_columns,
        statistic_table,
        table_stats,
        tbl_col_hists,
    };
    ctx.arena.alloc(Box::new(clone))
}

// go: cloneJoin L1 [M-PLAN]
fn clone_join(ctx: &mut PlanCtx<'_>, join_id: PlanId) -> Option<PlanId> {
    let children = clone_with_children(ctx, join_id)?;
    let (
        tp,
        offset,
        schema,
        output_names,
        join_type,
        reordered,
        cartesian_join,
        straight_join,
        hint_info,
        prefer_join_type,
        prefer_join_order,
        left_prefer_join_type,
        right_prefer_join_type,
        equal_conditions,
        na_eq_conditions,
        left_conditions,
        right_conditions,
        other_conditions,
        left_properties,
        right_properties,
        default_values,
        full_schema,
        full_names,
        equal_cond_out_cnt,
        from_decorrelated_apply,
    ) = {
        let j = ctx.arena.downcast_ref::<LogicalJoin>(join_id)?;
        (
            j.tp(),
            j.query_block_offset(),
            j.schema(&ctx.arena).clone_schema(),
            j.sp.output_names_opt().cloned(),
            j.join_type,
            j.reordered,
            j.cartesian_join,
            j.straight_join,
            j.hint_info.clone(),
            j.prefer_join_type,
            j.prefer_join_order,
            j.left_prefer_join_type,
            j.right_prefer_join_type,
            j.equal_conditions.clone(),
            j.na_eq_conditions.clone(),
            j.left_conditions.clone(),
            j.right_conditions.clone(),
            j.other_conditions.clone(),
            j.left_properties.clone(),
            j.right_properties.clone(),
            j.default_values.clone(),
            j.full_schema.as_ref().map(|s| s.clone_schema()),
            j.full_names.clone(),
            j.equal_cond_out_cnt,
            j.from_decorrelated_apply,
        )
    };

    let mut base = new_base_logical_plan(ctx, tp, offset);
    base.children = children;
    let mut sp = LogicalSchemaProducer::new(Some(schema));
    if let Some(names) = output_names {
        sp.set_output_names(names);
    }
    let clone = LogicalJoin {
        base,
        sp,
        join_type,
        reordered,
        cartesian_join,
        straight_join,
        hint_info,
        prefer_join_type,
        prefer_join_order,
        left_prefer_join_type,
        right_prefer_join_type,
        equal_conditions,
        na_eq_conditions,
        left_conditions,
        right_conditions,
        other_conditions,
        left_properties,
        right_properties,
        default_values,
        full_schema,
        full_names,
        // Clear PreferCorrelate on cloned inner joins to prevent CorrelateSolver from
        // processing nested semi-joins in the cloned subtree.
        prefer_correlate: false,
        equal_cond_out_cnt,
        from_decorrelated_apply,
    };
    Some(ctx.arena.alloc(Box::new(clone)))
}

// go: cloneSelection L1 [M-PLAN]
fn clone_selection(ctx: &mut PlanCtx<'_>, sel_id: PlanId) -> Option<PlanId> {
    let children = clone_with_children(ctx, sel_id)?;
    let (tp, offset, conditions) = {
        let s = ctx.arena.downcast_ref::<LogicalSelection>(sel_id)?;
        (s.tp(), s.query_block_offset(), s.conditions.clone())
    };
    let mut base = new_base_logical_plan(ctx, tp, offset);
    base.children = children;
    let clone = LogicalSelection { base, conditions };
    Some(ctx.arena.alloc(Box::new(clone)))
}

// go: cloneProjection L1 [M-PLAN]
fn clone_projection(ctx: &mut PlanCtx<'_>, proj_id: PlanId) -> Option<PlanId> {
    let children = clone_with_children(ctx, proj_id)?;
    let (tp, offset, schema, output_names, exprs, calculate_no_delay, proj4_expand) = {
        let proj = ctx.arena.downcast_ref::<LogicalProjection>(proj_id)?;
        (
            proj.tp(),
            proj.query_block_offset(),
            proj.schema(&ctx.arena).clone_schema(),
            proj.sp.output_names_opt().cloned(),
            proj.exprs.clone(),
            proj.calculate_no_delay,
            proj.proj4_expand,
        )
    };
    let mut base = new_base_logical_plan(ctx, tp, offset);
    base.children = children;
    let mut sp = LogicalSchemaProducer::new(Some(schema));
    if let Some(names) = output_names {
        sp.set_output_names(names);
    }
    let clone = LogicalProjection {
        base,
        sp,
        exprs,
        calculate_no_delay,
        proj4_expand,
    };
    Some(ctx.arena.alloc(Box::new(clone)))
}

// go: cloneLimit L1 [M-PLAN]
fn clone_limit(ctx: &mut PlanCtx<'_>, lim_id: PlanId) -> Option<PlanId> {
    let children = clone_with_children(ctx, lim_id)?;
    let (
        tp,
        offset,
        schema,
        output_names,
        partition_by,
        lim_offset,
        count,
        prefer_limit_to_cop,
        is_partial,
    ) = {
        let lim = ctx.arena.downcast_ref::<LogicalLimit>(lim_id)?;
        (
            lim.tp(),
            lim.query_block_offset(),
            lim.schema(&ctx.arena).clone_schema(),
            lim.sp.output_names_opt().cloned(),
            lim.partition_by.clone(),
            lim.offset,
            lim.count,
            lim.prefer_limit_to_cop,
            lim.is_partial,
        )
    };
    let mut base = new_base_logical_plan(ctx, tp, offset);
    base.children = children;
    let mut sp = LogicalSchemaProducer::new(Some(schema));
    if let Some(names) = output_names {
        sp.set_output_names(names);
    }
    let clone = LogicalLimit {
        base,
        sp,
        partition_by,
        offset: lim_offset,
        count,
        prefer_limit_to_cop,
        is_partial,
    };
    Some(ctx.arena.alloc(Box::new(clone)))
}

// go: cloneSort L1 [M-PLAN]
fn clone_sort(ctx: &mut PlanCtx<'_>, sort_id: PlanId) -> Option<PlanId> {
    let children = clone_with_children(ctx, sort_id)?;
    let (tp, offset, by_items) = {
        let s = ctx.arena.downcast_ref::<LogicalSort>(sort_id)?;
        (s.tp(), s.query_block_offset(), s.by_items.clone())
    };
    let mut base = new_base_logical_plan(ctx, tp, offset);
    base.children = children;
    let clone = LogicalSort { base, by_items };
    Some(ctx.arena.alloc(Box::new(clone)))
}

// go: cloneTopN L1 [M-PLAN]
fn clone_top_n(ctx: &mut PlanCtx<'_>, tn_id: PlanId) -> Option<PlanId> {
    let children = clone_with_children(ctx, tn_id)?;
    let (tp, offset, by_items, partition_by, tn_offset, count, prefer_limit_to_cop) = {
        let tn = ctx.arena.downcast_ref::<LogicalTopN>(tn_id)?;
        (
            tn.tp(),
            tn.query_block_offset(),
            tn.by_items.clone(),
            tn.partition_by.clone(),
            tn.offset,
            tn.count,
            tn.prefer_limit_to_cop,
        )
    };
    let mut base = new_base_logical_plan(ctx, tp, offset);
    base.children = children;
    let clone = LogicalTopN {
        base,
        by_items,
        partition_by,
        offset: tn_offset,
        count,
        prefer_limit_to_cop,
    };
    Some(ctx.arena.alloc(Box::new(clone)))
}

/// `freshAccessPath` creates a new [`AccessPath`] with only the structural identity fields from
/// the source path (`index`, `store_type`, handle flags, hint flags). Analysis fields (`ranges`,
/// `access_conds`, `idx_cols`, etc.) are left at default so `fill_index_path` /
/// `derive_table_path_stats` start from a clean state.
// go: freshAccessPath L1
pub fn fresh_access_path(src: &AccessPath) -> AccessPath {
    AccessPath {
        index: src.index.clone(),
        store_type: src.store_type,
        is_int_handle_path: src.is_int_handle_path,
        is_common_handle_path: src.is_common_handle_path,
        forced: src.forced,
        force_keep_order: src.force_keep_order,
        force_no_keep_order: src.force_no_keep_order,
        force_partial_order: src.force_partial_order,
        is_uk_shard_index_path: src.is_uk_shard_index_path,
        index_look_up_push_down_by: src.index_look_up_push_down_by,
        ..AccessPath::default()
    }
}

/// Replaces `p`'s children slice in the arena.
// glue: N1 (mutating a node's children in the arena)
pub(crate) fn update_children(ctx: &mut PlanCtx<'_>, p: PlanId, children: Vec<PlanId>) {
    ctx.arena.get_mut(p).set_children(children);
}

/// `cloneAggregation`: creates a shallow clone of a [`LogicalAggregation`] node in the arena,
/// with a fresh plan ID and independent schema, aggregate-function, group-by, and children
/// slices.
///
/// Children are cloned through `clone_child` (Go calls `cloneWithChildren`, which dispatches
/// through `cloneLogicalSubtree`; when `clone_child` returns `None`, cloning aborts cleanly
/// with `None`).
// go: cloneAggregation L2 (takes a child-cloning callback so callers outside cloneLogicalSubtree can supply custom child cloning)
pub fn clone_aggregation(
    ctx: &mut PlanCtx<'_>,
    agg_id: PlanId,
    clone_child: &mut dyn FnMut(&mut PlanCtx<'_>, PlanId) -> Option<PlanId>,
) -> Option<PlanId> {
    let orig_children: Vec<PlanId> = ctx.arena.get(agg_id).children().to_vec();
    let mut children = Vec::with_capacity(orig_children.len());
    for child in orig_children {
        children.push(clone_child(ctx, child)?);
    }

    let (
        tp,
        offset,
        schema,
        output_names,
        agg_funcs,
        group_by_items,
        prefer_agg_type,
        prefer_agg_to_cop,
        possible_properties,
        input_count,
        no_cop_push_down,
    ) = {
        let agg = ctx.arena.downcast_ref::<LogicalAggregation>(agg_id)?;
        (
            agg.tp(),
            agg.query_block_offset(),
            agg.schema(&ctx.arena).clone_schema(),
            agg.sp.output_names_opt().cloned(),
            agg.agg_funcs.clone(),
            agg.group_by_items.clone(),
            agg.prefer_agg_type,
            agg.prefer_agg_to_cop,
            agg.possible_properties.clone(),
            agg.input_count,
            agg.no_cop_push_down,
        )
    };

    // Match Go `clone.BaseLogicalPlan = logicalop.NewBaseLogicalPlan(...)` (leaves max_one_row = false)
    // and preserve initialized `LogicalSchemaProducer.names` copied by Go `clone := *agg`.
    let mut base = new_base_logical_plan(ctx, tp, offset);
    base.children = children;
    let mut sp = LogicalSchemaProducer::new(Some(schema));
    if let Some(names) = output_names {
        sp.set_output_names(names);
    }
    let clone = LogicalAggregation {
        base,
        sp,
        agg_funcs,
        group_by_items,
        prefer_agg_type,
        prefer_agg_to_cop,
        possible_properties,
        input_count,
        no_cop_push_down,
    };
    Some(ctx.arena.alloc(Box::new(clone)))
}

// glue: cloneLogicalSubtree arm for LogicalUnionAll
fn clone_union_all(ctx: &mut PlanCtx<'_>, ua_id: PlanId) -> Option<PlanId> {
    let children = clone_with_children(ctx, ua_id)?;
    let (tp, offset, orig_stats, schema, output_names) = {
        let ua = ctx.arena.downcast_ref::<LogicalUnionAll>(ua_id)?;
        (
            ua.tp(),
            ua.query_block_offset(),
            ua.base.plan.stats_info().cloned(),
            ua.schema(&ctx.arena).clone_schema(),
            ua.sp.output_names_opt().cloned(),
        )
    };
    let mut base = new_base_logical_plan(ctx, tp, offset);
    base.children = children;
    base.plan.set_stats(orig_stats);
    let mut sp = LogicalSchemaProducer::new(Some(schema));
    if let Some(names) = output_names {
        sp.set_output_names(names);
    }
    Some(ctx.arena.alloc(Box::new(LogicalUnionAll { base, sp })))
}
