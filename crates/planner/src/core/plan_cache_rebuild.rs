//! go-file: pkg/planner/core/plan_cache_rebuild.go
//!
//! Rebuilding a cached plan for the current parameters (the plan-cache exception A3, spec
//! §3.2). Go clones the whole cached plan on every hit and rewrites the ranges of the clone
//! in place. Here the cached plan is an immutable shared `Arc` tree: `rebuild_range` walks
//! it and, where the new range differs from the cached one, writes through
//! [`make_mut_plan`], which copies that node (and, through [`map_children`] and the
//! reader's chain, the nodes on the path to it); everything else stays shared with the
//! cache. A parameter that gives the cached range again copies nothing. The branches,
//! the safety check `isSafeRange` and `convertConstant2Datum` are Go's.
//!
//! First stage (A3 spec §7): `PointGetPlan` and `PhysicalTableReader` → `PhysicalTableScan`;
//! the other cacheable operators take Go's "rebuild the children" branch. `BatchPointGetPlan`
//! came with VS-Join work item VSJ-06. The index joins (VSJ-05a) rebuild their ranges and
//! write them into their inner side (`updateRange`). The index readers, the index merge
//! reader and the DML
//! plans cannot be cached yet (`instance_cacheable` is false), so their branches are never
//! reached.

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_chunk::Row;
use tidb_expression::constant::Constant;
use tidb_expression::expression::{EvalState, ExprRef};
use tidb_expression::{Column, col_info_to_col};
use tidb_kv::key::{Handle, IntHandle};
use tidb_parser::types::{FieldType, UnspecifiedLength};
use tidb_sessionctx::ranger::types::{Range, full_int_range, full_range, has_full_range};
use tidb_types::collate;
use tidb_types::datum::Datum;

use crate::base::PhysicalPlan;
use crate::core::find_best_task::group_ranges_by_cols;
use crate::core::index_join_path::IndexJoinRanges;
use crate::core::initialize::flatten_list_push_down_plan;
use crate::core::physical_plans::{
    PhysicalIndexHashJoin, PhysicalIndexJoin, PhysicalIndexMergeJoin, PhysicalIndexReader,
    PhysicalIndexScan, PhysicalTableReader, PhysicalTableScan,
};
use crate::core::point_get_plan::{BatchPointGetPlan, PointGetPlan};
use crate::planctx::PlanCtx;
use crate::ranger::detacher::{DetachRangeResult, detach_cond_and_build_range_for_index};
use crate::ranger::ranger::build_table_range_ref;
use crate::util::fixcontrol;
use crate::{PhysicalKind, PhysicalPlanRef, make_mut_plan, map_children};

/// RebuildPlan4CachedPlan will rebuild this plan under current user parameters.
///
/// Returns the statement's own root (the cached root itself when nothing changed), or
/// `None` when the cached plan cannot be used (Go's `false`: the cache is off for this
/// statement, or the rebuild failed, with Go's warning). A boundary stub reached by the
/// rebuild is returned as an error (the statement stops, as everywhere in the new stack).
// go: RebuildPlan4CachedPlan L2 (path copying instead of rewriting a clone, A3 spec §3.2)
pub fn rebuild_plan4_cached_plan(
    ctx: &mut PlanCtx<'_>,
    cached: &PhysicalPlanRef,
) -> Result<Option<PhysicalPlanRef>, Error> {
    if !ctx.vars.stmt_ctx().plan_cache_tracker.use_cache() {
        return Ok(None); // plan-cache is disabled for this query
    }

    ctx.vars.stmt_ctx_mut().in_prepared_plan_building = true;
    let res = rebuild_range_ref(ctx, cached);
    ctx.vars.stmt_ctx_mut().in_prepared_plan_building = false;
    let p = match res {
        Ok(Some(rebuilt)) => rebuilt,
        Ok(None) => Arc::clone(cached),
        Err(err) => {
            if blocked_by(&err).is_some() {
                return Err(err);
            }
            ctx.vars
                .stmt_ctx()
                .append_warning(tidb_base::errors::new_no_stack_error(format!(
                    "skip plan-cache: plan rebuild failed, {}",
                    String::from_utf8_lossy(&err.error())
                )));
            return Ok(None); // fail to rebuild ranges
        }
    };
    if !ctx.vars.stmt_ctx().plan_cache_tracker.use_cache() {
        // in this case, the UseCache flag changes from `true` to `false`, then there must be some
        // over-optimized operations were triggered, return `false` for safety here.
        return Ok(None);
    }
    Ok(Some(p))
}

/// Borrowed path-copy entry point for [`rebuild_range`]: returns `Ok(None)` when the subtree is
/// unchanged and `Ok(Some(new_node))` when a descendant changed, avoiding bumping refcounts on
/// cached parent/child `Arc`s that are about to be replaced (`rs-native-opt`).
// glue: zero-Arc-bump borrowed path-copy helper for plan_cache_rebuild (rs-native-opt)
fn rebuild_range_ref(
    ctx: &mut PlanCtx<'_>,
    p: &PhysicalPlanRef,
) -> Result<Option<PhysicalPlanRef>, Error> {
    match p.kind() {
        PhysicalKind::TableScan => {
            let ts = p
                .as_any()
                .downcast_ref::<PhysicalTableScan>()
                .expect("PhysicalTableScan");
            Ok(
                build_range_for_table_scan(ctx, ts)?.map(|(ranges, grouped)| {
                    crate::physicalop::count_clone_node();
                    Arc::new(ts.clone_with_ranges(ranges, grouped)) as _
                }),
            )
        }
        PhysicalKind::IndexScan => {
            let is = p
                .as_any()
                .downcast_ref::<PhysicalIndexScan>()
                .expect("PhysicalIndexScan");
            Ok(
                build_range_for_index_scan(ctx, is)?.map(|(ranges, grouped)| {
                    crate::physicalop::count_clone_node();
                    Arc::new(is.clone_with_ranges(ranges, grouped)) as _
                }),
            )
        }
        PhysicalKind::TableReader => {
            let x = p
                .as_any()
                .downcast_ref::<PhysicalTableReader>()
                .expect("PhysicalTableReader");
            let Some(chain) = &x.table_plan else {
                return Ok(None);
            };
            let Some(new_chain) = rebuild_chain_bottom_ref(ctx, chain)? else {
                return Ok(None);
            };
            let table_plans = flatten_list_push_down_plan(&new_chain);
            crate::physicalop::count_clone_node();
            Ok(Some(Arc::new(
                x.clone_with_table_plan(new_chain, table_plans),
            )))
        }
        PhysicalKind::IndexReader => {
            let x = p
                .as_any()
                .downcast_ref::<PhysicalIndexReader>()
                .expect("PhysicalIndexReader");
            let Some(chain) = &x.index_plan else {
                return Ok(None);
            };
            let Some(new_chain) = rebuild_chain_bottom_ref(ctx, chain)? else {
                return Ok(None);
            };
            let index_plans = flatten_list_push_down_plan(&new_chain);
            crate::physicalop::count_clone_node();
            Ok(Some(Arc::new(
                x.clone_with_index_plan(new_chain, index_plans),
            )))
        }
        PhysicalKind::IndexLookUpReader => {
            let x = p
                .as_any()
                .downcast_ref::<crate::core::physical_plans::PhysicalIndexLookUpReader>()
                .expect("PhysicalIndexLookUpReader");
            let Some(chain) = &x.index_plan else {
                return Ok(None);
            };
            let Some(new_chain) = rebuild_chain_bottom_ref(ctx, chain)? else {
                return Ok(None);
            };
            let (flat, uno) = crate::core::initialize::flatten_tree_push_down_plan(&new_chain);
            let uno = uno.unwrap_or_default();
            crate::physicalop::count_clone_node();
            Ok(Some(Arc::new(
                x.clone_with_index_plan(new_chain, flat, uno),
            )))
        }
        PhysicalKind::Selection if p.children().len() == 1 => {
            let Some(new_child) = rebuild_range_ref(ctx, &p.children()[0])? else {
                return Ok(None);
            };
            let sel = p
                .as_any()
                .downcast_ref::<crate::core::physical_plans::PhysicalSelection>()
                .expect("PhysicalSelection");
            crate::physicalop::count_clone_node();
            Ok(Some(Arc::new(sel.clone_with_children(vec![new_child]))))
        }
        PhysicalKind::Projection if p.children().len() == 1 => {
            let Some(new_child) = rebuild_range_ref(ctx, &p.children()[0])? else {
                return Ok(None);
            };
            let proj = p
                .as_any()
                .downcast_ref::<crate::core::physical_plans::PhysicalProjection>()
                .expect("PhysicalProjection");
            crate::physicalop::count_clone_node();
            Ok(Some(Arc::new(proj.clone_with_children(vec![new_child]))))
        }
        PhysicalKind::PointGet => rebuild_point_get_ref(ctx, p),
        _ => {
            let mut copy = Arc::clone(p);
            rebuild_range(ctx, &mut copy)?;
            if Arc::ptr_eq(&copy, p) {
                Ok(None)
            } else {
                Ok(Some(copy))
            }
        }
    }
}

/// Borrowed variant of [`rebuild_chain_bottom`] avoiding redundant child `Arc` clones
/// (`rs-native-opt`).
// glue: zero-Arc-bump chain-bottom rebuild (rs-native-opt)
fn rebuild_chain_bottom_ref(
    ctx: &mut PlanCtx<'_>,
    p: &PhysicalPlanRef,
) -> Result<Option<PhysicalPlanRef>, Error> {
    if p.children().is_empty() {
        return rebuild_range_ref(ctx, p);
    }
    if p.kind() == PhysicalKind::Selection && p.children().len() == 1 {
        let Some(new_child) = rebuild_chain_bottom_ref(ctx, &p.children()[0])? else {
            return Ok(None);
        };
        let sel = p
            .as_any()
            .downcast_ref::<crate::core::physical_plans::PhysicalSelection>()
            .expect("PhysicalSelection");
        crate::physicalop::count_clone_node();
        return Ok(Some(Arc::new(sel.clone_with_children(vec![new_child]))));
    }
    let mut copy = Arc::clone(p);
    rebuild_chain_bottom(ctx, &mut copy)?;
    if Arc::ptr_eq(&copy, p) {
        Ok(None)
    } else {
        Ok(Some(copy))
    }
}

/// `errors.New(msg)` of the rebuild.
// glue: errors.New
fn rebuild_err(msg: &str) -> Error {
    tidb_base::errors::new(msg.to_owned())
}

/// rebuildRange doesn't set mem limit for building ranges (see Go's comment: the cached
/// plan built its complete ranges under the limit, and a range fallback here could fetch
/// more rows than asked for).
///
/// `p` is a slot: when something below changes, the node in the slot is replaced by a copy
/// (A3 spec §3.2).
// go: rebuildRange L2 (path copying; the first-stage operators, see the module doc)
pub fn rebuild_range(ctx: &mut PlanCtx<'_>, p: &mut PhysicalPlanRef) -> Result<(), Error> {
    match p.kind() {
        PhysicalKind::TableScan => {
            let ts = p
                .as_any()
                .downcast_ref::<PhysicalTableScan>()
                .expect("PhysicalTableScan");
            if let Some((ranges, grouped_ranges)) = build_range_for_table_scan(ctx, ts)? {
                if Arc::strong_count(p) == 1 {
                    let ts = make_mut_plan(p)
                        .as_any_mut()
                        .downcast_mut::<PhysicalTableScan>()
                        .expect("PhysicalTableScan");
                    ts.ranges = ranges;
                    ts.grouped_ranges = grouped_ranges;
                } else {
                    *p = Arc::new(ts.clone_with_ranges(ranges, grouped_ranges));
                }
            }
        }
        PhysicalKind::IndexScan => {
            let is = p
                .as_any()
                .downcast_ref::<PhysicalIndexScan>()
                .expect("PhysicalIndexScan");
            if let Some((ranges, grouped_ranges)) = build_range_for_index_scan(ctx, is)? {
                if Arc::strong_count(p) == 1 {
                    let is = make_mut_plan(p)
                        .as_any_mut()
                        .downcast_mut::<PhysicalIndexScan>()
                        .expect("PhysicalIndexScan");
                    is.ranges = ranges;
                    is.grouped_ranges = grouped_ranges;
                } else {
                    *p = Arc::new(is.clone_with_ranges(ranges, grouped_ranges));
                }
            }
        }
        PhysicalKind::TableReader => {
            // rebuildRange(x.TablePlans[0]): the scan at the bottom of the reader's chain;
            // the chain and the flat list are rebuilt when it changes (N1 §3 item 9).
            let x = p
                .as_any()
                .downcast_ref::<PhysicalTableReader>()
                .expect("PhysicalTableReader");
            let Some(chain) = &x.table_plan else {
                return Ok(());
            };
            let mut new_chain = Arc::clone(chain);
            rebuild_chain_bottom(ctx, &mut new_chain)?;
            if !Arc::ptr_eq(&new_chain, chain) {
                let table_plans = flatten_list_push_down_plan(&new_chain);
                if Arc::strong_count(p) == 1 {
                    let x = make_mut_plan(p)
                        .as_any_mut()
                        .downcast_mut::<PhysicalTableReader>()
                        .expect("PhysicalTableReader");
                    x.table_plans = table_plans;
                    x.table_plan = Some(new_chain);
                } else {
                    *p = Arc::new(x.clone_with_table_plan(new_chain, table_plans));
                }
            }
        }
        PhysicalKind::IndexReader => {
            // rebuildRange(x.IndexPlans[0]): the scan at the bottom of the reader's chain;
            // the chain and the flat list are rebuilt when it changes (N1 §3 item 9).
            let x = p
                .as_any()
                .downcast_ref::<PhysicalIndexReader>()
                .expect("PhysicalIndexReader");
            let Some(chain) = &x.index_plan else {
                return Ok(());
            };
            let mut new_chain = Arc::clone(chain);
            rebuild_chain_bottom(ctx, &mut new_chain)?;
            if !Arc::ptr_eq(&new_chain, chain) {
                let index_plans = flatten_list_push_down_plan(&new_chain);
                if Arc::strong_count(p) == 1 {
                    let x = make_mut_plan(p)
                        .as_any_mut()
                        .downcast_mut::<PhysicalIndexReader>()
                        .expect("PhysicalIndexReader");
                    x.index_plans = index_plans;
                    x.index_plan = Some(new_chain);
                } else {
                    *p = Arc::new(x.clone_with_index_plan(new_chain, index_plans));
                }
            }
        }
        PhysicalKind::IndexLookUpReader => {
            // rebuildRange(x.IndexPlans[0]): rebuild_chain_bottom follows children[0] down to the
            // leaf IndexScan (passing through LocalIndexLookUp without touching children[1]'s
            // TableRowIDScan); rebuild index_plans + index_plans_un_nature_orders via
            // flatten_tree_push_down_plan when the chain changes (N1 §3 item 9).
            let x = p
                .as_any()
                .downcast_ref::<crate::core::physical_plans::PhysicalIndexLookUpReader>()
                .expect("PhysicalIndexLookUpReader");
            let Some(chain) = &x.index_plan else {
                return Ok(());
            };
            let mut new_chain = Arc::clone(chain);
            rebuild_chain_bottom(ctx, &mut new_chain)?;
            if !Arc::ptr_eq(&new_chain, chain) {
                let (flat, uno) = crate::core::initialize::flatten_tree_push_down_plan(&new_chain);
                let uno = uno.unwrap_or_default();
                if Arc::strong_count(p) == 1 {
                    let x = make_mut_plan(p)
                        .as_any_mut()
                        .downcast_mut::<crate::core::physical_plans::PhysicalIndexLookUpReader>()
                        .expect("PhysicalIndexLookUpReader");
                    x.index_plans = flat;
                    x.index_plans_un_nature_orders = uno;
                    x.index_plan = Some(new_chain);
                } else {
                    *p = Arc::new(x.clone_with_index_plan(new_chain, flat, uno));
                }
            }
        }
        PhysicalKind::IndexMergeReader => {
            // rebuildRange(partialPlans[0]) for each partial plan; skip TablePlans because
            // TablePlans only contains (Selection) + TableRowIDScan (no range to rebuild).
            let chains: Vec<PhysicalPlanRef> = {
                let x = p
                    .as_any()
                    .downcast_ref::<crate::core::physical_plans::PhysicalIndexMergeReader>()
                    .expect("PhysicalIndexMergeReader");
                x.partial_plans.clone()
            };
            let mut changed = false;
            let mut new_chains = Vec::with_capacity(chains.len());
            for chain in &chains {
                let mut new_chain = Arc::clone(chain);
                rebuild_chain_bottom(ctx, &mut new_chain)?;
                if !Arc::ptr_eq(&new_chain, chain) {
                    changed = true;
                }
                new_chains.push(new_chain);
            }
            if changed {
                let x = make_mut_plan(p)
                    .as_any_mut()
                    .downcast_mut::<crate::core::physical_plans::PhysicalIndexMergeReader>()
                    .expect("PhysicalIndexMergeReader");
                x.partial_plans_flat = new_chains.iter().map(flatten_list_push_down_plan).collect();
                x.partial_plans = new_chains;
            }
        }
        PhysicalKind::IndexHashJoin | PhysicalKind::IndexMergeJoin | PhysicalKind::IndexJoin => {
            rebuild_index_join_range(ctx, p)?
        }
        PhysicalKind::PointGet => rebuild_point_get(ctx, p)?,
        PhysicalKind::BatchPointGet => rebuild_batch_point_get(ctx, p)?,
        // case base.PhysicalPlan: rebuild the children.
        _ => {
            let mut err = None;
            map_children(p, |mut child| {
                if err.is_none()
                    && let Err(e) = rebuild_range(ctx, &mut child)
                {
                    err = Some(e);
                }
                child
            });
            if let Some(e) = err {
                return Err(e);
            }
        }
    }
    Ok(())
}

/// `rebuildRange(x.TablePlans[0])` on the reader's chain: `TablePlans[0]` is the leaf of the
/// chain (the flat list starts at the bottom), reached through the chain's single children.
// glue: N1 §3 item 9 (TablePlans[0] is the bottom of the chain)
fn rebuild_chain_bottom(ctx: &mut PlanCtx<'_>, p: &mut PhysicalPlanRef) -> Result<(), Error> {
    if p.children().is_empty() {
        return rebuild_range(ctx, p);
    }
    let mut err = None;
    let mut first = true;
    map_children(p, |mut child| {
        if first
            && err.is_none()
            && let Err(e) = rebuild_chain_bottom(ctx, &mut child)
        {
            err = Some(e);
        }
        first = false;
        child
    });
    err.map_or(Ok(()), Err)
}

/// New `(handle, index_values)` computed for a cached `PointGetPlan` when parameters change.
type PointGetRebuildUpdate = (Option<Handle>, Option<Vec<Datum>>);

/// Computes updated `(handle, index_values)` for `PointGetPlan` without cloning `p`.
/// Returns `Ok(None)` when the current parameters yield the cached values unchanged.
// glue: shared helper for rebuild_point_get and rebuild_point_get_ref (rs-native-opt)
fn compute_point_get_rebuild(
    ctx: &mut PlanCtx<'_>,
    x: &PointGetPlan,
) -> Result<Option<PointGetRebuildUpdate>, Error> {
    if x.tbl_info.get_partition_info().is_some()
        && fixcontrol::get_bool_with_default(
            ctx.vars.get_optimizer_fix_control_map(),
            fixcontrol::Fix33031,
            false,
        )
    {
        return Err(tidb_base::errors::new_no_stack_error(
            "Fix33031 fix-control set and partitioned table in cached Point Get plan",
        ));
    }
    let mut handle: Option<Handle> = None;
    let mut index_values: Option<Vec<Datum>> = None;
    // if access condition is not nil, which means it's a point get generated by cbo.
    if !x.access_conditions.is_empty() {
        let rctx = ctx.ranger_ctx();
        if x.index_info.is_some() {
            let ranges = detach_cond_and_build_range_for_index(
                &rctx,
                &x.access_conditions,
                &x.idx_cols,
                &x.idx_col_lens,
                0,
            )?;
            if ranges.ranges.len() != 1
                || !is_safe_range(&x.access_conditions, &ranges, false, None)
            {
                return Err(rebuild_err("rebuild to get an unsafe range"));
            }
            let mut vals = x.index_values.clone();
            for (i, v) in vals.iter_mut().enumerate() {
                *v = ranges.ranges[0].low_val[i].clone();
            }
            index_values = Some(vals);
        } else {
            let mut pk_col: Option<&Arc<Column>> = None;
            let mut unsigned_int_handle = false;
            if x.tbl_info.pk_is_handle {
                if let Some(pk_col_info) = x.tbl_info.get_pk_col_info() {
                    pk_col = col_info_to_col(&x.schema.columns, pk_col_info);
                }
                if !x.tbl_info.is_common_handle {
                    unsigned_int_handle = true;
                }
            }
            if let Some(pk_col) = pk_col {
                let (ranges, range_fallback) =
                    build_table_range_ref(&x.access_conditions, &rctx, &pk_col.ret_type, 0)?;
                if ranges.len() != 1
                    || !is_safe_table_range_ref(
                        &x.access_conditions,
                        range_fallback,
                        &ranges,
                        unsigned_int_handle,
                        None,
                    )
                {
                    return Err(rebuild_err("rebuild to get an unsafe range"));
                }
                handle = Some(Handle::Int(IntHandle(ranges[0].low_val[0].get_int64())));
            }
        }
    }
    if let Some(con) = &x.handle_constant {
        let ft = x
            .handle_field_type
            .as_deref()
            .expect("runtime error: invalid memory address or nil pointer dereference");
        let d_val = convert_constant2_datum(ctx, con, ft)?;
        let tc = ctx.vars.stmt_ctx().type_ctx();
        let (iv, err) = d_val.to_int64(&tc);
        err?;
        handle = Some(Handle::Int(IntHandle(iv)));
    } else {
        for (i, param) in x.index_constants.iter().enumerate() {
            if let Some(param) = param {
                let d_val = convert_constant2_datum(ctx, param, &x.cols_field_type[i])?;
                index_values.get_or_insert_with(|| x.index_values.clone())[i] = d_val;
            }
        }
    }

    // Write only what changed (A3 spec §3.2: the same parameters copy nothing).
    let handle_changed = handle
        .as_ref()
        .is_some_and(|h| !same_int_handle(x.handle.as_ref(), h));
    let values_changed = index_values.as_ref().is_some_and(|v| {
        v.len() != x.index_values.len()
            || v.iter()
                .zip(&x.index_values)
                .any(|(a, b)| !a.equals(Some(b)))
    });
    if handle_changed || values_changed {
        Ok(Some((
            handle_changed.then_some(handle).flatten(),
            values_changed.then_some(index_values).flatten(),
        )))
    } else {
        Ok(None)
    }
}

/// Borrowed variant of [`rebuild_point_get`] avoiding bumping `p`'s `Arc` refcount when
/// replacing the cached `PointGetPlan` (`rs-native-opt`).
// glue: zero-Arc-bump PointGetPlan rebuild (rs-native-opt)
fn rebuild_point_get_ref(
    ctx: &mut PlanCtx<'_>,
    p: &PhysicalPlanRef,
) -> Result<Option<PhysicalPlanRef>, Error> {
    let x = p
        .as_any()
        .downcast_ref::<PointGetPlan>()
        .expect("PointGetPlan");
    let Some((new_handle, new_values)) = compute_point_get_rebuild(ctx, x)? else {
        return Ok(None);
    };
    crate::physicalop::count_clone_node();
    let mut cloned = x.clone();
    if let Some(h) = new_handle {
        cloned.handle = Some(h);
    }
    if let Some(v) = new_values {
        cloned.index_values = v;
    }
    Ok(Some(Arc::new(cloned)))
}

/// The `*PointGetPlan` arm of `rebuildRange`: computes the handle and the index values for
/// the current parameters, and writes them only if they differ from the cached ones.
// go-part: rebuildRange (case *PointGetPlan)
fn rebuild_point_get(ctx: &mut PlanCtx<'_>, p: &mut PhysicalPlanRef) -> Result<(), Error> {
    let x = p
        .as_any()
        .downcast_ref::<PointGetPlan>()
        .expect("PointGetPlan");
    if let Some((new_handle, new_values)) = compute_point_get_rebuild(ctx, x)? {
        let x = make_mut_plan(p)
            .as_any_mut()
            .downcast_mut::<PointGetPlan>()
            .expect("PointGetPlan");
        if let Some(h) = new_handle {
            x.handle = Some(h);
        }
        if let Some(v) = new_values {
            x.index_values = v;
        }
    }
    Ok(())
}

/// The `*BatchPointGetPlan` arm of `rebuildRange`: computes the handles and the index values
/// for the current parameters, and writes them only if they differ from the cached ones
/// (A3 spec §3.2).
// go-part: rebuildRange (case *BatchPointGetPlan)
fn rebuild_batch_point_get(ctx: &mut PlanCtx<'_>, p: &mut PhysicalPlanRef) -> Result<(), Error> {
    let x = p
        .as_any()
        .downcast_ref::<BatchPointGetPlan>()
        .expect("BatchPointGetPlan");
    if x.tbl_info.get_partition_info().is_some()
        && fixcontrol::get_bool_with_default(
            ctx.vars.get_optimizer_fix_control_map(),
            fixcontrol::Fix33031,
            false,
        )
    {
        return Err(tidb_base::errors::new_no_stack_error(
            "Fix33031 fix-control set and partitioned table in cached Batch Point Get plan",
        ));
    }
    let mut handles = x.handles.clone();
    let mut index_values = x.index_values.clone();
    // if access condition is not nil, which means it's a point get generated by cbo.
    if !x.access_conditions.is_empty() {
        let rctx = ctx.ranger_ctx();
        if x.index_info.is_some() {
            let ranges = detach_cond_and_build_range_for_index(
                &rctx,
                &x.access_conditions,
                &x.idx_cols,
                &x.idx_col_lens,
                0,
            )?;
            if ranges.ranges.len() != index_values.len()
                || !is_safe_range(&x.access_conditions, &ranges, false, None)
            {
                return Err(rebuild_err("rebuild to get an unsafe range"));
            }
            for (i, ran) in ranges.ranges.iter().enumerate() {
                // copy(x.IndexValues[i], ranges.Ranges[i].LowVal)
                for (dst, src) in index_values[i].iter_mut().zip(&ran.low_val) {
                    *dst = src.clone();
                }
            }
        } else {
            let mut pk_col: Option<&Arc<Column>> = None;
            let mut unsigned_int_handle = false;
            if x.tbl_info.pk_is_handle {
                if let Some(pk_col_info) = x.tbl_info.get_pk_col_info() {
                    pk_col = col_info_to_col(&x.schema.columns, pk_col_info);
                }
                if !x.tbl_info.is_common_handle {
                    unsigned_int_handle = true;
                }
            }
            if let Some(pk_col) = pk_col {
                let (ranges, range_fallback) =
                    build_table_range_ref(&x.access_conditions, &rctx, &pk_col.ret_type, 0)?;
                if ranges.len() != handles.len()
                    || !is_safe_table_range_ref(
                        &x.access_conditions,
                        range_fallback,
                        &ranges,
                        unsigned_int_handle,
                        None,
                    )
                {
                    return Err(rebuild_err("rebuild to get an unsafe range"));
                }
                for (i, ran) in ranges.iter().enumerate() {
                    handles[i] = Handle::Int(IntHandle(ran.low_val[0].get_int64()));
                }
            }
        }
    }
    if !x.handle_params.is_empty() {
        if x.handle_params.len() != handles.len() {
            return Err(rebuild_err(
                "rebuild to get an unsafe range, Handles length diff",
            ));
        }
        for (i, param) in x.handle_params.iter().enumerate() {
            if let Some(param) = param {
                let ft = x
                    .handle_type
                    .as_deref()
                    .expect("runtime error: invalid memory address or nil pointer dereference");
                let d_val = convert_constant2_datum(ctx, param, ft)?;
                let tc = ctx.vars.stmt_ctx().type_ctx();
                let (iv, err) = d_val.to_int64(&tc);
                err?;
                handles[i] = Handle::Int(IntHandle(iv));
            }
        }
    }
    if !x.index_value_params.is_empty() {
        if x.index_value_params.len() != index_values.len() {
            return Err(rebuild_err(
                "rebuild to get an unsafe range, IndexValue length diff",
            ));
        }
        for (i, params) in x.index_value_params.iter().enumerate() {
            if params.is_empty() {
                continue;
            }
            for (j, param) in params.iter().enumerate() {
                if let Some(param) = param {
                    let ft =
                        x.index_col_types.get(j).and_then(Option::as_deref).expect(
                            "runtime error: invalid memory address or nil pointer dereference",
                        );
                    index_values[i][j] = convert_constant2_datum(ctx, param, ft)?;
                }
            }
        }
    }

    // Write only what changed (A3 spec §3.2: the same parameters copy nothing).
    let handles_changed = handles.len() != x.handles.len()
        || handles
            .iter()
            .zip(&x.handles)
            .any(|(h, cached)| !same_int_handle(Some(cached), h));
    let values_changed = index_values.len() != x.index_values.len()
        || index_values
            .iter()
            .zip(&x.index_values)
            .any(|(a, b)| a.len() != b.len() || a.iter().zip(b).any(|(a, b)| !a.equals(Some(b))));
    if handles_changed || values_changed {
        let x = make_mut_plan(p)
            .as_any_mut()
            .downcast_mut::<BatchPointGetPlan>()
            .expect("BatchPointGetPlan");
        if handles_changed {
            x.handles = handles;
        }
        if values_changed {
            x.index_values = index_values;
        }
    }
    Ok(())
}

/// Whether the cached handle is the int handle `h`.
// glue: A3 spec §3.2 (the comparison of "same, do not write")
fn same_int_handle(cached: Option<&Handle>, h: &Handle) -> bool {
    match (cached, h) {
        (Some(Handle::Int(a)), Handle::Int(b)) => a == b,
        _ => false,
    }
}

/// convertConstant2Datum: the constant's value for the current parameters, converted to
/// `target`; the converted result must be the same as the original value.
// go: convertConstant2Datum L1 [M-CTX]
pub fn convert_constant2_datum(
    ctx: &PlanCtx<'_>,
    con: &Constant,
    target: &FieldType,
) -> Result<Datum, Error> {
    let eval_ctx = ctx.eval_ctx();
    let mut val = con.eval(&*eval_ctx, &EvalState::new(), Row::default())?;
    let tc = ctx.vars.stmt_ctx().type_ctx();
    let (d_val, err) = val.convert_to(&tc, target);
    err?;
    // The converted result must be same as original datum.
    let (cmp, err) = d_val.compare(&tc, &val, collate::get_collator(target.get_collate()));
    if err.is_err() || cmp != 0 {
        return Err(rebuild_err(
            "Convert constant to datum is failed, because the constant has changed after the covert",
        ));
    }
    Ok(d_val)
}

/// Rebuilt scan ranges and grouped ranges for a cached table or index scan.
type RebuiltRanges = (Vec<Range>, Vec<Vec<Range>>);

/// buildRangeForTableScan: the ranges (and grouped ranges) of `ts` for the current parameters;
/// `None` when they are the cached ones (nothing to write).
// go: buildRangeForTableScan L2 (returns the ranges instead of writing them; A3 spec §3.2)
pub fn build_range_for_table_scan(
    ctx: &PlanCtx<'_>,
    ts: &PhysicalTableScan,
) -> Result<Option<RebuiltRanges>, Error> {
    let rctx = ctx.ranger_ctx();
    let ranges;
    if ts.table.is_common_handle {
        let pk = tidb_infoschema::tables::find_primary_index(&ts.table);
        let mut pk_cols: Vec<Arc<Column>> = Vec::new();
        let mut pk_cols_len: Vec<isize> = Vec::new();
        let table_columns = ts.table.columns.as_deref().unwrap_or_default();
        if let Some(pk) = pk {
            for col_info in pk.columns.iter().flatten() {
                if let Some(pk_col) = col_info_to_col(
                    &ts.schema().columns,
                    &table_columns[col_info.offset as usize],
                ) {
                    pk_cols.push(Arc::clone(pk_col));
                    // We need to consider the prefix index.
                    // For example: when we have 'a varchar(50), index idx(a(10))'
                    // So we will get 'colInfo.Length = 50' and 'pkCol.RetType.flen = 10'.
                    // In 'hasPrefix' function from 'util/ranger/ranger.go' file,
                    // we use 'columnLength == types.UnspecifiedLength' to check whether we have prefix index.
                    if col_info.length != UnspecifiedLength
                        && col_info.length == pk_col.ret_type.get_flen()
                    {
                        pk_cols_len.push(UnspecifiedLength);
                    } else {
                        pk_cols_len.push(col_info.length);
                    }
                }
            }
        }
        if !pk_cols.is_empty() {
            let res = detach_cond_and_build_range_for_index(
                &rctx,
                &ts.access_condition,
                &pk_cols,
                &pk_cols_len,
                0,
            )?;
            if !is_safe_range(&ts.access_condition, &res, false, Some(&ts.ranges)) {
                return Err(rebuild_err("rebuild to get an unsafe range"));
            }
            ranges = res.ranges;
        } else {
            if !ts.access_condition.is_empty() {
                return Err(rebuild_err(
                    "fail to build ranges, cannot get the primary key column",
                ));
            }
            ranges = full_range();
        }
    } else {
        let mut pk_col: Option<&Arc<Column>> = None;
        if ts.table.pk_is_handle
            && let Some(pk_col_info) = ts.table.get_pk_col_info()
        {
            pk_col = col_info_to_col(&ts.schema().columns, pk_col_info);
        }
        if let Some(pk_col) = pk_col {
            let (new_ranges, range_fallback) =
                build_table_range_ref(&ts.access_condition, &rctx, &pk_col.ret_type, 0)?;
            // Go checks the cached ranges here (`Ranges: ts.Ranges`), not the new ones.
            if !is_safe_table_range_ref(
                &ts.access_condition,
                range_fallback,
                &ts.ranges,
                true,
                Some(&ts.ranges),
            ) {
                return Err(rebuild_err("rebuild to get an unsafe range"));
            }
            ranges = new_ranges;
        } else {
            if !ts.access_condition.is_empty() {
                return Err(rebuild_err(
                    "fail to build ranges, cannot get the primary key column",
                ));
            }
            ranges = full_int_range(false);
        }
    }

    if same_ranges(&ranges, &ts.ranges) {
        return Ok(None);
    }
    // Rebuild GroupedRanges if GroupByColIdxs is set
    let grouped_ranges = if !ts.group_by_col_idxs.is_empty() {
        group_ranges_by_cols(&ranges, &ts.group_by_col_idxs)?
    } else {
        ts.grouped_ranges.clone()
    };
    Ok(Some((ranges, grouped_ranges)))
}

/// Whether two range lists are the same (A3 spec §3.2: equal ranges are not written).
// glue: A3 spec §3.2
fn same_ranges(a: &[Range], b: &[Range]) -> bool {
    let same_datums = |x: &[Datum], y: &[Datum]| {
        x.len() == y.len() && x.iter().zip(y).all(|(p, q)| p.equals(Some(q)))
    };
    a.len() == b.len()
        && a.iter().zip(b).all(|(x, y)| {
            x.low_exclude == y.low_exclude
                && x.high_exclude == y.high_exclude
                && same_datums(&x.low_val, &y.low_val)
                && same_datums(&x.high_val, &y.high_val)
        })
}

/// buildRangeForIndexScan: the ranges (and grouped ranges) of `is` for the current parameters;
/// `None` when they are the cached ones (nothing to write).
// go: buildRangeForIndexScan L2 (returns the ranges instead of writing them; A3 spec §3.2)
pub fn build_range_for_index_scan(
    ctx: &PlanCtx<'_>,
    is: &PhysicalIndexScan,
) -> Result<Option<RebuiltRanges>, Error> {
    if is.idx_cols.is_empty() {
        if has_full_range(&is.ranges, false) {
            // the original range is already a full-range.
            let ranges = full_range();
            if same_ranges(&ranges, &is.ranges) {
                return Ok(None);
            }
            return Ok(Some((ranges, is.grouped_ranges.clone())));
        }
        return Err(rebuild_err("unexpected range for PhysicalIndexScan"));
    }

    let rctx = ctx.ranger_ctx();
    let res = detach_cond_and_build_range_for_index(
        &rctx,
        &is.access_condition,
        &is.idx_cols,
        &is.idx_col_lens,
        0,
    )?;
    if !is_safe_range(&is.access_condition, &res, false, Some(&is.ranges)) {
        return Err(rebuild_err("rebuild to get an unsafe range"));
    }
    let ranges = res.ranges;
    if same_ranges(&ranges, &is.ranges) {
        return Ok(None);
    }

    // Rebuild GroupedRanges if GroupByColIdxs is set
    let grouped_ranges = if !is.group_by_col_idxs.is_empty() {
        group_ranges_by_cols(&ranges, &is.group_by_col_idxs)?
    } else {
        is.grouped_ranges.clone()
    };
    Ok(Some((ranges, grouped_ranges)))
}

/// updateRange writes an index join's rebuilt ranges into its inner side: the scan itself,
/// or the scan at the bottom of a reader's chain (`TablePlans[0]` / `IndexPlans[0]`); any
/// other operator is left as is. `p` is a slot (path copying, A3 spec §3.2).
// go: updateRange L1 [M-PLAN]
pub fn update_range(p: &mut PhysicalPlanRef, ranges: &[Range], range_info: &str) {
    match p.kind() {
        PhysicalKind::TableScan => {
            let x = make_mut_plan(p)
                .as_any_mut()
                .downcast_mut::<PhysicalTableScan>()
                .expect("PhysicalTableScan");
            x.ranges = ranges.to_vec();
            x.range_info = range_info.to_owned();
        }
        PhysicalKind::IndexScan => {
            let x = make_mut_plan(p)
                .as_any_mut()
                .downcast_mut::<PhysicalIndexScan>()
                .expect("PhysicalIndexScan");
            x.ranges = ranges.to_vec();
            x.range_info = range_info.to_owned();
        }
        PhysicalKind::TableReader => {
            let x = p
                .as_any()
                .downcast_ref::<PhysicalTableReader>()
                .expect("PhysicalTableReader");
            let Some(chain) = &x.table_plan else {
                return;
            };
            let mut new_chain = Arc::clone(chain);
            update_chain_bottom(&mut new_chain, ranges, range_info);
            let x = make_mut_plan(p)
                .as_any_mut()
                .downcast_mut::<PhysicalTableReader>()
                .expect("PhysicalTableReader");
            x.table_plans = flatten_list_push_down_plan(&new_chain);
            x.table_plan = Some(new_chain);
        }
        PhysicalKind::IndexReader => {
            let x = p
                .as_any()
                .downcast_ref::<PhysicalIndexReader>()
                .expect("PhysicalIndexReader");
            let Some(chain) = &x.index_plan else {
                return;
            };
            let mut new_chain = Arc::clone(chain);
            update_chain_bottom(&mut new_chain, ranges, range_info);
            let x = make_mut_plan(p)
                .as_any_mut()
                .downcast_mut::<PhysicalIndexReader>()
                .expect("PhysicalIndexReader");
            x.index_plans = flatten_list_push_down_plan(&new_chain);
            x.index_plan = Some(new_chain);
        }
        PhysicalKind::IndexLookUpReader => {
            let x = p
                .as_any()
                .downcast_ref::<crate::core::physical_plans::PhysicalIndexLookUpReader>()
                .expect("PhysicalIndexLookUpReader");
            let Some(chain) = &x.index_plan else {
                return;
            };
            let mut new_chain = Arc::clone(chain);
            update_chain_bottom(&mut new_chain, ranges, range_info);
            let x = make_mut_plan(p)
                .as_any_mut()
                .downcast_mut::<crate::core::physical_plans::PhysicalIndexLookUpReader>()
                .expect("PhysicalIndexLookUpReader");
            let (flat, uno) = crate::core::initialize::flatten_tree_push_down_plan(&new_chain);
            x.index_plans = flat;
            x.index_plans_un_nature_orders = uno.unwrap_or_default();
            x.index_plan = Some(new_chain);
        }
        _ => {}
    }
}

/// `updateRange(x.TablePlans[0], ...)` on the reader's chain: the leaf of the chain, reached
/// through the chain's first children.
// glue: N1 §3 item 9 (TablePlans[0] is the bottom of the chain)
fn update_chain_bottom(p: &mut PhysicalPlanRef, ranges: &[Range], range_info: &str) {
    if p.children().is_empty() {
        update_range(p, ranges, range_info);
        return;
    }
    let mut first = true;
    map_children(p, |mut child| {
        if first {
            update_chain_bottom(&mut child, ranges, range_info);
        }
        first = false;
        child
    });
}

/// The embedded `PhysicalIndexJoin` of an index join of any of the three kinds (Go's
/// `&x.PhysicalIndexJoin`), for writing.
// glue: M-SELF (Go struct embedding of PhysicalIndexJoin)
fn index_join_mut(p: &mut dyn PhysicalPlan) -> &mut PhysicalIndexJoin {
    let any = p.as_any_mut();
    if any.is::<PhysicalIndexJoin>() {
        return any.downcast_mut::<PhysicalIndexJoin>().expect("checked");
    }
    if any.is::<PhysicalIndexHashJoin>() {
        return &mut any
            .downcast_mut::<PhysicalIndexHashJoin>()
            .expect("checked")
            .index_join;
    }
    &mut any
        .downcast_mut::<PhysicalIndexMergeJoin>()
        .expect("an index join")
        .index_join
}

/// The embedded `PhysicalIndexJoin` of an index join of any of the three kinds.
// glue: M-SELF (Go struct embedding of PhysicalIndexJoin)
fn index_join_of(p: &dyn PhysicalPlan) -> &PhysicalIndexJoin {
    let any = p.as_any();
    if let Some(x) = any.downcast_ref::<PhysicalIndexJoin>() {
        return x;
    }
    if let Some(x) = any.downcast_ref::<PhysicalIndexHashJoin>() {
        return &x.index_join;
    }
    &any.downcast_ref::<PhysicalIndexMergeJoin>()
        .expect("an index join")
        .index_join
}

/// The index join arms of `rebuildRange`: the index hash / merge joins rebuild their embedded
/// index join; the index join rebuilds its ranges (a mutable range is rebuilt for the current
/// parameters and written into the inner side, `updateRange`), then its children. The
/// `innerPlan` field follows the inner child (Go's pointer is the child itself).
// go-part: rebuildRange (case *PhysicalIndexHashJoin, *PhysicalIndexMergeJoin, *PhysicalIndexJoin)
fn rebuild_index_join_range(ctx: &mut PlanCtx<'_>, p: &mut PhysicalPlanRef) -> Result<(), Error> {
    let ij = index_join_of(p.as_ref());
    let mut ranges = ij.ranges.clone();
    ranges.rebuild(ctx)?;
    if let IndexJoinRanges::Mutable(mutable_range) = &ranges {
        let range_info = mutable_range.range_info.clone();
        let inner_idx = ij.inner_child_idx as usize;
        let mut inner_plan = Arc::clone(&p.children()[inner_idx]);
        update_range(&mut inner_plan, ranges.range(), &range_info);
        let node = make_mut_plan(p);
        node.children_mut()[inner_idx] = inner_plan;
        index_join_mut(node).ranges = ranges;
    }
    let mut err = None;
    map_children(p, |mut child| {
        if err.is_none()
            && let Err(e) = rebuild_range(ctx, &mut child)
        {
            err = Some(e);
        }
        child
    });
    if let Some(e) = err {
        return Err(e);
    }
    let ij = index_join_of(p.as_ref());
    let inner = &p.children()[ij.inner_child_idx as usize];
    if !ij
        .inner_plan
        .as_ref()
        .is_some_and(|ip| Arc::ptr_eq(ip, inner))
    {
        let inner = Arc::clone(inner);
        index_join_mut(make_mut_plan(p)).inner_plan = Some(inner);
    }
    Ok(())
}

/// Zero-clone equivalent of [`is_safe_range`] for [`build_table_range_ref`] where `range_fallback`
/// determines whether `remained_conds` is non-empty and `access_conds` was shortened (`rs-native-opt`).
// glue: zero-clone isSafeRange for build_table_range_ref (rs-native-opt)
fn is_safe_table_range_ref(
    access_conds: &[ExprRef],
    range_fallback: bool,
    rebuilt_ranges: &[Range],
    unsigned_int_handle: bool,
    original_range: Option<&[Range]>,
) -> bool {
    if (range_fallback && !access_conds.is_empty()) || rebuilt_ranges.is_empty() {
        return false;
    }
    if !access_conds.is_empty()
        && has_full_range(rebuilt_ranges, unsigned_int_handle)
        && original_range.is_some_and(|o| !has_full_range(o, unsigned_int_handle))
    {
        return false;
    }
    true
}

/// checkRebuiltRange checks whether the re-built range is safe.
/// To re-use a cached plan, the planner needs to rebuild the access range, but as
/// parameters change, some unsafe ranges may occur.
/// For example, the first time the planner can build a range `(2, 5)` from `a>2 and a<(?)5`, but if the
/// parameter changes to `(?)1`, then it'll get an unsafe range `(empty)`.
/// To make plan-cache safer, let the planner abandon the cached plan if it gets an unsafe range here.
// go: isSafeRange L1
pub fn is_safe_range(
    access_conds: &[ExprRef],
    rebuilt_result: &DetachRangeResult,
    unsigned_int_handle: bool,
    original_range: Option<&[Range]>,
) -> bool {
    if !rebuilt_result.remained_conds.is_empty() // the ranger generates some other extra conditions
        || rebuilt_result.access_conds.len() != access_conds.len() // not all access conditions are used
        || rebuilt_result.ranges.is_empty()
    // get an empty range
    {
        return false;
    }

    if !access_conds.is_empty() // if have accessConds, and
        && has_full_range(&rebuilt_result.ranges, unsigned_int_handle) // get an full range, and
        && original_range.is_some_and(|o| !has_full_range(o, unsigned_int_handle))
    // the original range is not a full range
    {
        return false;
    }

    true
}
