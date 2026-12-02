//! go-file: pkg/planner/core/plan_clone_utils.go
//!
//! Logical-plan subtree cloning helpers (block D10.9; `cloneAggregation` is ported here for
//! aggregation post-processing, while the full `cloneLogicalSubtree` for Join/Apply belongs to
//! `VS-Join`).

use crate::arena::PlanId;
use crate::base::LogicalPlan;
use crate::logicalop::base_logical_plan::new_base_logical_plan;
use crate::logicalop::logical_aggregation::LogicalAggregation;
use crate::logicalop::logical_schema_producer::LogicalSchemaProducer;
use crate::planctx::PlanCtx;

/// `cloneAggregation`: creates a shallow clone of a [`LogicalAggregation`] node in the arena,
/// with a fresh plan ID and independent schema, aggregate-function, group-by, and children
/// slices.
///
/// Children are cloned through `clone_child` (Go calls `cloneWithChildren`, which dispatches
/// through `cloneLogicalSubtree` for Join/Apply; when `clone_child` returns `None`, cloning
/// aborts cleanly with `None`).
// go: cloneAggregation L2 (takes a child-cloning callback because cloneLogicalSubtree for Join/Apply belongs to VS-Join)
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
        max_one_row,
        schema,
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
            agg.base.max_one_row,
            agg.schema(&ctx.arena).clone_schema(),
            agg.agg_funcs.clone(),
            agg.group_by_items.clone(),
            agg.prefer_agg_type,
            agg.prefer_agg_to_cop,
            agg.possible_properties.clone(),
            agg.input_count,
            agg.no_cop_push_down,
        )
    };

    let mut base = new_base_logical_plan(ctx, tp, offset);
    base.max_one_row = max_one_row;
    base.children = children;
    let clone = LogicalAggregation {
        base,
        sp: LogicalSchemaProducer::new(Some(schema)),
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
