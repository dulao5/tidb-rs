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
