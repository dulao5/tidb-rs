//! go-file: pkg/planner/core/rule_resolve_grouping_expand.go
//!
//! `ResolveExpand`: the last logical rule, generating the level projections of the ROLLUP
//! Expand operator once column pruning is done (block D09.13, ported with D09.4 part C, spec
//! §3.7).

use tidb_base::Error;

use crate::arena::PlanId;
use crate::base::LogicalOptRule;
use crate::logicalop::LogicalExpand;
use crate::planctx::PlanCtx;
use crate::util::optimizetrace::LogicalOptimizeOp;

/// ResolveExpand generating Expand projection list when all the logical optimization is done.
#[derive(Clone, Copy, Debug, Default)]
pub struct ResolveExpand;

impl LogicalOptRule for ResolveExpand {
    /// Optimize implements the base.LogicalOptRule.<0th> interface.
    /// Expand operator itself is kind like a projection, while difference is that it has a
    /// multi projection list, named as leveled projection.
    // go: ResolveExpand.Optimize L1 [M-PLAN]
    fn optimize(
        &self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        opt: &LogicalOptimizeOp,
    ) -> Result<(PlanId, bool), Error> {
        let plan_changed = false;
        // As you see, Expand's leveled projection should be built after all column-prune is done. So we just make generating-leveled-projection
        // as the last rule of logical optimization, which is more clear. (spark has column prune action before building expand)
        let new_logical_plan = gen_expand(ctx, p, opt)?;
        Ok((new_logical_plan, plan_changed))
    }

    /// Name implements the base.LogicalOptRule.<1st> interface.
    // go: ResolveExpand.Name L1
    fn name(&self) -> &'static str {
        "resolve_expand"
    }
}

/// Go only passes `opt` down the recursion.
// go: genExpand L1 [M-PLAN]
fn gen_expand(ctx: &mut PlanCtx<'_>, p: PlanId, _opt: &LogicalOptimizeOp) -> Result<PlanId, Error> {
    let children = ctx.arena.get(p).children().to_vec();
    for (i, child) in children.into_iter().enumerate() {
        let np = gen_expand(ctx, child, _opt)?;
        ctx.arena.get_mut(p).set_child(i, np);
    }
    if let Some(expand) = ctx.arena.downcast_mut::<LogicalExpand>(p) {
        expand.gen_level_projections();
    }
    Ok(p)
}
