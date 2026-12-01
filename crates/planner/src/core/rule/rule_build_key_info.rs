//! go-file: pkg/planner/core/rule/rule_build_key_info.go
//!
//! `BuildKeySolver` (block D09.13): populates `Schema.Keys`, `Schema.UniqueKeys`, and
//! `maxOneRow` bottom-up across the logical plan tree.

use tidb_base::Error;

use crate::arena::PlanId;
use crate::base::LogicalOptRule;
use crate::planctx::PlanCtx;
use crate::util::optimizetrace::LogicalOptimizeOp;

/// BuildKeySolver is used to build key info for logical plan.
#[derive(Clone, Copy, Debug, Default)]
pub struct BuildKeySolver;

impl LogicalOptRule for BuildKeySolver {
    /// Name implements base.LogicalOptRule.<0th> interface.
    // go: BuildKeySolver.Name L1
    fn name(&self) -> &'static str {
        "build_keys"
    }

    /// Optimize implements base.LogicalOptRule.<1st> interface.
    // go: BuildKeySolver.Optimize L1
    fn optimize(
        &self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        _opt: &LogicalOptimizeOp,
    ) -> Result<(PlanId, bool), Error> {
        let plan_changed = false;
        build_key_info(ctx, p);
        Ok((p, plan_changed))
    }
}

/// buildKeyInfo recursively calls base.LogicalPlan's BuildKeyInfo method.
// go: buildKeyInfo L1 [M-PLAN]
pub fn build_key_info(ctx: &mut PlanCtx<'_>, lp: PlanId) {
    let children = ctx.arena.get(lp).children().to_vec();
    for child in children {
        build_key_info(ctx, child);
    }
    crate::base::build_key_info(ctx, lp);
}
