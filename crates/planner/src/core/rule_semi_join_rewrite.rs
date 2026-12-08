//! go-file: pkg/planner/core/rule_semi_join_rewrite.go
//!
//! `SemiJoinRewriter`: rewrites non-correlated `SemiJoin` to `InnerJoin` with a distinct
//! `LogicalAggregation` when `SEMI_JOIN_REWRITE()` or `tidb_opt_enable_semi_join_rewrite` is set.

use tidb_base::Error;

use crate::arena::{PlanId, with_detached};
use crate::base::{LogicalKind, LogicalOptRule};
use crate::logicalop::LogicalJoin;
use crate::planctx::PlanCtx;
use crate::util::optimizetrace::LogicalOptimizeOp;

/// SemiJoinRewriter rewrites semi join to inner join with aggregation.
/// Note: This rewriter is only used for exists subquery.
/// And it also requires the hint `SEMI_JOIN_REWRITE` or variable `tidb_opt_enable_semi_join_rewrite`
/// to be set.
#[derive(Clone, Copy, Debug, Default)]
pub struct SemiJoinRewriter;

impl LogicalOptRule for SemiJoinRewriter {
    /// Optimize implements `base.LogicalOptRule`.
    // go: SemiJoinRewriter.Optimize L1 [M-PLAN, M-CTX]
    fn optimize(
        &self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        _opt: &LogicalOptimizeOp,
    ) -> Result<(PlanId, bool), Error> {
        let plan_changed = false;
        let new_logical_plan = self.recursive_plan(ctx, p)?;
        Ok((new_logical_plan, plan_changed))
    }

    /// Name implements `base.LogicalOptRule`.
    // go: SemiJoinRewriter.Name L1
    fn name(&self) -> &'static str {
        "semi_join_rewrite"
    }
}

impl SemiJoinRewriter {
    // go: SemiJoinRewriter.recursivePlan L1 [M-PLAN, M-CTX]
    fn recursive_plan(&self, ctx: &mut PlanCtx<'_>, p: PlanId) -> Result<PlanId, Error> {
        if ctx.arena.get(p).kind() == LogicalKind::CTE {
            return Ok(p);
        }
        let children: Vec<PlanId> = ctx.arena.get(p).children().to_vec();
        let mut new_children = Vec::with_capacity(children.len());
        for child in children {
            let new_child = self.recursive_plan(ctx, child)?;
            new_children.push(new_child);
        }
        ctx.arena.get_mut(p).set_children(new_children);
        if ctx.arena.get(p).kind() != LogicalKind::Join {
            return Ok(p);
        }
        with_detached(ctx, p, |node, ctx| {
            node.as_any_mut()
                .downcast_mut::<LogicalJoin>()
                .expect("LogicalJoin")
                .semi_join_rewrite(ctx, p)
        })
    }
}
