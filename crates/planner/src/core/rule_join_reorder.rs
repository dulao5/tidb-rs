//! go-file: pkg/planner/core/rule_join_reorder.go
//!
//! `JoinReOrderSolver` (block D09.10, join reorder; spec `specs/D09.10-join-reorder/spec.md`
//! §1, §3.3): with `tidb_opt_enable_advanced_join_reorder` ON (the v8.5.8 default) the rule
//! runs the new framework (`joinorder`). The legacy framework (`optimizeRecursive`, the
//! greedy / DP solvers and the projection inlining of `rule_join_reorder*.go`) is not
//! ported: with the variable OFF the rule returns `blocked-by:X`, never the new framework.

use tidb_base::Error;
use tidb_base::blocked::blocked;

use crate::arena::PlanId;
use crate::base::LogicalOptRule;
use crate::core::joinorder;
use crate::planctx::PlanCtx;
use crate::util::optimizetrace::LogicalOptimizeOp;

/// JoinReOrderSolver is used to reorder the join nodes in a logical plan.
#[derive(Clone, Copy, Debug, Default)]
pub struct JoinReOrderSolver;

impl LogicalOptRule for JoinReOrderSolver {
    /// Optimize implements the base.LogicalOptRule.<0th> interface.
    // go: JoinReOrderSolver.Optimize L2 (the legacy framework is not ported: blocked, spec §3.3)
    fn optimize(
        &self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        _opt: &LogicalOptimizeOp,
    ) -> Result<(PlanId, bool), Error> {
        if ctx.vars.tidb_opt_enable_advanced_join_reorder {
            let p = joinorder::optimize(ctx, p)?;
            return Ok((p, false));
        }
        // glue: blocked-by:EXC.B (JoinReOrderSolver.optimizeRecursive: the legacy join reorder framework, run only when tidb_opt_enable_advanced_join_reorder is OFF, is not ported)
        Err(blocked(
            "EXC.B",
            "the legacy join reorder (tidb_opt_enable_advanced_join_reorder = OFF)",
        ))
    }

    /// Name implements the base.LogicalOptRule.<1st> interface.
    // go: JoinReOrderSolver.Name L1
    fn name(&self) -> &'static str {
        "join_reorder"
    }
}
