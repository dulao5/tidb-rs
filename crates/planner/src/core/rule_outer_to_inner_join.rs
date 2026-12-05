//! go-file: pkg/planner/core/rule_outer_to_inner_join.go
//!
//! The outer-to-inner join rule (block D09.8). In v8.5.8 nothing sets
//! `FlagConvertOuterToInnerJoin` (it is only defined in `rule/logical_rules.go`), so the rule
//! is in the rule list but never runs; the join's `ConvertOuterToInnerJoin` (the join
//! builder's part B, D09.3) does the work when it is called.

use tidb_base::Error;

use crate::arena::PlanId;
use crate::base::{self, LogicalOptRule};
use crate::planctx::PlanCtx;
use crate::util::optimizetrace::LogicalOptimizeOp;

/// ConvertOuterToInnerJoin converts outer to inner joins if the unmtaching rows are filtered.
#[derive(Clone, Copy, Debug, Default)]
pub struct ConvertOuterToInnerJoin;

impl LogicalOptRule for ConvertOuterToInnerJoin {
    /// Optimize implements base.LogicalOptRule.<0th> interface.
    /// convertOuterToInnerJoin is refactoring of the outer to inner join logic that used to be part of predicate push down.
    /// The rewrite passes down predicates from selection (WHERE clause) and join predicates (ON clause).
    /// All nodes except LogicalJoin are pass through where the rewrite is done for the child and nothing for the node itself.
    /// The main logic is applied for joins:
    ///  1. Traversal is preorder and the passed down predicate is checked for the left/right after join
    ///  2. The ON clause and passed down predicate (from higher selects or joins) are comined and applied to join children.
    ///     This logic depends on the join type with the following logic:
    ///     - For left/right outer joins, the ON clause an be applied only on the inner side (null producing side)
    ///     - For inner/semi joins, the ON clause can be applied on both children
    ///     - For anti semi joins, ON clause applied only on left side
    ///     - For all other cases, do not pass ON clause.
    ///
    /// An `Err` is a `blocked` boundary met by `IsNullRejected` (Go returns no error).
    // go: ConvertOuterToInnerJoin.Optimize L1 [M-PLAN]
    fn optimize(
        &self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        _opt: &LogicalOptimizeOp,
    ) -> Result<(PlanId, bool), Error> {
        let plan_changed = false;
        Ok((
            base::convert_outer_to_inner_join(ctx, p, Vec::new())?,
            plan_changed,
        ))
    }

    /// Name implements base.LogicalOptRule.<1st> interface.
    // go: ConvertOuterToInnerJoin.Name L1
    fn name(&self) -> &'static str {
        "convert_outer_to_inner_joins"
    }
}
