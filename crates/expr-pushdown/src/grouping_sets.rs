//! go-file: pkg/expression/grouping_sets.go
//!
//! `GroupingSet.ToPB` and `GroupingSets.ToPB` (the rest of the file is
//! `tidb_expression::grouping_sets`): free functions here because the protobuf conversion
//! lives in this crate (N0 rule 6, as D08.11 §4.8 does). Go's `kv.Client` and `EvalContext`
//! come with the expressions' `EvalState` (N4 §3.4).

use tidb_base::Error;
use tidb_expression::EvalContext;
use tidb_expression::expression::EvalState;
use tidb_expression::grouping_sets::{GroupingSet, GroupingSets};
use tidb_kv::kv::Client;

use crate::expr_to_pb::expressions_to_pb_list;

/// ToPB is used to convert current grouping set to pb constructor.
// go: GroupingSet.ToPB L1
pub fn grouping_set_to_pb(
    gs: &GroupingSet,
    ctx: &dyn EvalContext,
    st: &EvalState,
    client: &dyn Client,
) -> Result<tipb::GroupingSet, Error> {
    let mut res = tipb::GroupingSet::default();
    for g_exprs in &gs.0 {
        let g_exprs_pb = expressions_to_pb_list(ctx, st, &g_exprs.0, client)?;
        let mut ge = tipb::GroupingExpr::default();
        ge.set_grouping_expr(g_exprs_pb.into());
        res.mut_grouping_exprs().push(ge);
    }
    Ok(res)
}

/// ToPB is used to convert current grouping sets to pb constructor.
// go: GroupingSets.ToPB L1
pub fn grouping_sets_to_pb(
    gss: &GroupingSets,
    ctx: &dyn EvalContext,
    st: &EvalState,
    client: &dyn Client,
) -> Result<Vec<tipb::GroupingSet>, Error> {
    let mut res = Vec::with_capacity(gss.0.len());
    for gs in &gss.0 {
        let one = grouping_set_to_pb(gs, ctx, st, client)?;
        res.push(one);
    }
    Ok(res)
}
