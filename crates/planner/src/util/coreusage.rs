//! go-file: pkg/planner/util/coreusage/correlated_misc.go
//! go-file: pkg/planner/util/coreusage/cast_misc.go
//!
//! The physical-plan helpers of `pkg/planner/util/coreusage`: correlated columns extraction
//! and wrapping cast functions for aggregate arguments.

use std::sync::Arc;

use tidb_base::Error;
use tidb_expression::CorrelatedColumn;
use tidb_expression::aggregation::{AggFuncDesc, AggFunctionMode};
use tidb_expression::context::BuildContext;

use crate::base::PhysicalPlan;

/// ExtractCorrelatedCols4PhysicalPlan recursively extracts all of the correlated columns
/// from a plan tree by calling PhysicalPlan.ExtractCorrelatedCols.
// go: ExtractCorrelatedCols4PhysicalPlan L1
pub fn extract_correlated_cols4_physical_plan(p: &dyn PhysicalPlan) -> Vec<Arc<CorrelatedColumn>> {
    let mut cor_cols = p.extract_correlated_cols();
    for child in p.children() {
        cor_cols.extend(extract_correlated_cols4_physical_plan(child.as_ref()));
    }
    cor_cols
}

/// WrapCastForAggFuncs wraps the args of an aggregate function with a cast function.
/// If the mode is FinalMode or Partial2Mode, we do not need to wrap cast upon the args,
/// since the types of the args are already the expected.
// go: pkg/planner/util/coreusage/cast_misc.go WrapCastForAggFuncs L1 [M-ERR]
pub fn wrap_cast_for_agg_funcs(
    ctx: &dyn BuildContext,
    agg_funcs: &mut [AggFuncDesc],
) -> Result<(), Error> {
    for agg_func in agg_funcs {
        if agg_func.mode != AggFunctionMode::FinalMode
            && agg_func.mode != AggFunctionMode::Partial2Mode
        {
            agg_func.wrap_cast_for_agg_args(ctx)?;
        }
    }
    Ok(())
}
