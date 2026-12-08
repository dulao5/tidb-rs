//! go-file: pkg/planner/util/coreusage/correlated_misc.go
//! go-file: pkg/planner/util/coreusage/cast_misc.go
//!
//! The physical-plan helpers of `pkg/planner/util/coreusage`: correlated columns extraction
//! and wrapping cast functions for aggregate arguments.

use std::sync::Arc;

use tidb_base::Error;
use tidb_expression::aggregation::{AggFuncDesc, AggFunctionMode};
use tidb_expression::context::BuildContext;
use tidb_expression::{CorrelatedColumn, Schema};

use crate::arena::{PlanArena, PlanId};
use crate::base::PhysicalPlan;

/// ExtractCorrelatedCols4LogicalPlan recursively extracts all of the correlated columns
/// from a plan tree by calling base.LogicalPlan.ExtractCorrelatedCols.
// go: ExtractCorrelatedCols4LogicalPlan L1 [M-PLAN]
pub fn extract_correlated_cols4_logical_plan(
    arena: &PlanArena,
    id: PlanId,
) -> Vec<Arc<CorrelatedColumn>> {
    let p = arena.get(id);
    let mut cor_cols = p.extract_correlated_cols_in(arena);
    for &child in p.children() {
        cor_cols.extend(extract_correlated_cols4_logical_plan(arena, child));
    }
    cor_cols
}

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

/// ExtractCorColumnsBySchema4LogicalPlan only extracts the correlated columns that match
/// the specified schema.
// go: ExtractCorColumnsBySchema4LogicalPlan L1 [M-PLAN]
pub fn extract_cor_columns_by_schema4_logical_plan(
    arena: &PlanArena,
    id: PlanId,
    schema: &Schema,
) -> Vec<Arc<CorrelatedColumn>> {
    let cor_cols = extract_correlated_cols4_logical_plan(arena, id);
    extract_cor_columns_by_schema(&cor_cols, schema, false)
}

/// ExtractCorColumnsBySchema4PhysicalPlan only extracts the correlated columns that match
/// the specified schema.
// go: ExtractCorColumnsBySchema4PhysicalPlan L1
pub fn extract_cor_columns_by_schema4_physical_plan(
    p: &dyn PhysicalPlan,
    schema: &Schema,
) -> Vec<Arc<CorrelatedColumn>> {
    let cor_cols = extract_correlated_cols4_physical_plan(p);
    extract_cor_columns_by_schema(&cor_cols, schema, true)
}

/// ExtractCorColumnsBySchema only extracts the correlated columns that match the specified
/// schema.
///
/// In Rust `CorrelatedColumn.slot` is `CorrSlot(column.unique_id)` (N4 §3.4) rather than a
/// shared `*types.Datum` pointer, so matching columns automatically share the same slot
/// without mutating the input `cor_cols`.
// go: ExtractCorColumnsBySchema L2 (CorrSlot(unique_id) replaces Go's shared *types.Datum pointer, N4 §3.4)
pub fn extract_cor_columns_by_schema(
    cor_cols: &[Arc<CorrelatedColumn>],
    schema: &Schema,
    resolve_index: bool,
) -> Vec<Arc<CorrelatedColumn>> {
    let mut result_cor_cols: Vec<Option<CorrelatedColumn>> = vec![None; schema.len()];
    for cor_col in cor_cols {
        let idx = schema.column_index(&cor_col.column);
        if idx >= 0 {
            let idx = idx as usize;
            if result_cor_cols[idx].is_none() {
                result_cor_cols[idx] = Some(CorrelatedColumn::new((*schema.columns[idx]).clone()));
            }
        }
    }
    let mut out = Vec::new();
    for mut col in result_cor_cols.into_iter().flatten() {
        if resolve_index {
            col.column.index = schema.column_index(&col.column);
        }
        out.push(Arc::new(col));
    }
    out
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
