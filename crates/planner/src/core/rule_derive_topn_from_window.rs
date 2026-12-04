//! go-file: pkg/planner/core/rule_derive_topn_from_window.go
//!
//! The rule wrapper of `DeriveTopN` (block D09.11, TopN / Limit push down and derivation):
//! the plan builder sets its flag for every query with a WHERE clause, so the optimizer
//! driver (D09.13) runs it. `LogicalSelection.DeriveTopN` calls the window checks
//! (`checkPartitionBy`, `windowIsTopN`) for a filter over a window function.
//!
//! One difference from Go (ruling R52, tidb-rs #731, specs/D09.11-topn-derive §4): a window
//! without a frame is not a TopN. Go reads `child.Frame.Type` at
//! `rule_derive_topn_from_window.go:103` and panics on the nil frame that `row_number()`
//! has when `tidb_enable_pipelined_window_function` is off (`logical_plan_builder.go:7421`).

use tidb_base::Error;
use tidb_base::kv::TiFlash;
use tidb_expression::util::find_upper_bound;
use tidb_parser::ast;

use crate::arena::PlanId;
use crate::base::{self, LogicalOptRule, LogicalPlan};
use crate::logicalop::{DataSource, LogicalSelection, LogicalWindow};
use crate::planctx::PlanCtx;
use crate::util::optimizetrace::LogicalOptimizeOp;

/// DeriveTopNFromWindow pushes down the topN or limit. In the future we will remove the limit from `requiredProperty` in CBO phase.
#[derive(Clone, Copy, Debug, Default)]
pub struct DeriveTopNFromWindow;

/// checkPartitionBy mainly checks if partition by of window function is a prefix of
/// data order (clustered index) of the data source. TiFlash is allowed only for empty partition by.
// go: checkPartitionBy L1
fn check_partition_by(p: &LogicalWindow, d: &DataSource) -> bool {
    // No window partition by. We are OK.
    if p.partition_by.is_empty() {
        return true;
    }

    // Table not clustered and window has partition by. Can not do the TopN push down.
    let Some(handle_cols) = &d.handle_cols else {
        return false;
    };

    if p.partition_by.len() as isize > handle_cols.num_cols() {
        return false;
    }

    for (i, col) in p.partition_by.iter().enumerate() {
        // `GetCol(i)` is in range: `i < NumCols()` (checked above).
        let handle_col = handle_cols
            .get_col(i as isize)
            .expect("handle column index below NumCols");
        if !col.col.equal_col(handle_col) {
            return false;
        }
    }
    true
}

/// ```text
///         Check the following pattern of filter over row number window function:
///   - Filter is simple condition of row_number < value or row_number <= value
///   - The window function is a simple row number
///   - With default frame: rows between current row and current row. Check is not necessary since
///     current row is only frame applicable to row number
///   - Child is a data source with no tiflash option.
/// ```
///
/// `p` is the `LogicalSelection` (Go's `lp.(*logicalop.LogicalSelection)`), detached from the
/// arena while its `DeriveTopN` runs; its children are in `ctx.arena`.
// go: windowIsTopN L2 (a window without a frame is not a TopN: Go dereferences the nil Frame at rule_derive_topn_from_window.go:103 and panics; ruling R52, #731)
pub fn window_is_top_n(p: &LogicalSelection, ctx: &PlanCtx<'_>) -> (bool, u64) {
    // Check if child is window function.
    let Some(child) = ctx.arena.downcast_ref::<LogicalWindow>(p.children()[0]) else {
        return (false, 0);
    };

    if p.conditions.len() != 1 {
        return (false, 0);
    }

    // Check if filter is column < constant or column <= constant. If it is in this form find column and constant.
    let (column, limit_value) = find_upper_bound(&p.conditions[0]);
    let Some(column) = column else {
        return (false, 0);
    };
    if limit_value <= 0 {
        return (false, 0);
    }

    // Check if filter on window function
    let window_columns = child.get_window_result_columns(&ctx.arena);
    if window_columns.len() != 1 || !column.equal_col(&window_columns[0]) {
        return (false, 0);
    }

    let grand_child = child.children()[0];
    let Some(data_source) = ctx.arena.downcast_ref::<DataSource>(grand_child) else {
        return (false, 0);
    };

    // Give up if TiFlash is one possible access path of all. Pushing down window aggregation is good enough in this case.
    for path in &data_source.all_possible_access_paths {
        if path.store_type == TiFlash {
            return (false, 0);
        }
    }

    // R52: a window without a frame (`child.Frame == nil`) gives `false` here; Go panics on
    // it. Go always sets `Start` and `End` of a non-nil frame (`buildWindowFunctionFrame`,
    // logical_plan_builder.go:7107-7116), as the Rust builder does.
    if child.window_func_descs.len() == 1
        && child.window_func_descs[0].name == "row_number"
        && child.frame.as_ref().is_some_and(|frame| {
            let start = frame
                .start
                .as_ref()
                .expect("a window frame has a start bound");
            let end = frame.end.as_ref().expect("a window frame has an end bound");
            frame.tp == ast::FrameType::Rows
                && start.tp == ast::BoundType::CurrentRow
                && end.tp == ast::BoundType::CurrentRow
        })
        && check_partition_by(child, data_source)
    {
        return (true, limit_value as u64);
    }
    (false, 0)
}

impl LogicalOptRule for DeriveTopNFromWindow {
    /// Optimize implements base.LogicalOptRule.<0th> interface.
    // go: DeriveTopNFromWindow.Optimize L1
    fn optimize(
        &self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        opt: &LogicalOptimizeOp,
    ) -> Result<(PlanId, bool), Error> {
        let plan_changed = false;
        Ok((base::derive_top_n(ctx, p, opt)?, plan_changed))
    }

    /// Name implements base.LogicalOptRule.<1st> interface.
    // go: DeriveTopNFromWindow.Name L1
    fn name(&self) -> &'static str {
        "derive_topn_from_window"
    }
}
