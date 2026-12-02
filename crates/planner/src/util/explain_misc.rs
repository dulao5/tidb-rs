//! go-file: pkg/planner/util/explain_misc.go
//!
//! The EXPLAIN text of ORDER BY / PARTITION BY items.

use tidb_expression::EvalContext;

use crate::property::SortItem;
use crate::util::ByItems;

/// ExplainByItems generates explain information for ByItems.
// go: ExplainByItems L1
pub fn explain_by_items(ctx: &dyn EvalContext, buffer: &mut String, by_items: &[ByItems]) {
    for (i, item) in by_items.iter().enumerate() {
        let expr_bytes = item.expr.explain_info(ctx);
        let expr_s = String::from_utf8_lossy(&expr_bytes);
        if item.desc {
            buffer.push_str(&format!("{expr_s}:desc"));
        } else {
            buffer.push_str(&expr_s);
        }

        if i + 1 < by_items.len() {
            buffer.push_str(", ");
        }
    }
}

/// ExplainPartitionBy produce text for p.PartitionBy. Common for window functions and TopN.
// go: ExplainPartitionBy L1
pub fn explain_partition_by(
    ctx: &dyn EvalContext,
    buffer: &mut String,
    partition_by: &[SortItem],
    normalized: bool,
) {
    if !partition_by.is_empty() {
        buffer.push_str("partition by ");
        for (i, item) in partition_by.iter().enumerate() {
            buffer.push_str(&String::from_utf8_lossy(
                &item.col.column_explain_info(ctx, normalized),
            ));
            if i + 1 < partition_by.len() {
                buffer.push_str(", ");
            }
        }
    }
}
