//! go-file: pkg/expression/aggregation/explain.go
//!
//! `ExplainAggFunc` (block D08.11): formats an aggregate function descriptor for EXPLAIN output.

use crate::ast_funcs as ast;
use crate::context::EvalContext;

use super::descriptor::AggFuncDesc;

/// ExplainAggFunc generates explain information for an aggregation function.
// go: ExplainAggFunc L1
pub fn explain_agg_func(ctx: &dyn EvalContext, agg: &AggFuncDesc, normalized: bool) -> String {
    let mut buffer = Vec::new();
    // failpoint "show-agg-mode": test-only failpoint in Go, always false in production.
    buffer.extend_from_slice(agg.name.as_bytes());
    buffer.push(b'(');

    if agg.has_distinct {
        buffer.extend_from_slice(b"distinct ");
    }
    for (i, arg) in agg.args.iter().enumerate() {
        if agg.name == ast::AggFuncGroupConcat && i == agg.args.len() - 1 {
            if !agg.order_by_items.is_empty() {
                buffer.extend_from_slice(b" order by ");
                for (j, item) in agg.order_by_items.iter().enumerate() {
                    if normalized {
                        buffer.extend_from_slice(&item.expr.explain_normalized_info());
                    } else {
                        buffer.extend_from_slice(&item.expr.explain_info(ctx));
                    }
                    if item.desc {
                        buffer.extend_from_slice(b" desc");
                    }
                    if j + 1 < agg.order_by_items.len() {
                        buffer.extend_from_slice(b", ");
                    }
                }
            }
            buffer.extend_from_slice(b" separator ");
        } else if i != 0 {
            buffer.extend_from_slice(b", ");
        }
        if normalized {
            buffer.extend_from_slice(&arg.explain_normalized_info());
        } else {
            buffer.extend_from_slice(&arg.explain_info(ctx));
        }
    }
    buffer.push(b')');
    String::from_utf8_lossy(&buffer).into_owned()
}
