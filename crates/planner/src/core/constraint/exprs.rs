//! go-file: pkg/planner/core/constraint/exprs.go
//!
//! `DeleteTrueExprs`, called by predicate push down (D09.8); `DeleteTrueExprsBySchema` and
//! its helper, called by the join's predicate push down (the join builder's part B).

use std::sync::Arc;

use tidb_base::mysql::has_not_null_flag;
use tidb_expression::constant_fold::maybe_over_optimized4_plan_cache;
use tidb_expression::{Expr, ExprRef, Schema};
use tidb_parser::ast::funcs as ast_funcs;
use tidb_sessionctx::exprctx::EvalContext;

use crate::planctx::PlanCtx;

/// DeleteTrueExprs deletes the surely true expressions. Go passes the plan for
/// `p.SCtx()`; here the context is the `PlanCtx` (`M-CTX`).
// go: DeleteTrueExprs L1 [M-CTX]
pub fn delete_true_exprs(ctx: &PlanCtx<'_>, conds: &[ExprRef]) -> Vec<ExprRef> {
    let mut new_conds = Vec::with_capacity(conds.len());
    for cond in conds {
        let Expr::Constant(con) = &**cond else {
            new_conds.push(Arc::clone(cond));
            continue;
        };
        if maybe_over_optimized4_plan_cache(&*ctx.expr_ctx, std::slice::from_ref(cond)) {
            new_conds.push(Arc::clone(cond));
            continue;
        }
        let sc = ctx.vars.stmt_ctx();
        let (is_true, err) = con.value.to_bool(&sc.type_ctx());
        if err.is_ok() && is_true == 1 {
            continue;
        }
        new_conds.push(Arc::clone(cond));
    }
    new_conds
}

/// DeleteTrueExprsBySchema delete true expressions such as not(isnull(not null column)).
/// It is used in the predicate pushdown optimization to remove unnecessary conditions which will be pushed down to child operators.
// go: DeleteTrueExprsBySchema L1
pub fn delete_true_exprs_by_schema(
    ctx: &dyn EvalContext,
    schema: &Schema,
    mut conds: Vec<ExprRef>,
) -> Vec<ExprRef> {
    conds.retain(|item| {
        if let Some(expr) = item.as_scalar_function()
            && expr.func_name.l == ast_funcs::UnaryNot
        {
            let args = expr.get_args();
            if args.len() == 1 {
                // If the expression is `not(isnull(not null column))`, we can remove it.
                return !is_null_with_not_null_column(ctx, schema, &args[0]);
            }
        }
        true
    });
    conds
}

/// isNullWithNotNullColumn checks if the expression is `isnull(not null column)`.
// go: isNullWithNotNullColumn L1
fn is_null_with_not_null_column(ctx: &dyn EvalContext, schema: &Schema, expr: &ExprRef) -> bool {
    if let Some(e) = expr.as_scalar_function()
        && e.func_name.l == ast_funcs::IsNull
    {
        let args = e.get_args();
        if args.len() == 1
            && let Some(col) = args[0].as_column()
            && let Some(retrieve_column) = schema.retrieve_column(col)
        {
            let _ = ctx; // Go: `retrieveColumn.GetType(ctx)`; a column's type needs no context.
            return has_not_null_flag(retrieve_column.get_type().get_flag());
        }
    }
    false
}
