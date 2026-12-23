//! go-file: pkg/expression/explain.go
//!
//! Expression EXPLAIN text formatting (block D08.12): `ScalarFunction`, `Column`, `Constant`,
//! `ExplainExpressionList`, `SortedExplainExpressionList*`, `ExplainColumnList`.

#![allow(non_upper_case_globals)]

use std::sync::Arc;

use tidb_base::errors::{RedactLogDisable, RedactLogEnable, RedactLogMarker};
use tidb_base::redact;
use tidb_chunk::Row;
use tidb_model::ExtraPhysTblIDName;
use tidb_types::datum::{
    Datum, KindBinaryLiteral, KindBytes, KindMysqlBit, KindMysqlEnum, KindMysqlJSON, KindMysqlSet,
    KindNull, KindString,
};

use crate::column::Column;
use crate::constant::Constant;
use crate::context::{EvalContext, ParamValues};
use crate::expression::{EvalState, Expr, ExprRef};
use crate::scalar_function::{ScalarFunction, ast_func};
use crate::schema::Schema;

impl Expr {
    /// ExplainInfo implements the Expression interface.
    // glue: dispatch (Expression.ExplainInfo)
    pub fn explain_info(&self, ctx: &dyn EvalContext) -> Vec<u8> {
        match self {
            Expr::Column(c) => c.explain_info(ctx),
            Expr::CorrelatedColumn(c) => c.column.explain_info(ctx),
            Expr::Constant(c) => c.explain_info(ctx),
            Expr::ScalarFunction(sf) => sf.explain_info(ctx),
            Expr::ScalarSubQuery(s) => s.display_string().into_bytes(),
        }
    }

    /// ExplainNormalizedInfo implements the Expression interface.
    // glue: dispatch (Expression.ExplainNormalizedInfo)
    pub fn explain_normalized_info(&self) -> Vec<u8> {
        match self {
            Expr::Column(c) => c.explain_normalized_info(),
            Expr::CorrelatedColumn(c) => c.column.explain_normalized_info(),
            Expr::Constant(c) => c.explain_normalized_info(),
            Expr::ScalarFunction(sf) => sf.explain_normalized_info(),
            Expr::ScalarSubQuery(s) => s.display_string().into_bytes(),
        }
    }

    /// ExplainNormalizedInfo4InList implements the Expression interface.
    // glue: dispatch (Expression.ExplainNormalizedInfo4InList)
    pub fn explain_normalized_info4_in_list(&self) -> Vec<u8> {
        match self {
            Expr::Column(c) => c.explain_normalized_info4_in_list(),
            Expr::CorrelatedColumn(c) => c.column.explain_normalized_info4_in_list(),
            Expr::Constant(c) => c.explain_normalized_info4_in_list(),
            Expr::ScalarFunction(sf) => sf.explain_normalized_info4_in_list(),
            // Go's ScalarSubQueryExpr inherits Constant.ExplainNormalizedInfo4InList ("?").
            Expr::ScalarSubQuery(s) => s.constant.explain_normalized_info4_in_list(),
        }
    }
}

impl ScalarFunction {
    /// ExplainInfo implements the Expression interface.
    // go: ScalarFunction.ExplainInfo L1
    pub fn explain_info(&self, ctx: &dyn EvalContext) -> Vec<u8> {
        self.explain_info_impl(Some(ctx), false)
    }

    // go: ScalarFunction.explainInfo L1
    fn explain_info_impl(&self, ctx: Option<&dyn EvalContext>, normalized: bool) -> Vec<u8> {
        // we only need ctx for non-normalized explain info.
        debug_assert!(normalized || ctx.is_some());
        let mut buffer = Vec::new();
        buffer.extend_from_slice(self.func_name.l.as_bytes());
        buffer.push(b'(');
        // convert `in(_tidb_tid, -1)` to `in(_tidb_tid, dual)` whether normalized equals to true or false.
        if self.func_name.l == ast_func::In {
            let args = self.get_args();
            if args.len() == 2 {
                let arg0_norm = args[0].explain_normalized_info();
                if arg0_norm.ends_with(ExtraPhysTblIDName.l.as_bytes()) {
                    let Expr::Constant(c) = args[1].as_ref() else {
                        panic!(
                            "interface conversion: expression.Expression is not *expression.Constant"
                        );
                    };
                    if c.value.get_int64() == -1 {
                        buffer.extend_from_slice(&arg0_norm);
                        buffer.extend_from_slice(b", dual)");
                        return buffer;
                    }
                }
            }
        }
        if self.func_name.l == ast_func::Cast {
            for arg in self.get_args() {
                if normalized {
                    buffer.extend_from_slice(&arg.explain_normalized_info());
                } else {
                    let c = ctx.expect("ctx must not be nil for non-normalized ExplainInfo");
                    buffer.extend_from_slice(&arg.explain_info(c));
                }
                buffer.extend_from_slice(b", ");
                buffer.extend_from_slice(self.ret_type().to_string().as_bytes());
            }
        } else {
            let args = self.get_args();
            for (i, arg) in args.iter().enumerate() {
                if normalized {
                    buffer.extend_from_slice(&arg.explain_normalized_info());
                } else {
                    let c = ctx.expect("ctx must not be nil for non-normalized ExplainInfo");
                    buffer.extend_from_slice(&arg.explain_info(c));
                }
                if i + 1 < args.len() {
                    buffer.extend_from_slice(b", ");
                }
            }
        }
        buffer.push(b')');
        buffer
    }

    /// ExplainNormalizedInfo implements the Expression interface.
    // go: ScalarFunction.ExplainNormalizedInfo L1
    pub fn explain_normalized_info(&self) -> Vec<u8> {
        self.explain_info_impl(None, true)
    }

    /// ExplainNormalizedInfo4InList implements the Expression interface.
    // go: ScalarFunction.ExplainNormalizedInfo4InList L1
    pub fn explain_normalized_info4_in_list(&self) -> Vec<u8> {
        let mut buffer = Vec::new();
        buffer.extend_from_slice(self.func_name.l.as_bytes());
        buffer.push(b'(');
        if self.func_name.l == ast_func::Cast {
            for arg in self.get_args() {
                buffer.extend_from_slice(&arg.explain_normalized_info4_in_list());
                buffer.extend_from_slice(b", ");
                buffer.extend_from_slice(self.ret_type().to_string().as_bytes());
            }
        } else if self.func_name.l == ast_func::In {
            buffer.extend_from_slice(b"...");
        } else {
            let args = self.get_args();
            for (i, arg) in args.iter().enumerate() {
                buffer.extend_from_slice(&arg.explain_normalized_info4_in_list());
                if i + 1 < args.len() {
                    buffer.extend_from_slice(b", ");
                }
            }
        }
        buffer.push(b')');
        buffer
    }
}

impl Column {
    /// ColumnExplainInfo returns the explained info for column.
    // go: Column.ColumnExplainInfo L1
    pub fn column_explain_info(&self, ctx: &dyn ParamValues, normalized: bool) -> Vec<u8> {
        if normalized {
            return self.column_explain_info_normalized();
        }
        self.string_with_ctx(ctx, RedactLogDisable)
    }

    /// ColumnExplainInfoNormalized returns the normalized explained info for column.
    // go: Column.ColumnExplainInfoNormalized L1
    pub fn column_explain_info_normalized(&self) -> Vec<u8> {
        if !self.orig_name.is_empty() {
            return self.orig_name.as_bytes().to_vec();
        }
        b"?".to_vec()
    }

    /// ExplainInfo implements the Expression interface.
    // go: Column.ExplainInfo L1
    pub fn explain_info(&self, ctx: &dyn EvalContext) -> Vec<u8> {
        self.column_explain_info(ctx, false)
    }

    /// ExplainNormalizedInfo implements the Expression interface.
    // go: Column.ExplainNormalizedInfo L1
    pub fn explain_normalized_info(&self) -> Vec<u8> {
        self.column_explain_info_normalized()
    }

    /// ExplainNormalizedInfo4InList implements the Expression interface.
    // go: Column.ExplainNormalizedInfo4InList L1
    pub fn explain_normalized_info4_in_list(&self) -> Vec<u8> {
        self.column_explain_info_normalized()
    }
}

impl Constant {
    /// ExplainInfo implements the Expression interface.
    // go: Constant.ExplainInfo L1
    pub fn explain_info(&self, ctx: &dyn EvalContext) -> Vec<u8> {
        let redact = ctx.get_tidb_redact_log();
        if redact == RedactLogEnable {
            return b"?".to_vec();
        }
        let Ok(dt) = self.eval(ctx, &EvalState::new(), Row::default()) else {
            return b"not recognized const value".to_vec();
        };
        if redact == RedactLogMarker {
            let formatted = self.format(&dt);
            let mut out = Vec::with_capacity(formatted.len() + 6);
            out.extend_from_slice("‹".as_bytes());
            out.extend_from_slice(&formatted);
            out.extend_from_slice("›".as_bytes());
            return out;
        }
        self.format(&dt)
    }

    /// ExplainNormalizedInfo implements the Expression interface.
    // go: Constant.ExplainNormalizedInfo L1
    pub fn explain_normalized_info(&self) -> Vec<u8> {
        b"?".to_vec()
    }

    /// ExplainNormalizedInfo4InList implements the Expression interface.
    // go: Constant.ExplainNormalizedInfo4InList L1
    pub fn explain_normalized_info4_in_list(&self) -> Vec<u8> {
        b"?".to_vec()
    }

    // go: Constant.format L1
    fn format(&self, dt: &Datum) -> Vec<u8> {
        match dt.kind() {
            KindNull => b"NULL".to_vec(),
            KindString | KindBytes | KindMysqlEnum | KindMysqlSet | KindMysqlJSON
            | KindBinaryLiteral | KindMysqlBit => {
                let s = dt.truncated_stringify();
                let mut out = Vec::with_capacity(s.len() + 2);
                out.push(b'"');
                out.extend_from_slice(&s);
                out.push(b'"');
                out
            }
            _ => dt.truncated_stringify(),
        }
    }
}

/// ExplainExpressionList generates explain information for a list of expressions.
// go: ExplainExpressionList L1
pub fn explain_expression_list(
    ctx: &dyn EvalContext,
    exprs: &[ExprRef],
    schema: &Schema,
    redact_mode: &str,
) -> Vec<u8> {
    let mut builder = Vec::new();
    for (i, expr) in exprs.iter().enumerate() {
        match expr.as_ref() {
            Expr::Column(_) | Expr::CorrelatedColumn(_) => {
                let expr_s = expr.string_with_ctx(ctx, redact_mode);
                let col_s = schema.columns[i].string_with_ctx(ctx, redact_mode);
                builder.extend_from_slice(&expr_s);
                if expr_s != col_s {
                    // simple col projected again with another uniqueID without origin name.
                    builder.extend_from_slice(b"->");
                    builder.extend_from_slice(&col_s);
                }
            }
            Expr::Constant(_) => {
                let v = expr.string_with_ctx(ctx, RedactLogDisable);
                redact::write_redact(&mut builder, &v, redact_mode);
                builder.extend_from_slice(b"->");
                builder.extend_from_slice(&schema.columns[i].string_with_ctx(ctx, redact_mode));
            }
            Expr::ScalarFunction(_) | Expr::ScalarSubQuery(_) => {
                builder.extend_from_slice(&expr.string_with_ctx(ctx, redact_mode));
                builder.extend_from_slice(b"->");
                builder.extend_from_slice(&schema.columns[i].string_with_ctx(ctx, redact_mode));
            }
        }
        if i + 1 < exprs.len() {
            builder.extend_from_slice(b", ");
        }
    }
    builder
}

/// SortedExplainExpressionList generates explain information for a list of expressions in order.
/// In some scenarios, the expr's order may not be stable when executing multiple times.
/// So we add a sort to make its explain result stable.
// go: SortedExplainExpressionList L1
pub fn sorted_explain_expression_list(ctx: &dyn EvalContext, exprs: &[ExprRef]) -> Vec<u8> {
    sorted_explain_expression_list_impl(Some(ctx), exprs, false, false)
}

/// SortedExplainExpressionListIgnoreInlist generates explain information for a list of expressions in order.
// go: SortedExplainExpressionListIgnoreInlist L1
pub fn sorted_explain_expression_list_ignore_inlist(exprs: &[ExprRef]) -> Vec<u8> {
    sorted_explain_expression_list_impl(None, exprs, false, true)
}

// go: sortedExplainExpressionList L1
fn sorted_explain_expression_list_impl(
    ctx: Option<&dyn EvalContext>,
    exprs: &[ExprRef],
    normalized: bool,
    ignore_inlist: bool,
) -> Vec<u8> {
    debug_assert!(ignore_inlist || normalized || ctx.is_some());
    let mut expr_infos: Vec<Vec<u8>> = Vec::with_capacity(exprs.len());
    for expr in exprs {
        if ignore_inlist {
            expr_infos.push(expr.explain_normalized_info4_in_list());
        } else if normalized {
            expr_infos.push(expr.explain_normalized_info());
        } else {
            let c =
                ctx.expect("ctx must not be nil for non-normalized SortedExplainExpressionList");
            expr_infos.push(expr.explain_info(c));
        }
    }
    expr_infos.sort();
    let mut buffer = Vec::new();
    for (i, info) in expr_infos.iter().enumerate() {
        buffer.extend_from_slice(info);
        if i + 1 < expr_infos.len() {
            buffer.extend_from_slice(b", ");
        }
    }
    buffer
}

/// SortedExplainNormalizedExpressionList is same like SortedExplainExpressionList, but use for generating normalized information.
// go: SortedExplainNormalizedExpressionList L1
pub fn sorted_explain_normalized_expression_list(exprs: &[ExprRef]) -> Vec<u8> {
    sorted_explain_expression_list_impl(None, exprs, true, false)
}

/// SortedExplainNormalizedScalarFuncList is same like SortedExplainExpressionList, but use for generating normalized information.
// go: SortedExplainNormalizedScalarFuncList L1
pub fn sorted_explain_normalized_scalar_func_list(exprs: &[ScalarFunction]) -> Vec<u8> {
    let expressions: Vec<ExprRef> = exprs
        .iter()
        .map(|sf| Arc::new(Expr::ScalarFunction(sf.clone())))
        .collect();
    sorted_explain_expression_list_impl(None, &expressions, true, false)
}

/// ExplainColumnList generates explain information for a list of columns.
// go: ExplainColumnList L1
pub fn explain_column_list(ctx: &dyn EvalContext, cols: &[Arc<Column>]) -> Vec<u8> {
    let mut buffer = Vec::new();
    for (i, col) in cols.iter().enumerate() {
        buffer.extend_from_slice(&col.explain_info(ctx));
        if i + 1 < cols.len() {
            buffer.extend_from_slice(b", ");
        }
    }
    buffer
}
