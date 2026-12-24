//! go-file: pkg/expression/simple_rewriter.go
//!
//! Simple expression parsing/building hooks (`BuildOptions`, `BuildSimpleExpr`,
//! `ParseSimpleExpr`, `ParseSimpleExprWithTableInfo`) and name lookups (`FindFieldName`,
//! `FindFieldNameIdxByColName`). The planner registers `buildSimpleExpr` (D09.2) once at
//! init via [`register_simple_expr_builder`], mirroring Go's package-level `BuildSimpleExpr`
//! function variable.

use std::sync::{Arc, OnceLock};

use tidb_base::{Error, errno, go_args, terror::ClassParser};
use tidb_model::TableInfo;
use tidb_parser::ast;
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_parser::{ParseOptions, parse};
use tidb_sessionctx::exprctx::BuildContextRef;
use tidb_types::field_name::FieldName;

use crate::errors::errNonUniq;
use crate::expression::ExprRef;
use crate::schema::Schema;

/// `expression.BuildOptions` (`pkg/expression/expression.go`).
#[derive(Clone, Default)]
pub struct BuildOptions<'a> {
    /// InputSchema is the input schema for expression to build.
    pub input_schema: Option<&'a Schema>,
    /// InputNames is the input names for expression to build.
    pub input_names: Option<&'a [Arc<FieldName>]>,
    /// SourceTableDB is the database that the source table located.
    pub source_table_db: CIStr,
    /// SourceTable is used to provide some extra column info.
    pub source_table: Option<&'a TableInfo>,
    /// AllowCastArray specifies whether to allow casting to an array type.
    pub allow_cast_array: bool,
    /// TargetFieldType indicates to cast the expression to the target field type if it is not nil.
    pub target_field_type: Option<&'a FieldType>,
}

impl<'a> BuildOptions<'a> {
    /// WithTableInfo specifies table meta for the expression to build.
    // go: pkg/expression/expression.go WithTableInfo L2 (BuildOptions struct constructor replacing Go functional option)
    pub fn with_table_info(db: &str, tbl_info: &'a TableInfo) -> Self {
        Self {
            source_table_db: CIStr::new(db),
            source_table: Some(tbl_info),
            ..Self::default()
        }
    }

    /// WithInputSchemaAndNames specifies the input schema and names for the expression to build.
    // go: pkg/expression/expression.go WithInputSchemaAndNames L2 (BuildOptions struct constructor replacing Go functional option)
    pub fn with_input_schema_and_names(
        schema: Option<&'a Schema>,
        names: Option<&'a [Arc<FieldName>]>,
        table: Option<&'a TableInfo>,
    ) -> Self {
        Self {
            input_schema: schema,
            input_names: names,
            source_table: table,
            ..Self::default()
        }
    }

    /// WithAllowCastArray specifies whether to allow casting to an array type.
    // go: pkg/expression/expression.go WithAllowCastArray L2 (BuildOptions builder method replacing Go functional option)
    pub fn with_allow_cast_array(mut self, allow: bool) -> Self {
        self.allow_cast_array = allow;
        self
    }

    /// WithCastExprTo indicates that we need to cast the generated expression to the target type.
    // go: pkg/expression/expression.go WithCastExprTo L2 (BuildOptions builder method replacing Go functional option)
    pub fn with_cast_expr_to(mut self, target_ft: &'a FieldType) -> Self {
        self.target_field_type = Some(target_ft);
        self
    }
}

/// Callback backing Go's package-level `expression.BuildSimpleExpr` function variable,
/// registered by `tidb-planner` (D09.2 `buildSimpleExpr`).
pub type SimpleExprBuilderFn =
    dyn Fn(&BuildContextRef, &ast::Expr, &BuildOptions<'_>) -> Result<ExprRef, Error> + Send + Sync;

static SIMPLE_EXPR_BUILDER: OnceLock<Box<SimpleExprBuilderFn>> = OnceLock::new();

/// Callback backing Go's package-level `expression.EvalSimpleAst` function variable,
/// registered by `tidb-planner` (D09.2 `evalAstExpr`).
pub type EvalSimpleAstFn = dyn Fn(
        &dyn tidb_sessionctx::exprctx::BuildContext,
        &ast::Expr,
    ) -> Result<tidb_types::datum::Datum, Error>
    + Send
    + Sync;

static EVAL_SIMPLE_AST: OnceLock<Box<EvalSimpleAstFn>> = OnceLock::new();

/// Callback evaluating a borrowed `&ast::UnaryOperationExpr` through `evalAstExpr` without
/// cloning non-`Clone` AST subtrees (used by `GetTimeValue`'s `UnaryOperationExpr` arm).
pub type EvalSimpleUnaryAstFn = dyn Fn(
        &dyn tidb_sessionctx::exprctx::BuildContext,
        &ast::UnaryOperationExpr,
    ) -> Result<tidb_types::datum::Datum, Error>
    + Send
    + Sync;

static EVAL_SIMPLE_UNARY_AST: OnceLock<Box<EvalSimpleUnaryAstFn>> = OnceLock::new();

/// Registers the planner's `buildSimpleExpr` callback (idempotent).
// glue: assignment to the package-level func variable expression.BuildSimpleExpr
pub fn register_simple_expr_builder(f: Box<SimpleExprBuilderFn>) {
    let _ = SIMPLE_EXPR_BUILDER.set(f);
}

/// Registers the planner's `evalAstExpr` callback (idempotent).
// glue: assignment to the package-level func variable expression.EvalSimpleAst
pub fn register_eval_simple_ast(f: Box<EvalSimpleAstFn>) {
    let _ = EVAL_SIMPLE_AST.set(f);
}

/// Registers the planner's unary-expression `evalAstExpr` callback (idempotent).
// glue: borrowed-UnaryOperationExpr dispatch to expression.EvalSimpleAst
pub fn register_eval_simple_unary_ast(f: Box<EvalSimpleUnaryAstFn>) {
    let _ = EVAL_SIMPLE_UNARY_AST.set(f);
}

/// Reports whether [`register_simple_expr_builder`] has been called.
// glue: check whether expression.BuildSimpleExpr is initialized
pub fn is_simple_expr_builder_registered() -> bool {
    SIMPLE_EXPR_BUILDER.get().is_some()
}

/// `expression.BuildSimpleExpr` (`pkg/expression/expression.go:110`).
// glue: dispatch to registered expression.BuildSimpleExpr
pub fn build_simple_expr(
    ctx: &BuildContextRef,
    node: &ast::Expr,
    opts: &BuildOptions<'_>,
) -> Result<ExprRef, Error> {
    let f = SIMPLE_EXPR_BUILDER.get().ok_or_else(|| {
        tidb_base::errors::new("expression.BuildSimpleExpr is not registered (nil func in Go)")
    })?;
    f(ctx, node, opts)
}

/// `expression.EvalSimpleAst` (`pkg/expression/expression.go:51`).
// glue: dispatch to registered expression.EvalSimpleAst
pub fn eval_simple_ast(
    ctx: &dyn tidb_sessionctx::exprctx::BuildContext,
    node: &ast::Expr,
) -> Result<tidb_types::datum::Datum, Error> {
    let f = EVAL_SIMPLE_AST.get().ok_or_else(|| {
        tidb_base::errors::new("expression.EvalSimpleAst is not registered (nil func in Go)")
    })?;
    f(ctx, node)
}

/// Evaluates a borrowed `*ast.UnaryOperationExpr` through the registered `expression.EvalSimpleAst`.
// glue: borrowed-UnaryOperationExpr dispatch to registered expression.EvalSimpleAst
pub fn eval_simple_unary_ast(
    ctx: &dyn tidb_sessionctx::exprctx::BuildContext,
    node: &ast::UnaryOperationExpr,
) -> Result<tidb_types::datum::Datum, Error> {
    let f = EVAL_SIMPLE_UNARY_AST.get().ok_or_else(|| {
        tidb_base::errors::new("expression.EvalSimpleAst is not registered (nil func in Go)")
    })?;
    f(ctx, node)
}

/// ParseSimpleExprWithTableInfo parses simple expression string using table meta.
// go: ParseSimpleExprWithTableInfo L1
pub fn parse_simple_expr_with_table_info(
    ctx: &BuildContextRef,
    expr_str: &str,
    table_info: &TableInfo,
) -> Result<ExprRef, Error> {
    parse_simple_expr(
        ctx,
        expr_str,
        &BuildOptions::with_table_info("", table_info),
    )
}

/// ParseSimpleExpr parses simple expression string to Expression.
/// The expression string must only reference the column in table Info.
// go: ParseSimpleExpr L2 (uses tidb_parser::parse with default options; parse error text is Rust parser's)
pub fn parse_simple_expr(
    ctx: &BuildContextRef,
    expr_str: &str,
    opts: &BuildOptions<'_>,
) -> Result<ExprRef, Error> {
    if expr_str.is_empty() {
        return Err(tidb_base::errors::new(
            "expression should not be an empty string",
        ));
    }
    let sql = format!("select {expr_str}");
    let out = match parse(&sql, &ParseOptions::default()) {
        Ok(out) => out,
        Err(e) => {
            return Err(ClassParser
                .new_std(errno::ErrParse)
                .gen_with_stack_by_args(go_args![
                    "You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use",
                    e.to_string()
                ]));
        }
    };
    for warn in &out.warnings {
        ctx.get_eval_ctx()
            .append_warning(ClassParser.new_std(errno::ErrParse).gen_with_stack_by_args(
                go_args![
                    "You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use",
                    warn.msg.clone()
                ],
            ));
    }
    let expr = match out.stmts.first() {
        Some(ast::Stmt::Select(sel)) => {
            match sel.fields.fields.first().and_then(|f| f.expr.as_ref()) {
                Some(e) => e,
                None => {
                    return Err(tidb_base::errors::new("expression node should be present"));
                }
            }
        }
        _ => {
            return Err(tidb_base::errors::new("expression node should be present"));
        }
    };
    build_simple_expr(ctx, expr, opts)
}

/// `ast.ColumnName.String()`: the lower-case `schema.table.name`, empty parts omitted.
// glue: ast.ColumnName.String (pkg/parser/ast, D02.2)
pub fn column_name_string(n: &ast::ColumnName) -> String {
    let mut result = n.name.l();
    if !n.table.o.is_empty() {
        result = format!("{}.{}", n.table.l(), result);
    }
    if !n.schema.o.is_empty() {
        result = format!("{}.{}", n.schema.l(), result);
    }
    result
}

/// `ast.ColumnName.OrigColName()`: the original-case `schema.table.name`; the schema only
/// when the table is there.
// glue: ast.ColumnName.OrigColName (pkg/parser/ast, D02.2)
pub fn column_name_orig_col_name(n: &ast::ColumnName) -> String {
    let mut ret = n.name.o.clone();
    if n.table.o.is_empty() {
        return ret;
    }
    ret = format!("{}.{}", n.table.o, ret);
    if n.schema.o.is_empty() {
        return ret;
    }
    format!("{}.{}", n.schema.o, ret)
}

/// FindFieldName finds column name from NameSlice.
// go: FindFieldName L1
pub fn find_field_name(
    names: &[Arc<FieldName>],
    ast_col: &ast::ColumnName,
) -> Result<isize, Error> {
    let (db_name, tbl_name, col_name) = (ast_col.schema.l(), ast_col.table.l(), ast_col.name.l());
    let mut idx: isize = -1;

    for (i, name) in names.iter().enumerate() {
        // Early continue if not usable or column name doesn't match
        if name.not_explicit_usable || name.col_name.l != col_name {
            continue;
        }

        // Check database and table name match
        if (db_name.is_empty() || db_name == name.db_name.l)
            && (tbl_name.is_empty() || tbl_name == name.tbl_name.l)
        {
            if idx != -1 {
                // Do not allow multiple non-redundant columns with the same name.
                if names[idx as usize].redundant || name.redundant {
                    if !name.redundant {
                        idx = i as isize;
                    }
                    continue;
                }
                return Err(errNonUniq.gen_with_stack_by_args(tidb_base::go_args![
                    column_name_string(ast_col),
                    "field list"
                ]));
            }
            idx = i as isize;
        }
    }

    Ok(idx)
}

/// FindFieldNameIdxByColName finds the index of corresponding name in the given slice. -1 for not found.
// go: FindFieldNameIdxByColName L1
pub fn find_field_name_idx_by_col_name(names: &[Arc<FieldName>], col_name: &str) -> isize {
    for (i, name) in names.iter().enumerate() {
        if name.col_name.l == col_name {
            return i as isize;
        }
    }
    -1
}
