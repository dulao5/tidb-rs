//! go-file: pkg/planner/core/memtable_predicate_extractor.go
//!
//! The predicate extractor of the memory tables that take part of the `WHERE` clause. Only the
//! statements summary tables' extractor is ported (D14.2 spec §3.3): it takes `digest = ...`,
//! `digest IN (...)` and their `OR`s into a digest set, which the reader filters by.
//!
//! Its coarse time range (`summary_begin_time` / `summary_end_time` comparisons, used by the
//! persistent summary v2 and by `EXPLAIN`, and which can make the request skipped) needs
//! `extractTimeRange` (datetime conversion of the constant in the session time zone), not
//! ported: such a predicate is a boundary (`blocked-by:D10.11`). The other extractors stay
//! with the other memory tables (D10.11).

use std::any::Any;
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_expr_pushdown::tipb_sig;
use tidb_expression::ast_funcs as ast;
use tidb_expression::{Column, Expr, ExprRef, ScalarFunction, Schema};
use tidb_types::datum::Datum;
use tidb_types::field_name::FieldName;

use crate::core::util::extract_string_from_string_set;

use crate::base::PhysicalPlan;
use crate::planctx::PlanCtx;

/// MemTablePredicateExtractor is used to extract some predicates from `WHERE` clause and push
/// the predicates down to the data retrieving on reading memory table stage (`base`).
pub trait MemTablePredicateExtractor: Any + Send + Sync + std::fmt::Debug {
    /// Extracts predicates which can be pushed down and returns the remained predicates.
    /// The error is the boundary of an unported part of an extractor.
    // glue: interface method of base.MemTablePredicateExtractor
    fn extract(
        &mut self,
        ctx: &PlanCtx<'_>,
        schema: &Schema,
        names: &[Arc<FieldName>],
        predicates: Vec<ExprRef>,
    ) -> Result<Vec<ExprRef>, Error>;
    /// ExplainInfo give the basic desc of this mem extractor, `p` indicates a PhysicalPlan here.
    // glue: interface method of base.MemTablePredicateExtractor
    fn explain_info(&self, p: &dyn PhysicalPlan) -> String;
    /// A copy (the logical and the physical plan share Go's pointer; the logical one is done
    /// with it when the physical one is built).
    // glue: M-IFACE (clone of an interface value)
    fn clone_box(&self) -> Box<dyn MemTablePredicateExtractor>;
    /// Downcast (Go's type assertion on the interface).
    // glue: M-IFACE
    fn as_any(&self) -> &dyn Any;
}

/// extractHelper contains some common utililty functions for all extractor.
/// define an individual struct instead of a bunch of un-exported functions
/// to avoid polluting the global scope of current package.
#[derive(Clone, Debug, Default)]
pub struct ExtractHelper {
    enable_scalar_push_down: bool,
    /// Go `map[string]func(string) string` (only `strings.ToLower` / `strings.ToUpper`): the
    /// function name `lower` / `upper`.
    pushed_down_funcs: Option<HashMap<String, &'static str>>,

    /// Store whether the extracted strings for a specific column are converted to lower case
    extract_lower_string: Option<HashMap<String, bool>>,
}

/// The constant of `args[i]` (Go `args[i].(*expression.Constant)`).
// glue: M-IFACE (type assertion)
fn as_constant(e: &ExprRef) -> Option<&tidb_expression::Constant> {
    match &**e {
        Expr::Constant(c) => Some(c),
        _ => None,
    }
}

// glue: M-IFACE (type assertion)
fn as_column(e: &ExprRef) -> Option<&Column> {
    match &**e {
        Expr::Column(c) => Some(c),
        _ => None,
    }
}

// glue: M-IFACE (type assertion)
fn as_scalar_function(e: &ExprRef) -> Option<&ScalarFunction> {
    match &**e {
        Expr::ScalarFunction(f) => Some(f),
        _ => None,
    }
}

/// The value of a constant argument: its value, or the parameter's (`GetUserVar`); `None`
/// where Go logs the error and gives up.
// glue: the constant-value block shared by extractColInConsExpr and extractColBinaryOpConsExpr
fn constant_value(ctx: &PlanCtx<'_>, constant: &tidb_expression::Constant) -> Option<Datum> {
    let mut v = constant.value.clone();
    if let Some(pm) = &constant.param_marker {
        let ectx = ctx.eval_ctx();
        match pm.get_user_var(&*ectx) {
            Ok(x) => v = x,
            Err(err) => {
                tidb_base::log_warn!("fail to get param", "error" => &err);
                return None;
            }
        }
    }
    Some(v)
}

impl ExtractHelper {
    // go: extractHelper.extractColInConsExpr L1
    fn extract_col_in_cons_expr(
        &self,
        ctx: &PlanCtx<'_>,
        extract_cols: &HashMap<i64, Arc<FieldName>>,
        expr: &ScalarFunction,
    ) -> (String, Vec<Datum>) {
        let args = expr.get_args();
        let Some(col) = as_column(&args[0]) else {
            return (String::new(), Vec::new());
        };
        let Some(name) = extract_cols.get(&col.unique_id) else {
            return (String::new(), Vec::new());
        };
        let mut results = Vec::with_capacity(args.len() - 1);
        for arg in &args[1..] {
            let Some(constant) = as_constant(arg) else {
                return (String::new(), Vec::new());
            };
            if constant.deferred_expr.is_some() {
                return (String::new(), Vec::new());
            }
            let Some(v) = constant_value(ctx, constant) else {
                return (String::new(), Vec::new());
            };
            results.push(v);
        }
        (name.col_name.l.clone(), results)
    }

    // go: extractHelper.setColumnPushedDownFn L1
    fn set_column_pushed_down_fn(
        &mut self,
        col_name_l: &str,
        extract_cols: &HashMap<i64, Arc<FieldName>>,
        expr: &ScalarFunction,
    ) {
        let Some(scalar) = self.extract_col_binary_op_scalar_func(extract_cols, expr) else {
            return;
        };
        match scalar.func_name.l.as_str() {
            ast::Lower => {
                let mut m = HashMap::new();
                m.insert(col_name_l.to_owned(), ast::Lower);
                self.pushed_down_funcs = Some(m);
            }
            ast::Upper => {
                let mut m = HashMap::new();
                m.insert(col_name_l.to_owned(), ast::Upper);
                self.pushed_down_funcs = Some(m);
            }
            _ => {}
        }
    }

    // go: extractHelper.isPushDownSupported L1
    fn is_push_down_supported(&self, fn_name_l: &str) -> bool {
        [ast::Lower, ast::Upper].contains(&fn_name_l)
    }

    /// extractColBinaryOpScalarFunc extract the scalar function from a binary operation.
    // go: extractHelper.extractColBinaryOpScalarFunc L1
    fn extract_col_binary_op_scalar_func<'e>(
        &self,
        extract_cols: &HashMap<i64, Arc<FieldName>>,
        expr: &'e ScalarFunction,
    ) -> Option<&'e ScalarFunction> {
        let args = expr.get_args();
        let mut const_idx = 0;
        for (i, arg) in args.iter().enumerate().take(2) {
            if as_constant(arg).is_some() {
                const_idx = i;
                break;
            }
        }
        let scalar = as_scalar_function(&args[1 - const_idx])?;
        let args = scalar.get_args();
        if args.len() != 1 {
            return None;
        }
        let col = as_column(&args[0])?;
        extract_cols.get(&col.unique_id)?;
        Some(scalar)
    }

    /// tryToFindInnerColAndIdx: the column inside `lower(col)` / `upper(col)` and its side.
    // go: extractHelper.tryToFindInnerColAndIdx L1
    fn try_to_find_inner_col_and_idx<'e>(
        &self,
        args: &'e [ExprRef],
    ) -> (Option<&'e Column>, isize) {
        if !self.enable_scalar_push_down {
            return (None, -1);
        }
        let mut scalar = None;
        let mut col_idx = 0;
        for (i, arg) in args.iter().enumerate().take(2) {
            if let Some(s) = as_scalar_function(arg) {
                scalar = Some(s);
                col_idx = i as isize;
                break;
            }
        }
        if let Some(scalar) = scalar {
            let args = scalar.get_args();
            if args.len() != 1 {
                return (None, -1);
            }
            let Some(col) = as_column(&args[0]) else {
                return (None, -1);
            };
            if !self.is_push_down_supported(&scalar.func_name.l) {
                return (None, -1);
            }
            return (Some(col), col_idx);
        }
        (None, -1)
    }

    /// extract the OR expression, e.g:
    /// SELECT * FROM t1 WHERE c1='a' OR c1='b' OR c1='c'
    // go: extractHelper.extractColBinaryOpConsExpr L1
    fn extract_col_binary_op_cons_expr(
        &self,
        ctx: &PlanCtx<'_>,
        extract_cols: &HashMap<i64, Arc<FieldName>>,
        expr: &ScalarFunction,
    ) -> (String, Vec<Datum>) {
        let args = expr.get_args();
        let mut col = None;
        let mut col_idx = 0usize;
        for (i, arg) in args.iter().enumerate().take(2) {
            if let Some(c) = as_column(arg) {
                col = Some(c);
                col_idx = i;
                break;
            }
        }
        let (inner_col, inner_col_idx) = self.try_to_find_inner_col_and_idx(args);
        if let Some(inner_col) = inner_col {
            col = Some(inner_col);
            col_idx = inner_col_idx as usize;
        }
        let Some(col) = col else {
            return (String::new(), Vec::new());
        };

        let Some(name) = extract_cols.get(&col.unique_id) else {
            return (String::new(), Vec::new());
        };
        // The `lhs/rhs` of EQ expression must be a constant.
        let Some(constant) = as_constant(&args[1 - col_idx]) else {
            return (String::new(), Vec::new());
        };
        if constant.deferred_expr.is_some() {
            return (String::new(), Vec::new());
        }
        let Some(v) = constant_value(ctx, constant) else {
            return (String::new(), Vec::new());
        };
        (name.col_name.l.clone(), vec![v])
    }

    /// extract the OR expression, e.g:
    /// SELECT * FROM t1 WHERE c1='a' OR c1='b' OR c1='c'
    // go: extractHelper.extractColOrExpr L1
    fn extract_col_or_expr(
        &self,
        ctx: &PlanCtx<'_>,
        extract_cols: &HashMap<i64, Arc<FieldName>>,
        expr: &ScalarFunction,
    ) -> (String, Vec<Datum>) {
        let args = expr.get_args();
        let Some(lhs) = as_scalar_function(&args[0]) else {
            return (String::new(), Vec::new());
        };
        let Some(rhs) = as_scalar_function(&args[1]) else {
            return (String::new(), Vec::new());
        };
        // Define an inner function to avoid populate the outer scope
        let extract = |f: &ScalarFunction| -> (String, Vec<Datum>) {
            match self.get_string_function_name(f).as_str() {
                ast::EQ => self.extract_col_binary_op_cons_expr(ctx, extract_cols, f),
                ast::LogicOr => self.extract_col_or_expr(ctx, extract_cols, f),
                ast::In => self.extract_col_in_cons_expr(ctx, extract_cols, f),
                _ => (String::new(), Vec::new()),
            }
        };
        let (lhs_col_name, mut lhs_datums) = extract(lhs);
        if lhs_col_name.is_empty() {
            return (String::new(), Vec::new());
        }
        let (rhs_col_name, rhs_datums) = extract(rhs);
        if lhs_col_name == rhs_col_name {
            lhs_datums.extend(rhs_datums);
            return (lhs_col_name, lhs_datums);
        }
        (String::new(), Vec::new())
    }

    /// merges two string slices into one. If a value is in both slices, it will only be
    /// stored once. `None` is Go's nil set (a datum that is not a string).
    // go: extractHelper.merge L1
    fn merge(
        &self,
        lhs: &BTreeSet<String>,
        datums: &[Datum],
        to_lower: bool,
    ) -> Option<BTreeSet<String>> {
        let mut tmp_node_types = BTreeSet::new();
        for datum in datums {
            let Ok(s) = datum.to_string() else {
                return None;
            };
            let mut s = String::from_utf8_lossy(&s).into_owned();
            if to_lower {
                s = s.to_lowercase();
            }
            tmp_node_types.insert(s);
        }
        if !lhs.is_empty() {
            return Some(lhs.intersection(&tmp_node_types).cloned().collect());
        }
        Some(tmp_node_types)
    }

    /// extract the following constant predicate from the expression:
    /// col=const, col in (const...), col=const1 or col=const2
    // go: extractHelper.extractCol L1
    pub fn extract_col(
        &mut self,
        ctx: &PlanCtx<'_>,
        schema: &Schema,
        names: &[Arc<FieldName>],
        predicates: Vec<ExprRef>,
        extract_col_name: &str,
        value_to_lower: bool,
    ) -> (Vec<ExprRef>, bool, BTreeSet<String>) {
        let mut remained = Vec::with_capacity(predicates.len());
        let mut result = BTreeSet::new();
        let mut skip_request = false;
        let extract_cols = self.find_column(schema, names, extract_col_name);
        if extract_cols.is_empty() {
            return (predicates, false, result);
        }

        // We should use INTERSECTION of sets because of the predicates is CNF array
        for expr in predicates {
            let Some(f) = as_scalar_function(&expr) else {
                remained.push(expr);
                continue;
            };
            let mut col_name = String::new();
            // the memory of datums should not be reused, they will be put into result.
            let mut datums = Vec::new();
            match self.get_string_function_name(f).as_str() {
                ast::EQ => {
                    self.enable_scalar_push_down = true;
                    (col_name, datums) =
                        self.extract_col_binary_op_cons_expr(ctx, &extract_cols, f);
                    if col_name == extract_col_name {
                        self.set_column_pushed_down_fn(&col_name, &extract_cols, f);
                    }
                    self.enable_scalar_push_down = false;
                }
                ast::In => {
                    (col_name, datums) = self.extract_col_in_cons_expr(ctx, &extract_cols, f);
                }
                ast::LogicOr => {
                    (col_name, datums) = self.extract_col_or_expr(ctx, &extract_cols, f);
                }
                _ => {}
            }
            if col_name == extract_col_name {
                result = self
                    .merge(&result, &datums, value_to_lower)
                    .unwrap_or_default();
                skip_request = result.is_empty();
            } else {
                remained.push(expr);
            }
            // There are no data if the low-level executor skip request, so the filter can be droped
            if skip_request {
                remained.clear();
                break;
            }
        }
        self.extract_lower_string
            .get_or_insert_with(HashMap::new)
            .insert(extract_col_name.to_owned(), value_to_lower);
        (remained, skip_request, result)
    }

    // go: extractHelper.findColumn L1
    fn find_column(
        &self,
        schema: &Schema,
        names: &[Arc<FieldName>],
        col_name: &str,
    ) -> HashMap<i64, Arc<FieldName>> {
        let mut extract_cols = HashMap::new();
        for (i, name) in names.iter().enumerate() {
            if name.col_name.l == col_name {
                extract_cols.insert(schema.columns[i].unique_id, Arc::clone(name));
            }
        }
        extract_cols
    }

    /// Extracts string pattern predicates (`LIKE`, `ILIKE`, `REGEXP`, `REGEXP_LIKE`, and `OR`
    /// combinations when `!to_lower`).
    // go: extractHelper.extractLikePatternCol L1
    #[allow(clippy::too_many_arguments)]
    pub fn extract_like_pattern_col(
        &self,
        ctx: &PlanCtx<'_>,
        schema: &Schema,
        names: &[Arc<FieldName>],
        predicates: &[ExprRef],
        extract_col_name: &str,
        to_lower: bool,
        need_like2_regexp: bool,
    ) -> (Vec<ExprRef>, Vec<String>) {
        let extract_cols = self.find_column(schema, names, extract_col_name);
        if extract_cols.is_empty() {
            return (predicates.to_vec(), Vec::new());
        }
        let mut remained = Vec::with_capacity(predicates.len());
        let mut patterns = Vec::new();
        for expr in predicates {
            let Some(f) = as_scalar_function(expr) else {
                remained.push(Arc::clone(expr));
                continue;
            };
            let (can_build_pattern, mut pattern) = if f.func_name.l == ast::LogicOr && !to_lower {
                self.extract_or_like_pattern(
                    ctx,
                    expr,
                    extract_col_name,
                    &extract_cols,
                    need_like2_regexp,
                )
            } else {
                self.extract_like_pattern(
                    ctx,
                    f,
                    extract_col_name,
                    &extract_cols,
                    need_like2_regexp,
                )
            };
            if can_build_pattern && to_lower {
                pattern = pattern.to_lowercase();
            }
            if can_build_pattern {
                patterns.push(pattern);
            } else {
                remained.push(Arc::clone(expr));
            }
        }
        (remained, patterns)
    }

    // go: extractHelper.extractOrLikePattern L1
    fn extract_or_like_pattern(
        &self,
        ctx: &PlanCtx<'_>,
        or_expr: &ExprRef,
        extract_col_name: &str,
        extract_cols: &HashMap<i64, Arc<FieldName>>,
        need_like2_regexp: bool,
    ) -> (bool, String) {
        let predicates = tidb_expression::split_dnf_items(or_expr);
        if predicates.is_empty() {
            return (false, String::new());
        }
        let mut pattern_builder = Vec::with_capacity(predicates.len());
        for predicate in &predicates {
            let Some(f) = as_scalar_function(predicate) else {
                return (false, String::new());
            };
            let (ok, part_pattern) = self.extract_like_pattern(
                ctx,
                f,
                extract_col_name,
                extract_cols,
                need_like2_regexp,
            );
            if !ok {
                return (false, String::new());
            }
            pattern_builder.push(part_pattern);
        }
        (true, pattern_builder.join("|"))
    }

    // go: extractHelper.extractLikePattern L1
    fn extract_like_pattern(
        &self,
        ctx: &PlanCtx<'_>,
        f: &ScalarFunction,
        extract_col_name: &str,
        extract_cols: &HashMap<i64, Arc<FieldName>>,
        need_like2_regexp: bool,
    ) -> (bool, String) {
        let mut col_name = String::new();
        let mut datums = Vec::new();
        match f.func_name.l.as_str() {
            ast::EQ | ast::Like | ast::Ilike | ast::Regexp | ast::RegexpLike => {
                (col_name, datums) = self.extract_col_binary_op_cons_expr(ctx, extract_cols, f);
            }
            _ => {}
        }
        if col_name != extract_col_name {
            return (false, String::new());
        }
        let raw = datums[0].get_string();
        match f.func_name.l.as_str() {
            ast::EQ => {
                let s = String::from_utf8_lossy(raw);
                (
                    true,
                    format!("^{}$", tidb_base::gostd::regexp::quote_meta(&s)),
                )
            }
            ast::Like | ast::Ilike => {
                if need_like2_regexp {
                    (true, tidb_types::stringutil::compile_like2_regexp(raw))
                } else {
                    (true, String::from_utf8_lossy(raw).into_owned())
                }
            }
            ast::Regexp | ast::RegexpLike => (true, String::from_utf8_lossy(raw).into_owned()),
            _ => (false, String::new()),
        }
    }

    /// Whether extracted values for `col_name` were lowercased (`extractLowerString[colName]`).
    // glue: field accessor for InfoSchemaBaseExtractor::filter
    pub fn extract_lower_string_for(&self, col_name: &str) -> bool {
        self.extract_lower_string
            .as_ref()
            .and_then(|m| m.get(col_name))
            .copied()
            .unwrap_or(false)
    }

    /// The pushed-down scalar function name (`"lower"` / `"upper"`) for `col_name`, if any.
    // glue: field accessor for InfoSchemaBaseExtractor::filter
    pub fn pushed_down_func_for(&self, col_name: &str) -> Option<&'static str> {
        self.pushed_down_funcs
            .as_ref()
            .and_then(|m| m.get(col_name))
            .copied()
    }

    /// getStringFunctionName is used to get the (string) function name.
    // go: extractHelper.getStringFunctionName L1
    fn get_string_function_name(&self, f: &ScalarFunction) -> String {
        match f.function.pb_code() {
            tipb_sig::GTString => ast::GT.to_owned(),
            tipb_sig::GEString => ast::GE.to_owned(),
            tipb_sig::LTString => ast::LT.to_owned(),
            tipb_sig::LEString => ast::LE.to_owned(),
            tipb_sig::EQString => ast::EQ.to_owned(),
            _ => f.func_name.l.clone(),
        }
    }

    /// The comparisons `extractTimeRange` would take for `col_name` (`col op constant`, `op`
    /// one of `>`, `>=`, `<`, `<=`, `=`), without converting the constant.
    // glue: boundary of extractHelper.extractTimeRange (its datetime conversion is not ported)
    fn has_time_range_predicate(
        &self,
        ctx: &PlanCtx<'_>,
        schema: &Schema,
        names: &[Arc<FieldName>],
        predicates: &[ExprRef],
        col_name: &str,
    ) -> bool {
        let extract_cols = self.find_column(schema, names, col_name);
        if extract_cols.is_empty() {
            return false;
        }
        predicates.iter().any(|expr| {
            let Some(f) = as_scalar_function(expr) else {
                return false;
            };
            // getTimeFunctionName is getStringFunctionName for the time signatures.
            matches!(
                f.func_name.l.as_str(),
                ast::GT | ast::GE | ast::LT | ast::LE | ast::EQ
            ) && self
                .extract_col_binary_op_cons_expr(ctx, &extract_cols, f)
                .0
                == col_name
        })
    }
}

/// StatementsSummaryExtractor is used to extract some predicates of statements summary table.
#[derive(Clone, Debug, Default)]
pub struct StatementsSummaryExtractor {
    /// The embedded `extractHelper`.
    pub helper: ExtractHelper,

    /// SkipRequest means the where clause always false, we don't need to request any component
    pub skip_request: bool,
    /// Digests represents digest applied to, and we should apply all digest if there is no
    /// digest specified (`None` is Go's nil set).
    /// e.g: SELECT * FROM STATEMENTS_SUMMARY WHERE digest='8019af26debae8aa7642c501dbc43212417b3fb14e6aec779f709976b7e521be'
    pub digests: Option<BTreeSet<String>>,
    // CoarseTimeRange: only a boundary (module doc), so never set.
}

impl MemTablePredicateExtractor for StatementsSummaryExtractor {
    /// Extract implements the MemTablePredicateExtractor Extract interface
    // go: StatementsSummaryExtractor.Extract L2 (findCoarseTimeRange is a boundary when the predicates have a time range)
    fn extract(
        &mut self,
        ctx: &PlanCtx<'_>,
        schema: &Schema,
        names: &[Arc<FieldName>],
        predicates: Vec<ExprRef>,
    ) -> Result<Vec<ExprRef>, Error> {
        // Extract the `digest` column
        let (remained, skip, digests) = self
            .helper
            .extract_col(ctx, schema, names, predicates, "digest", false);
        if skip {
            self.skip_request = true;
            return Ok(Vec::new());
        }
        if !digests.is_empty() {
            self.digests = Some(digests);
        }

        // tr := e.findCoarseTimeRange(sctx, schema, names, remained)
        self.find_coarse_time_range(ctx, schema, names, &remained)?;
        Ok(remained)
    }

    /// ExplainInfo implements base.MemTablePredicateExtractor interface.
    // go: StatementsSummaryExtractor.ExplainInfo L1
    fn explain_info(&self, _p: &dyn PhysicalPlan) -> String {
        if self.skip_request {
            return "skip_request: true".to_owned();
        }
        let mut buf = String::new();
        if let Some(digests) = &self.digests
            && !digests.is_empty()
        {
            buf.push_str(&format!(
                "digests: [{}], ",
                extract_string_from_string_set(digests)
            ));
        }
        // e.CoarseTimeRange != nil: never (module doc).
        // remove the last ", " in the message info
        if buf.len() > 2 {
            buf.truncate(buf.len() - 2);
        }
        buf
    }

    // glue: M-IFACE
    fn clone_box(&self) -> Box<dyn MemTablePredicateExtractor> {
        Box::new(self.clone())
    }

    // glue: M-IFACE
    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl StatementsSummaryExtractor {
    /// The coarse time range: Go returns nil without `summary_begin_time` /
    /// `summary_end_time` comparisons (`buildTimeRange(0, 0)`); with them it is a boundary.
    // go: StatementsSummaryExtractor.findCoarseTimeRange L2 (a time range is a boundary: extractTimeRange is not ported)
    fn find_coarse_time_range(
        &self,
        ctx: &PlanCtx<'_>,
        schema: &Schema,
        names: &[Arc<FieldName>],
        predicates: &[ExprRef],
    ) -> Result<(), Error> {
        for col_name in ["summary_begin_time", "summary_end_time"] {
            if self
                .helper
                .has_time_range_predicate(ctx, schema, names, predicates, col_name)
            {
                // glue: blocked-by:D10.11 (extractHelper.extractTimeRange of the statements summary extractor)
                return Err(blocked(
                    "D10.11",
                    "a time range on summary_begin_time / summary_end_time of the statements summary (extractTimeRange)",
                ));
            }
        }
        Ok(())
    }
}
