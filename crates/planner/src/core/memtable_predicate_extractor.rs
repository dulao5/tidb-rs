//! go-file: pkg/planner/core/memtable_predicate_extractor.go
//!
//! Predicate extractors for information_schema / metrics / cluster memory tables.
//! `StatementsSummaryExtractor` extracts `digest` filters and coarse `summary_begin_time` /
//! `summary_end_time` time ranges (used by persistent statements summary v2 file pruning and
//! `EXPLAIN`, while keeping original time predicates intact in `remained` so exact filtering
//! stays in `Selection`).

use std::any::Any;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::gostd::time::{self as gotime, Location};
use tidb_base::mysql;
use tidb_expr_pushdown::tipb_sig;
use tidb_expression::ast_funcs as ast;
use tidb_expression::{Column, Expr, ExprRef, ScalarFunction, Schema};
use tidb_types::datum::Datum;
use tidb_types::field_name::FieldName;
use tidb_types::field_type::new_field_type;

use crate::base::PhysicalPlan;
use crate::core::util::{
    extract_string_from_bool_slice, extract_string_from_string_set,
    extract_string_from_uint64_slice,
};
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

    /// merges two byte-string sets into one (`set.StringSet` in Go holds arbitrary bytes).
    /// `None` is Go's nil set (a datum that is not a string).
    // go: extractHelper.merge L1
    fn merge(
        &self,
        lhs: &BTreeSet<Vec<u8>>,
        datums: &[Datum],
        to_lower: bool,
    ) -> Option<BTreeSet<Vec<u8>>> {
        let mut tmp_node_types = BTreeSet::new();
        for datum in datums {
            let Ok(raw) = datum.to_string() else {
                return None;
            };
            let s = if to_lower {
                tidb_base::gostd::to_lower_bytes(&raw)
            } else {
                raw
            };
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
    ) -> (Vec<ExprRef>, bool, BTreeSet<Vec<u8>>) {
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

    /// Extracts raw-byte pattern predicates (`LIKE`, `ILIKE`, `REGEXP`, `REGEXP_LIKE`, and `OR`
    /// combinations when `!to_lower`), preserving non-UTF-8 bytes for `gostd::regexp::Regexp::compile`
    /// and using Go's `strings.ToLower` (`tidb_base::gostd::to_lower_bytes`) when `to_lower` is true.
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
    ) -> (Vec<ExprRef>, Vec<Vec<u8>>) {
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
                pattern = tidb_base::gostd::to_lower_bytes(&pattern);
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
    ) -> (bool, Vec<u8>) {
        let predicates = tidb_expression::split_dnf_items(or_expr);
        if predicates.is_empty() {
            return (false, Vec::new());
        }
        let mut pattern_builder: Vec<Vec<u8>> = Vec::with_capacity(predicates.len());
        for predicate in &predicates {
            let Some(f) = as_scalar_function(predicate) else {
                return (false, Vec::new());
            };
            let (ok, part_pattern) = self.extract_like_pattern(
                ctx,
                f,
                extract_col_name,
                extract_cols,
                need_like2_regexp,
            );
            if !ok {
                return (false, Vec::new());
            }
            pattern_builder.push(part_pattern);
        }
        (true, pattern_builder.join(&b'|'))
    }

    // go: extractHelper.extractLikePattern L1
    fn extract_like_pattern(
        &self,
        ctx: &PlanCtx<'_>,
        f: &ScalarFunction,
        extract_col_name: &str,
        extract_cols: &HashMap<i64, Arc<FieldName>>,
        need_like2_regexp: bool,
    ) -> (bool, Vec<u8>) {
        let mut col_name = String::new();
        let mut datums = Vec::new();
        match f.func_name.l.as_str() {
            ast::EQ | ast::Like | ast::Ilike | ast::Regexp | ast::RegexpLike => {
                (col_name, datums) = self.extract_col_binary_op_cons_expr(ctx, extract_cols, f);
            }
            _ => {}
        }
        if col_name != extract_col_name {
            return (false, Vec::new());
        }
        let raw = datums[0].get_string();
        match f.func_name.l.as_str() {
            ast::EQ => {
                let quoted = tidb_base::gostd::regexp::quote_meta(raw);
                let mut out = Vec::with_capacity(quoted.len() + 2);
                out.push(b'^');
                out.extend_from_slice(&quoted);
                out.push(b'$');
                (true, out)
            }
            ast::Like | ast::Ilike => {
                if need_like2_regexp {
                    (
                        true,
                        tidb_types::stringutil::compile_like2_regexp(raw).into_bytes(),
                    )
                } else {
                    (true, raw.to_vec())
                }
            }
            ast::Regexp | ast::RegexpLike => (true, raw.to_vec()),
            _ => (false, Vec::new()),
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

    /// `extractHelper.getTimeFunctionName` (`memtable_predicate_extractor.go:490-505`).
    // go: extractHelper.getTimeFunctionName L1
    pub fn get_time_function_name(&self, f: &ScalarFunction) -> String {
        match f.function.pb_code() {
            tipb_sig::GTTime => ast::GT.to_owned(),
            tipb_sig::GETime => ast::GE.to_owned(),
            tipb_sig::LTTime => ast::LT.to_owned(),
            tipb_sig::LETime => ast::LE.to_owned(),
            tipb_sig::EQTime => ast::EQ.to_owned(),
            _ => f.func_name.l.clone(),
        }
    }

    /// `extractHelper.extractTimeRange` (`memtable_predicate_extractor.go:531-618`).
    ///
    /// Returns `(remained, start_time_ns, end_time_ns)`.
    // go: extractHelper.extractTimeRange L1
    pub fn extract_time_range(
        &self,
        ctx: &PlanCtx<'_>,
        schema: &Schema,
        names: &[Arc<FieldName>],
        predicates: Vec<ExprRef>,
        extract_col_name: &str,
        timezone: &Arc<Location>,
    ) -> (Vec<ExprRef>, i64, i64) {
        let mut start_time: i64 = 0;
        let mut end_time: i64 = 0;
        let extract_cols = self.find_column(schema, names, extract_col_name);
        if extract_cols.is_empty() {
            return (predicates, start_time, end_time);
        }
        let mut remained = Vec::with_capacity(predicates.len());
        let type_ctx = ctx.vars.stmt_ctx().type_ctx();
        let mut time_type = new_field_type(mysql::TypeDatetime);
        time_type.set_decimal(6);

        for expr in predicates {
            let Some(f) = as_scalar_function(&expr) else {
                remained.push(expr);
                continue;
            };
            let fn_name = self.get_time_function_name(f);
            let (col_name, mut datums) = match fn_name.as_str() {
                ast::GT | ast::GE | ast::LT | ast::LE | ast::EQ => {
                    self.extract_col_binary_op_cons_expr(ctx, &extract_cols, f)
                }
                _ => (String::new(), Vec::new()),
            };
            if col_name == extract_col_name && !datums.is_empty() {
                let (time_datum, conv_res) = datums[0].convert_to(&type_ctx, &time_type);
                if conv_res.is_err() || time_datum.is_null() {
                    remained.push(expr);
                    continue;
                }
                let mt = time_datum.get_mysql_time();
                let go_t = gotime::date(
                    mt.year() as i64,
                    mt.month() as i64,
                    mt.day() as i64,
                    mt.hour() as i64,
                    mt.minute() as i64,
                    mt.second() as i64,
                    (mt.microsecond() as i64) * 1000,
                    timezone,
                );
                let timestamp = go_t
                    .unix()
                    .saturating_mul(gotime::SECOND)
                    .saturating_add(go_t.nanosecond());
                match fn_name.as_str() {
                    ast::EQ => {
                        start_time = start_time.max(timestamp);
                        if end_time == 0 {
                            end_time = timestamp;
                        } else {
                            end_time = end_time.min(timestamp);
                        }
                    }
                    ast::GT => {
                        start_time = start_time.max(timestamp.saturating_add(gotime::MILLISECOND));
                    }
                    ast::GE => {
                        start_time = start_time.max(timestamp);
                    }
                    ast::LT => {
                        let bound = timestamp.saturating_sub(gotime::MILLISECOND);
                        if end_time == 0 {
                            end_time = bound;
                        } else {
                            end_time = end_time.min(bound);
                        }
                    }
                    ast::LE => {
                        if end_time == 0 {
                            end_time = timestamp;
                        } else {
                            end_time = end_time.min(timestamp);
                        }
                    }
                    _ => remained.push(expr),
                }
            } else {
                remained.push(expr);
            }
        }
        (remained, start_time, end_time)
    }

    /// `extractHelper.parseQuantiles` (`pkg/planner/core/memtable_predicate_extractor.go:620-632`).
    // glue: Go extractHelper.parseQuantiles (D10.11 HOLD; used by D12.15 P3/P4/P5)
    pub fn parse_quantiles(&self, quantile_set: &BTreeSet<Vec<u8>>) -> Vec<f64> {
        let mut quantiles = Vec::with_capacity(quantile_set.len());
        for k in quantile_set {
            let Ok(s) = std::str::from_utf8(k) else {
                continue;
            };
            let Ok(v) = s.trim().parse::<f64>() else {
                continue;
            };
            quantiles.push(v);
        }
        quantiles.sort_by(f64::total_cmp);
        quantiles
    }

    /// `extractHelper.extractCols` (`pkg/planner/core/memtable_predicate_extractor.go:648-674`).
    // glue: Go extractHelper.extractCols (D10.11 HOLD; used by D12.15 P3)
    pub fn extract_cols(
        &mut self,
        ctx: &PlanCtx<'_>,
        schema: &Schema,
        names: &[Arc<FieldName>],
        predicates: Vec<ExprRef>,
        exclude_cols: &HashSet<&str>,
        value_to_lower: bool,
    ) -> (Vec<ExprRef>, bool, HashMap<String, HashSet<String>>) {
        let mut cols: HashMap<String, HashSet<String>> = HashMap::new();
        let mut remained = predicates;
        let mut skip_request = false;
        for name in names {
            if exclude_cols.contains(name.col_name.l.as_str()) {
                continue;
            }
            let values;
            (remained, skip_request, values) = self.extract_col(
                ctx,
                schema,
                names,
                remained,
                &name.col_name.l,
                value_to_lower,
            );
            if skip_request {
                return (Vec::new(), true, HashMap::new());
            }
            if values.is_empty() {
                continue;
            }
            let set: HashSet<String> = values
                .into_iter()
                .map(|b| String::from_utf8_lossy(&b).into_owned())
                .collect();
            cols.insert(name.col_name.l.clone(), set);
        }
        (remained, skip_request, cols)
    }

    /// `extractHelper.parseUint64` (`pkg/planner/core/memtable_predicate_extractor.go:634-646`).
    /// Parses base-10 unsigned 64-bit integers from `uint64_set` (matching Go `strconv.ParseUint(k, 10, 64)`),
    /// ignores unparseable entries, and returns the values sorted ascending.
    // go: extractHelper.parseUint64 L1
    pub fn parse_uint64(&self, uint64_set: &BTreeSet<Vec<u8>>) -> Vec<u64> {
        let mut uint64s = Vec::with_capacity(uint64_set.len());
        for k in uint64_set {
            let Ok(s) = std::str::from_utf8(k) else {
                continue;
            };
            if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
                continue;
            }
            let Ok(v) = s.parse::<u64>() else {
                continue;
            };
            uint64s.push(v);
        }
        uint64s.sort_unstable();
        uint64s
    }

    /// `extractHelper.convertToTime` (`memtable_predicate_extractor.go:676-681`).
    // go: extractHelper.convertToTime L1
    pub fn convert_to_time(&self, t: i64) -> gotime::Time {
        if t == 0 || t == i64::MAX {
            return gotime::now();
        }
        gotime::unix(0, t)
    }

    /// `extractHelper.convertToBoolSlice` (`memtable_predicate_extractor.go:683-699`).
    // go: extractHelper.convertToBoolSlice L1
    pub fn convert_to_bool_slice(&self, uint64_slice: &[u64]) -> Vec<bool> {
        if uint64_slice.is_empty() {
            return vec![false, true];
        }
        let mut seen = [false; 2];
        let mut res = Vec::with_capacity(2);
        for &l in uint64_slice {
            let b = l == 1;
            let idx = usize::from(b);
            if !seen[idx] {
                seen[idx] = true;
                res.push(b);
            }
        }
        res
    }
}

/// Coarse time range extracted by [`StatementsSummaryExtractor`] (`TimeRange`).
#[derive(Clone, Debug, PartialEq)]
pub struct StatementsSummaryTimeRange {
    pub start_time: gotime::Time,
    pub end_time: gotime::Time,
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
    pub digests: Option<BTreeSet<Vec<u8>>>,
    /// Coarse time range predicate extracted from `summary_begin_time` / `summary_end_time`
    /// comparisons for v2 window/file pruning (original predicates stay in `remained`).
    pub coarse_time_range: Option<StatementsSummaryTimeRange>,
    /// Session timezone captured during `extract()` for `ExplainInfo` formatting (N2).
    pub explain_tz: Option<Arc<Location>>,
}

impl MemTablePredicateExtractor for StatementsSummaryExtractor {
    /// Extract implements the MemTablePredicateExtractor Extract interface
    // go: StatementsSummaryExtractor.Extract L1
    fn extract(
        &mut self,
        ctx: &PlanCtx<'_>,
        schema: &Schema,
        names: &[Arc<FieldName>],
        predicates: Vec<ExprRef>,
    ) -> Result<Vec<ExprRef>, Error> {
        self.explain_tz = Some(ctx.vars.stmt_ctx().time_zone());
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

        let Some(tr) = self.find_coarse_time_range(ctx, schema, names, &remained) else {
            return Ok(remained);
        };
        if tr.start_time.after(&tr.end_time) {
            self.skip_request = true;
            return Ok(Vec::new());
        }
        self.coarse_time_range = Some(tr);
        Ok(remained)
    }

    /// ExplainInfo implements base.MemTablePredicateExtractor interface.
    // go: StatementsSummaryExtractor.ExplainInfo L2 (uses StmtCtx time zone captured at Extract, N2; raw byte formatting lives in explain_info_bytes)
    fn explain_info(&self, _p: &dyn PhysicalPlan) -> String {
        let bytes = self.explain_info_bytes();
        String::from_utf8_lossy(&bytes).into_owned()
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
    /// Formats `ExplainInfo` into raw Go string bytes without collapsing distinct non-UTF-8
    /// digest literals through lossy UTF-8 deduplication.
    // glue: raw-byte core of StatementsSummaryExtractor.ExplainInfo
    pub fn explain_info_bytes(&self) -> Vec<u8> {
        if self.skip_request {
            return b"skip_request: true".to_vec();
        }
        let mut buf = Vec::new();
        if let Some(digests) = &self.digests
            && !digests.is_empty()
        {
            let mut quoted: Vec<Vec<u8>> = digests
                .iter()
                .map(|b| {
                    let mut q = Vec::with_capacity(b.len() + 2);
                    q.push(b'"');
                    q.extend_from_slice(b);
                    q.push(b'"');
                    q
                })
                .collect();
            quoted.sort();
            buf.extend_from_slice(b"digests: [");
            for (i, q) in quoted.iter().enumerate() {
                if i > 0 {
                    buf.push(b',');
                }
                buf.extend_from_slice(q);
            }
            buf.extend_from_slice(b"], ");
        }
        if let Some(tr) = &self.coarse_time_range {
            let tz = self.explain_tz.clone().unwrap_or_else(gotime::utc);
            let start_time = tr.start_time.in_loc(&tz);
            let end_time = tr.end_time.in_loc(&tz);
            let start_s = tidb_types::time::new_time(
                tidb_types::time::from_go_time(&start_time),
                mysql::TypeDatetime,
                tidb_types::fsp::MaxFsp,
            )
            .string();
            let end_s = tidb_types::time::new_time(
                tidb_types::time::from_go_time(&end_time),
                mysql::TypeDatetime,
                tidb_types::fsp::MaxFsp,
            )
            .string();
            buf.extend_from_slice(b"start_time: ");
            buf.extend_from_slice(&start_s);
            buf.extend_from_slice(b", end_time: ");
            buf.extend_from_slice(&end_s);
            buf.extend_from_slice(b", ");
        }
        // remove the last ", " in the message info
        if buf.len() > 2 {
            buf.truncate(buf.len() - 2);
        }
        buf
    }

    /// Extracts a coarse `[start_time, end_time]` window from `summary_begin_time` and
    /// `summary_end_time` comparisons without consuming those predicates.
    // go: StatementsSummaryExtractor.findCoarseTimeRange L1
    fn find_coarse_time_range(
        &self,
        ctx: &PlanCtx<'_>,
        schema: &Schema,
        names: &[Arc<FieldName>],
        predicates: &[ExprRef],
    ) -> Option<StatementsSummaryTimeRange> {
        let tz = ctx.vars.stmt_ctx().time_zone();
        let (_, _, end_time) = self.helper.extract_time_range(
            ctx,
            schema,
            names,
            predicates.to_vec(),
            "summary_begin_time",
            &tz,
        );
        let (_, start_time, _) = self.helper.extract_time_range(
            ctx,
            schema,
            names,
            predicates.to_vec(),
            "summary_end_time",
            &tz,
        );
        self.build_time_range(start_time, end_time)
    }

    // glue: StatementsSummaryExtractor.buildTimeRange (D10.11 HOLD; when D10.11 opens, retag this existing implementation to `// go: StatementsSummaryExtractor.buildTimeRange L1` instead of translating it again)
    fn build_time_range(&self, start: i64, end: i64) -> Option<StatementsSummaryTimeRange> {
        const DEFAULT_STATEMENTS_DURATION: i64 = gotime::HOUR;
        if start == 0 && end == 0 {
            return None;
        }
        let mut start_time = if start != 0 {
            self.helper.convert_to_time(start)
        } else {
            gotime::Time::default()
        };
        let mut end_time = if end != 0 {
            self.helper.convert_to_time(end)
        } else {
            gotime::Time::default()
        };
        if start == 0 {
            start_time = end_time.add(-DEFAULT_STATEMENTS_DURATION);
        }
        if end == 0 {
            end_time = start_time.add(DEFAULT_STATEMENTS_DURATION);
        }
        Some(StatementsSummaryTimeRange {
            start_time,
            end_time,
        })
    }
}

/// Formats a byte-string set as sorted `"s1","s2"` CSV matching Go
/// `extractStringFromStringSet` (`pkg/planner/core/util.go:285-295`).
// glue: Go extractStringFromStringSet helper for memtable predicate extractors
pub(crate) fn format_quoted_string_set(set: &BTreeSet<Vec<u8>>) -> String {
    if set.is_empty() {
        return String::new();
    }
    let mut quoted: Vec<String> = set
        .iter()
        .map(|k| format!("\"{}\"", String::from_utf8_lossy(k)))
        .collect();
    quoted.sort();
    quoted.join(",")
}

/// `TiFlashSystemTableExtractor` extracts predicates (`tiflash_instance`, `tidb_database`,
/// `tidb_table`) for `INFORMATION_SCHEMA.TIFLASH_{TABLES,SEGMENTS,INDEXES}`
/// (`pkg/planner/core/memtable_predicate_extractor.go:1454-1516`).
#[derive(Clone, Debug, Default)]
pub struct TiFlashSystemTableExtractor {
    helper: ExtractHelper,
    /// `SkipRequest` means the WHERE clause is always false; no TiFlash RPC is needed.
    pub skip_request: bool,
    /// Case-sensitive TiFlash instance addresses (`tiflash_instance`).
    pub tiflash_instances: BTreeSet<String>,
    /// Lowercased quoted CSV of extracted `tidb_database` values (e.g. `"test","db2"`).
    pub tidb_databases: String,
    /// Lowercased quoted CSV of extracted `tidb_table` values (e.g. `"t1","t2"`).
    pub tidb_tables: String,
}

impl MemTablePredicateExtractor for TiFlashSystemTableExtractor {
    /// Extract implements the MemTablePredicateExtractor Extract interface.
    // go: TiFlashSystemTableExtractor.Extract L1
    fn extract(
        &mut self,
        ctx: &PlanCtx<'_>,
        schema: &Schema,
        names: &[Arc<FieldName>],
        predicates: Vec<ExprRef>,
    ) -> Result<Vec<ExprRef>, Error> {
        let (remained, instance_skip, tiflash_instances) =
            self.helper
                .extract_col(ctx, schema, names, predicates, "tiflash_instance", false);
        let (remained, database_skip, tidb_databases) =
            self.helper
                .extract_col(ctx, schema, names, remained, "tidb_database", true);
        let (remained, table_skip, tidb_tables) =
            self.helper
                .extract_col(ctx, schema, names, remained, "tidb_table", true);
        self.skip_request = instance_skip || database_skip || table_skip;
        if self.skip_request {
            return Ok(Vec::new());
        }
        self.tiflash_instances = tiflash_instances
            .iter()
            .map(|b| String::from_utf8_lossy(b).into_owned())
            .collect();
        self.tidb_databases = format_quoted_string_set(&tidb_databases);
        self.tidb_tables = format_quoted_string_set(&tidb_tables);
        Ok(remained)
    }

    /// ExplainInfo implements base.MemTablePredicateExtractor interface.
    // go: TiFlashSystemTableExtractor.ExplainInfo L1
    fn explain_info(&self, _p: &dyn PhysicalPlan) -> String {
        if self.skip_request {
            return "skip_request:true".to_owned();
        }
        let mut out = String::new();
        if !self.tiflash_instances.is_empty() {
            let mut quoted: Vec<String> = self
                .tiflash_instances
                .iter()
                .map(|s| format!("\"{s}\""))
                .collect();
            quoted.sort();
            out.push_str("tiflash_instances:[");
            out.push_str(&quoted.join(","));
            out.push_str("], ");
        }
        if !self.tidb_databases.is_empty() {
            out.push_str("tidb_databases:[");
            out.push_str(&self.tidb_databases);
            out.push_str("], ");
        }
        if !self.tidb_tables.is_empty() {
            out.push_str("tidb_tables:[");
            out.push_str(&self.tidb_tables);
            out.push_str("], ");
        }
        if out.len() > 2 {
            out.truncate(out.len() - 2);
        }
        out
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

/// `TiKVRegionStatusExtractor` is used to extract `table_id` predicates from `WHERE` clauses on
/// `INFORMATION_SCHEMA.TIKV_REGION_STATUS` (`pkg/planner/core/memtable_predicate_extractor.go:1679-1727`).
#[derive(Clone, Debug, Default)]
pub struct TiKVRegionStatusExtractor {
    helper: ExtractHelper,
    tables_id: Vec<i64>,
}

impl TiKVRegionStatusExtractor {
    /// GetTablesID returns the extracted `TABLE_ID` values (sorted ascending for deterministic
    /// `EXPLAIN` output, `[M-MAPORDER]`).
    // go: TiKVRegionStatusExtractor.GetTablesID L1
    pub fn get_tables_id(&self) -> &[i64] {
        &self.tables_id
    }
}

impl MemTablePredicateExtractor for TiKVRegionStatusExtractor {
    /// Extract implements the MemTablePredicateExtractor Extract interface.
    // go: TiKVRegionStatusExtractor.Extract L2 ([M-MAPORDER] tables_id sorted ascending for deterministic ExplainInfo)
    fn extract(
        &mut self,
        ctx: &PlanCtx<'_>,
        schema: &Schema,
        names: &[Arc<FieldName>],
        predicates: Vec<ExprRef>,
    ) -> Result<Vec<ExprRef>, Error> {
        let orig = predicates.clone();
        let (remained, _skip, table_id_set) = self
            .helper
            .extract_col(ctx, schema, names, predicates, "table_id", true);
        if table_id_set.is_empty() {
            return Ok(orig);
        }
        let mut ids = Vec::with_capacity(table_id_set.len());
        for key in table_id_set {
            let key_str = String::from_utf8_lossy(&key);
            match key_str.parse::<i64>() {
                Ok(id) => ids.push(id),
                Err(err) => {
                    let log_err = tidb_base::errors::new(err.to_string());
                    tidb_base::log_error!(
                        "extract table_id failed",
                        "error" => &log_err,
                        "tableID" => key_str.as_ref(),
                    );
                    self.tables_id.clear();
                    return Ok(orig);
                }
            }
        }
        ids.sort_unstable();
        self.tables_id = ids;
        Ok(remained)
    }

    /// ExplainInfo implements base.MemTablePredicateExtractor interface.
    // go: TiKVRegionStatusExtractor.ExplainInfo L1
    fn explain_info(&self, _p: &dyn PhysicalPlan) -> String {
        if self.tables_id.is_empty() {
            return String::new();
        }
        let mut out = String::from("table_id in {");
        for (i, table_id) in self.tables_id.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            use std::fmt::Write as _;
            let _ = write!(out, "{table_id}");
        }
        out.push('}');
        out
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

/// `ClusterTableExtractor` is used to extract `type` and `instance` predicates of cluster tables
/// (`pkg/planner/core/memtable_predicate_extractor.go:702-753`).
#[derive(Clone, Debug, Default)]
pub struct ClusterTableExtractor {
    pub helper: ExtractHelper,
    /// SkipRequest means the where clause is always false; no component request is needed.
    pub skip_request: bool,
    /// NodeTypes represents all component types to send requests to (lowercased).
    pub node_types: BTreeSet<String>,
    /// Instances represents all component instance addresses to send requests to.
    pub instances: BTreeSet<String>,
}

impl MemTablePredicateExtractor for ClusterTableExtractor {
    /// Extract implements the MemTablePredicateExtractor Extract interface.
    // go: ClusterTableExtractor.Extract L1
    fn extract(
        &mut self,
        ctx: &PlanCtx<'_>,
        schema: &Schema,
        names: &[Arc<FieldName>],
        predicates: Vec<ExprRef>,
    ) -> Result<Vec<ExprRef>, Error> {
        let (remained, type_skip_request, node_types) = self
            .helper
            .extract_col(ctx, schema, names, predicates, "type", true);
        let (remained, addr_skip_request, instances) = self
            .helper
            .extract_col(ctx, schema, names, remained, "instance", false);
        self.skip_request = type_skip_request || addr_skip_request;
        self.node_types = node_types
            .into_iter()
            .map(|b| String::from_utf8_lossy(&b).into_owned())
            .collect();
        self.instances = instances
            .into_iter()
            .map(|b| String::from_utf8_lossy(&b).into_owned())
            .collect();
        Ok(remained)
    }

    /// ExplainInfo implements base.MemTablePredicateExtractor interface.
    // go: ClusterTableExtractor.ExplainInfo L1
    fn explain_info(&self, _p: &dyn PhysicalPlan) -> String {
        if self.skip_request {
            return "skip_request:true".to_owned();
        }
        let mut r = String::new();
        if !self.node_types.is_empty() {
            r.push_str(&format!(
                "node_types:[{}], ",
                extract_string_from_string_set(&self.node_types)
            ));
        }
        if !self.instances.is_empty() {
            r.push_str(&format!(
                "instances:[{}], ",
                extract_string_from_string_set(&self.instances)
            ));
        }
        // remove the last ", " in the message info
        if r.len() > 2 {
            r.truncate(r.len() - 2);
        }
        r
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

/// `TableStorageStatsExtractor` is used to extract `table_schema` and `table_name` predicates
/// on `INFORMATION_SCHEMA.TABLE_STORAGE_STATS` (`pkg/planner/core/memtable_predicate_extractor.go:1388-1436`).
#[derive(Clone, Debug, Default)]
pub struct TableStorageStatsExtractor {
    pub helper: ExtractHelper,
    /// SkipRequest means the where clause is always false; no component request is needed.
    pub skip_request: bool,
    /// TableSchema represents the lowercased schema names extracted from predicates.
    pub table_schema: BTreeSet<String>,
    /// TableName represents the lowercased table names extracted from predicates.
    pub table_name: BTreeSet<String>,
}

impl MemTablePredicateExtractor for TableStorageStatsExtractor {
    /// Extract implements the MemTablePredicateExtractor Extract interface.
    // go: TableStorageStatsExtractor.Extract L1
    fn extract(
        &mut self,
        ctx: &PlanCtx<'_>,
        schema: &Schema,
        names: &[Arc<FieldName>],
        predicates: Vec<ExprRef>,
    ) -> Result<Vec<ExprRef>, Error> {
        // Extract the `table_schema` columns.
        let (remained, schema_skip, table_schema) =
            self.helper
                .extract_col(ctx, schema, names, predicates, "table_schema", true);
        // Extract the `table_name` columns.
        let (remained, table_skip, table_name) =
            self.helper
                .extract_col(ctx, schema, names, remained, "table_name", true);
        self.skip_request = schema_skip || table_skip;
        if self.skip_request {
            return Ok(Vec::new());
        }
        self.table_schema = table_schema
            .into_iter()
            .map(|b| String::from_utf8_lossy(&b).into_owned())
            .collect();
        self.table_name = table_name
            .into_iter()
            .map(|b| String::from_utf8_lossy(&b).into_owned())
            .collect();
        Ok(remained)
    }

    /// ExplainInfo implements base.MemTablePredicateExtractor interface.
    // go: TableStorageStatsExtractor.ExplainInfo L1
    fn explain_info(&self, _p: &dyn PhysicalPlan) -> String {
        if self.skip_request {
            return "skip_request: true".to_owned();
        }
        let mut r = String::new();
        if !self.table_schema.is_empty() {
            r.push_str(&format!(
                "schema:[{}]",
                extract_string_from_string_set(&self.table_schema)
            ));
        }
        if !r.is_empty() && !self.table_name.is_empty() {
            r.push_str(", ");
        }
        if !self.table_name.is_empty() {
            r.push_str(&format!(
                "table:[{}]",
                extract_string_from_string_set(&self.table_name)
            ));
        }
        r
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

/// `TikvRegionPeersExtractor` is used to extract `region_id` and `store_id` predicates on
/// `INFORMATION_SCHEMA.TIKV_REGION_PEERS` (`pkg/planner/core/memtable_predicate_extractor.go:1625-1676`).
#[derive(Clone, Debug, Default)]
pub struct TikvRegionPeersExtractor {
    pub helper: ExtractHelper,
    /// SkipRequest means the where clause is always false; no component request is needed.
    pub skip_request: bool,
    /// RegionIDs represents all region IDs to filter in PD to reduce network IO.
    pub region_ids: Vec<u64>,
    /// StoreIDs represents all store IDs to filter in PD to reduce network IO.
    pub store_ids: Vec<u64>,
}

impl MemTablePredicateExtractor for TikvRegionPeersExtractor {
    /// Extract implements the MemTablePredicateExtractor Extract interface.
    // go: TikvRegionPeersExtractor.Extract L1
    fn extract(
        &mut self,
        ctx: &PlanCtx<'_>,
        schema: &Schema,
        names: &[Arc<FieldName>],
        predicates: Vec<ExprRef>,
    ) -> Result<Vec<ExprRef>, Error> {
        // Extract the `region_id/store_id` columns.
        let (remained, region_id_skip_request, region_ids) =
            self.helper
                .extract_col(ctx, schema, names, predicates, "region_id", false);
        let (remained, store_id_skip_request, store_ids) = self
            .helper
            .extract_col(ctx, schema, names, remained, "store_id", false);
        self.region_ids = self.helper.parse_uint64(&region_ids);
        self.store_ids = self.helper.parse_uint64(&store_ids);

        self.skip_request = region_id_skip_request || store_id_skip_request;
        if self.skip_request {
            return Ok(Vec::new());
        }
        Ok(remained)
    }

    /// ExplainInfo implements base.MemTablePredicateExtractor interface.
    // go: TikvRegionPeersExtractor.ExplainInfo L1
    fn explain_info(&self, _p: &dyn PhysicalPlan) -> String {
        if self.skip_request {
            return "skip_request:true".to_owned();
        }
        let mut r = String::new();
        if !self.region_ids.is_empty() {
            r.push_str(&format!(
                "region_ids:[{}], ",
                extract_string_from_uint64_slice(&self.region_ids)
            ));
        }
        if !self.store_ids.is_empty() {
            r.push_str(&format!(
                "store_ids:[{}], ",
                extract_string_from_uint64_slice(&self.store_ids)
            ));
        }
        // remove the last ", " in the message info
        if r.len() > 2 {
            r.truncate(r.len() - 2);
        }
        r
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

/// `HotRegionTypeRead` / `HotRegionTypeWrite` (`memtable_predicate_extractor.go:861-863`).
pub const HOT_REGION_TYPE_READ: &str = "read";
pub const HOT_REGION_TYPE_WRITE: &str = "write";

/// `HotRegionsHistoryTableExtractor` (`memtable_predicate_extractor.go:867-1001`).
#[derive(Clone, Debug, Default)]
pub struct HotRegionsHistoryTableExtractor {
    pub helper: ExtractHelper,
    pub skip_request: bool,
    pub start_time: i64,
    pub end_time: i64,
    pub region_ids: Vec<u64>,
    pub store_ids: Vec<u64>,
    pub peer_ids: Vec<u64>,
    pub is_learners: Vec<bool>,
    pub is_leaders: Vec<bool>,
    pub hot_region_types: BTreeSet<String>,
    explain_tz: Option<Arc<Location>>,
}

// glue: format Unix millisecond timestamp in tz using Go time.DateTime layout
fn format_unix_milli_datetime(ms: i64, tz: &Arc<Location>) -> String {
    let sec = ms.div_euclid(1000);
    let nsec = ms.rem_euclid(1000) * gotime::MILLISECOND;
    let t = gotime::unix(sec, nsec).in_loc(tz);
    let (y, m, d) = t.date();
    let (h, min, s) = t.clock();
    format!("{y:04}-{m:02}-{d:02} {h:02}:{min:02}:{s:02}")
}

impl MemTablePredicateExtractor for HotRegionsHistoryTableExtractor {
    /// `HotRegionsHistoryTableExtractor.Extract` (`memtable_predicate_extractor.go:904-959`).
    // go: HotRegionsHistoryTableExtractor.Extract L1
    fn extract(
        &mut self,
        ctx: &PlanCtx<'_>,
        schema: &Schema,
        names: &[Arc<FieldName>],
        predicates: Vec<ExprRef>,
    ) -> Result<Vec<ExprRef>, Error> {
        let tz = ctx.vars.stmt_ctx().time_zone();
        self.explain_tz = Some(Arc::clone(&tz));

        let (remained, region_skip, region_ids) =
            self.helper
                .extract_col(ctx, schema, names, predicates, "region_id", false);
        let (remained, store_skip, store_ids) = self
            .helper
            .extract_col(ctx, schema, names, remained, "store_id", false);
        let (remained, peer_skip, peer_ids) = self
            .helper
            .extract_col(ctx, schema, names, remained, "peer_id", false);
        self.region_ids = self.helper.parse_uint64(&region_ids);
        self.store_ids = self.helper.parse_uint64(&store_ids);
        self.peer_ids = self.helper.parse_uint64(&peer_ids);
        self.skip_request = region_skip || store_skip || peer_skip;
        if self.skip_request {
            return Ok(Vec::new());
        }

        let (remained, learner_skip, is_learners) =
            self.helper
                .extract_col(ctx, schema, names, remained, "is_learner", false);
        let (remained, leader_skip, is_leaders) =
            self.helper
                .extract_col(ctx, schema, names, remained, "is_leader", false);
        let learners_u64 = self.helper.parse_uint64(&is_learners);
        let leaders_u64 = self.helper.parse_uint64(&is_leaders);
        self.skip_request = learner_skip || leader_skip;
        if self.skip_request {
            return Ok(Vec::new());
        }
        self.is_learners = self.helper.convert_to_bool_slice(&learners_u64);
        self.is_leaders = self.helper.convert_to_bool_slice(&leaders_u64);

        let (remained, type_skip, types) = self
            .helper
            .extract_col(ctx, schema, names, remained, "type", false);
        self.hot_region_types = types
            .into_iter()
            .map(|b| String::from_utf8_lossy(&b).into_owned())
            .collect();
        self.skip_request = type_skip;
        if self.skip_request {
            return Ok(Vec::new());
        }
        if self.hot_region_types.is_empty() {
            self.hot_region_types
                .insert(HOT_REGION_TYPE_READ.to_owned());
            self.hot_region_types
                .insert(HOT_REGION_TYPE_WRITE.to_owned());
        }

        let (remained, start_ns, end_ns) =
            self.helper
                .extract_time_range(ctx, schema, names, remained, "update_time", &tz);
        let start_ms = start_ns / gotime::MILLISECOND;
        let end_ms = end_ns / gotime::MILLISECOND;
        self.start_time = start_ms;
        self.end_time = end_ms;
        if start_ms != 0 && end_ms != 0 {
            self.skip_request = start_ms > end_ms;
        }
        if self.skip_request {
            return Ok(Vec::new());
        }
        Ok(remained)
    }

    /// `HotRegionsHistoryTableExtractor.ExplainInfo` (`memtable_predicate_extractor.go:962-1001`).
    // go: HotRegionsHistoryTableExtractor.ExplainInfo L2 (uses StmtCtx time zone captured during Extract, N2)
    fn explain_info(&self, _p: &dyn PhysicalPlan) -> String {
        if self.skip_request {
            return "skip_request: true".to_owned();
        }
        let tz = self.explain_tz.clone().unwrap_or_else(gotime::local);
        let mut r = String::new();
        if self.start_time > 0 {
            r.push_str(&format!(
                "start_time:{}, ",
                format_unix_milli_datetime(self.start_time, &tz)
            ));
        }
        if self.end_time > 0 {
            r.push_str(&format!(
                "end_time:{}, ",
                format_unix_milli_datetime(self.end_time, &tz)
            ));
        }
        if !self.region_ids.is_empty() {
            r.push_str(&format!(
                "region_ids:[{}], ",
                extract_string_from_uint64_slice(&self.region_ids)
            ));
        }
        if !self.store_ids.is_empty() {
            r.push_str(&format!(
                "store_ids:[{}], ",
                extract_string_from_uint64_slice(&self.store_ids)
            ));
        }
        if !self.peer_ids.is_empty() {
            r.push_str(&format!(
                "peer_ids:[{}], ",
                extract_string_from_uint64_slice(&self.peer_ids)
            ));
        }
        if !self.is_learners.is_empty() {
            r.push_str(&format!(
                "learner_roles:[{}], ",
                extract_string_from_bool_slice(&self.is_learners)
            ));
        }
        if !self.is_leaders.is_empty() {
            r.push_str(&format!(
                "leader_roles:[{}], ",
                extract_string_from_bool_slice(&self.is_leaders)
            ));
        }
        if !self.hot_region_types.is_empty() {
            r.push_str(&format!(
                "hot_region_types:[{}], ",
                extract_string_from_string_set(&self.hot_region_types)
            ));
        }
        if r.len() > 2 {
            r.truncate(r.len() - 2);
        }
        r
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

/// Formats a Unix millisecond timestamp using Go `util.MetricTableTimeFormat`
/// (`"2006-01-02 15:04:05.999"`, omitting trailing fractional zeros and decimal point).
// glue: Go util.MetricTableTimeFormat formatter for ClusterLogTableExtractor.ExplainInfo
fn format_metric_table_time_ms(ms: i64, tz: &Arc<Location>) -> String {
    let sec = ms.div_euclid(1000);
    let sub_ms = ms.rem_euclid(1000);
    let t = gotime::unix(sec, sub_ms * gotime::MILLISECOND).in_loc(tz);
    let (y, m, d) = t.date();
    let (h, min, s) = t.clock();
    if sub_ms == 0 {
        format!("{y:04}-{m:02}-{d:02} {h:02}:{min:02}:{s:02}")
    } else {
        let frac = format!("{sub_ms:03}");
        let trimmed = frac.trim_end_matches('0');
        format!("{y:04}-{m:02}-{d:02} {h:02}:{min:02}:{s:02}.{trimmed}")
    }
}

/// `ClusterLogTableExtractor` (`memtable_predicate_extractor.go:756-857`).
#[derive(Clone, Debug, Default)]
pub struct ClusterLogTableExtractor {
    pub helper: ExtractHelper,
    pub skip_request: bool,
    pub node_types: BTreeSet<String>,
    pub instances: BTreeSet<String>,
    pub start_time: i64,
    pub end_time: i64,
    pub patterns: Vec<String>,
    pub log_levels: BTreeSet<String>,
    explain_tz: Option<Arc<Location>>,
}

impl MemTablePredicateExtractor for ClusterLogTableExtractor {
    /// `ClusterLogTableExtractor.Extract` (`memtable_predicate_extractor.go:789-823`).
    // go: ClusterLogTableExtractor.Extract L1
    fn extract(
        &mut self,
        ctx: &PlanCtx<'_>,
        schema: &Schema,
        names: &[Arc<FieldName>],
        predicates: Vec<ExprRef>,
    ) -> Result<Vec<ExprRef>, Error> {
        self.explain_tz = Some(ctx.vars.stmt_ctx().time_zone());

        let (remained, type_skip, node_types) = self
            .helper
            .extract_col(ctx, schema, names, predicates, "type", true);
        let (remained, addr_skip, instances) = self
            .helper
            .extract_col(ctx, schema, names, remained, "instance", false);
        let (remained, level_skip, log_levels) = self
            .helper
            .extract_col(ctx, schema, names, remained, "level", true);
        self.skip_request = type_skip || addr_skip || level_skip;
        self.node_types = node_types
            .into_iter()
            .map(|b| String::from_utf8_lossy(&b).into_owned())
            .collect();
        self.instances = instances
            .into_iter()
            .map(|b| String::from_utf8_lossy(&b).into_owned())
            .collect();
        self.log_levels = log_levels
            .into_iter()
            .map(|b| String::from_utf8_lossy(&b).into_owned())
            .collect();
        if self.skip_request {
            return Ok(Vec::new());
        }

        // Go line 806 uses `time.Local` when parsing `time` predicates for `CLUSTER_LOG`.
        let local_tz = gotime::local();
        let (remained, start_ns, end_ns) = self
            .helper
            .extract_time_range(ctx, schema, names, remained, "time", &local_tz);
        let start_ms = start_ns / gotime::MILLISECOND;
        let end_ms = end_ns / gotime::MILLISECOND;
        self.start_time = start_ms;
        self.end_time = end_ms;
        if start_ms != 0 && end_ms != 0 {
            self.skip_request = start_ms > end_ms;
        }
        if self.skip_request {
            return Ok(Vec::new());
        }

        let (remained, patterns) = self
            .helper
            .extract_like_pattern_col(ctx, schema, names, &remained, "message", false, true);
        self.patterns = patterns
            .into_iter()
            .map(|b| String::from_utf8_lossy(&b).into_owned())
            .collect();
        Ok(remained)
    }

    /// `ClusterLogTableExtractor.ExplainInfo` (`memtable_predicate_extractor.go:826-857`).
    // go: ClusterLogTableExtractor.ExplainInfo L2 (uses StmtCtx time zone captured during Extract, N2)
    fn explain_info(&self, _p: &dyn PhysicalPlan) -> String {
        if self.skip_request {
            return "skip_request: true".to_owned();
        }
        let tz = self.explain_tz.clone().unwrap_or_else(gotime::local);
        let mut r = String::new();
        if self.start_time > 0 {
            r.push_str(&format!(
                "start_time:{}, ",
                format_metric_table_time_ms(self.start_time, &tz)
            ));
        }
        if self.end_time > 0 {
            r.push_str(&format!(
                "end_time:{}, ",
                format_metric_table_time_ms(self.end_time, &tz)
            ));
        }
        if !self.node_types.is_empty() {
            r.push_str(&format!(
                "node_types:[{}], ",
                extract_string_from_string_set(&self.node_types)
            ));
        }
        if !self.instances.is_empty() {
            r.push_str(&format!(
                "instances:[{}], ",
                extract_string_from_string_set(&self.instances)
            ));
        }
        if !self.log_levels.is_empty() {
            r.push_str(&format!(
                "log_levels:[{}], ",
                extract_string_from_string_set(&self.log_levels)
            ));
        }
        if r.len() > 2 {
            r.truncate(r.len() - 2);
        }
        r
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

/// Time range extracted for `INFORMATION_SCHEMA.SLOW_QUERY` / `CLUSTER_SLOW_QUERY`
/// (`memtable_predicate_extractor.go:1295-1298`).
#[derive(Clone, Debug)]
pub struct SlowQueryTimeRange {
    pub start_time: gotime::Time,
    pub end_time: gotime::Time,
}

/// `SlowQueryExtractor` extracts time-range predicates and coprocessor key ranges for
/// `INFORMATION_SCHEMA.SLOW_QUERY` and `CLUSTER_SLOW_QUERY`
/// (`memtable_predicate_extractor.go:1281-1385, 1438-1452`).
#[derive(Clone, Debug, Default)]
pub struct SlowQueryExtractor {
    pub helper: ExtractHelper,
    pub skip_request: bool,
    pub time_ranges: Vec<SlowQueryTimeRange>,
    /// When true, the executor prunes slow-log files and rows by `time_ranges`.
    pub enable: bool,
    /// When true, scan slow-log files and blocks in reverse chronological order.
    pub desc: bool,
    explain_tz: Option<Arc<Location>>,
    explain_slow_query_file: Option<String>,
}

impl SlowQueryExtractor {
    /// Construct a `SlowQueryExtractor` with captured explain context (N2: `PhysicalMemTable`
    /// does not retain `SessionContext`).
    // glue: N2 explain-context capture for SlowQueryExtractor.ExplainInfo
    pub fn with_explain_ctx(tz: Arc<Location>, slow_query_file: String) -> Self {
        Self {
            explain_tz: Some(tz),
            explain_slow_query_file: Some(slow_query_file),
            ..Self::default()
        }
    }

    /// `SlowQueryExtractor.setTimeRange` (`memtable_predicate_extractor.go:1315-1336`).
    // go: SlowQueryExtractor.setTimeRange L1
    pub fn set_time_range(&mut self, start: i64, end: i64) {
        if start == 0 && end == 0 {
            return;
        }
        let start_time = if start != 0 {
            self.helper.convert_to_time(start)
        } else {
            tidb_types::time::MinDatetime.go_time(&gotime::utc()).0
        };
        let end_time = if end != 0 {
            self.helper.convert_to_time(end)
        } else {
            tidb_types::time::MaxDatetime.go_time(&gotime::utc()).0
        };
        self.time_ranges.push(SlowQueryTimeRange {
            start_time,
            end_time,
        });
        self.enable = true;
    }

    /// `SlowQueryExtractor.buildTimeRangeFromKeyRange` (`memtable_predicate_extractor.go:1338-1351`).
    // go: SlowQueryExtractor.buildTimeRangeFromKeyRange L1
    pub fn build_time_range_from_key_range(
        &mut self,
        key_ranges: &[(Vec<u8>, Vec<u8>)],
    ) -> Result<(), Error> {
        for (start, end) in key_ranges {
            let start_time = self.decode_bytes_to_time(start)?;
            let end_time = self.decode_bytes_to_time(end)?;
            self.set_time_range(start_time, end_time);
        }
        Ok(())
    }

    /// `SlowQueryExtractor.decodeBytesToTime` (`memtable_predicate_extractor.go:1353-1362`).
    // go: SlowQueryExtractor.decodeBytesToTime L1
    fn decode_bytes_to_time(&self, bs: &[u8]) -> Result<i64, Error> {
        if bs.len() >= tidb_tablecodec::RecordRowKeyLen {
            let Ok(handle) = tidb_tablecodec::decode_row_key(bs) else {
                return Ok(0);
            };
            return self.decode_to_time(&handle);
        }
        Ok(0)
    }

    /// `SlowQueryExtractor.decodeToTime` (`memtable_predicate_extractor.go:1364-1385`).
    // go: SlowQueryExtractor.decodeToTime L1
    fn decode_to_time(&self, handle: &tidb_kv::key::Handle) -> Result<i64, Error> {
        let tp = new_field_type(mysql::TypeDatetime);
        let mut chk = tidb_chunk::chunk::new_chunk_with_capacity(std::slice::from_ref(&tp), 1);
        let mut coder = tidb_codec::codec::new_decoder(&mut chk, gotime::utc());
        let encoded = handle.encoded_col(0);
        coder.decode_one(encoded.as_ref(), 0, &tp)?;
        let datum = chk.get_row(0).get_datum(0, &tp);
        let mt = datum.get_mysql_time();
        let go_t = gotime::date(
            mt.year() as i64,
            mt.month() as i64,
            mt.day() as i64,
            mt.hour() as i64,
            mt.minute() as i64,
            mt.second() as i64,
            (mt.microsecond() as i64) * 1000,
            &gotime::utc(),
        );
        Ok(go_t
            .unix()
            .wrapping_mul(gotime::SECOND)
            .wrapping_add(go_t.nanosecond()))
    }
}

impl MemTablePredicateExtractor for SlowQueryExtractor {
    /// `SlowQueryExtractor.Extract` (`memtable_predicate_extractor.go:1301-1313`).
    // go: SlowQueryExtractor.Extract L1
    fn extract(
        &mut self,
        ctx: &PlanCtx<'_>,
        schema: &Schema,
        names: &[Arc<FieldName>],
        predicates: Vec<ExprRef>,
    ) -> Result<Vec<ExprRef>, Error> {
        let tz = ctx.vars.stmt_ctx().time_zone();
        self.explain_tz = Some(Arc::clone(&tz));
        self.explain_slow_query_file = Some(ctx.vars.fields.slow_query_file.clone());
        let (remained, start_time, end_time) = self
            .helper
            .extract_time_range(ctx, schema, names, predicates, "time", &tz);
        self.set_time_range(start_time, end_time);
        self.skip_request = self.enable
            && self.time_ranges[0]
                .start_time
                .after(&self.time_ranges[0].end_time);
        if self.skip_request {
            return Ok(Vec::new());
        }
        Ok(remained)
    }

    /// `SlowQueryExtractor.ExplainInfo` (`memtable_predicate_extractor.go:1439-1452`).
    // go: SlowQueryExtractor.ExplainInfo L2 (uses StmtCtx time zone and SlowQueryFile captured at build/Extract, N2)
    fn explain_info(&self, _p: &dyn PhysicalPlan) -> String {
        if self.skip_request {
            return "skip_request: true".to_owned();
        }
        if !self.enable {
            let slow_file = self.explain_slow_query_file.as_deref().unwrap_or("");
            return format!("only search in the current '{slow_file}' file");
        }
        let tz = self.explain_tz.clone().unwrap_or_else(gotime::local);
        let start_time = self.time_ranges[0].start_time.in_loc(&tz);
        let end_time = self.time_ranges[0].end_time.in_loc(&tz);
        let start_s = tidb_types::time::new_time(
            tidb_types::time::from_go_time(&start_time),
            mysql::TypeDatetime,
            tidb_types::fsp::MaxFsp,
        )
        .string();
        let end_s = tidb_types::time::new_time(
            tidb_types::time::from_go_time(&end_time),
            mysql::TypeDatetime,
            tidb_types::fsp::MaxFsp,
        )
        .string();
        format!(
            "start_time:{}, end_time:{}",
            String::from_utf8_lossy(&start_s),
            String::from_utf8_lossy(&end_s),
        )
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

/// `MetricTableExtractor` extracts `quantile`, `time`, and label predicates for `METRICS_SCHEMA.*`
/// tables (Go `pkg/planner/core/memtable_predicate_extractor.go:1004-1114`).
#[derive(Clone, Debug)]
pub struct MetricTableExtractor {
    helper: ExtractHelper,
    /// `SkipRequest` means the `WHERE` clause is always false; skip querying Prometheus.
    pub skip_request: bool,
    /// Beginning time of metric data (`StartTime`).
    pub start_time: gotime::Time,
    /// Ending time of metric data (`EndTime`).
    pub end_time: gotime::Time,
    /// Extracted label predicates keyed by lowercase column name (`LabelConditions`).
    pub label_conditions: HashMap<String, HashSet<String>>,
    /// Extracted sorted quantile values (`Quantiles`).
    pub quantiles: Vec<f64>,
    /// Captured `StmtCtx.TimeZone()` for `ExplainInfo` formatting (`memtable_predicate_extractor.go:1089`).
    tz: Arc<Location>,
    /// Captured `SessionVars.MetricSchemaRangeDuration` for `ExplainInfo` PromQL rendering.
    metric_schema_range_duration: i64,
    /// Captured `SessionVars.MetricSchemaStep` for `ExplainInfo` step rendering.
    metric_schema_step: i64,
}

impl Default for MetricTableExtractor {
    // glue: Default MetricTableExtractor
    fn default() -> Self {
        Self::with_explain_ctx(
            gotime::local(),
            tidb_sessionctx::variable::tidb_defs::DefTiDBMetricSchemaRangeDuration,
            tidb_sessionctx::variable::tidb_defs::DefTiDBMetricSchemaStep,
        )
    }
}

impl MetricTableExtractor {
    /// Creates a `MetricTableExtractor` initialized with the default 10-minute window and
    /// captured session context needed for `EXPLAIN` formatting.
    // glue: Go newMetricTableExtractor (D10.11 HOLD; used by D12.15 P3)
    pub fn with_explain_ctx(
        tz: Arc<Location>,
        metric_schema_range_duration: i64,
        metric_schema_step: i64,
    ) -> Self {
        let mut e = Self {
            helper: ExtractHelper::default(),
            skip_request: false,
            start_time: gotime::Time::default(),
            end_time: gotime::Time::default(),
            label_conditions: HashMap::new(),
            quantiles: Vec::new(),
            tz,
            metric_schema_range_duration,
            metric_schema_step,
        };
        let (start, end) = e.get_time_range(0, 0);
        e.start_time = start;
        e.end_time = end;
        e
    }

    // glue: Go MetricTableExtractor.getTimeRange (D10.11 HOLD; memtable_predicate_extractor.go:1056-1076)
    pub fn get_time_range(&self, start: i64, end: i64) -> (gotime::Time, gotime::Time) {
        const DEFAULT_METRIC_QUERY_DURATION: gotime::Duration = 10 * gotime::MINUTE;
        if start == 0 && end == 0 {
            let end_time = gotime::now();
            return (end_time.add(-DEFAULT_METRIC_QUERY_DURATION), end_time);
        }
        let mut start_time = if start != 0 {
            self.helper.convert_to_time(start)
        } else {
            gotime::Time::default()
        };
        let mut end_time = if end != 0 {
            self.helper.convert_to_time(end)
        } else {
            gotime::Time::default()
        };
        if start == 0 {
            start_time = end_time.add(-DEFAULT_METRIC_QUERY_DURATION);
        }
        if end == 0 {
            end_time = start_time.add(DEFAULT_METRIC_QUERY_DURATION);
        }
        (start_time, end_time)
    }

    /// Generates the comma-joined PromQL string(s) for `lower_table_name`
    /// (`MetricTableExtractor.GetMetricTablePromQL`, `memtable_predicate_extractor.go:1096-1114`).
    // glue: Go MetricTableExtractor.GetMetricTablePromQL (D10.11 HOLD; used by D12.15 P3)
    pub fn get_metric_table_prom_ql(&self, lower_table_name: &str) -> String {
        let Ok(def) = tidb_infoschema::metrics_schema::get_metric_table_def(lower_table_name)
        else {
            return String::new();
        };
        let quantiles: Vec<f64> = if self.quantiles.is_empty() {
            vec![def.quantile]
        } else {
            self.quantiles.clone()
        };
        let mut out = String::new();
        for (i, &quantile) in quantiles.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            out.push_str(&def.gen_prom_ql(
                self.metric_schema_range_duration,
                &self.label_conditions,
                quantile,
            ));
        }
        out
    }
}

impl MemTablePredicateExtractor for MetricTableExtractor {
    // glue: Go MetricTableExtractor.Extract (D10.11 HOLD; memtable_predicate_extractor.go:1024-1054)
    fn extract(
        &mut self,
        ctx: &PlanCtx<'_>,
        schema: &Schema,
        names: &[Arc<FieldName>],
        predicates: Vec<ExprRef>,
    ) -> Result<Vec<ExprRef>, Error> {
        let (remained, skip_request, quantile_set) = self
            .helper
            .extract_col(ctx, schema, names, predicates, "quantile", true);
        self.quantiles = self.helper.parse_quantiles(&quantile_set);
        self.skip_request = skip_request;
        if self.skip_request {
            return Ok(Vec::new());
        }

        let tz = ctx.vars.stmt_ctx().time_zone();
        self.tz = Arc::clone(&tz);
        self.metric_schema_range_duration = ctx.vars.fields.metric_schema_range_duration;
        self.metric_schema_step = ctx.vars.fields.metric_schema_step;

        let (remained, start_time, end_time) = self
            .helper
            .extract_time_range(ctx, schema, names, remained, "time", &tz);
        let (st, et) = self.get_time_range(start_time, end_time);
        self.start_time = st;
        self.end_time = et;
        self.skip_request = self.start_time.after(&self.end_time);
        if self.skip_request {
            return Ok(Vec::new());
        }

        let exclude_cols: HashSet<&str> = ["quantile", "time", "value"].into_iter().collect();
        let (_label_remained, skip_request, extracted_cols) =
            self.helper
                .extract_cols(ctx, schema, names, remained.clone(), &exclude_cols, false);
        self.skip_request = skip_request;
        if self.skip_request {
            return Ok(Vec::new());
        }
        self.label_conditions = extracted_cols;
        // Keep all label conditions in remained (matching Go memtable_predicate_extractor.go:1053).
        Ok(remained)
    }

    // glue: Go MetricTableExtractor.ExplainInfo (D10.11 HOLD; memtable_predicate_extractor.go:1079-1093)
    fn explain_info(&self, pp: &dyn PhysicalPlan) -> String {
        if self.skip_request {
            return "skip_request: true".to_owned();
        }
        let table_name_l = pp
            .as_any()
            .downcast_ref::<crate::core::physical_plans::PhysicalMemTable>()
            .map(|p| p.table.name.l.as_str())
            .unwrap_or("");
        let prom_ql = self.get_metric_table_prom_ql(table_name_l);
        let start_s = crate::util::misc::format_metric_time(&self.start_time.in_loc(&self.tz));
        let end_s = crate::util::misc::format_metric_time(&self.end_time.in_loc(&self.tz));
        let step_s = gotime::duration_string(self.metric_schema_step * gotime::SECOND);
        format!("PromQL:{prom_ql}, start_time:{start_s}, end_time:{end_s}, step:{step_s}")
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

/// `MetricSummaryTableExtractor` extracts `quantile` and `metrics_name` predicates for
/// `INFORMATION_SCHEMA.METRICS_SUMMARY` and `METRICS_SUMMARY_BY_LABEL`
/// (Go `pkg/planner/core/memtable_predicate_extractor.go:1117-1143`).
#[derive(Clone, Debug, Default)]
pub struct MetricSummaryTableExtractor {
    helper: ExtractHelper,
    /// `SkipRequest` means the `WHERE` clause is always false.
    pub skip_request: bool,
    /// Lowercase metric table names to include (`MetricsNames`).
    pub metrics_names: BTreeSet<String>,
    /// Sorted quantile values (`Quantiles`).
    pub quantiles: Vec<f64>,
}

impl MemTablePredicateExtractor for MetricSummaryTableExtractor {
    // glue: Go MetricSummaryTableExtractor.Extract (D10.11 HOLD; memtable_predicate_extractor.go:1126-1138)
    fn extract(
        &mut self,
        ctx: &PlanCtx<'_>,
        schema: &Schema,
        names: &[Arc<FieldName>],
        predicates: Vec<ExprRef>,
    ) -> Result<Vec<ExprRef>, Error> {
        // Match Go memtable_predicate_extractor.go:1131-1132 (`//nolint: ineffassign`):
        // extract `quantile` without removing it from `remained`, so a `Selection` above
        // `MemTableScan` still filters out non-quantile metrics (`QUANTILE IS NULL`).
        let (_quantile_remained, quantile_skip, quantiles) =
            self.helper
                .extract_col(ctx, schema, names, predicates.clone(), "quantile", false);
        let (remained, metrics_name_skip, metrics_names) =
            self.helper
                .extract_col(ctx, schema, names, predicates, "metrics_name", true);
        self.skip_request = quantile_skip || metrics_name_skip;
        self.quantiles = self.helper.parse_quantiles(&quantiles);
        self.metrics_names = metrics_names
            .into_iter()
            .map(|b| String::from_utf8_lossy(&b).into_owned())
            .collect();
        Ok(remained)
    }

    // glue: Go MetricSummaryTableExtractor.ExplainInfo (D10.11 HOLD; memtable_predicate_extractor.go:1141-1143)
    fn explain_info(&self, _p: &dyn PhysicalPlan) -> String {
        String::new()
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

/// `InspectionResultTableExtractor` extracts `rule` and `item` predicates for
/// `INFORMATION_SCHEMA.INSPECTION_RESULT`
/// (Go `pkg/planner/core/memtable_predicate_extractor.go:1145-1182`).
#[derive(Clone, Debug, Default)]
pub struct InspectionResultTableExtractor {
    helper: ExtractHelper,
    /// `SkipInspection` means the `WHERE` clause is always false.
    pub skip_inspection: bool,
    /// Rules applied to (`Rules`).
    pub rules: BTreeSet<String>,
    /// Items applied to (`Items`).
    pub items: BTreeSet<String>,
}

impl MemTablePredicateExtractor for InspectionResultTableExtractor {
    // glue: Go InspectionResultTableExtractor.Extract (D10.11 HOLD; memtable_predicate_extractor.go:1158-1171)
    fn extract(
        &mut self,
        ctx: &PlanCtx<'_>,
        schema: &Schema,
        names: &[Arc<FieldName>],
        predicates: Vec<ExprRef>,
    ) -> Result<Vec<ExprRef>, Error> {
        let (remained, rule_skip, rules) = self
            .helper
            .extract_col(ctx, schema, names, predicates, "rule", true);
        let (remained, item_skip, items) = self
            .helper
            .extract_col(ctx, schema, names, remained, "item", true);
        self.skip_inspection = rule_skip || item_skip;
        self.rules = rules
            .into_iter()
            .map(|b| String::from_utf8_lossy(&b).into_owned())
            .collect();
        self.items = items
            .into_iter()
            .map(|b| String::from_utf8_lossy(&b).into_owned())
            .collect();
        Ok(remained)
    }

    // glue: Go InspectionResultTableExtractor.ExplainInfo (D10.11 HOLD; memtable_predicate_extractor.go:1174-1182)
    fn explain_info(&self, _p: &dyn PhysicalPlan) -> String {
        if self.skip_inspection {
            return "skip_inspection:true".to_owned();
        }
        format!(
            "rules:[{}], items:[{}]",
            extract_string_from_string_set(&self.rules),
            extract_string_from_string_set(&self.items),
        )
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

/// `InspectionSummaryTableExtractor` extracts `rule`, `metrics_name`, and `quantile` predicates
/// for `INFORMATION_SCHEMA.INSPECTION_SUMMARY`
/// (Go `pkg/planner/core/memtable_predicate_extractor.go:1184-1245`).
#[derive(Clone, Debug, Default)]
pub struct InspectionSummaryTableExtractor {
    helper: ExtractHelper,
    /// `SkipInspection` means the `WHERE` clause is always false.
    pub skip_inspection: bool,
    /// Rules applied to (`Rules`).
    pub rules: BTreeSet<String>,
    /// Metric names applied to (`MetricNames`).
    pub metric_names: BTreeSet<String>,
    /// Sorted quantile values (`Quantiles`).
    pub quantiles: Vec<f64>,
}

impl MemTablePredicateExtractor for InspectionSummaryTableExtractor {
    // glue: Go InspectionSummaryTableExtractor.Extract (D10.11 HOLD; memtable_predicate_extractor.go:1197-1213)
    fn extract(
        &mut self,
        ctx: &PlanCtx<'_>,
        schema: &Schema,
        names: &[Arc<FieldName>],
        predicates: Vec<ExprRef>,
    ) -> Result<Vec<ExprRef>, Error> {
        // Match Go memtable_predicate_extractor.go:1203-1208: keep `rule` and `metrics_name`
        // predicates in `remained` while consuming `quantile`.
        let (_, rule_skip, rules) =
            self.helper
                .extract_col(ctx, schema, names, predicates.clone(), "rule", true);
        let (_, metric_name_skip, metric_names) =
            self.helper
                .extract_col(ctx, schema, names, predicates.clone(), "metrics_name", true);
        let (remained, quantile_skip, quantile_set) = self
            .helper
            .extract_col(ctx, schema, names, predicates, "quantile", false);
        self.skip_inspection = rule_skip || quantile_skip || metric_name_skip;
        self.rules = rules
            .into_iter()
            .map(|b| String::from_utf8_lossy(&b).into_owned())
            .collect();
        self.quantiles = self.helper.parse_quantiles(&quantile_set);
        self.metric_names = metric_names
            .into_iter()
            .map(|b| String::from_utf8_lossy(&b).into_owned())
            .collect();
        Ok(remained)
    }

    // glue: Go InspectionSummaryTableExtractor.ExplainInfo (D10.11 HOLD; memtable_predicate_extractor.go:1216-1245)
    fn explain_info(&self, _p: &dyn PhysicalPlan) -> String {
        if self.skip_inspection {
            return "skip_inspection: true".to_owned();
        }
        let mut r = String::new();
        if !self.rules.is_empty() {
            r.push_str(&format!(
                "rules:[{}], ",
                extract_string_from_string_set(&self.rules)
            ));
        }
        if !self.metric_names.is_empty() {
            r.push_str(&format!(
                "metric_names:[{}], ",
                extract_string_from_string_set(&self.metric_names)
            ));
        }
        if !self.quantiles.is_empty() {
            r.push_str("quantiles:[");
            for (i, &quantile) in self.quantiles.iter().enumerate() {
                if i > 0 {
                    r.push(',');
                }
                if quantile.is_nan() {
                    r.push_str("NaN");
                } else if quantile.is_infinite() {
                    r.push_str(if quantile.is_sign_positive() {
                        "+Inf"
                    } else {
                        "-Inf"
                    });
                } else {
                    r.push_str(&format!("{quantile:.6}"));
                }
            }
            r.push_str("], ");
        }
        if r.len() > 2 {
            r.truncate(r.len() - 2);
        }
        r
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

/// `InspectionRuleTableExtractor` extracts `type` predicates for
/// `INFORMATION_SCHEMA.INSPECTION_RULES`
/// (Go `pkg/planner/core/memtable_predicate_extractor.go:1247-1279`).
#[derive(Clone, Debug, Default)]
pub struct InspectionRuleTableExtractor {
    helper: ExtractHelper,
    /// `SkipRequest` means the `WHERE` clause is always false.
    pub skip_request: bool,
    /// Rule types applied to (`Types`, lowercased).
    pub types: BTreeSet<String>,
}

impl MemTablePredicateExtractor for InspectionRuleTableExtractor {
    // glue: Go InspectionRuleTableExtractor.Extract (D10.11 HOLD; memtable_predicate_extractor.go:1256-1266)
    fn extract(
        &mut self,
        ctx: &PlanCtx<'_>,
        schema: &Schema,
        names: &[Arc<FieldName>],
        predicates: Vec<ExprRef>,
    ) -> Result<Vec<ExprRef>, Error> {
        let (remained, tp_skip, tps) = self
            .helper
            .extract_col(ctx, schema, names, predicates, "type", true);
        self.skip_request = tp_skip;
        self.types = tps
            .into_iter()
            .map(|b| String::from_utf8_lossy(&b).into_owned())
            .collect();
        Ok(remained)
    }

    // glue: Go InspectionRuleTableExtractor.ExplainInfo (D10.11 HOLD; memtable_predicate_extractor.go:1269-1279)
    fn explain_info(&self, _p: &dyn PhysicalPlan) -> String {
        if self.skip_request {
            return "skip_request: true".to_owned();
        }
        if !self.types.is_empty() {
            format!(
                "node_types:[{}]",
                extract_string_from_string_set(&self.types)
            )
        } else {
            String::new()
        }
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

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_base::gostd::regexp::Regexp;
    use tidb_base::mysql;
    use tidb_expression::scalar_function::new_function;
    use tidb_expression::{Constant, Expr, new_schema};
    use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
    use tidb_types::datum::{new_int_datum, new_string_datum};
    use tidb_types::field_type::new_field_type;

    struct DummyAcc;
    impl GlobalVarAccessor for DummyAcc {
        fn get_global_sys_var(&self, _: &str) -> Result<String, Error> {
            Ok(String::new())
        }
        fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
            Ok(())
        }
        fn get_tidb_table_value(&self, _: &str) -> Result<String, Error> {
            Ok(String::new())
        }
        fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
            Ok(())
        }
    }

    fn make_table_name_schema() -> (Schema, Vec<Arc<FieldName>>) {
        let col = Arc::new(Column {
            unique_id: 1,
            ret_type: Arc::new(new_field_type(mysql::TypeVarchar)),
            ..Column::default()
        });
        let fname = Arc::new(FieldName {
            col_name: tidb_parser::model::CIStr::new("table_name"),
            ..FieldName::default()
        });
        (new_schema(vec![col]), vec![fname])
    }

    fn bytes_const(b: &[u8]) -> ExprRef {
        Arc::new(Expr::Constant(Constant::new(
            new_string_datum(b.to_vec()),
            new_field_type(mysql::TypeVarchar),
        )))
    }

    #[test]
    fn pattern_extraction_preserves_non_utf8_bytes_for_go_regexp_rejection() {
        let mut vars = SessionVars::new(Box::new(DummyAcc));
        let ctx = PlanCtx::new(
            &mut vars,
            tidb_sessionctx::exprstatic::new_expr_context(vec![]),
        );
        let bctx = tidb_sessionctx::exprstatic::new_expr_context(vec![]);
        let (schema, names) = make_table_name_schema();
        let col = Arc::new(Expr::Column((*schema.columns[0]).clone()));

        // Non-UTF-8 EQ constant `x'ff'` with `to_lower = false`: keeps raw `^\xff$` bytes,
        // which `gostd::regexp::Regexp::compile` rejects as invalid UTF-8 (never pushed down).
        let eq_ff = new_function(
            &*bctx,
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![Arc::clone(&col), bytes_const(b"\xff")],
        )
        .unwrap();
        let helper = ExtractHelper::default();
        let (rem, pats) = helper.extract_like_pattern_col(
            &ctx,
            &schema,
            &names,
            &[eq_ff],
            "table_name",
            false,
            true,
        );
        assert!(rem.is_empty());
        assert_eq!(pats, vec![b"^\xff$".to_vec()]);
        let mut expr = b"(?i)".to_vec();
        expr.extend_from_slice(&pats[0]);
        assert!(
            Regexp::compile(&expr).is_err(),
            "non-UTF-8 EQ pattern must fail gostd::regexp compile so IS1b does not push it down"
        );

        // Non-UTF-8 LIKE constant `_binary 0xff25` (`\xff%`) without like2regexp keeps raw bytes.
        let like_ff = new_function(
            &*bctx,
            ast::Like,
            new_field_type(mysql::TypeTiny),
            vec![
                col,
                bytes_const(b"\xff%"),
                Arc::new(Expr::Constant(Constant::new(
                    new_int_datum(b'\\' as i64),
                    new_field_type(mysql::TypeLonglong),
                ))),
            ],
        )
        .unwrap();
        let (rem2, pats2) = helper.extract_like_pattern_col(
            &ctx,
            &schema,
            &names,
            &[like_ff],
            "table_name",
            false,
            false,
        );
        assert!(rem2.is_empty());
        assert_eq!(pats2, vec![b"\xff%".to_vec()]);
        let mut expr2 = b"(?i)".to_vec();
        expr2.extend_from_slice(&pats2[0]);
        assert!(
            Regexp::compile(&expr2).is_err(),
            "non-UTF-8 LIKE raw pattern must fail gostd::regexp compile"
        );
    }

    #[test]
    fn go_strings_to_lower_used_for_patterns_and_merge() {
        let mut vars = SessionVars::new(Box::new(DummyAcc));
        let ctx = PlanCtx::new(
            &mut vars,
            tidb_sessionctx::exprstatic::new_expr_context(vec![]),
        );
        let bctx = tidb_sessionctx::exprstatic::new_expr_context(vec![]);
        let (schema, names) = make_table_name_schema();
        let col = Arc::new(Expr::Column((*schema.columns[0]).clone()));

        // Word-final Greek Σ (`ΟΔΟΣ`) -> Go `strings.ToLower` yields `οδοσ` (U+03C3), NOT Rust's `οδος` (U+03C2).
        // Turkish dotted İ (`İ%`) -> Go `strings.ToLower` yields `i%` (single ASCII `i`), NOT Rust's `i\u{0307}%`.
        let like_greek = new_function(
            &*bctx,
            ast::Like,
            new_field_type(mysql::TypeTiny),
            vec![
                Arc::clone(&col),
                bytes_const("ΟΔΟΣ".as_bytes()),
                Arc::new(Expr::Constant(Constant::new(
                    new_int_datum(b'\\' as i64),
                    new_field_type(mysql::TypeLonglong),
                ))),
            ],
        )
        .unwrap();
        let like_turkish = new_function(
            &*bctx,
            ast::Like,
            new_field_type(mysql::TypeTiny),
            vec![
                Arc::clone(&col),
                bytes_const("İ%".as_bytes()),
                Arc::new(Expr::Constant(Constant::new(
                    new_int_datum(b'\\' as i64),
                    new_field_type(mysql::TypeLonglong),
                ))),
            ],
        )
        .unwrap();

        let mut helper = ExtractHelper::default();
        let (rem, display_pats) = helper.extract_like_pattern_col(
            &ctx,
            &schema,
            &names,
            &[Arc::clone(&like_greek), Arc::clone(&like_turkish)],
            "table_name",
            true,
            false,
        );
        assert!(rem.is_empty());
        assert_eq!(
            display_pats,
            vec!["οδοσ".as_bytes().to_vec(), b"i%".to_vec()],
            "display patterns must follow Go strings.ToLower (word-final sigma -> σ, İ -> i)"
        );

        let (_, re_pats) = helper.extract_like_pattern_col(
            &ctx,
            &schema,
            &names,
            &[like_greek, like_turkish],
            "table_name",
            true,
            true,
        );
        assert_eq!(
            re_pats,
            vec!["^οδοσ$".as_bytes().to_vec(), b"^i.*$".to_vec()]
        );

        // `extract_col` / `merge` with `value_to_lower = true` must also use Go `strings.ToLower`.
        let eq_greek = new_function(
            &*bctx,
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![Arc::clone(&col), bytes_const("ΟΔΟΣ".as_bytes())],
        )
        .unwrap();
        let (rem_eq, skip, set) =
            helper.extract_col(&ctx, &schema, &names, vec![eq_greek], "table_name", true);
        assert!(rem_eq.is_empty());
        assert!(!skip);
        assert!(set.contains("οδοσ".as_bytes()), "got {set:?}");
        assert!(
            !set.contains("οδος".as_bytes()),
            "must not use Rust final-sigma lowercase"
        );

        // Non-UTF-8 `extract_col(..., false)` must keep distinct raw bytes so conflicting
        // constants (`x'ff' AND x'fe'`) intersect to empty (`skip_request = true`) instead of
        // colliding via U+FFFD lossy conversion.
        let eq_ff = new_function(
            &*bctx,
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![Arc::clone(&col), bytes_const(b"\xff")],
        )
        .unwrap();
        let eq_fe = new_function(
            &*bctx,
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![col, bytes_const(b"\xfe")],
        )
        .unwrap();
        let (_, skip_raw, set_raw) = helper.extract_col(
            &ctx,
            &schema,
            &names,
            vec![eq_ff, eq_fe],
            "table_name",
            false,
        );
        assert!(skip_raw, "x'ff' AND x'fe' must conflict -> skip_request");
        assert!(set_raw.is_empty());

        // StatementsSummaryExtractor::explain_info_bytes preserves distinct non-UTF-8 digests
        // in Go's exact raw-byte quoted sort order without collapsing via BTreeSet<String>.
        let ex = StatementsSummaryExtractor {
            digests: Some([b"\xff".to_vec(), b"\xfe".to_vec()].into_iter().collect()),
            ..StatementsSummaryExtractor::default()
        };
        assert_eq!(ex.explain_info_bytes(), b"digests: [\"\xfe\",\"\xff\"]");
        let dummy_plan = crate::core::physical_plans::PhysicalMemTable::default();
        assert_eq!(
            ex.explain_info(&dummy_plan),
            "digests: [\"\u{fffd}\",\"\u{fffd}\"]"
        );
    }

    #[test]
    fn tiflash_system_table_extractor_extracts_and_explains() {
        let mut vars = SessionVars::new(Box::new(DummyAcc));
        let ctx = PlanCtx::new(
            &mut vars,
            tidb_sessionctx::exprstatic::new_expr_context(vec![]),
        );
        let bctx = tidb_sessionctx::exprstatic::new_expr_context(vec![]);
        let ft = new_field_type(mysql::TypeVarchar);
        let mk_col = |id: i64| -> ExprRef {
            Arc::new(Expr::Column(Column {
                unique_id: id,
                ret_type: Arc::new(ft.clone()),
                ..Column::default()
            }))
        };
        let schema = new_schema(vec![
            Arc::new(Column {
                unique_id: 1,
                ret_type: Arc::new(ft.clone()),
                ..Column::default()
            }),
            Arc::new(Column {
                unique_id: 2,
                ret_type: Arc::new(ft.clone()),
                ..Column::default()
            }),
            Arc::new(Column {
                unique_id: 3,
                ret_type: Arc::new(ft.clone()),
                ..Column::default()
            }),
        ]);
        let names = vec![
            Arc::new(FieldName {
                col_name: tidb_parser::model::CIStr::new("TIFLASH_INSTANCE"),
                ..FieldName::default()
            }),
            Arc::new(FieldName {
                col_name: tidb_parser::model::CIStr::new("TIDB_DATABASE"),
                ..FieldName::default()
            }),
            Arc::new(FieldName {
                col_name: tidb_parser::model::CIStr::new("TIDB_TABLE"),
                ..FieldName::default()
            }),
        ];
        let str_c = |s: &str| -> ExprRef {
            Arc::new(Expr::Constant(Constant::new(
                new_string_datum(s),
                ft.clone(),
            )))
        };
        let p_inst = new_function(
            &*bctx,
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![mk_col(1), str_c("127.0.0.1:3930")],
        )
        .unwrap();
        let p_db = new_function(
            &*bctx,
            ast::In,
            new_field_type(mysql::TypeTiny),
            vec![mk_col(2), str_c("DB2"), str_c("Test")],
        )
        .unwrap();
        let p_tbl = new_function(
            &*bctx,
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![mk_col(3), str_c("Orders")],
        )
        .unwrap();

        let mut ex = TiFlashSystemTableExtractor::default();
        let rem = ex
            .extract(&ctx, &schema, &names, vec![p_inst, p_db, p_tbl])
            .unwrap();
        assert!(rem.is_empty());
        assert!(!ex.skip_request);
        assert!(ex.tiflash_instances.contains("127.0.0.1:3930"));
        assert_eq!(ex.tidb_databases, "\"db2\",\"test\"");
        assert_eq!(ex.tidb_tables, "\"orders\"");
        let dummy_plan = crate::core::physical_plans::PhysicalMemTable::default();
        assert_eq!(
            ex.explain_info(&dummy_plan),
            "tiflash_instances:[\"127.0.0.1:3930\"], tidb_databases:[\"db2\",\"test\"], tidb_tables:[\"orders\"]"
        );

        // Contradiction -> skip_request:true
        let p_a = new_function(
            &*bctx,
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![mk_col(2), str_c("db1")],
        )
        .unwrap();
        let p_b = new_function(
            &*bctx,
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![mk_col(2), str_c("db2")],
        )
        .unwrap();
        let mut ex_skip = TiFlashSystemTableExtractor::default();
        let rem_skip = ex_skip
            .extract(&ctx, &schema, &names, vec![p_a, p_b])
            .unwrap();
        assert!(rem_skip.is_empty());
        assert!(ex_skip.skip_request);
        assert_eq!(ex_skip.explain_info(&dummy_plan), "skip_request:true");
    }

    #[test]
    fn tikv_region_status_extractor_extracts_and_explains_table_ids() {
        let mut vars = SessionVars::new(Box::new(DummyAcc));
        let ctx = PlanCtx::new(
            &mut vars,
            tidb_sessionctx::exprstatic::new_expr_context(vec![]),
        );
        let bctx = tidb_sessionctx::exprstatic::new_expr_context(vec![]);
        let col_ft = new_field_type(mysql::TypeLonglong);
        let col: ExprRef = Arc::new(Expr::Column(Column {
            unique_id: 1,
            ret_type: Arc::new(col_ft.clone()),
            ..Column::default()
        }));
        let schema = tidb_expression::new_schema(vec![Arc::new(Column {
            unique_id: 1,
            ret_type: Arc::new(col_ft),
            ..Column::default()
        })]);
        let names = vec![Arc::new(FieldName {
            col_name: tidb_parser::model::CIStr::new("TABLE_ID"),
            ..FieldName::default()
        })];

        let int_const = |v: i64| -> ExprRef {
            Arc::new(Expr::Constant(Constant::new(
                new_int_datum(v),
                new_field_type(mysql::TypeLonglong),
            )))
        };
        let in_pred = new_function(
            &*bctx,
            ast::In,
            new_field_type(mysql::TypeTiny),
            vec![Arc::clone(&col), int_const(200), int_const(42)],
        )
        .unwrap();

        let mut ex = TiKVRegionStatusExtractor::default();
        let rem = ex.extract(&ctx, &schema, &names, vec![in_pred]).unwrap();
        assert!(rem.is_empty());
        assert_eq!(ex.get_tables_id(), &[42, 200]);
        let dummy_plan = crate::core::physical_plans::PhysicalMemTable::default();
        assert_eq!(ex.explain_info(&dummy_plan), "table_id in {42,200}");

        // Non-numeric table_id fails parse -> clears tables_id and keeps original predicate.
        let bad_const: ExprRef = Arc::new(Expr::Constant(Constant::new(
            tidb_types::datum::new_string_datum("not_an_int"),
            new_field_type(mysql::TypeVarchar),
        )));
        let bad_pred = new_function(
            &*bctx,
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![col, bad_const],
        )
        .unwrap();
        let mut ex_bad = TiKVRegionStatusExtractor::default();
        let rem_bad = ex_bad
            .extract(&ctx, &schema, &names, vec![bad_pred])
            .unwrap();
        assert_eq!(rem_bad.len(), 1);
        assert!(ex_bad.get_tables_id().is_empty());
        assert_eq!(ex_bad.explain_info(&dummy_plan), "");
    }

    #[test]
    fn csd6_cluster_table_extractor_extracts_and_explains() {
        let mut vars = SessionVars::new(Box::new(DummyAcc));
        let ctx = PlanCtx::new(
            &mut vars,
            tidb_sessionctx::exprstatic::new_expr_context(vec![]),
        );
        let bctx = tidb_sessionctx::exprstatic::new_expr_context(vec![]);
        let dummy_plan = crate::core::physical_plans::PhysicalMemTable::default();

        let type_col = Arc::new(Column {
            unique_id: 1,
            ret_type: Arc::new(new_field_type(mysql::TypeVarchar)),
            ..Column::default()
        });
        let inst_col = Arc::new(Column {
            unique_id: 2,
            ret_type: Arc::new(new_field_type(mysql::TypeVarchar)),
            ..Column::default()
        });
        let schema = new_schema(vec![Arc::clone(&type_col), Arc::clone(&inst_col)]);
        let names = vec![
            Arc::new(FieldName {
                col_name: tidb_parser::model::CIStr::new("TYPE"),
                ..FieldName::default()
            }),
            Arc::new(FieldName {
                col_name: tidb_parser::model::CIStr::new("INSTANCE"),
                ..FieldName::default()
            }),
        ];
        let t_expr: ExprRef = Arc::new(Expr::Column((*type_col).clone()));
        let i_expr: ExprRef = Arc::new(Expr::Column((*inst_col).clone()));

        let p_type = new_function(
            &*bctx,
            ast::In,
            new_field_type(mysql::TypeTiny),
            vec![
                Arc::clone(&t_expr),
                bytes_const(b"TiKV"),
                bytes_const(b"TIDB"),
            ],
        )
        .unwrap();
        let p_inst = new_function(
            &*bctx,
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![Arc::clone(&i_expr), bytes_const(b"192.168.1.7:2379")],
        )
        .unwrap();
        let mut ex = ClusterTableExtractor::default();
        let rem = ex
            .extract(&ctx, &schema, &names, vec![p_type, p_inst])
            .unwrap();
        assert!(rem.is_empty());
        assert!(!ex.skip_request);
        assert_eq!(
            ex.explain_info(&dummy_plan),
            r#"node_types:["tidb","tikv"], instances:["192.168.1.7:2379"]"#
        );

        let p1 = new_function(
            &*bctx,
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![Arc::clone(&t_expr), bytes_const(b"tidb")],
        )
        .unwrap();
        let p2 = new_function(
            &*bctx,
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![t_expr, bytes_const(b"tikv")],
        )
        .unwrap();
        let mut ex_skip = ClusterTableExtractor::default();
        let rem_skip = ex_skip
            .extract(&ctx, &schema, &names, vec![p1, p2])
            .unwrap();
        assert!(rem_skip.is_empty());
        assert!(ex_skip.skip_request);
        assert_eq!(ex_skip.explain_info(&dummy_plan), "skip_request:true");
    }

    #[test]
    fn csd2b_table_storage_stats_and_region_peers_extractors() {
        let mut vars = SessionVars::new(Box::new(DummyAcc));
        let ctx = PlanCtx::new(
            &mut vars,
            tidb_sessionctx::exprstatic::new_expr_context(vec![]),
        );
        let bctx = tidb_sessionctx::exprstatic::new_expr_context(vec![]);
        let dummy_plan = crate::core::physical_plans::PhysicalMemTable::default();

        // 1. TableStorageStatsExtractor: schema + table (lowercased) & skip_request.
        let s_col = Arc::new(Column {
            unique_id: 1,
            ret_type: Arc::new(new_field_type(mysql::TypeVarchar)),
            ..Column::default()
        });
        let t_col = Arc::new(Column {
            unique_id: 2,
            ret_type: Arc::new(new_field_type(mysql::TypeVarchar)),
            ..Column::default()
        });
        let ss_schema = new_schema(vec![Arc::clone(&s_col), Arc::clone(&t_col)]);
        let ss_names = vec![
            Arc::new(FieldName {
                col_name: tidb_parser::model::CIStr::new("TABLE_SCHEMA"),
                ..FieldName::default()
            }),
            Arc::new(FieldName {
                col_name: tidb_parser::model::CIStr::new("TABLE_NAME"),
                ..FieldName::default()
            }),
        ];
        let s_expr: ExprRef = Arc::new(Expr::Column((*s_col).clone()));
        let t_expr: ExprRef = Arc::new(Expr::Column((*t_col).clone()));
        let p_schema = new_function(
            &*bctx,
            ast::In,
            new_field_type(mysql::TypeTiny),
            vec![
                Arc::clone(&s_expr),
                bytes_const(b"Test"),
                bytes_const(b"MYSQL"),
            ],
        )
        .unwrap();
        let p_table = new_function(
            &*bctx,
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![Arc::clone(&t_expr), bytes_const(b"T1")],
        )
        .unwrap();
        let mut ex_ss = TableStorageStatsExtractor::default();
        let rem = ex_ss
            .extract(&ctx, &ss_schema, &ss_names, vec![p_schema, p_table])
            .unwrap();
        assert!(rem.is_empty());
        assert!(!ex_ss.skip_request);
        assert_eq!(
            ex_ss.explain_info(&dummy_plan),
            r#"schema:["mysql","test"], table:["t1"]"#
        );

        let p_s1 = new_function(
            &*bctx,
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![Arc::clone(&s_expr), bytes_const(b"a")],
        )
        .unwrap();
        let p_s2 = new_function(
            &*bctx,
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![s_expr, bytes_const(b"b")],
        )
        .unwrap();
        let mut ex_ss_skip = TableStorageStatsExtractor::default();
        let rem_skip = ex_ss_skip
            .extract(&ctx, &ss_schema, &ss_names, vec![p_s1, p_s2])
            .unwrap();
        assert!(rem_skip.is_empty());
        assert!(ex_ss_skip.skip_request);
        assert_eq!(ex_ss_skip.explain_info(&dummy_plan), "skip_request: true");

        // 2. TikvRegionPeersExtractor: region_ids + store_ids, lexicographic ExplainInfo, invalid uint64 ignored, skip_request:true.
        let r_col = Arc::new(Column {
            unique_id: 11,
            ret_type: Arc::new(new_field_type(mysql::TypeLonglong)),
            ..Column::default()
        });
        let st_col = Arc::new(Column {
            unique_id: 12,
            ret_type: Arc::new(new_field_type(mysql::TypeLonglong)),
            ..Column::default()
        });
        let rp_schema = new_schema(vec![Arc::clone(&r_col), Arc::clone(&st_col)]);
        let rp_names = vec![
            Arc::new(FieldName {
                col_name: tidb_parser::model::CIStr::new("REGION_ID"),
                ..FieldName::default()
            }),
            Arc::new(FieldName {
                col_name: tidb_parser::model::CIStr::new("STORE_ID"),
                ..FieldName::default()
            }),
        ];
        let r_expr: ExprRef = Arc::new(Expr::Column((*r_col).clone()));
        let st_expr: ExprRef = Arc::new(Expr::Column((*st_col).clone()));
        let int_const = |v: i64| -> ExprRef {
            Arc::new(Expr::Constant(Constant::new(
                new_int_datum(v),
                new_field_type(mysql::TypeLonglong),
            )))
        };
        let p_reg = new_function(
            &*bctx,
            ast::In,
            new_field_type(mysql::TypeTiny),
            vec![
                Arc::clone(&r_expr),
                int_const(10),
                int_const(2),
                int_const(-5),
            ],
        )
        .unwrap();
        let p_store = new_function(
            &*bctx,
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![Arc::clone(&st_expr), int_const(4)],
        )
        .unwrap();
        let mut ex_rp = TikvRegionPeersExtractor::default();
        let rem_rp = ex_rp
            .extract(&ctx, &rp_schema, &rp_names, vec![p_reg, p_store])
            .unwrap();
        assert!(rem_rp.is_empty());
        assert!(!ex_rp.skip_request);
        assert_eq!(ex_rp.region_ids, vec![2, 10]);
        assert_eq!(ex_rp.store_ids, vec![4]);
        // extractStringFromUint64Slice sorts stringified digits lexicographically ("10,2").
        assert_eq!(
            ex_rp.explain_info(&dummy_plan),
            "region_ids:[10,2], store_ids:[4]"
        );

        // parse_uint64 rejects non-digit strings (including Go-rejected "+7" and "-5").
        let raw_set: BTreeSet<Vec<u8>> = [
            b"10".to_vec(),
            b"2".to_vec(),
            b"+7".to_vec(),
            b"-5".to_vec(),
            b"abc".to_vec(),
            b"".to_vec(),
        ]
        .into_iter()
        .collect();
        assert_eq!(ExtractHelper::default().parse_uint64(&raw_set), vec![2, 10]);

        let p_r1 = new_function(
            &*bctx,
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![Arc::clone(&r_expr), int_const(1)],
        )
        .unwrap();
        let p_r2 = new_function(
            &*bctx,
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![r_expr, int_const(2)],
        )
        .unwrap();
        let mut ex_rp_skip = TikvRegionPeersExtractor::default();
        let rem_rp_skip = ex_rp_skip
            .extract(&ctx, &rp_schema, &rp_names, vec![p_r1, p_r2])
            .unwrap();
        assert!(rem_rp_skip.is_empty());
        assert!(ex_rp_skip.skip_request);
        assert_eq!(ex_rp_skip.explain_info(&dummy_plan), "skip_request:true");
    }

    #[test]
    fn slow_query_extractor_extracts_time_ranges_key_ranges_and_explains() {
        let mut vars = SessionVars::new(Box::new(DummyAcc));
        vars.fields.slow_query_file = "tidb-slow.log".to_owned();
        let ctx = PlanCtx::new(
            &mut vars,
            tidb_sessionctx::exprstatic::new_expr_context(vec![]),
        );
        let bctx = tidb_sessionctx::exprstatic::new_expr_context(vec![]);
        let dummy_plan = crate::core::physical_plans::PhysicalMemTable::default();

        // Default disabled extractor explains the current slow_query_file.
        let mut ex_empty = SlowQueryExtractor::with_explain_ctx(
            ctx.vars.stmt_ctx().time_zone(),
            ctx.vars.fields.slow_query_file.clone(),
        );
        assert_eq!(
            ex_empty.explain_info(&dummy_plan),
            "only search in the current 'tidb-slow.log' file"
        );

        let time_col = Arc::new(Column {
            unique_id: 1,
            ret_type: Arc::new(new_field_type(mysql::TypeTimestamp)),
            ..Column::default()
        });
        let schema = new_schema(vec![Arc::clone(&time_col)]);
        let names = vec![Arc::new(FieldName {
            col_name: tidb_parser::model::CIStr::new("Time"),
            ..FieldName::default()
        })];
        let t_expr: ExprRef = Arc::new(Expr::Column((*time_col).clone()));
        let str_const = |s: &str| -> ExprRef {
            Arc::new(Expr::Constant(Constant::new(
                tidb_types::datum::new_string_datum(s),
                new_field_type(mysql::TypeVarchar),
            )))
        };

        let p_ge = new_function(
            &*bctx,
            ast::GE,
            new_field_type(mysql::TypeTiny),
            vec![Arc::clone(&t_expr), str_const("2024-06-01 01:00:00")],
        )
        .unwrap();
        let p_le = new_function(
            &*bctx,
            ast::LE,
            new_field_type(mysql::TypeTiny),
            vec![Arc::clone(&t_expr), str_const("2024-06-01 02:00:00")],
        )
        .unwrap();
        let rem = ex_empty
            .extract(&ctx, &schema, &names, vec![p_ge, p_le])
            .unwrap();
        assert!(rem.is_empty());
        assert!(ex_empty.enable);
        assert!(!ex_empty.skip_request);
        assert_eq!(ex_empty.time_ranges.len(), 1);
        assert_eq!(
            ex_empty.explain_info(&dummy_plan),
            "start_time:2024-06-01 01:00:00.000000, end_time:2024-06-01 02:00:00.000000"
        );

        // Inverted bounds trigger `skip_request: true`.
        let p_ge_hi = new_function(
            &*bctx,
            ast::GE,
            new_field_type(mysql::TypeTiny),
            vec![Arc::clone(&t_expr), str_const("2024-06-01 03:00:00")],
        )
        .unwrap();
        let p_le_lo = new_function(
            &*bctx,
            ast::LE,
            new_field_type(mysql::TypeTiny),
            vec![t_expr, str_const("2024-06-01 01:00:00")],
        )
        .unwrap();
        let mut ex_skip = SlowQueryExtractor::default();
        let rem_skip = ex_skip
            .extract(&ctx, &schema, &names, vec![p_ge_hi, p_le_lo])
            .unwrap();
        assert!(rem_skip.is_empty());
        assert!(ex_skip.skip_request);
        assert_eq!(ex_skip.explain_info(&dummy_plan), "skip_request: true");

        // Key-range decoding (`CLUSTER_SLOW_QUERY` coprocessor pushdown).
        let t_start = tidb_types::time::new_time(
            tidb_types::time::from_date(2024, 6, 1, 1, 15, 0, 0),
            mysql::TypeDatetime,
            tidb_types::fsp::MaxFsp,
        );
        let t_end = tidb_types::time::new_time(
            tidb_types::time::from_date(2024, 6, 1, 1, 45, 0, 500_000),
            mysql::TypeDatetime,
            tidb_types::fsp::MaxFsp,
        );
        let encode_dt_key = |t: tidb_types::time::Time| -> Vec<u8> {
            let mut enc = Vec::new();
            let d = tidb_types::datum::new_time_datum(t);
            tidb_codec::codec::encode_key(&gotime::utc(), &mut enc, &[d]).unwrap();
            let h = tidb_kv::key::new_common_handle(enc).unwrap();
            tidb_tablecodec::encode_record_key(
                &tidb_tablecodec::gen_table_record_prefix(1),
                &tidb_kv::key::Handle::Common(Arc::new(h)),
            )
            .0
        };
        let mut ex_kr = SlowQueryExtractor::default();
        ex_kr
            .build_time_range_from_key_range(&[(encode_dt_key(t_start), encode_dt_key(t_end))])
            .unwrap();
        assert!(ex_kr.enable);
        assert_eq!(ex_kr.time_ranges.len(), 1);
        assert_eq!(
            ex_kr.time_ranges[0]
                .start_time
                .in_loc(&gotime::utc())
                .clock(),
            (1, 15, 0)
        );
        assert_eq!(
            ex_kr.time_ranges[0].end_time.in_loc(&gotime::utc()).clock(),
            (1, 45, 0)
        );
        assert_eq!(
            ex_kr.time_ranges[0]
                .end_time
                .in_loc(&gotime::utc())
                .nanosecond(),
            500_000_000
        );
    }

    #[test]
    fn statements_summary_extractor_coarse_time_range_and_explain() {
        let mut vars = SessionVars::new(Box::new(DummyAcc));
        let jst = gotime::fixed_zone("Asia/Tokyo", 9 * 3600);
        vars.stmt_ctx_mut().set_time_zone(Arc::clone(&jst));
        let ctx = PlanCtx::new(
            &mut vars,
            tidb_sessionctx::exprstatic::new_expr_context(vec![]),
        );
        let bctx = tidb_sessionctx::exprstatic::new_expr_context(vec![]);

        let ts_ft = new_field_type(mysql::TypeTimestamp);
        let vc_ft = new_field_type(mysql::TypeVarchar);
        let col_begin = Arc::new(Column {
            unique_id: 1,
            ret_type: Arc::new(ts_ft.clone()),
            ..Column::default()
        });
        let col_end = Arc::new(Column {
            unique_id: 2,
            ret_type: Arc::new(ts_ft),
            ..Column::default()
        });
        let col_digest = Arc::new(Column {
            unique_id: 3,
            ret_type: Arc::new(vc_ft),
            ..Column::default()
        });
        let schema = new_schema(vec![
            Arc::clone(&col_begin),
            Arc::clone(&col_end),
            Arc::clone(&col_digest),
        ]);
        let names = vec![
            Arc::new(FieldName {
                col_name: tidb_parser::model::CIStr::new("SUMMARY_BEGIN_TIME"),
                ..FieldName::default()
            }),
            Arc::new(FieldName {
                col_name: tidb_parser::model::CIStr::new("SUMMARY_END_TIME"),
                ..FieldName::default()
            }),
            Arc::new(FieldName {
                col_name: tidb_parser::model::CIStr::new("DIGEST"),
                ..FieldName::default()
            }),
        ];

        let mk_str = |s: &str| -> ExprRef {
            Arc::new(Expr::Constant(Constant::new(
                tidb_types::datum::new_string_datum(s.as_bytes().to_vec()),
                new_field_type(mysql::TypeVarchar),
            )))
        };
        let begin_expr: ExprRef = Arc::new(Expr::Column((*col_begin).clone()));
        let end_expr: ExprRef = Arc::new(Expr::Column((*col_end).clone()));
        let digest_expr: ExprRef = Arc::new(Expr::Column((*col_digest).clone()));

        // Both bounds + digest: digest consumed, time predicates preserved in `remained`.
        let p_digest = new_function(
            bctx.as_ref(),
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![Arc::clone(&digest_expr), mk_str("abc")],
        )
        .unwrap();
        let p_end_ge = new_function(
            bctx.as_ref(),
            ast::GE,
            new_field_type(mysql::TypeTiny),
            vec![Arc::clone(&end_expr), mk_str("2026-12-21 10:00:00")],
        )
        .unwrap();
        let p_begin_le = new_function(
            bctx.as_ref(),
            ast::LE,
            new_field_type(mysql::TypeTiny),
            vec![Arc::clone(&begin_expr), mk_str("2026-12-21 12:30:00")],
        )
        .unwrap();

        let mut ex = StatementsSummaryExtractor::default();
        let remained = ex
            .extract(
                &ctx,
                &schema,
                &names,
                vec![p_digest, Arc::clone(&p_end_ge), Arc::clone(&p_begin_le)],
            )
            .unwrap();
        assert!(!ex.skip_request);
        // Time predicates stay in `remained` for exact Selection filtering (Go L1531-1532).
        assert_eq!(remained.len(), 2);
        let tr = ex.coarse_time_range.as_ref().expect("coarse time range");
        assert!(
            tr.start_time
                .equal(&gotime::date(2026, 12, 21, 10, 0, 0, 0, &jst))
        );
        assert!(
            tr.end_time
                .equal(&gotime::date(2026, 12, 21, 12, 30, 0, 0, &jst))
        );
        let dummy_plan = crate::core::physical_plans::PhysicalMemTable::default();
        assert_eq!(
            ex.explain_info(&dummy_plan),
            "digests: [\"abc\"], start_time: 2026-12-21 10:00:00.000000, end_time: 2026-12-21 12:30:00.000000"
        );

        // Single bound (`summary_end_time >= T`) pads `end_time = T + 1h`.
        let mut ex_one = StatementsSummaryExtractor::default();
        let rem_one = ex_one
            .extract(&ctx, &schema, &names, vec![p_end_ge])
            .unwrap();
        assert_eq!(rem_one.len(), 1);
        let tr_one = ex_one.coarse_time_range.as_ref().unwrap();
        assert!(
            tr_one
                .end_time
                .equal(&gotime::date(2026, 12, 21, 11, 0, 0, 0, &jst))
        );

        // Inverted range (`start_time > end_time`) sets `skip_request = true` and empties `remained`.
        let p_end_late = new_function(
            bctx.as_ref(),
            ast::GE,
            new_field_type(mysql::TypeTiny),
            vec![end_expr, mk_str("2026-12-21 15:00:00")],
        )
        .unwrap();
        let mut ex_skip = StatementsSummaryExtractor::default();
        let rem_skip = ex_skip
            .extract(&ctx, &schema, &names, vec![p_end_late, p_begin_le])
            .unwrap();
        assert!(ex_skip.skip_request);
        assert!(rem_skip.is_empty());
        assert_eq!(ex_skip.explain_info(&dummy_plan), "skip_request: true");
    }

    #[test]
    fn metric_and_summary_extractors_handle_timezones_quantiles_labels_and_skip() {
        use tidb_parser::model::CIStr;
        use tidb_types::datum::{new_float64_datum, new_string_datum};

        let mut vars = SessionVars::new(Box::new(DummyAcc));
        let jst = gotime::fixed_zone("Asia/Tokyo", 9 * 3600);
        vars.stmt_ctx_mut().set_time_zone(Arc::clone(&jst));
        vars.fields.metric_schema_range_duration = 60;
        vars.fields.metric_schema_step = 30;
        let ctx = PlanCtx::new(
            &mut vars,
            tidb_sessionctx::exprstatic::new_expr_context(vec![]),
        );
        let bctx = tidb_sessionctx::exprstatic::new_expr_context(vec![]);

        let mk_col = |id: i64, tp: u8| {
            Arc::new(Column {
                unique_id: id,
                ret_type: Arc::new(new_field_type(tp)),
                ..Column::default()
            })
        };
        let mk_name = |name: &str| {
            Arc::new(FieldName {
                col_name: CIStr::new(name),
                ..FieldName::default()
            })
        };
        let mk_str = |s: &str| -> ExprRef {
            Arc::new(Expr::Constant(Constant::new(
                new_string_datum(s.as_bytes().to_vec()),
                new_field_type(mysql::TypeVarchar),
            )))
        };
        let mk_f64 = |v: f64| -> ExprRef {
            Arc::new(Expr::Constant(Constant::new(
                new_float64_datum(v),
                new_field_type(mysql::TypeDouble),
            )))
        };

        let col_time = mk_col(1, mysql::TypeDatetime);
        let col_inst = mk_col(2, mysql::TypeVarchar);
        let col_sql_type = mk_col(3, mysql::TypeVarchar);
        let col_quantile = mk_col(4, mysql::TypeDouble);
        let col_val = mk_col(5, mysql::TypeDouble);
        let schema = new_schema(vec![
            Arc::clone(&col_time),
            Arc::clone(&col_inst),
            Arc::clone(&col_sql_type),
            Arc::clone(&col_quantile),
            Arc::clone(&col_val),
        ]);
        let names = vec![
            mk_name("time"),
            mk_name("instance"),
            mk_name("sql_type"),
            mk_name("quantile"),
            mk_name("value"),
        ];

        let time_expr: ExprRef = Arc::new(Expr::Column((*col_time).clone()));
        let inst_expr: ExprRef = Arc::new(Expr::Column((*col_inst).clone()));
        let quantile_expr: ExprRef = Arc::new(Expr::Column((*col_quantile).clone()));

        let p_ge = new_function(
            bctx.as_ref(),
            ast::GE,
            new_field_type(mysql::TypeTiny),
            vec![Arc::clone(&time_expr), mk_str("2026-01-01 00:00:00")],
        )
        .unwrap();
        let p_le = new_function(
            bctx.as_ref(),
            ast::LE,
            new_field_type(mysql::TypeTiny),
            vec![Arc::clone(&time_expr), mk_str("2026-01-01 00:10:00")],
        )
        .unwrap();
        let p_q = new_function(
            bctx.as_ref(),
            ast::In,
            new_field_type(mysql::TypeTiny),
            vec![quantile_expr, mk_f64(0.99), mk_f64(0.95)],
        )
        .unwrap();
        let p_inst = new_function(
            bctx.as_ref(),
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![inst_expr, mk_str("127.0.0.1:10080")],
        )
        .unwrap();

        let mut ex = MetricTableExtractor::with_explain_ctx(Arc::clone(&jst), 60, 30);
        let remained = ex
            .extract(
                &ctx,
                &schema,
                &names,
                vec![p_ge, p_le, p_q, Arc::clone(&p_inst)],
            )
            .unwrap();
        assert!(!ex.skip_request);
        assert_eq!(ex.quantiles, vec![0.95, 0.99]);
        // Label condition remains in `remained` (Go memtable_predicate_extractor.go:1053).
        assert_eq!(remained.len(), 1);
        assert_eq!(
            ex.label_conditions
                .get("instance")
                .map(|s| s.contains("127.0.0.1:10080")),
            Some(true)
        );
        let plan = crate::core::physical_plans::PhysicalMemTable {
            table: Arc::new(tidb_model::TableInfo {
                name: CIStr::new("tidb_query_duration"),
                ..Default::default()
            }),
            ..Default::default()
        };
        let explain = ex.explain_info(&plan);
        assert!(
            explain
                .contains("start_time:2026-01-01 00:00:00, end_time:2026-01-01 00:10:00, step:30s"),
            "{explain}"
        );
        assert!(
            explain.contains("instance=\"127.0.0.1:10080\""),
            "{explain}"
        );
        assert!(
            explain.contains("0.95") && explain.contains("0.99"),
            "{explain}"
        );

        // Inverted time window sets skip_request = true.
        let p_gt_late = new_function(
            bctx.as_ref(),
            ast::GT,
            new_field_type(mysql::TypeTiny),
            vec![Arc::clone(&time_expr), mk_str("2026-01-02 00:00:00")],
        )
        .unwrap();
        let p_lt_early = new_function(
            bctx.as_ref(),
            ast::LT,
            new_field_type(mysql::TypeTiny),
            vec![time_expr, mk_str("2026-01-01 00:00:00")],
        )
        .unwrap();
        let mut ex_skip = MetricTableExtractor::with_explain_ctx(Arc::clone(&jst), 60, 60);
        let rem_skip = ex_skip
            .extract(&ctx, &schema, &names, vec![p_gt_late, p_lt_early])
            .unwrap();
        assert!(ex_skip.skip_request);
        assert!(rem_skip.is_empty());
        assert_eq!(ex_skip.explain_info(&plan), "skip_request: true");

        // MetricSummaryTableExtractor extracts lowercase metrics_name and sorted quantiles.
        let col_mname = mk_col(10, mysql::TypeVarchar);
        let col_mq = mk_col(11, mysql::TypeDouble);
        let sum_schema = new_schema(vec![Arc::clone(&col_mname), Arc::clone(&col_mq)]);
        let sum_names = vec![mk_name("metrics_name"), mk_name("quantile")];
        let p_mname = new_function(
            bctx.as_ref(),
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![
                Arc::new(Expr::Column((*col_mname).clone())),
                mk_str("TiDB_QPS"),
            ],
        )
        .unwrap();
        let p_mq = new_function(
            bctx.as_ref(),
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![Arc::new(Expr::Column((*col_mq).clone())), mk_f64(0.95)],
        )
        .unwrap();
        let mut sum_ex = MetricSummaryTableExtractor::default();
        let sum_rem = sum_ex
            .extract(&ctx, &sum_schema, &sum_names, vec![p_mname, p_mq])
            .unwrap();
        assert!(!sum_ex.skip_request);
        // `quantile` stays in `remained` (matching Go `memtable_predicate_extractor.go:1131-1132`)
        // so non-quantile metrics (`QUANTILE IS NULL`) are filtered out by Selection.
        assert_eq!(sum_rem.len(), 1);
        assert!(sum_ex.metrics_names.contains("tidb_qps"));
        assert_eq!(sum_ex.quantiles, vec![0.95]);
        assert_eq!(sum_ex.explain_info(&plan), "");

        // parse_metric_time_in_location parses valid timestamps and rejects invalid ones.
        let parsed =
            crate::util::misc::parse_metric_time_in_location("2026-01-01 00:30:00.5", &jst)
                .unwrap();
        assert_eq!(
            crate::util::misc::format_metric_time(&parsed),
            "2026-01-01 00:30:00.5"
        );
        assert!(
            crate::util::misc::parse_metric_time_in_location("2026-02-30 00:00:00", &jst).is_err()
        );
        assert!(crate::util::misc::parse_metric_time_in_location("not-a-time", &jst).is_err());
    }

    #[test]
    fn d1215_p4_inspection_extractors_match_go_extract_and_explain() {
        use tidb_parser::model::CIStr;
        use tidb_types::datum::new_float64_datum;

        let mut vars = SessionVars::new(Box::new(DummyAcc));
        let bctx = tidb_sessionctx::exprstatic::new_expr_context(vec![]);
        let ctx = PlanCtx::new(
            &mut vars,
            tidb_sessionctx::exprstatic::new_expr_context(vec![]),
        );

        let mk_col = |id: i64, tp: u8| {
            Arc::new(Column {
                unique_id: id,
                ret_type: Arc::new(new_field_type(tp)),
                ..Column::default()
            })
        };
        let mk_name = |name: &str| {
            Arc::new(FieldName {
                col_name: CIStr::new(name),
                ..FieldName::default()
            })
        };
        let mk_str = |s: &str| {
            Arc::new(Expr::Constant(Constant::new(
                new_string_datum(s.to_owned()),
                new_field_type(mysql::TypeVarchar),
            )))
        };
        let mk_f64 = |v: f64| {
            Arc::new(Expr::Constant(Constant::new(
                new_float64_datum(v),
                new_field_type(mysql::TypeDouble),
            )))
        };
        let dummy_plan = crate::core::physical_plans::PhysicalMemTable::default();

        // 1. InspectionResultTableExtractor
        let col_rule = mk_col(1, mysql::TypeVarchar);
        let col_item = mk_col(2, mysql::TypeVarchar);
        let res_schema = new_schema(vec![Arc::clone(&col_rule), Arc::clone(&col_item)]);
        let res_names = vec![mk_name("rule"), mk_name("item")];
        let res_empty = InspectionResultTableExtractor::default();
        assert_eq!(res_empty.explain_info(&dummy_plan), "rules:[], items:[]");

        let p_rule = new_function(
            bctx.as_ref(),
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![
                Arc::new(Expr::Column((*col_rule).clone())),
                mk_str("Config"),
            ],
        )
        .unwrap();
        let p_item = new_function(
            bctx.as_ref(),
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![
                Arc::new(Expr::Column((*col_item).clone())),
                mk_str("DDL.Lease"),
            ],
        )
        .unwrap();
        let mut res_ex = InspectionResultTableExtractor::default();
        let res_rem = res_ex
            .extract(
                &ctx,
                &res_schema,
                &res_names,
                vec![Arc::clone(&p_rule), p_item],
            )
            .unwrap();
        assert!(res_rem.is_empty());
        assert!(!res_ex.skip_inspection);
        assert_eq!(
            res_ex.explain_info(&dummy_plan),
            r#"rules:["config"], items:["ddl.lease"]"#
        );

        let p_rule_conflict = new_function(
            bctx.as_ref(),
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![
                Arc::new(Expr::Column((*col_rule).clone())),
                mk_str("version"),
            ],
        )
        .unwrap();
        let mut res_skip = InspectionResultTableExtractor::default();
        res_skip
            .extract(&ctx, &res_schema, &res_names, vec![p_rule, p_rule_conflict])
            .unwrap();
        assert!(res_skip.skip_inspection);
        // No space after colon (Go memtable_predicate_extractor.go:1176).
        assert_eq!(res_skip.explain_info(&dummy_plan), "skip_inspection:true");

        // 2. InspectionSummaryTableExtractor
        let col_srule = mk_col(3, mysql::TypeVarchar);
        let col_smname = mk_col(4, mysql::TypeVarchar);
        let col_sq = mk_col(5, mysql::TypeDouble);
        let sum_schema = new_schema(vec![
            Arc::clone(&col_srule),
            Arc::clone(&col_smname),
            Arc::clone(&col_sq),
        ]);
        let sum_names = vec![
            mk_name("rule"),
            mk_name("metrics_name"),
            mk_name("quantile"),
        ];
        let p_srule = new_function(
            bctx.as_ref(),
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![
                Arc::new(Expr::Column((*col_srule).clone())),
                mk_str("Query-Summary"),
            ],
        )
        .unwrap();
        let p_smname = new_function(
            bctx.as_ref(),
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![
                Arc::new(Expr::Column((*col_smname).clone())),
                mk_str("TiDB_QPS"),
            ],
        )
        .unwrap();
        let p_sq = new_function(
            bctx.as_ref(),
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![Arc::new(Expr::Column((*col_sq).clone())), mk_f64(0.95)],
        )
        .unwrap();
        let mut sum_ex = InspectionSummaryTableExtractor::default();
        let sum_rem = sum_ex
            .extract(
                &ctx,
                &sum_schema,
                &sum_names,
                vec![Arc::clone(&p_srule), p_smname, p_sq],
            )
            .unwrap();
        assert!(!sum_ex.skip_inspection);
        // `rule` and `metrics_name` stay in `remained`; `quantile` is consumed (Go :1203-1212).
        assert_eq!(sum_rem.len(), 2);
        assert_eq!(
            sum_ex.explain_info(&dummy_plan),
            r#"rules:["query-summary"], metric_names:["tidb_qps"], quantiles:[0.950000]"#
        );

        let p_srule2 = new_function(
            bctx.as_ref(),
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![Arc::new(Expr::Column((*col_srule).clone())), mk_str("ddl")],
        )
        .unwrap();
        let mut sum_skip = InspectionSummaryTableExtractor::default();
        sum_skip
            .extract(&ctx, &sum_schema, &sum_names, vec![p_srule, p_srule2])
            .unwrap();
        assert!(sum_skip.skip_inspection);
        // Space after colon (Go memtable_predicate_extractor.go:1218).
        assert_eq!(sum_skip.explain_info(&dummy_plan), "skip_inspection: true");

        // 3. InspectionRuleTableExtractor
        let col_tp = mk_col(6, mysql::TypeVarchar);
        let rule_schema = new_schema(vec![Arc::clone(&col_tp)]);
        let rule_names = vec![mk_name("type")];
        let p_tp = new_function(
            bctx.as_ref(),
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![Arc::new(Expr::Column((*col_tp).clone())), mk_str("Summary")],
        )
        .unwrap();
        let mut rule_ex = InspectionRuleTableExtractor::default();
        let rule_rem = rule_ex
            .extract(&ctx, &rule_schema, &rule_names, vec![Arc::clone(&p_tp)])
            .unwrap();
        assert!(rule_rem.is_empty());
        assert!(!rule_ex.skip_request);
        assert_eq!(
            rule_ex.explain_info(&dummy_plan),
            r#"node_types:["summary"]"#
        );

        let p_tp2 = new_function(
            bctx.as_ref(),
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![
                Arc::new(Expr::Column((*col_tp).clone())),
                mk_str("inspection"),
            ],
        )
        .unwrap();
        let mut rule_skip = InspectionRuleTableExtractor::default();
        rule_skip
            .extract(&ctx, &rule_schema, &rule_names, vec![p_tp, p_tp2])
            .unwrap();
        assert!(rule_skip.skip_request);
        assert_eq!(rule_skip.explain_info(&dummy_plan), "skip_request: true");
    }
}
