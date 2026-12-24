//! go-file: pkg/planner/core/rule_aggregation_skew_rewrite.go
//!
//! `SkewDistinctAggRewriter` (block D09.9, Part 1): rewrites a group aggregation with a single
//! `DISTINCT` aggregate function into two-level aggregation when `tidb_opt_skew_distinct_agg`
//! is enabled.
//!
//! - Go's `intset.FastIntSet` is replaced by `BTreeSet<i64>` (L2, D09.9 spec §4.6).
//! - At the three `aggregation.NewAggFuncDesc` calls where Go treats errors as "cannot rewrite",
//!   a `blocked` error is propagated upward while non-blocked errors return `Ok(None)` as in Go
//!   (D09.9 spec §4.4, §10.3A).

use std::collections::BTreeSet;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_base::mysql::{NotNullFlag, has_not_null_flag};
use tidb_expression::aggregation::{AggFuncDesc, AggFunctionMode, new_agg_func_desc};
use tidb_expression::builtin_cast::build_cast_function;
use tidb_expression::util::extract_columns;
use tidb_expression::{Column, Expr, ExprRef, Schema, new_schema};
use tidb_parser::ast::funcs as ast;

use crate::arena::{PlanId, with_detached};
use crate::base::{LogicalKind, LogicalOptRule, LogicalPlan};
use crate::logicalop::{
    LogicalAggregation, LogicalProjection, LogicalSelection, LogicalSort, LogicalTopN,
};
use crate::planctx::PlanCtx;
use crate::util::logicaltrace::{TraceId, trace_id};
use crate::util::optimizetrace::LogicalOptimizeOp;

/// SkewDistinctAggRewriter rewrites group distinct aggregate into 2 level aggregates.
#[derive(Clone, Copy, Debug, Default)]
pub struct SkewDistinctAggRewriter;

impl SkewDistinctAggRewriter {
    /// skewDistinctAggRewriter will rewrite group distinct aggregate into 2 level aggregates, e.g.:
    ///
    ///   select S_NATIONKEY as s, count(S_SUPPKEY), count(distinct S_NAME) from supplier group by s;
    ///
    /// will be rewritten to
    ///
    ///   select S_NATIONKEY as s, sum(c), count(S_NAME) from (
    ///     select S_NATIONKEY, S_NAME, count(S_SUPPKEY) c from supplier group by S_NATIONKEY, S_NAME
    ///   ) as T group by s;
    ///
    /// This rule is disabled by default. Use tidb_opt_skew_distinct_agg to enable the rule.
    // go: SkewDistinctAggRewriter.rewriteSkewDistinctAgg L2 (BTreeSet for FastIntSet; Result for blocked propagation; M-FT clear NotNullFlag)
    fn rewrite_skew_distinct_agg(
        &self,
        ctx: &mut PlanCtx<'_>,
        agg_id: PlanId,
        opt: &LogicalOptimizeOp,
        cleared_not_null_uids: &mut Vec<i64>,
    ) -> Result<Option<PlanId>, Error> {
        let (
            agg_funcs,
            group_by_items,
            agg_schema,
            agg_children,
            prefer_agg_type,
            prefer_agg_to_cop,
            qb_offset,
            agg_trace,
        ) = {
            let agg = ctx
                .arena
                .get(agg_id)
                .as_any()
                .downcast_ref::<LogicalAggregation>()
                .expect("a LogicalAggregation");
            // only group aggregate is applicable
            if agg.group_by_items.is_empty() {
                return Ok(None);
            }
            (
                agg.agg_funcs.clone(),
                agg.group_by_items.clone(),
                agg.schema(&ctx.arena).clone(),
                agg.children().to_vec(),
                agg.prefer_agg_type,
                agg.prefer_agg_to_cop,
                agg.query_block_offset(),
                trace_id(agg),
            )
        };

        // the number of distinct aggregate functions
        let mut n_distinct = 0usize;
        // distinct columns collected from original aggregate
        let mut distinct_cols: Vec<ExprRef> = Vec::with_capacity(3);

        for agg_func in &agg_funcs {
            if agg_func.has_distinct {
                n_distinct += 1;
                distinct_cols.extend(agg_func.base.args.iter().cloned());
            }
            // TODO: support multiple DQA on same column, e.g. count(distinct x), sum(distinct x)
            if n_distinct > 1 {
                return Ok(None);
            }
            if !self.is_qualified_agg(agg_func) {
                return Ok(None);
            }
        }

        // we only deal with single distinct aggregate for now, no more, no less
        if n_distinct != 1 {
            return Ok(None);
        }

        // count(distinct a,b,c) group by d
        // will generate a bottom agg with group by a,b,c,d
        let mut bottom_agg_groupby_items =
            Vec::with_capacity(group_by_items.len() + distinct_cols.len());
        bottom_agg_groupby_items.extend(group_by_items.iter().cloned());
        bottom_agg_groupby_items.extend(distinct_cols);

        // aggregate functions for top aggregate
        let mut top_agg_funcs: Vec<AggFuncDesc> = Vec::with_capacity(agg_funcs.len());
        // aggregate functions for bottom aggregate
        let mut bottom_agg_funcs: Vec<AggFuncDesc> = Vec::with_capacity(agg_funcs.len());
        // output schema for top aggregate
        let mut top_agg_schema = agg_schema.clone();
        // output schema for bottom aggregate
        let mut bottom_agg_schema = new_schema(Vec::with_capacity(agg_schema.len()));

        // columns used by group by items in the original aggregate
        let mut group_cols: Vec<Arc<Column>> = Vec::with_capacity(3);
        // columns that should be used by firstrow(), which will be appended to
        // bottomAgg schema and aggregate functions
        let mut first_row_cols: BTreeSet<i64> = BTreeSet::new();
        for group_by_item in &group_by_items {
            let used_cols = extract_columns(group_by_item);
            for col in &used_cols {
                first_row_cols.insert(col.unique_id);
            }
            group_cols.extend(used_cols);
        }

        // we only care about non-distinct count() agg function
        let mut cnt_indexes: Vec<usize> = Vec::with_capacity(3);

        // now decompose original aggregate functions into 2 level aggregate functions,
        // except distinct function. each agg function is in COMPLETE mode.
        for (i, agg_func) in agg_funcs.iter().enumerate() {
            // have to clone it to avoid unexpected modification by others
            let mut new_agg_func = agg_func.clone_desc();
            if agg_func.has_distinct {
                // TODO: support count(distinct a,b,c)
                if agg_func.base.args.len() != 1 {
                    return Ok(None);
                }

                for arg in &agg_func.base.args {
                    let first_row = match new_agg_func_desc(
                        &*ctx.expr_ctx,
                        ast::AggFuncFirstRow,
                        vec![Arc::clone(arg)],
                        false,
                    ) {
                        Ok(desc) => desc,
                        Err(e) if blocked_by(&e).is_some() => return Err(e),
                        Err(_) => return Ok(None),
                    };
                    bottom_agg_funcs.push(first_row);
                    // Upstream pitfall (#637, D09.9 spec §9 item 1): isQualifiedAgg accepts
                    // Constant args, but Go asserts arg.(*expression.Column) unchecked here.
                    let Expr::Column(col) = &**arg else {
                        panic!(
                            "interface conversion: expression.Expression is not *expression.Column"
                        );
                    };
                    bottom_agg_schema.append(vec![Arc::new(col.clone())]);
                }

                // now the distinct is not needed anymore
                new_agg_func.has_distinct = false;
                top_agg_funcs.push(new_agg_func);
            } else {
                // only count() will be decomposed to sum() + count(), the others will keep same
                // original aggregate functions will go to bottom aggregate without any change
                let is_first_row = new_agg_func.base.name == ast::AggFuncFirstRow;
                let is_count = new_agg_func.base.name == ast::AggFuncCount;
                let new_agg_ret_tp = Arc::clone(&new_agg_func.base.ret_tp);
                let arg0 = Arc::clone(&new_agg_func.base.args[0]);
                bottom_agg_funcs.push(new_agg_func);

                // firstrow() doesn't change the input value and type
                let agg_col = if is_first_row {
                    match &*arg0 {
                        Expr::Column(col) => {
                            first_row_cols.remove(&col.unique_id);
                            Arc::new(col.clone())
                        }
                        _ => panic!(
                            "SkewDistinctAggRewriter: first_row argument is not *expression.Column"
                        ),
                    }
                } else {
                    Arc::new(Column {
                        unique_id: ctx.vars.alloc_plan_column_id(),
                        ret_type: new_agg_ret_tp,
                        ..Column::default()
                    })
                };
                bottom_agg_schema.append(vec![Arc::clone(&agg_col)]);

                if is_count {
                    cnt_indexes.push(i);
                    let sum_agg_func = match new_agg_func_desc(
                        &*ctx.expr_ctx,
                        ast::AggFuncSum,
                        vec![Expr::Column((*agg_col).clone()).into_ref()],
                        false,
                    ) {
                        Ok(desc) => desc,
                        Err(e) if blocked_by(&e).is_some() => return Err(e),
                        Err(_) => return Ok(None),
                    };
                    let sum_ret_tp = Arc::clone(&sum_agg_func.base.ret_tp);
                    top_agg_funcs.push(sum_agg_func);
                    top_agg_schema.columns[i] = Arc::new(Column {
                        unique_id: ctx.vars.alloc_plan_column_id(),
                        ret_type: sum_ret_tp,
                        ..Column::default()
                    });
                } else {
                    let mut top_agg_func = agg_func.clone_desc();
                    top_agg_func.base.args = vec![Expr::Column((*agg_col).clone()).into_ref()];
                    top_agg_funcs.push(top_agg_func);
                }
            }
        }

        for col in &group_cols {
            // the col is used by GROUP BY clause, but not in the output schema, e.g.
            // SELECT count(DISTINCT a) FROM t GROUP BY b;
            // column b is not in the output schema, we have to add it to the bottom agg schema
            if first_row_cols.contains(&col.unique_id) {
                let first_row = match new_agg_func_desc(
                    &*ctx.expr_ctx,
                    ast::AggFuncFirstRow,
                    vec![Expr::Column((**col).clone()).into_ref()],
                    false,
                ) {
                    Ok(desc) => desc,
                    Err(e) if blocked_by(&e).is_some() => return Err(e),
                    Err(_) => return Ok(None),
                };
                bottom_agg_funcs.push(first_row);
                bottom_agg_schema.append(vec![Arc::clone(col)]);
            }
        }

        // now create the bottom and top aggregate operators
        let mut bottom_agg =
            LogicalAggregation::init(bottom_agg_funcs, bottom_agg_groupby_items, ctx, qb_offset);
        bottom_agg.prefer_agg_type = prefer_agg_type;
        bottom_agg.set_children(agg_children);
        bottom_agg.sp.set_schema(Some(bottom_agg_schema));
        let bottom_agg_id = ctx.arena.alloc(Box::new(bottom_agg));

        let mut top_agg = LogicalAggregation::init(top_agg_funcs, group_by_items, ctx, qb_offset);
        top_agg.prefer_agg_to_cop = prefer_agg_to_cop;
        top_agg.set_children(vec![bottom_agg_id]);
        top_agg.sp.set_schema(Some(top_agg_schema.clone()));
        let top_agg_trace = trace_id(&top_agg);
        let top_agg_id = ctx.arena.alloc(Box::new(top_agg));

        if cnt_indexes.is_empty() {
            append_skew_distinct_agg_rewrite_trace_step(agg_trace, top_agg_trace, opt);
            return Ok(Some(top_agg_id));
        }

        // it has count(), we have split it into sum()+count(), since sum() returns decimal
        // we have to return a project operator that casts decimal to bigint
        let mut exprs = Vec::with_capacity(agg_funcs.len());
        for column in &top_agg_schema.columns {
            exprs.push(Expr::Column((**column).clone()).into_ref());
        }
        let mut proj = LogicalProjection::init(exprs, ctx, qb_offset);

        let mut agg_schema = agg_schema;
        // wrap sum() with cast function to keep output data type same
        for index in cnt_indexes {
            let expr_type = proj.exprs[index].get_type(&*ctx.eval_ctx()).into_owned();
            let target_type = agg_schema.columns[index].get_static_type().clone();
            if !expr_type.equal(&target_type) {
                let cast = build_cast_function(
                    &*ctx.expr_ctx,
                    Arc::clone(&proj.exprs[index]),
                    target_type,
                )?;
                // Go aliasing (M-FT): Go passes `agg.Schema().Columns[index].GetStaticType()`
                // into `BuildCastFunction`, which calls `tp.DelFlag(NotNullFlag)` in place when
                // the source `sum(...)` expression is nullable. In Go that `*FieldType` pointer
                // is shared with `proj.Schema()` (copied from `agg.Schema().Clone()`) and with
                // ancestor operators referencing this column's `UniqueID`. Record the `UniqueID`
                // so `optimize_inner` propagates the cleared flag to ancestors on the way up.
                if !has_not_null_flag(expr_type.get_flag()) {
                    let uid = agg_schema.columns[index].unique_id;
                    clear_col_not_null(&mut agg_schema.columns[index]);
                    cleared_not_null_uids.push(uid);
                }
                proj.exprs[index] = cast;
            }
        }
        proj.sp.set_schema(Some(agg_schema));
        proj.set_children(vec![top_agg_id]);
        append_skew_distinct_agg_rewrite_trace_step(agg_trace, trace_id(&proj), opt);
        let proj_id = ctx.arena.alloc(Box::new(proj));
        Ok(Some(proj_id))
    }

    // go: SkewDistinctAggRewriter.isQualifiedAgg L1
    fn is_qualified_agg(&self, agg_func: &AggFuncDesc) -> bool {
        if agg_func.mode != AggFunctionMode::CompleteMode {
            return false;
        }
        if !agg_func.order_by_items.is_empty() || agg_func.base.args.len() > 1 {
            return false;
        }

        for arg in &agg_func.base.args {
            if !matches!(&**arg, Expr::Column(_) | Expr::Constant(_)) {
                return false;
            }
        }

        match agg_func.base.name.as_str() {
            ast::AggFuncFirstRow
            | ast::AggFuncCount
            | ast::AggFuncSum
            | ast::AggFuncMax
            | ast::AggFuncMin => true,
            ast::AggFuncBitAnd | ast::AggFuncBitOr | ast::AggFuncBitXor => false,
            ast::AggFuncAvg => agg_func.has_distinct,
            _ => false,
        }
    }
}

// go: appendSkewDistinctAggRewriteTraceStep L1
fn append_skew_distinct_agg_rewrite_trace_step(
    agg: TraceId,
    result: TraceId,
    opt: &LogicalOptimizeOp,
) {
    let reason = || format!("{}_{} has a distinct agg function", agg.0, agg.1);
    let action = || {
        format!(
            "{}_{} is rewritten to a {}_{}",
            agg.0, agg.1, result.0, result.1
        )
    };
    opt.append_step_to_current(agg.1 as isize, agg.0, reason, action);
}

impl SkewDistinctAggRewriter {
    // go-part: SkewDistinctAggRewriter.Optimize (recursive traversal with M-FT NotNullFlag propagation) L2 [M-PLAN, M-FT]
    fn optimize_inner(
        &self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        opt: &LogicalOptimizeOp,
        cleared_not_null_uids: &mut Vec<i64>,
    ) -> Result<(PlanId, bool), Error> {
        let plan_changed = false;
        let children = ctx.arena.get(p).children().to_vec();
        let mut new_children = Vec::with_capacity(children.len());
        let before_cleared = cleared_not_null_uids.len();
        for child in children {
            let (new_child, _child_changed) =
                self.optimize_inner(ctx, child, opt, cleared_not_null_uids)?;
            new_children.push(new_child);
        }
        ctx.arena.get_mut(p).set_children(new_children);
        if cleared_not_null_uids.len() > before_cleared {
            propagate_cleared_not_null(ctx, p, cleared_not_null_uids, before_cleared);
        }
        if ctx.arena.get(p).kind() != LogicalKind::Aggregation {
            return Ok((p, plan_changed));
        }
        if let Some(new_agg) = self.rewrite_skew_distinct_agg(ctx, p, opt, cleared_not_null_uids)? {
            return Ok((new_agg, plan_changed));
        }
        Ok((p, plan_changed))
    }
}

/// Clears `NotNullFlag` on a column's `FieldType` (copy-on-write).
// glue: Go aliasing (M-FT) helper for SkewDistinctAggRewriter
fn clear_col_not_null(col: &mut Arc<Column>) {
    if has_not_null_flag(col.ret_type.get_flag()) {
        let c = Arc::make_mut(col);
        Arc::make_mut(&mut c.ret_type).del_flag(NotNullFlag);
    }
}

/// Recursively clears `NotNullFlag` on any `Expr::Column` whose `unique_id` is in `uids`.
// glue: Go aliasing (M-FT) helper for SkewDistinctAggRewriter
fn clear_expr_not_null(expr: &mut ExprRef, uids: &[i64]) {
    match &**expr {
        Expr::Column(c) => {
            if uids.contains(&c.unique_id)
                && has_not_null_flag(c.ret_type.get_flag())
                && let Expr::Column(mc) = Arc::make_mut(expr)
            {
                Arc::make_mut(&mut mc.ret_type).del_flag(NotNullFlag);
            }
        }
        Expr::ScalarFunction(sf) => {
            let mut new_args = sf.get_args().to_vec();
            let mut changed = false;
            for arg in &mut new_args {
                let before = Arc::clone(arg);
                clear_expr_not_null(arg, uids);
                changed |= !Arc::ptr_eq(&before, arg);
            }
            if changed && let Expr::ScalarFunction(msf) = Arc::make_mut(expr) {
                msf.function.args = new_args;
            }
        }
        Expr::CorrelatedColumn(cc) => {
            if uids.contains(&cc.column.unique_id)
                && has_not_null_flag(cc.column.ret_type.get_flag())
                && let Expr::CorrelatedColumn(mcc) = Arc::make_mut(expr)
            {
                Arc::make_mut(&mut mcc.column.ret_type).del_flag(NotNullFlag);
            }
        }
        Expr::Constant(_) | Expr::ScalarSubQuery(_) => {}
    }
}

/// Clears `NotNullFlag` on matching columns in a schema (columns, keys, unique_keys).
// glue: Go aliasing (M-FT) helper for SkewDistinctAggRewriter
fn clear_schema_not_null(schema: &mut Schema, uids: &[i64]) {
    for col in &mut schema.columns {
        if uids.contains(&col.unique_id) {
            clear_col_not_null(col);
        }
    }
    for key in &mut schema.keys {
        for col in key {
            if uids.contains(&col.unique_id) {
                clear_col_not_null(col);
            }
        }
    }
    for key in &mut schema.unique_keys {
        for col in key {
            if uids.contains(&col.unique_id) {
                clear_col_not_null(col);
            }
        }
    }
}

/// Emulates Go's shared `*FieldType` mutation when `BuildCastFunction` clears `NotNullFlag`
/// on an aggregation output column (used by `SkewDistinctAggRewriter`, `AggregationEliminator`,
/// and `AggregationPushDownSolver`).
// glue: Go aliasing (M-FT) helper for SkewDistinctAggRewriter / AggregationEliminator
pub(crate) fn propagate_cleared_not_null(
    ctx: &mut PlanCtx<'_>,
    p: PlanId,
    uids: &mut Vec<i64>,
    start: usize,
) {
    // Go aliasing (M-FT): `buildProjection4Union` allocates fresh `*types.FieldType`s on
    // `LogicalUnionAll.schema()` via `types.AggFieldType` (`logical_plan_builder.go:2002`),
    // while its child `LogicalProjection`s reuse the union's `UniqueID`s with each child's
    // own `RetType` (`:2091-2095`). Eliminating an aggregation inside a union branch therefore
    // clears only the child projection's type, never `LogicalUnionAll.schema()` or any
    // ancestor above it. (When the other branch is `TypeNull`, `buildProjection4Union` already
    // cleared `NotNullFlag` on `LogicalUnionAll.schema()` during plan building.)
    if ctx.arena.get(p).kind() == LogicalKind::UnionAll {
        uids.truncate(start);
        return;
    }
    with_detached(ctx, p, |node, ctx| {
        if node.schema_producer().is_some() {
            clear_schema_not_null(node.schema_mut(&mut ctx.arena), &uids[start..]);
        }
        match node.kind() {
            LogicalKind::Projection => {
                let proj = node
                    .as_any_mut()
                    .downcast_mut::<LogicalProjection>()
                    .expect("a LogicalProjection");
                let mut passthrough_indices = Vec::new();
                for (i, expr) in proj.exprs.iter_mut().enumerate() {
                    clear_expr_not_null(expr, &uids[start..]);
                    // Go aliasing (M-FT): a pass-through `LogicalProjection` (such as
                    // `buildSelect`'s auxiliary-column trim projection for `HAVING` or a
                    // derived-table projection) shallow-copies `*types.FieldType` while
                    // assigning a new `UniqueID` to its output column. Propagate the cleared
                    // `NotNullFlag` onto `proj.schema.columns[i]` and record its `UniqueID`
                    // so ancestors above `proj` also observe the cleared flag.
                    let src_uid = match &**expr {
                        Expr::Column(c) => Some(c.unique_id),
                        Expr::CorrelatedColumn(cc) => Some(cc.column.unique_id),
                        _ => None,
                    };
                    if let Some(src_uid) = src_uid
                        && uids[start..].contains(&src_uid)
                    {
                        passthrough_indices.push(i);
                    }
                }
                if !passthrough_indices.is_empty() {
                    let mut newly_cleared = Vec::new();
                    {
                        let schema = proj.schema(&ctx.arena);
                        for i in passthrough_indices {
                            if let Some(out_col) = schema.columns.get(i)
                                && !uids[start..].contains(&out_col.unique_id)
                                && !newly_cleared.contains(&out_col.unique_id)
                            {
                                newly_cleared.push(out_col.unique_id);
                            }
                        }
                    }
                    if !newly_cleared.is_empty() {
                        clear_schema_not_null(proj.schema_mut(&mut ctx.arena), &newly_cleared);
                        uids.extend(newly_cleared);
                    }
                }
            }
            LogicalKind::Selection => {
                let sel = node
                    .as_any_mut()
                    .downcast_mut::<LogicalSelection>()
                    .expect("a LogicalSelection");
                for cond in &mut sel.conditions {
                    clear_expr_not_null(cond, &uids[start..]);
                }
            }
            LogicalKind::Sort => {
                let sort = node
                    .as_any_mut()
                    .downcast_mut::<LogicalSort>()
                    .expect("a LogicalSort");
                for item in &mut sort.by_items {
                    clear_expr_not_null(&mut item.expr, &uids[start..]);
                }
            }
            LogicalKind::TopN => {
                let topn = node
                    .as_any_mut()
                    .downcast_mut::<LogicalTopN>()
                    .expect("a LogicalTopN");
                for item in &mut topn.by_items {
                    clear_expr_not_null(&mut item.expr, &uids[start..]);
                }
            }
            LogicalKind::Aggregation => {
                let agg = node
                    .as_any_mut()
                    .downcast_mut::<LogicalAggregation>()
                    .expect("a LogicalAggregation");
                for item in &mut agg.group_by_items {
                    clear_expr_not_null(item, &uids[start..]);
                }
                for af in &mut agg.agg_funcs {
                    for arg in &mut af.base.args {
                        clear_expr_not_null(arg, &uids[start..]);
                    }
                    for item in &mut af.order_by_items {
                        clear_expr_not_null(&mut item.expr, &uids[start..]);
                    }
                }
            }
            _ => {}
        }
    });
}

impl LogicalOptRule for SkewDistinctAggRewriter {
    /// Optimize implements base.LogicalOptRule.<0th> interface.
    // go: SkewDistinctAggRewriter.Optimize L1 [M-PLAN, M-CTX]
    fn optimize(
        &self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        opt: &LogicalOptimizeOp,
    ) -> Result<(PlanId, bool), Error> {
        let mut cleared_not_null_uids = Vec::new();
        self.optimize_inner(ctx, p, opt, &mut cleared_not_null_uids)
    }

    /// Name implements base.LogicalOptRule.<1st> interface.
    // go: SkewDistinctAggRewriter.Name L1
    fn name(&self) -> &'static str {
        "skew_distinct_agg_rewrite"
    }
}
