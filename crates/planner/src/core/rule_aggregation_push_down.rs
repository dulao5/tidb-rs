//! go-file: pkg/planner/core/rule_aggregation_push_down.go
//!
//! `AggregationPushDownSolver` (block D09.9, Parts 1 and 2): tries aggregation elimination first, then
//! merges a directly underlying `LogicalProjection` into the `LogicalAggregation` when there are
//! no side effects and `EvalType` stays compatible.
//!
//! - `oldAggEliminationCheck` is held on a stack-local [`AggregationEliminateChecker`] per
//!   `Optimize` call instead of on the global rule singleton (D09.9 spec §4.3 item 2, §8 item 1;
//!   upstream data race tracked as issue #346).
//! - Part 2 (the join branch: `tryToPushDownAgg`, `makeNewAgg`, `decompose`, ...) came with the
//!   join reorder (D09.10, spec `specs/D09.10-join-reorder/spec.md` §3.1): the aggregate
//!   functions of each join side are indices into the old aggregation, whose functions
//!   `decompose` rewrites in place (D09.9 spec §4.3).
//! - `LogicalUnionAll` and `LogicalPartitionUnionAll` do not exist in `LogicalKind` yet (D09.5)
//!   and belong to D09.9 Part 3.

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_base::errors::RedactLogDisable;
use tidb_base::mysql::{self, NotNullFlag};
use tidb_expression::aggregation::{
    AggFuncDesc, AggFunctionMode, is_all_first_row, new_agg_func_desc,
};
use tidb_expression::util::{
    column_substitute, column_substitute_impl, exprs_has_side_effects, extract_columns,
    extract_columns_from_expressions,
};
use tidb_expression::{
    Column, Constant, Expr, ExprRef, Schema, column2_exprs, merge_schema, new_schema,
};
use tidb_parser::ast::funcs as ast;

use crate::arena::PlanId;
use crate::base::{LogicalKind, LogicalOptRule, LogicalPlan};
use crate::core::rule::rule_build_key_info::build_key_info;
use crate::core::rule_aggregation_elimination::{AggregationEliminateChecker, convert_agg_to_proj};
use crate::core::task::{AggInfo, build_final_mode_aggregation};
use crate::logicalop::{
    JoinType, LogicalAggregation, LogicalJoin, LogicalProjection, LogicalUnionAll,
};
use crate::planctx::PlanCtx;
use crate::util::ByItems;
use crate::util::logicaltrace::{TraceId, trace_id};
use crate::util::null_misc::reset_not_null_flag;
use crate::util::optimizetrace::LogicalOptimizeOp;
use tidb_types::datum::{Datum, new_int_datum};
use tidb_types::field_type::new_field_type;

/// AggregationPushDownSolver pushes down aggregation across join, projection, or union.
#[derive(Clone, Copy, Debug, Default)]
pub struct AggregationPushDownSolver;

impl AggregationPushDownSolver {
    /// isDecomposableWithJoin checks if an aggregate function is decomposable with join.
    /// e.g. count is decomposable with join, while count(distinct) is not.
    /// Currently we don't support avg and concat.
    // go: AggregationPushDownSolver.isDecomposableWithJoin L1
    fn is_decomposable_with_join(&self, fun: &AggFuncDesc) -> bool {
        if !fun.order_by_items.is_empty() {
            return false;
        }
        match fun.base.name.as_str() {
            ast::AggFuncAvg
            | ast::AggFuncGroupConcat
            | ast::AggFuncVarPop
            | ast::AggFuncJsonArrayagg
            | ast::AggFuncJsonObjectAgg
            | ast::AggFuncStddevPop
            | ast::AggFuncVarSamp
            | ast::AggFuncApproxPercentile
            | ast::AggFuncStddevSamp => false,
            ast::AggFuncMax | ast::AggFuncMin | ast::AggFuncFirstRow => true,
            ast::AggFuncSum | ast::AggFuncCount => !fun.has_distinct,
            _ => false,
        }
    }

    // go: AggregationPushDownSolver.isDecomposableWithUnion L1
    fn is_decomposable_with_union(&self, fun: &AggFuncDesc) -> bool {
        if !fun.order_by_items.is_empty() {
            return false;
        }
        match fun.base.name.as_str() {
            ast::AggFuncGroupConcat
            | ast::AggFuncVarPop
            | ast::AggFuncJsonArrayagg
            | ast::AggFuncApproxPercentile
            | ast::AggFuncJsonObjectAgg => false,
            ast::AggFuncMax | ast::AggFuncMin | ast::AggFuncFirstRow => true,
            ast::AggFuncSum
            | ast::AggFuncCount
            | ast::AggFuncAvg
            | ast::AggFuncApproxCountDistinct => true,
            _ => false,
        }
    }

    /// getAggFuncChildIdx gets which children it belongs to.
    /// 0 stands for left, 1 stands for right, -1 stands for both, 2 stands for neither (e.g. count(*), sum(1) ...).
    // go: AggregationPushDownSolver.getAggFuncChildIdx L1
    fn get_agg_func_child_idx(
        &self,
        agg_func: &AggFuncDesc,
        l_schema: &Schema,
        r_schema: &Schema,
    ) -> i32 {
        let mut from_left = false;
        let mut from_right = false;
        let cols = extract_columns_from_expressions(Vec::new(), &agg_func.base.args, None);
        for col in &cols {
            if l_schema.contains(col) {
                from_left = true;
            }
            if r_schema.contains(col) {
                from_right = true;
            }
        }
        if from_left && from_right {
            -1
        } else if from_left {
            0
        } else if from_right {
            1
        } else {
            2
        }
    }

    /// collectAggFuncs collects all aggregate functions and splits them into two parts:
    /// `left_agg_funcs` and `right_agg_funcs` whose arguments are all from left child or right
    /// child separately. If some aggregate functions have arguments with columns from both left
    /// and right children, the whole aggregation is forbidden to push down.
    ///
    /// L2: the two parts are indices into `agg.agg_funcs` (Go's slices share the
    /// `*AggFuncDesc` pointers that `decompose` later rewrites in place; D09.9 spec §4.3).
    // go: AggregationPushDownSolver.collectAggFuncs L2 (indices into agg.AggFuncs instead of shared pointers, D09.9 spec §4.3)
    fn collect_agg_funcs(
        &self,
        ctx: &PlanCtx<'_>,
        agg: &LogicalAggregation,
        join: &LogicalJoin,
    ) -> (bool, Vec<usize>, Vec<usize>) {
        let mut left_agg_funcs = Vec::new();
        let mut right_agg_funcs = Vec::new();
        let left_child = join.children()[0];
        let right_child = join.children()[1];
        let left_schema = ctx.arena.get(left_child).schema(&ctx.arena);
        let right_schema = ctx.arena.get(right_child).schema(&ctx.arena);
        for (agg_func_idx, agg_func) in agg.agg_funcs.iter().enumerate() {
            if !self.is_decomposable_with_join(agg_func) {
                return (false, Vec::new(), Vec::new());
            }
            let index = self.get_agg_func_child_idx(agg_func, left_schema, right_schema);
            match index {
                0 => {
                    if join.join_type == JoinType::RightOuterJoin
                        && !self.check_all_args_column(agg_func)
                    {
                        return (false, Vec::new(), Vec::new());
                    }
                    left_agg_funcs.push(agg_func_idx);
                }
                1 => {
                    if join.join_type == JoinType::LeftOuterJoin
                        && !self.check_all_args_column(agg_func)
                    {
                        return (false, Vec::new(), Vec::new());
                    }
                    right_agg_funcs.push(agg_func_idx);
                }
                2 => {
                    // arguments are constant
                    match join.join_type {
                        JoinType::LeftOuterJoin => left_agg_funcs.push(agg_func_idx),
                        JoinType::RightOuterJoin => right_agg_funcs.push(agg_func_idx),
                        _ => right_agg_funcs.push(agg_func_idx),
                    }
                }
                _ => return (false, Vec::new(), Vec::new()),
            }
        }
        (true, left_agg_funcs, right_agg_funcs)
    }

    /// collectGbyCols collects all columns from gby-items and join-conditions and splits them
    /// into two parts: `left_gby_cols` and `right_gby_cols`.
    // go: AggregationPushDownSolver.collectGbyCols L1 [M-PLAN]
    fn collect_gby_cols(
        &self,
        ctx: &PlanCtx<'_>,
        agg: &LogicalAggregation,
        join: &LogicalJoin,
    ) -> (Vec<Arc<Column>>, Vec<Arc<Column>>) {
        let mut left_gby_cols = Vec::new();
        let mut right_gby_cols = Vec::new();
        let left_child = join.children()[0];
        let left_schema = ctx.arena.get(left_child).schema(&ctx.arena);
        for gby_expr in &agg.group_by_items {
            let cols = extract_columns(gby_expr);
            for col in cols {
                if left_schema.contains(&col) {
                    left_gby_cols.push(col);
                } else {
                    right_gby_cols.push(col);
                }
            }
        }
        // extract equal conditions
        for eq_func in &join.equal_conditions {
            let Expr::ScalarFunction(sf) = eq_func.as_ref() else {
                panic!("LogicalJoin.equal_conditions entry must be ScalarFunction");
            };
            let args = sf.get_args();
            let Expr::Column(lcol) = args[0].as_ref() else {
                panic!("LogicalJoin.equal_conditions arg[0] must be Column");
            };
            let Expr::Column(rcol) = args[1].as_ref() else {
                panic!("LogicalJoin.equal_conditions arg[1] must be Column");
            };
            left_gby_cols = self.add_gby_col(ctx, left_gby_cols, &[Arc::new(lcol.clone())]);
            right_gby_cols = self.add_gby_col(ctx, right_gby_cols, &[Arc::new(rcol.clone())]);
        }
        for left_cond in &join.left_conditions {
            let cols = extract_columns(left_cond);
            left_gby_cols = self.add_gby_col(ctx, left_gby_cols, &cols);
        }
        for right_cond in &join.right_conditions {
            let cols = extract_columns(right_cond);
            right_gby_cols = self.add_gby_col(ctx, right_gby_cols, &cols);
        }
        for other_cond in &join.other_conditions {
            let cols = extract_columns(other_cond);
            for col in cols {
                if left_schema.contains(&col) {
                    left_gby_cols = self.add_gby_col(ctx, left_gby_cols, &[col]);
                } else {
                    right_gby_cols = self.add_gby_col(ctx, right_gby_cols, &[col]);
                }
            }
        }
        (left_gby_cols, right_gby_cols)
    }

    // go: AggregationPushDownSolver.splitAggFuncsAndGbyCols L2 (the aggregate functions are indices into agg.AggFuncs, see collectAggFuncs)
    #[allow(clippy::type_complexity)]
    fn split_agg_funcs_and_gby_cols(
        &self,
        ctx: &PlanCtx<'_>,
        agg: &LogicalAggregation,
        join: &LogicalJoin,
    ) -> (
        bool,
        Vec<usize>,
        Vec<usize>,
        Vec<Arc<Column>>,
        Vec<Arc<Column>>,
    ) {
        let (valid, left_agg_funcs, right_agg_funcs) = self.collect_agg_funcs(ctx, agg, join);
        if !valid {
            return (
                false,
                left_agg_funcs,
                right_agg_funcs,
                Vec::new(),
                Vec::new(),
            );
        }
        let (left_gby_cols, right_gby_cols) = self.collect_gby_cols(ctx, agg, join);
        (
            true,
            left_agg_funcs,
            right_agg_funcs,
            left_gby_cols,
            right_gby_cols,
        )
    }

    /// addGbyCol adds a column to gbyCols. If a group by column has existed, it will not be added repeatedly.
    // go: AggregationPushDownSolver.addGbyCol L1 [M-CTX]
    fn add_gby_col(
        &self,
        _ctx: &PlanCtx<'_>,
        mut gby_cols: Vec<Arc<Column>>,
        cols: &[Arc<Column>],
    ) -> Vec<Arc<Column>> {
        for c in cols {
            let mut duplicate = false;
            for gby_col in &gby_cols {
                if c.equal_col(gby_col) {
                    duplicate = true;
                    break;
                }
            }
            if !duplicate {
                gby_cols.push(Arc::clone(c));
            }
        }
        gby_cols
    }

    /// checkValidJoin checks if this join should be pushed across.
    // go: AggregationPushDownSolver.checkValidJoin L1
    fn check_valid_join(&self, join: &LogicalJoin) -> bool {
        join.join_type == JoinType::InnerJoin
            || join.join_type == JoinType::LeftOuterJoin
            || join.join_type == JoinType::RightOuterJoin
    }

    /// checkAllArgsColumn checks whether the args in function are dedicated columns.
    /// e.g. `count(*)` or `sum(a+1)` returns false while `count(a)` or `sum(a)` returns true.
    // go: AggregationPushDownSolver.checkAllArgsColumn L1
    fn check_all_args_column(&self, fun: &AggFuncDesc) -> bool {
        for arg in &fun.base.args {
            if !matches!(arg.as_ref(), Expr::Column(_)) {
                return false;
            }
        }
        true
    }

    /// decompose splits an aggregate function to two parts: a final mode function and a partial
    /// mode function. Currently there are no differences between partial mode and complete
    /// mode, so we can confuse them.
    ///
    /// Go rewrites `aggFunc` (the old aggregation's function) in place; the caller passes the
    /// old aggregation's function and writes it back (D09.9 spec §4.3).
    // go: AggregationPushDownSolver.decompose L1 [M-SHARE, M-FT]
    fn decompose(
        &self,
        ctx: &PlanCtx<'_>,
        agg_func: &mut AggFuncDesc,
        mut schema: Schema,
        null_generating: bool,
    ) -> (Vec<AggFuncDesc>, Schema) {
        // Result is a slice because avg should be decomposed to sum and count. Currently we don't process this case.
        let result = vec![agg_func.clone_desc()];
        for agg_func in &result {
            schema.append([Arc::new(Column {
                unique_id: ctx.vars.alloc_plan_column_id(),
                ret_type: Arc::clone(&agg_func.base.ret_tp),
                ..Column::default()
            })]);
        }
        let cols = schema.columns[schema.len() - result.len()..].to_vec();
        agg_func.base.args = Vec::with_capacity(cols.len());
        // if the partial aggregation is on the null generating side, we have to clear the NOT NULL flag
        // for the final aggregate functions' arguments
        for col in cols {
            if null_generating {
                let mut arg = (*col).clone();
                let mut new_field_type = (*arg.ret_type).clone();
                new_field_type.del_flag(NotNullFlag);
                arg.ret_type = Arc::new(new_field_type);
                agg_func.base.args.push(Arc::new(Expr::Column(arg)));
            } else {
                agg_func
                    .base
                    .args
                    .push(Arc::new(Expr::Column((*col).clone())));
            }
        }
        agg_func.mode = AggFunctionMode::FinalMode;
        (result, schema)
    }

    /// tryToPushDownAgg tries to push down an aggregate function into a join path. If all
    /// aggFuncs are first row, we won't process it temporarily. If not, We will add additional
    /// group by columns and first row functions. We make a new aggregation operator.
    /// If the pushed aggregation is grouped by unique key, it's no need to push it down.
    ///
    /// `agg_funcs` are indices into `old_agg`'s functions (see `collectAggFuncs`).
    // go: AggregationPushDownSolver.tryToPushDownAgg L2 (aggFuncs are indices into the old aggregation; getDefaultValues' blocked error propagates, D09.9 spec §4.4)
    #[allow(clippy::too_many_arguments)]
    fn try_to_push_down_agg(
        &self,
        ctx: &mut PlanCtx<'_>,
        old_agg: PlanId,
        agg_funcs: &[usize],
        gby_cols: &[Arc<Column>],
        join: PlanId,
        child_idx: usize,
        block_offset: isize,
        opt: &LogicalOptimizeOp,
    ) -> Result<PlanId, Error> {
        let (child, join_type) = {
            let j = ctx
                .arena
                .get(join)
                .as_any()
                .downcast_ref::<LogicalJoin>()
                .expect("a LogicalJoin");
            (j.children()[child_idx], j.join_type)
        };
        let (prefer_agg_type, prefer_agg_to_cop, all_first_row) = {
            let old = ctx
                .arena
                .get(old_agg)
                .as_any()
                .downcast_ref::<LogicalAggregation>()
                .expect("a LogicalAggregation");
            let funcs: Vec<AggFuncDesc> = agg_funcs
                .iter()
                .map(|&i| old.agg_funcs[i].clone())
                .collect();
            (
                old.prefer_agg_type,
                old.prefer_agg_to_cop,
                is_all_first_row(&funcs),
            )
        };
        if all_first_row {
            return Ok(child);
        }
        // If the join is multiway-join, we forbid pushing down.
        if ctx.arena.get(child).kind() == LogicalKind::Join {
            return Ok(child);
        }
        let tmp_schema = new_schema(gby_cols.to_vec());
        for key in &ctx.arena.get(child).schema(&ctx.arena).keys {
            if tmp_schema.columns_indices(key).is_some() {
                // gby item need to be covered by key.
                return Ok(child);
            }
        }
        let null_generating = (join_type == JoinType::LeftOuterJoin && child_idx == 1)
            || (join_type == JoinType::RightOuterJoin && child_idx == 0);
        let mut agg = self.make_new_agg(
            ctx,
            old_agg,
            agg_funcs,
            gby_cols,
            prefer_agg_type,
            prefer_agg_to_cop,
            block_offset,
            null_generating,
        )?;
        agg.set_children(vec![child]);
        // If agg has no group-by item, it will return a default value, which may cause some bugs.
        // So here we add a group-by item forcely.
        if agg.group_by_items.is_empty() {
            agg.group_by_items = vec![Arc::new(Expr::Constant(Constant::new(
                new_int_datum(0),
                new_field_type(mysql::TypeLong),
            )))];
        }
        if (child_idx == 0 && join_type == JoinType::RightOuterJoin)
            || (child_idx == 1 && join_type == JoinType::LeftOuterJoin)
        {
            let (default_values, exists_default_values) = self.get_default_values(ctx, &agg)?;
            ctx.arena
                .get_mut(join)
                .as_any_mut()
                .downcast_mut::<LogicalJoin>()
                .expect("a LogicalJoin")
                .default_values = default_values;
            if !exists_default_values {
                return Ok(child);
            }
        }
        let new_agg_trace = trace_id(&agg);
        let agg_id = ctx.arena.alloc(Box::new(agg));
        append_agg_push_down_across_join_trace_step(
            ctx,
            old_agg,
            new_agg_trace,
            agg_funcs,
            join,
            child_idx,
            opt,
        );
        Ok(agg_id)
    }

    /// Go swallows the error of `EvalNullValueInOuterJoin` ("treat it as no default value");
    /// a `blocked` error is returned instead (D09.9 spec §4.4).
    // go: AggregationPushDownSolver.getDefaultValues L2 (a blocked error propagates, D09.9 spec §4.4)
    fn get_default_values(
        &self,
        ctx: &PlanCtx<'_>,
        agg: &LogicalAggregation,
    ) -> Result<(Vec<Datum>, bool), Error> {
        let child_schema = ctx.arena.get(agg.children()[0]).schema(&ctx.arena);
        let mut default_values = Vec::with_capacity(agg.schema(&ctx.arena).len());
        for agg_func in &agg.agg_funcs {
            let (value, exists_default_value) =
                match agg_func.eval_null_value_in_outer_join(&*ctx.expr_ctx, child_schema) {
                    Ok(r) => r,
                    Err(e) if blocked_by(&e).is_some() => return Err(e),
                    // if err is not null, just treat it as no default value.
                    Err(_) => return Ok((Vec::new(), false)),
                };
            if !exists_default_value {
                return Ok((Vec::new(), false));
            }
            default_values.push(value);
        }
        Ok((default_values, true))
    }

    // go: AggregationPushDownSolver.checkAnyCountAndSum L1
    fn check_any_count_and_sum(&self, agg_funcs: &[&AggFuncDesc]) -> bool {
        for fun in agg_funcs {
            if fun.base.name == ast::AggFuncSum || fun.base.name == ast::AggFuncCount {
                return true;
            }
        }
        false
    }

    /// makeNewAgg builds the partial aggregation pushed to one side of the join. It decomposes
    /// the old aggregation's functions at `agg_funcs` in place (see `decompose`). The new
    /// aggregation is returned before it is put in the arena (its plan id comes from `Init`).
    // go: AggregationPushDownSolver.makeNewAgg L2 (aggFuncs are indices into the old aggregation, whose functions decompose rewrites)
    #[allow(clippy::too_many_arguments)]
    fn make_new_agg(
        &self,
        ctx: &mut PlanCtx<'_>,
        old_agg: PlanId,
        agg_funcs: &[usize],
        gby_cols: &[Arc<Column>],
        prefer_agg_type: u64,
        prefer_agg_to_cop: bool,
        block_offset: isize,
        null_generating: bool,
    ) -> Result<LogicalAggregation, Error> {
        let mut agg =
            LogicalAggregation::init(Vec::new(), column2_exprs(gby_cols), ctx, block_offset);
        agg.prefer_agg_type = prefer_agg_type;
        agg.prefer_agg_to_cop = prefer_agg_to_cop;
        let agg_len = agg_funcs.len() + gby_cols.len();
        let mut new_agg_func_descs = Vec::with_capacity(agg_len);
        let mut schema = new_schema(Vec::with_capacity(agg_len));
        for &i in agg_funcs {
            let mut agg_func = ctx
                .arena
                .downcast_ref::<LogicalAggregation>(old_agg)
                .expect("a LogicalAggregation")
                .agg_funcs[i]
                .clone();
            let (new_funcs, new_schema) =
                self.decompose(ctx, &mut agg_func, schema, null_generating);
            schema = new_schema;
            ctx.arena
                .downcast_mut::<LogicalAggregation>(old_agg)
                .expect("a LogicalAggregation")
                .agg_funcs[i] = agg_func;
            new_agg_func_descs.extend(new_funcs);
        }
        for gby_col in gby_cols {
            let first_row = new_agg_func_desc(
                &*ctx.expr_ctx,
                ast::AggFuncFirstRow,
                vec![Arc::new(Expr::Column((**gby_col).clone()))],
                false,
            )?;
            let mut new_col = (**gby_col).clone();
            new_col.ret_type = Arc::clone(&first_row.base.ret_tp);
            new_agg_func_descs.push(first_row);
            schema.append([Arc::new(new_col)]);
        }
        agg.agg_funcs = new_agg_func_descs;
        agg.sp.set_schema(Some(schema));
        // TODO: Add a Projection if any argument of aggregate funcs or group by items are scalar functions.
        // agg.buildProjectionIfNecessary()
        Ok(agg)
    }

    /// splitPartialAgg splits `agg` into the final aggregation (kept in `agg`) and the partial
    /// aggregation it returns (not yet in the arena). Its only caller is the UNION push down
    /// (`tryAggPushDownForUnion`, with the set operators, VS-SetOp-CTE).
    // go: AggregationPushDownSolver.splitPartialAgg L1 [M-PLAN]
    pub fn split_partial_agg(
        &self,
        ctx: &mut PlanCtx<'_>,
        agg_id: PlanId,
    ) -> Option<LogicalAggregation> {
        let (agg_funcs, group_by_items, schema, prefer_agg_type, prefer_agg_to_cop, offset) = {
            let agg = ctx
                .arena
                .downcast_ref::<LogicalAggregation>(agg_id)
                .expect("a LogicalAggregation");
            (
                agg.agg_funcs.clone(),
                agg.group_by_items.clone(),
                agg.schema(&ctx.arena).clone(),
                agg.prefer_agg_type,
                agg.prefer_agg_to_cop,
                agg.query_block_offset(),
            )
        };
        let (partial, final_, _) = build_final_mode_aggregation(
            ctx,
            AggInfo {
                agg_funcs,
                group_by_items,
                schema,
            },
            false,
            false,
        );
        let partial = partial?;
        {
            let agg = ctx
                .arena
                .downcast_mut::<LogicalAggregation>(agg_id)
                .expect("a LogicalAggregation");
            agg.sp.set_schema(Some(final_.schema));
            agg.agg_funcs = final_.agg_funcs;
            agg.group_by_items = final_.group_by_items;
        }

        let mut pushed_agg =
            LogicalAggregation::init(partial.agg_funcs, partial.group_by_items, ctx, offset);
        pushed_agg.prefer_agg_type = prefer_agg_type;
        pushed_agg.prefer_agg_to_cop = prefer_agg_to_cop;
        pushed_agg.sp.set_schema(Some(partial.schema));
        Some(pushed_agg)
    }

    /// pushAggCrossUnion pushes a partial aggregation down to one child of `LogicalUnionAll`.
    /// If the child's unique keys already satisfy the group-by columns, converts the pushed agg to a projection.
    // go: AggregationPushDownSolver.pushAggCrossUnion L1 [M-PLAN, M-CTX]
    fn push_agg_cross_union(
        &self,
        ctx: &mut PlanCtx<'_>,
        agg: &LogicalAggregation,
        union_schema: &Schema,
        union_child: PlanId,
    ) -> Result<PlanId, Error> {
        let child_schema = ctx.arena.get(union_child).schema(&ctx.arena).clone_schema();
        let child_col_exprs = column2_exprs(&child_schema.columns);
        let mut new_agg_funcs = Vec::with_capacity(agg.agg_funcs.len() + agg.group_by_items.len());
        for agg_func in &agg.agg_funcs {
            let mut new_agg_func = agg_func.clone_desc();
            let mut new_args = Vec::with_capacity(new_agg_func.base.args.len());
            for arg in &new_agg_func.base.args {
                new_args.push(column_substitute(
                    ctx.expr_ctx.as_ref(),
                    arg,
                    union_schema,
                    &child_col_exprs,
                ));
            }
            new_agg_func.base.args = new_args;
            new_agg_funcs.push(new_agg_func);
        }
        let mut new_gby_items = Vec::with_capacity(agg.group_by_items.len());
        let first_row_mode = agg
            .agg_funcs
            .first()
            .map_or(AggFunctionMode::Partial1Mode, |f| f.mode);
        for gby_expr in &agg.group_by_items {
            let new_expr = column_substitute(
                ctx.expr_ctx.as_ref(),
                gby_expr,
                union_schema,
                &child_col_exprs,
            );
            new_gby_items.push(new_expr);
            let mut first_row = new_agg_func_desc(
                ctx.expr_ctx.as_ref(),
                ast::AggFuncFirstRow,
                vec![Arc::clone(gby_expr)],
                false,
            )?;
            first_row.mode = first_row_mode;
            new_agg_funcs.push(first_row);
        }
        let mut new_agg =
            LogicalAggregation::init(new_agg_funcs, new_gby_items, ctx, agg.query_block_offset());
        new_agg.prefer_agg_type = agg.prefer_agg_type;
        new_agg.prefer_agg_to_cop = agg.prefer_agg_to_cop;
        let agg_schema = agg.schema(&ctx.arena).clone_schema();
        new_agg.sp.set_schema(Some(agg_schema.clone_schema()));

        let tmp_schema = new_schema(new_agg.get_group_by_cols());
        for key in &child_schema.keys {
            if tmp_schema.columns_indices(key).is_some() {
                if let Some(mut proj) = convert_agg_to_proj(ctx, &new_agg, &agg_schema)? {
                    proj.set_children(vec![union_child]);
                    return Ok(ctx.arena.alloc(Box::new(proj)));
                }
                break;
            }
        }
        new_agg.set_children(vec![union_child]);
        Ok(ctx.arena.alloc(Box::new(new_agg)))
    }

    // go: AggregationPushDownSolver.tryAggPushDownForUnion L1 [M-PLAN, M-CTX]
    fn try_agg_push_down_for_union(
        &self,
        ctx: &mut PlanCtx<'_>,
        union_id: PlanId,
        agg_id: PlanId,
        opt: &LogicalOptimizeOp,
    ) -> Result<(), Error> {
        {
            let agg = ctx
                .arena
                .downcast_ref::<LogicalAggregation>(agg_id)
                .expect("a LogicalAggregation");
            for agg_func in &agg.agg_funcs {
                if !self.is_decomposable_with_union(agg_func) {
                    return Ok(());
                }
            }
        }
        let Some(mut pushed_agg) = self.split_partial_agg(ctx, agg_id) else {
            return Ok(());
        };
        for agg_func in &mut pushed_agg.agg_funcs {
            if agg_func.mode == AggFunctionMode::CompleteMode {
                agg_func.mode = AggFunctionMode::Partial1Mode;
            } else if agg_func.mode == AggFunctionMode::FinalMode {
                agg_func.mode = AggFunctionMode::Partial2Mode;
            }
        }

        let (union_schema, union_children) = {
            let union = ctx
                .arena
                .downcast_ref::<LogicalUnionAll>(union_id)
                .expect("a LogicalUnionAll");
            (
                union.schema(&ctx.arena).clone_schema(),
                union.children().to_vec(),
            )
        };
        let mut new_children = Vec::with_capacity(union_children.len());
        for child in union_children {
            let new_child = self.push_agg_cross_union(ctx, &pushed_agg, &union_schema, child)?;
            new_children.push(new_child);
        }
        let new_union_schema = new_schema(
            ctx.arena
                .get(new_children[0])
                .schema(&ctx.arena)
                .clone_schema()
                .columns,
        );
        {
            let union = ctx
                .arena
                .downcast_mut::<LogicalUnionAll>(union_id)
                .expect("a LogicalUnionAll");
            union.sp.set_schema(Some(new_union_schema));
            union.set_children(new_children);
        }
        append_agg_push_down_across_union_trace_step(ctx, union_id, agg_id, opt);
        Ok(())
    }

    /// The join branch of `aggPushDown` (Go lines 495-559): pushes the decomposable aggregate
    /// functions to the two sides of the join, then retries the aggregation elimination.
    // go-part: AggregationPushDownSolver.aggPushDown (the join branch) L1 [M-PLAN]
    #[allow(clippy::too_many_arguments)]
    fn push_down_agg_across_join(
        &self,
        ctx: &mut PlanCtx<'_>,
        checker: &mut AggregationEliminateChecker,
        mut p: PlanId,
        join: PlanId,
        left_agg_funcs: &[usize],
        right_agg_funcs: &[usize],
        left_gby_cols: Vec<Arc<Column>>,
        right_gby_cols: Vec<Arc<Column>>,
        opt: &LogicalOptimizeOp,
        cleared_not_null_uids: &mut Vec<i64>,
    ) -> Result<PlanId, Error> {
        let agg_id = p;
        let (right_invalid, left_invalid, agg_offset) = {
            let agg = ctx
                .arena
                .downcast_ref::<LogicalAggregation>(agg_id)
                .expect("a LogicalAggregation");
            let left: Vec<&AggFuncDesc> =
                left_agg_funcs.iter().map(|&i| &agg.agg_funcs[i]).collect();
            let right: Vec<&AggFuncDesc> =
                right_agg_funcs.iter().map(|&i| &agg.agg_funcs[i]).collect();
            // If there exist count or sum functions in left join path, we can't push any
            // aggregate function into right join path.
            (
                self.check_any_count_and_sum(&left),
                self.check_any_count_and_sum(&right),
                agg.query_block_offset(),
            )
        };
        let mut r_child = if right_invalid {
            ctx.arena.get(join).children()[1]
        } else {
            self.try_to_push_down_agg(
                ctx,
                agg_id,
                right_agg_funcs,
                &right_gby_cols,
                join,
                1,
                agg_offset,
                opt,
            )?
        };
        let mut l_child = if left_invalid {
            ctx.arena.get(join).children()[0]
        } else {
            self.try_to_push_down_agg(
                ctx,
                agg_id,
                left_agg_funcs,
                &left_gby_cols,
                join,
                0,
                agg_offset,
                opt,
            )?
        };
        {
            let l_len = ctx.arena.get(l_child).schema(&ctx.arena).len();
            let mut schema = merge_schema(
                Some(ctx.arena.get(l_child).schema(&ctx.arena)),
                Some(ctx.arena.get(r_child).schema(&ctx.arena)),
            )
            .expect("both children have a schema");
            let j = ctx
                .arena
                .downcast_mut::<LogicalJoin>(join)
                .expect("a LogicalJoin");
            j.set_children(vec![l_child, r_child]);
            if j.join_type == JoinType::LeftOuterJoin {
                let len = schema.len();
                reset_not_null_flag(&mut schema, l_len, len);
            } else if j.join_type == JoinType::RightOuterJoin {
                reset_not_null_flag(&mut schema, 0, l_len);
            }
            j.sp.set_schema(Some(schema));
        }
        build_key_info(ctx, join)?;
        // count(a) -> ifnull(col#x, 0, 1) in rewriteExpr of agg function, since col#x is already the final
        // pushed-down aggregation's result, we don't need to take every row as count 1 when they don't have
        // not-null flag in a.tryToEliminateAggregation(oldAgg, opt), which is not suitable here.
        let old_check = checker.old_agg_elimination_check;
        checker.old_agg_elimination_check = true;
        let proj = checker.try_to_eliminate_aggregation(ctx, agg_id, opt, cleared_not_null_uids);
        checker.old_agg_elimination_check = old_check;
        if let Some(proj) = proj? {
            p = proj;
        }

        // Combine the aggregation elimination logic below since new agg's child key info has changed.
        // Notice that even if we eliminate new agg below if possible, the agg's schema is inherited by proj.
        // Therefore, we don't need to set the join's schema again, just build the keyInfo again.
        let before_child_cleared = cleared_not_null_uids.len();
        let mut changed = false;
        if ctx.arena.get(l_child).kind() == LogicalKind::Aggregation
            && let Some(proj) =
                checker.try_to_eliminate_aggregation(ctx, l_child, opt, cleared_not_null_uids)?
        {
            l_child = proj;
            changed = true;
        }
        if ctx.arena.get(r_child).kind() == LogicalKind::Aggregation
            && let Some(proj) =
                checker.try_to_eliminate_aggregation(ctx, r_child, opt, cleared_not_null_uids)?
        {
            r_child = proj;
            changed = true;
        }
        if changed {
            ctx.arena.get_mut(join).set_children(vec![l_child, r_child]);
            if cleared_not_null_uids.len() > before_child_cleared {
                crate::core::rule_aggregation_skew_rewrite::propagate_cleared_not_null(
                    ctx,
                    join,
                    cleared_not_null_uids,
                    before_child_cleared,
                );
                crate::core::rule_aggregation_skew_rewrite::propagate_cleared_not_null(
                    ctx,
                    p,
                    cleared_not_null_uids,
                    before_child_cleared,
                );
            }
            build_key_info(ctx, join)?;
        }
        Ok(p)
    }

    /// aggPushDown tries to push down aggregate functions.
    // go: AggregationPushDownSolver.aggPushDown L2 (stack-local AggregationEliminateChecker; the join branch is push_down_agg_across_join; union pushdown is D09.9 Part 3 / D09.5)
    pub(crate) fn agg_push_down(
        &self,
        ctx: &mut PlanCtx<'_>,
        checker: &mut AggregationEliminateChecker,
        p: PlanId,
        opt: &LogicalOptimizeOp,
    ) -> Result<PlanId, Error> {
        let mut cleared_not_null_uids = Vec::new();
        self.agg_push_down_tracked(ctx, checker, p, opt, &mut cleared_not_null_uids)
    }

    // go-part: AggregationPushDownSolver.aggPushDown
    fn agg_push_down_tracked(
        &self,
        ctx: &mut PlanCtx<'_>,
        checker: &mut AggregationEliminateChecker,
        mut p: PlanId,
        opt: &LogicalOptimizeOp,
        cleared_not_null_uids: &mut Vec<i64>,
    ) -> Result<PlanId, Error> {
        if ctx.arena.get(p).kind() == LogicalKind::Aggregation {
            if let Some(proj) =
                checker.try_to_eliminate_aggregation(ctx, p, opt, cleared_not_null_uids)?
            {
                p = proj;
            } else {
                let child = ctx.arena.get(p).children()[0];
                match ctx.arena.get(child).kind() {
                    LogicalKind::Join if ctx.vars.allow_agg_push_down => {
                        let split = {
                            let join = ctx
                                .arena
                                .get(child)
                                .as_any()
                                .downcast_ref::<LogicalJoin>()
                                .expect("a LogicalJoin");
                            let agg = ctx
                                .arena
                                .get(p)
                                .as_any()
                                .downcast_ref::<LogicalAggregation>()
                                .expect("a LogicalAggregation");
                            if self.check_valid_join(join) {
                                Some(self.split_agg_funcs_and_gby_cols(ctx, agg, join))
                            } else {
                                None
                            }
                        };
                        if let Some((
                            true,
                            left_agg_funcs,
                            right_agg_funcs,
                            left_gby_cols,
                            right_gby_cols,
                        )) = split
                        {
                            p = self.push_down_agg_across_join(
                                ctx,
                                checker,
                                p,
                                child,
                                &left_agg_funcs,
                                &right_agg_funcs,
                                left_gby_cols,
                                right_gby_cols,
                                opt,
                                cleared_not_null_uids,
                            )?;
                        }
                    }
                    LogicalKind::Projection => {
                        // Push aggregation across projection.
                        let (proj_schema, proj_exprs, proj_child, proj_trace) = {
                            let proj = ctx
                                .arena
                                .get(child)
                                .as_any()
                                .downcast_ref::<LogicalProjection>()
                                .expect("a LogicalProjection");
                            (
                                proj.schema(&ctx.arena).clone(),
                                proj.exprs.clone(),
                                proj.children()[0],
                                trace_id(proj),
                            )
                        };
                        let (agg_gby_items, agg_funcs) = {
                            let agg = ctx
                                .arena
                                .get(p)
                                .as_any()
                                .downcast_ref::<LogicalAggregation>()
                                .expect("a LogicalAggregation");
                            (agg.group_by_items.clone(), agg.agg_funcs.clone())
                        };

                        let mut no_side_effects = true;
                        let mut new_gby_items: Vec<ExprRef> =
                            Vec::with_capacity(agg_gby_items.len());
                        for gby_item in &agg_gby_items {
                            let (_, failed, group_by) = column_substitute_impl(
                                &*ctx.expr_ctx,
                                gby_item,
                                &proj_schema,
                                &proj_exprs,
                                true,
                            );
                            if failed {
                                no_side_effects = false;
                                break;
                            }
                            new_gby_items.push(group_by);
                            if exprs_has_side_effects(&new_gby_items) {
                                no_side_effects = false;
                                break;
                            }
                        }

                        let mut old_agg_funcs_args: Vec<Vec<ExprRef>> =
                            Vec::with_capacity(agg_funcs.len());
                        let mut new_agg_funcs_args: Vec<Vec<ExprRef>> =
                            Vec::with_capacity(agg_funcs.len());
                        let mut old_agg_order_items: Vec<Vec<ByItems>> =
                            Vec::with_capacity(agg_funcs.len());
                        let mut new_agg_order_items: Vec<Vec<ByItems>> =
                            Vec::with_capacity(agg_funcs.len());

                        if no_side_effects {
                            for agg_func in &agg_funcs {
                                old_agg_funcs_args.push(agg_func.base.args.clone());
                                let mut new_args = Vec::with_capacity(agg_func.base.args.len());
                                for arg in &agg_func.base.args {
                                    let (_, failed, new_arg) = column_substitute_impl(
                                        &*ctx.expr_ctx,
                                        arg,
                                        &proj_schema,
                                        &proj_exprs,
                                        true,
                                    );
                                    if failed {
                                        no_side_effects = false;
                                        break;
                                    }
                                    new_args.push(new_arg);
                                }
                                if !no_side_effects || exprs_has_side_effects(&new_args) {
                                    no_side_effects = false;
                                    break;
                                }
                                new_agg_funcs_args.push(new_args);
                                // For orderByItems, treat it like agg func's args.
                                if !agg_func.order_by_items.is_empty() {
                                    old_agg_order_items.push(agg_func.order_by_items.clone());
                                    let mut new_order_by_exprs =
                                        Vec::with_capacity(agg_func.order_by_items.len());
                                    for oby in &agg_func.order_by_items {
                                        let (_, failed, by_item) = column_substitute_impl(
                                            &*ctx.expr_ctx,
                                            &oby.expr,
                                            &proj_schema,
                                            &proj_exprs,
                                            true,
                                        );
                                        if failed {
                                            no_side_effects = false;
                                            break;
                                        }
                                        new_order_by_exprs.push(by_item);
                                    }
                                    if !no_side_effects
                                        || exprs_has_side_effects(&new_order_by_exprs)
                                    {
                                        no_side_effects = false;
                                        break;
                                    }
                                    let one_agg_order_by_items = new_order_by_exprs
                                        .into_iter()
                                        .enumerate()
                                        .map(|(i, expr)| ByItems {
                                            expr,
                                            desc: agg_func.order_by_items[i].desc,
                                        })
                                        .collect();
                                    new_agg_order_items.push(one_agg_order_by_items);
                                } else {
                                    // occupy the pos for convenience of subscript index
                                    old_agg_order_items.push(Vec::new());
                                    new_agg_order_items.push(Vec::new());
                                }
                            }
                        }

                        {
                            let ectx = ctx.eval_ctx();
                            for (i, funcs_args) in old_agg_funcs_args.iter().enumerate() {
                                if !no_side_effects {
                                    break;
                                }
                                for j in 0..funcs_args.len() {
                                    if old_agg_funcs_args[i][j].get_type(&*ectx).eval_type()
                                        != new_agg_funcs_args[i][j].get_type(&*ectx).eval_type()
                                    {
                                        no_side_effects = false;
                                        break;
                                    }
                                }
                                for j in 0..new_agg_order_items[i].len() {
                                    // substitution happened, check the eval type compatibility.
                                    if old_agg_order_items[i][j].expr.get_type(&*ectx).eval_type()
                                        != new_agg_order_items[i][j]
                                            .expr
                                            .get_type(&*ectx)
                                            .eval_type()
                                    {
                                        no_side_effects = false;
                                        break;
                                    }
                                }
                            }
                        }

                        if no_side_effects {
                            {
                                let agg = ctx
                                    .arena
                                    .get_mut(p)
                                    .as_any_mut()
                                    .downcast_mut::<LogicalAggregation>()
                                    .expect("a LogicalAggregation");
                                agg.group_by_items = new_gby_items;
                                for (i, agg_func) in agg.agg_funcs.iter_mut().enumerate() {
                                    agg_func.base.args = std::mem::take(&mut new_agg_funcs_args[i]);
                                    agg_func.order_by_items =
                                        std::mem::take(&mut new_agg_order_items[i]);
                                }
                                agg.set_children(vec![proj_child]);
                            }
                            let agg = ctx
                                .arena
                                .get(p)
                                .as_any()
                                .downcast_ref::<LogicalAggregation>()
                                .expect("a LogicalAggregation");
                            append_agg_push_down_across_proj_trace_step(ctx, agg, proj_trace, opt);
                        }
                    }
                    _ => {}
                }
                // After merging any underlying Projection into Agg, check whether the child is now a LogicalUnionAll.
                let cur_child = ctx.arena.get(p).children()[0];
                if ctx.arena.get(cur_child).kind() == LogicalKind::UnionAll
                    && ctx.vars.allow_agg_push_down
                {
                    self.try_agg_push_down_for_union(ctx, cur_child, p, opt)?;
                }
            }
        }
        let before_cleared = cleared_not_null_uids.len();
        let children = ctx.arena.get(p).children().to_vec();
        let mut new_children = Vec::with_capacity(children.len());
        for child in children {
            new_children.push(self.agg_push_down_tracked(
                ctx,
                checker,
                child,
                opt,
                cleared_not_null_uids,
            )?);
        }
        ctx.arena.get_mut(p).set_children(new_children);
        if cleared_not_null_uids.len() > before_cleared {
            crate::core::rule_aggregation_skew_rewrite::propagate_cleared_not_null(
                ctx,
                p,
                cleared_not_null_uids,
                before_cleared,
            );
        }
        Ok(p)
    }
}

// go: appendAggPushDownAcrossUnionTraceStep L1 [M-CTX]
fn append_agg_push_down_across_union_trace_step(
    ctx: &PlanCtx<'_>,
    union_id: PlanId,
    agg_id: PlanId,
    opt: &LogicalOptimizeOp,
) {
    let agg = ctx
        .arena
        .downcast_ref::<LogicalAggregation>(agg_id)
        .expect("a LogicalAggregation");
    let union = ctx
        .arena
        .downcast_ref::<LogicalUnionAll>(union_id)
        .expect("a LogicalUnionAll");
    let eval_ctx = ctx.eval_ctx();
    let reason = || {
        let mut buffer = format!("{}_{} functions[", agg.tp(), agg.id());
        for (i, agg_func) in agg.agg_funcs.iter().enumerate() {
            if i > 0 {
                buffer.push(',');
            }
            let s = agg_func.string_with_ctx(&*eval_ctx, RedactLogDisable);
            buffer.push_str(&String::from_utf8_lossy(&s));
        }
        buffer.push_str(&format!(
            "] are decomposable with {}_{}",
            union.tp(),
            union.id()
        ));
        buffer
    };
    let action = || {
        let mut buffer = format!(
            "{}_{} pushed down, and {}_{}'s children changed into[",
            agg.tp(),
            agg.id(),
            union.tp(),
            union.id()
        );
        for (i, &child_id) in union.children().iter().enumerate() {
            if i > 0 {
                buffer.push(',');
            }
            let ch = ctx.arena.get(child_id);
            buffer.push_str(&format!("{}_{}", ch.tp(), ch.id()));
        }
        buffer.push(']');
        buffer
    };
    opt.append_step_to_current(union.id() as isize, union.tp(), reason, action);
}

// go: appendAggPushDownAcrossJoinTraceStep L1 [M-CTX]
fn append_agg_push_down_across_join_trace_step(
    ctx: &PlanCtx<'_>,
    old_agg: PlanId,
    new_agg: TraceId,
    agg_funcs: &[usize],
    join: PlanId,
    child_idx: usize,
    opt: &LogicalOptimizeOp,
) {
    let old = ctx
        .arena
        .downcast_ref::<LogicalAggregation>(old_agg)
        .expect("a LogicalAggregation");
    let old_trace = trace_id(old);
    let join_trace = trace_id(ctx.arena.get(join));
    let eval_ctx = ctx.eval_ctx();
    let reason = || {
        let mut buffer = format!("{}_{}'s functions[", old_trace.0, old_trace.1);
        for (i, &agg_func) in agg_funcs.iter().enumerate() {
            if i > 0 {
                buffer.push(',');
            }
            let s = old.agg_funcs[agg_func].string_with_ctx(&*eval_ctx, RedactLogDisable);
            buffer.push_str(&String::from_utf8_lossy(&s));
        }
        buffer.push_str("] are decomposable with join");
        buffer
    };
    let action = || {
        let mut buffer = format!(
            "{}_{} pushed down across {}_{}, ",
            old_trace.0, old_trace.1, join_trace.0, join_trace.1
        );
        let side = if child_idx == 0 { "left" } else { "right" };
        buffer.push_str(&format!(
            "and {}_{} {} path becomes {}_{}",
            join_trace.0, join_trace.1, side, new_agg.0, new_agg.1
        ));
        buffer
    };
    opt.append_step_to_current(join_trace.1 as isize, join_trace.0, reason, action);
}

// go: appendAggPushDownAcrossProjTraceStep L1
fn append_agg_push_down_across_proj_trace_step(
    ctx: &PlanCtx<'_>,
    agg: &LogicalAggregation,
    proj: TraceId,
    opt: &LogicalOptimizeOp,
) {
    let agg_trace = trace_id(agg);
    let eval_ctx = ctx.eval_ctx();
    let action = || {
        let mut buffer = format!(
            "{}_{} is eliminated, and {}_{}'s functions changed into[",
            proj.0, proj.1, agg_trace.0, agg_trace.1
        );
        for (i, agg_func) in agg.agg_funcs.iter().enumerate() {
            if i > 0 {
                buffer.push(',');
            }
            let s = agg_func.string_with_ctx(&*eval_ctx, RedactLogDisable);
            buffer.push_str(&String::from_utf8_lossy(&s));
        }
        buffer.push(']');
        buffer
    };
    let reason = || {
        format!(
            "{}_{} is directly below an {}_{} and has no side effects",
            proj.0, proj.1, agg_trace.0, agg_trace.1
        )
    };
    opt.append_step_to_current(agg_trace.1 as isize, agg_trace.0, reason, action);
}

impl LogicalOptRule for AggregationPushDownSolver {
    /// Optimize implements the base.LogicalOptRule.<0th> interface.
    // go: AggregationPushDownSolver.Optimize L1 [M-PLAN, M-CTX]
    fn optimize(
        &self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        opt: &LogicalOptimizeOp,
    ) -> Result<(PlanId, bool), Error> {
        let plan_changed = false;
        let mut checker = AggregationEliminateChecker::new();
        let new_logical_plan = self.agg_push_down(ctx, &mut checker, p, opt)?;
        Ok((new_logical_plan, plan_changed))
    }

    /// Name implements the base.LogicalOptRule.<1st> interface.
    // go: AggregationPushDownSolver.Name L1
    fn name(&self) -> &'static str {
        "aggregation_push_down"
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use tidb_base::mysql::{self, NotNullFlag, PriKeyFlag};
    use tidb_expression::aggregation::{AggFuncDesc, BaseFuncDesc};
    use tidb_expression::{Column, Expr, new_schema};
    use tidb_model::{ColumnInfo, StatePublic, TableInfo};
    use tidb_parser::ast::funcs as ast;
    use tidb_parser::model::CIStr;
    use tidb_sessionctx::exprstatic as es;
    use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
    use tidb_types::field_type::new_field_type;

    use crate::logicalop::{DataSource, JoinType, LogicalJoin};
    use crate::util::optimizetrace::default_logical_optimize_option;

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

    fn make_keyed_agg(ctx: &mut PlanCtx<'_>) -> PlanId {
        let mut pk_ft = new_field_type(mysql::TypeLong);
        pk_ft.set_flag(NotNullFlag | PriKeyFlag);
        let col_a = Arc::new(Column {
            unique_id: 1,
            id: 1,
            ret_type: Arc::new(pk_ft.clone()),
            orig_name: "test.t.a".to_owned(),
            ..Column::default()
        });
        let tbl = Arc::new(TableInfo {
            id: 100,
            name: CIStr::new("t"),
            pk_is_handle: true,
            columns: Some(vec![Arc::new(ColumnInfo {
                id: 1,
                name: CIStr::new("a"),
                offset: 0,
                field_type: pk_ft.clone(),
                state: StatePublic,
                ..ColumnInfo::default()
            })]),
            state: StatePublic,
            ..TableInfo::default()
        });
        let mut ds_schema = new_schema(vec![Arc::clone(&col_a)]);
        ds_schema.keys.push(vec![Arc::clone(&col_a)]);
        let ds = DataSource::init(
            ctx,
            Arc::clone(&tbl),
            CIStr::new("test"),
            tbl.columns.clone().unwrap(),
            ds_schema,
            0,
        );
        let ds_id = ctx.arena.alloc(Box::new(ds));

        let min_desc = AggFuncDesc::from_base(
            BaseFuncDesc::from_parts(
                ast::AggFuncMin.to_owned(),
                vec![Expr::Column((*col_a).clone()).into_ref()],
                Some(Arc::new(pk_ft)),
            ),
            false,
        );
        let mut agg = LogicalAggregation::init(
            vec![min_desc],
            vec![Expr::Column((*col_a).clone()).into_ref()],
            ctx,
            0,
        );
        agg.sp.set_schema(Some(new_schema(vec![col_a])));
        agg.set_children(vec![ds_id]);
        ctx.arena.alloc(Box::new(agg))
    }

    #[test]
    fn interleaved_checker_state_does_not_leak_between_optimize_calls() {
        // D09.9 spec §4.3 item 2 & §7.3: per-call AggregationEliminateChecker on the same
        // rule singleton does not leak `old_agg_elimination_check` across calls.
        static SOLVER: AggregationPushDownSolver = AggregationPushDownSolver;
        let opt = default_logical_optimize_option();

        let mut vars1 = SessionVars::new(Box::new(DummyAcc));
        let mut ctx1 = PlanCtx::new(&mut vars1, es::new_expr_context(vec![]));
        let agg1 = make_keyed_agg(&mut ctx1);

        let mut vars2 = SessionVars::new(Box::new(DummyAcc));
        let mut ctx2 = PlanCtx::new(&mut vars2, es::new_expr_context(vec![]));
        let agg2 = make_keyed_agg(&mut ctx2);

        let mut checker_true = AggregationEliminateChecker {
            old_agg_elimination_check: true,
        };
        // Attach a LeftOuterJoin child whose right (nullable) column is referenced by the agg so
        // `old_agg_elimination_check = true` blocks elimination via CheckCanConvertAggToProj.
        let col_l = Arc::new(Column {
            unique_id: 11,
            id: 1,
            ret_type: Arc::new({
                let mut ft = new_field_type(mysql::TypeLong);
                ft.set_flag(NotNullFlag | PriKeyFlag);
                ft
            }),
            orig_name: "test.t1.a".to_owned(),
            ..Column::default()
        });
        let col_r = Arc::new(Column {
            unique_id: 12,
            id: 2,
            ret_type: Arc::new(new_field_type(mysql::TypeLong)),
            orig_name: "test.t2.b".to_owned(),
            ..Column::default()
        });
        let tbl_l = Arc::new(TableInfo {
            id: 101,
            name: CIStr::new("t1"),
            columns: Some(vec![Arc::new(ColumnInfo {
                id: 1,
                name: CIStr::new("a"),
                offset: 0,
                field_type: new_field_type(mysql::TypeLong),
                state: StatePublic,
                ..ColumnInfo::default()
            })]),
            state: StatePublic,
            ..TableInfo::default()
        });
        let tbl_r = Arc::new(TableInfo {
            id: 102,
            name: CIStr::new("t2"),
            columns: Some(vec![Arc::new(ColumnInfo {
                id: 2,
                name: CIStr::new("b"),
                offset: 0,
                field_type: new_field_type(mysql::TypeLong),
                state: StatePublic,
                ..ColumnInfo::default()
            })]),
            state: StatePublic,
            ..TableInfo::default()
        });
        let ds_l = ctx1.arena.alloc(Box::new(DataSource::init(
            &ctx1,
            Arc::clone(&tbl_l),
            CIStr::new("test"),
            tbl_l.columns.clone().unwrap(),
            new_schema(vec![Arc::clone(&col_l)]),
            0,
        )));
        let ds_r = ctx1.arena.alloc(Box::new(DataSource::init(
            &ctx1,
            Arc::clone(&tbl_r),
            CIStr::new("test"),
            tbl_r.columns.clone().unwrap(),
            new_schema(vec![Arc::clone(&col_r)]),
            0,
        )));
        let mut join_schema = new_schema(vec![Arc::clone(&col_l), Arc::clone(&col_r)]);
        join_schema.keys.push(vec![Arc::clone(&col_l)]);
        let mut loj = LogicalJoin::init(&mut ctx1, 0);
        loj.join_type = JoinType::LeftOuterJoin;
        loj.sp.set_schema(Some(join_schema));
        loj.set_children(vec![ds_l, ds_r]);
        let loj_id = ctx1.arena.alloc(Box::new(loj));
        let min_r = AggFuncDesc::from_base(
            BaseFuncDesc::from_parts(
                ast::AggFuncMin.to_owned(),
                vec![Expr::Column((*col_r).clone()).into_ref()],
                Some(Arc::new(new_field_type(mysql::TypeLong))),
            ),
            false,
        );
        let mut agg_loj = LogicalAggregation::init(
            vec![min_r],
            vec![Expr::Column((*col_l).clone()).into_ref()],
            &mut ctx1,
            0,
        );
        agg_loj.sp.set_schema(Some(new_schema(vec![col_r])));
        agg_loj.set_children(vec![loj_id]);
        let agg_loj_id = ctx1.arena.alloc(Box::new(agg_loj));

        let out1 = SOLVER
            .agg_push_down(&mut ctx1, &mut checker_true, agg_loj_id, &opt)
            .expect("old_agg_elimination_check=true over LeftOuterJoin nullable col leaves agg unchanged");
        assert_eq!(out1, agg_loj_id);
        assert_eq!(ctx1.arena.get(out1).kind(), LogicalKind::Aggregation);
        // Non-join child with old_agg_elimination_check=true still eliminates cleanly.
        let out1_non_join = SOLVER
            .agg_push_down(&mut ctx1, &mut checker_true, agg1, &opt)
            .expect("non-join child passes CheckCanConvertAggToProj");
        assert_eq!(
            ctx1.arena.get(out1_non_join).kind(),
            LogicalKind::Projection
        );

        // Interleaved Optimize on the exact same singleton starts with a fresh checker (false).
        let (out2, changed) = SOLVER
            .optimize(&mut ctx2, agg2, &opt)
            .expect("fresh Optimize must not observe old_agg_elimination_check=true");
        assert!(!changed);
        assert_eq!(ctx2.arena.get(out2).kind(), LogicalKind::Projection);
    }

    #[test]
    fn agg_push_down_join_branch_respects_allow_agg_push_down_and_eligibility() {
        use tidb_expression::constant::new_one;
        use tidb_expression::scalar_function::new_function;

        let build_join_agg = |ctx: &mut PlanCtx<'_>,
                              join_type: JoinType,
                              agg_desc: AggFuncDesc,
                              gby: Vec<ExprRef>| {
            let col_a = Arc::new(Column {
                unique_id: 1,
                id: 1,
                ret_type: Arc::new(new_field_type(mysql::TypeLong)),
                orig_name: "test.t1.a".to_owned(),
                ..Column::default()
            });
            let col_b = Arc::new(Column {
                unique_id: 2,
                id: 1,
                ret_type: Arc::new(new_field_type(mysql::TypeLong)),
                orig_name: "test.t2.b".to_owned(),
                ..Column::default()
            });
            let tbl1 = Arc::new(TableInfo {
                id: 100,
                name: CIStr::new("t1"),
                columns: Some(vec![Arc::new(ColumnInfo {
                    id: 1,
                    name: CIStr::new("a"),
                    offset: 0,
                    field_type: new_field_type(mysql::TypeLong),
                    state: StatePublic,
                    ..ColumnInfo::default()
                })]),
                state: StatePublic,
                ..TableInfo::default()
            });
            let tbl2 = Arc::new(TableInfo {
                id: 101,
                name: CIStr::new("t2"),
                columns: Some(vec![Arc::new(ColumnInfo {
                    id: 1,
                    name: CIStr::new("b"),
                    offset: 0,
                    field_type: new_field_type(mysql::TypeLong),
                    state: StatePublic,
                    ..ColumnInfo::default()
                })]),
                state: StatePublic,
                ..TableInfo::default()
            });
            let ds1 = ctx.arena.alloc(Box::new(DataSource::init(
                ctx,
                Arc::clone(&tbl1),
                CIStr::new("test"),
                tbl1.columns.clone().unwrap(),
                new_schema(vec![Arc::clone(&col_a)]),
                0,
            )));
            let ds2 = ctx.arena.alloc(Box::new(DataSource::init(
                ctx,
                Arc::clone(&tbl2),
                CIStr::new("test"),
                tbl2.columns.clone().unwrap(),
                new_schema(vec![Arc::clone(&col_b)]),
                0,
            )));
            let mut join = LogicalJoin::init(ctx, 0);
            join.join_type = join_type;
            join.sp
                .set_schema(Some(new_schema(vec![Arc::clone(&col_a), col_b])));
            join.set_children(vec![ds1, ds2]);
            let join_id = ctx.arena.alloc(Box::new(join));

            let mut agg = LogicalAggregation::init(vec![agg_desc], gby, ctx, 0);
            agg.sp.set_schema(Some(new_schema(vec![col_a])));
            agg.set_children(vec![join_id]);
            ctx.arena.alloc(Box::new(agg))
        };

        let col_a = Column {
            unique_id: 1,
            id: 1,
            ret_type: Arc::new(new_field_type(mysql::TypeLong)),
            orig_name: "test.t1.a".to_owned(),
            ..Column::default()
        };
        let col_b = Column {
            unique_id: 2,
            id: 1,
            ret_type: Arc::new(new_field_type(mysql::TypeLong)),
            orig_name: "test.t2.b".to_owned(),
            ..Column::default()
        };
        let opt = default_logical_optimize_option();

        // 1. Eligible InnerJoin + SUM(a): unchanged when allow_agg_push_down=false, pushed to
        //    the left side of the join when allow_agg_push_down=true.
        {
            let mut vars = SessionVars::new(Box::new(DummyAcc));
            let mut ctx = PlanCtx::new(&mut vars, es::new_expr_context(vec![]));
            let sum_a = AggFuncDesc::from_base(
                BaseFuncDesc::from_parts(
                    ast::AggFuncSum.to_owned(),
                    vec![Expr::Column(col_a.clone()).into_ref()],
                    Some(Arc::new(new_field_type(mysql::TypeNewDecimal))),
                ),
                false,
            );
            let agg_id = build_join_agg(&mut ctx, JoinType::InnerJoin, sum_a, Vec::new());

            ctx.vars.allow_agg_push_down = false;
            let (out, _) = AggregationPushDownSolver
                .optimize(&mut ctx, agg_id, &opt)
                .expect("default allow_agg_push_down=false leaves the join alone");
            assert_eq!(out, agg_id);

            ctx.vars.allow_agg_push_down = true;
            let (out, _) = AggregationPushDownSolver
                .optimize(&mut ctx, agg_id, &opt)
                .expect("eligible InnerJoin + SUM(a) is pushed down");
            assert_eq!(out, agg_id);
            let join_id = ctx.arena.get(agg_id).children()[0];
            let join = ctx.arena.downcast_ref::<LogicalJoin>(join_id).unwrap();
            // SUM(a) is on the left: nothing may be pushed to the right side.
            assert_eq!(
                ctx.arena.get(join.children()[1]).kind(),
                LogicalKind::DataSource
            );
            let pushed = ctx
                .arena
                .downcast_ref::<LogicalAggregation>(join.children()[0])
                .expect("the partial aggregation on the left side");
            assert_eq!(pushed.agg_funcs.len(), 1);
            assert_eq!(pushed.agg_funcs[0].base.name, ast::AggFuncSum);
            // No group-by column: Go adds the constant group-by item `0`.
            assert_eq!(pushed.group_by_items.len(), 1);
            assert!(matches!(&*pushed.group_by_items[0], Expr::Constant(_)));
            // decompose rewrote the old aggregation's function: final mode over the new column.
            let pushed_col = Arc::clone(&pushed.schema(&ctx.arena).columns[0]);
            let old = ctx
                .arena
                .downcast_ref::<LogicalAggregation>(agg_id)
                .unwrap();
            assert_eq!(old.agg_funcs[0].mode, AggFunctionMode::FinalMode);
            assert_eq!(
                old.agg_funcs[0].base.args[0].as_column().unwrap().unique_id,
                pushed_col.unique_id
            );
        }

        // 2. Non-valid joins (SemiJoin, AntiSemiJoin) must leave the plan unchanged even when
        //    allow_agg_push_down=true.
        for jt in [
            JoinType::SemiJoin,
            JoinType::AntiSemiJoin,
            JoinType::LeftOuterSemiJoin,
            JoinType::AntiLeftOuterSemiJoin,
        ] {
            let mut vars = SessionVars::new(Box::new(DummyAcc));
            vars.allow_agg_push_down = true;
            let mut ctx = PlanCtx::new(&mut vars, es::new_expr_context(vec![]));
            let sum_a = AggFuncDesc::from_base(
                BaseFuncDesc::from_parts(
                    ast::AggFuncSum.to_owned(),
                    vec![Expr::Column(col_a.clone()).into_ref()],
                    Some(Arc::new(new_field_type(mysql::TypeNewDecimal))),
                ),
                false,
            );
            let agg_id = build_join_agg(&mut ctx, jt, sum_a, Vec::new());
            let (out, _) = AggregationPushDownSolver
                .optimize(&mut ctx, agg_id, &opt)
                .expect("Semi/AntiSemi join leaves the plan unchanged");
            assert_eq!(out, agg_id);
        }

        // 3. Non-decomposable aggregates (AVG, GROUP_CONCAT, SUM(DISTINCT)) must leave the plan
        //    unchanged even when allow_agg_push_down=true on an InnerJoin.
        for (name, distinct) in [
            (ast::AggFuncAvg, false),
            (ast::AggFuncGroupConcat, false),
            (ast::AggFuncSum, true),
            (ast::AggFuncCount, true),
        ] {
            let mut vars = SessionVars::new(Box::new(DummyAcc));
            vars.allow_agg_push_down = true;
            let mut ctx = PlanCtx::new(&mut vars, es::new_expr_context(vec![]));
            let desc = AggFuncDesc::from_base(
                BaseFuncDesc::from_parts(
                    name.to_owned(),
                    vec![Expr::Column(col_a.clone()).into_ref()],
                    Some(Arc::new(new_field_type(mysql::TypeNewDecimal))),
                ),
                distinct,
            );
            let agg_id = build_join_agg(&mut ctx, JoinType::InnerJoin, desc, Vec::new());
            let (out, _) = AggregationPushDownSolver
                .optimize(&mut ctx, agg_id, &opt)
                .expect("non-decomposable agg leaves the plan unchanged");
            assert_eq!(out, agg_id);
        }

        // 4. Cross-input aggregate argument SUM(a + b) returns child_idx = -1 -> unchanged.
        {
            let mut vars = SessionVars::new(Box::new(DummyAcc));
            vars.allow_agg_push_down = true;
            let mut ctx = PlanCtx::new(&mut vars, es::new_expr_context(vec![]));
            let add_ab = new_function(
                &*ctx.expr_ctx,
                ast::Plus,
                new_field_type(mysql::TypeLonglong),
                vec![
                    Expr::Column(col_a.clone()).into_ref(),
                    Expr::Column(col_b.clone()).into_ref(),
                ],
            )
            .unwrap();
            let desc = AggFuncDesc::from_base(
                BaseFuncDesc::from_parts(
                    ast::AggFuncSum.to_owned(),
                    vec![add_ab],
                    Some(Arc::new(new_field_type(mysql::TypeNewDecimal))),
                ),
                false,
            );
            let agg_id = build_join_agg(&mut ctx, JoinType::InnerJoin, desc, Vec::new());
            let (out, _) = AggregationPushDownSolver
                .optimize(&mut ctx, agg_id, &opt)
                .expect("cross-input agg arg leaves the plan unchanged");
            assert_eq!(out, agg_id);
        }

        // 5. LeftOuterJoin with non-column arg on right child SUM(b + 1) -> checkAllArgsColumn
        //    returns false -> unchanged.
        {
            let mut vars = SessionVars::new(Box::new(DummyAcc));
            vars.allow_agg_push_down = true;
            let mut ctx = PlanCtx::new(&mut vars, es::new_expr_context(vec![]));
            let add_b1 = new_function(
                &*ctx.expr_ctx,
                ast::Plus,
                new_field_type(mysql::TypeLonglong),
                vec![
                    Expr::Column(col_b.clone()).into_ref(),
                    Expr::Constant(new_one()).into_ref(),
                ],
            )
            .unwrap();
            let desc = AggFuncDesc::from_base(
                BaseFuncDesc::from_parts(
                    ast::AggFuncSum.to_owned(),
                    vec![add_b1],
                    Some(Arc::new(new_field_type(mysql::TypeNewDecimal))),
                ),
                false,
            );
            let agg_id = build_join_agg(&mut ctx, JoinType::LeftOuterJoin, desc, Vec::new());
            let (out, _) = AggregationPushDownSolver
                .optimize(&mut ctx, agg_id, &opt)
                .expect("LeftOuterJoin non-column right arg leaves the plan unchanged");
            assert_eq!(out, agg_id);
        }

        // 6. split_agg_funcs_and_gby_cols extracts and deduplicates equal/left/right/other join
        //    condition columns cleanly.
        {
            let mut vars = SessionVars::new(Box::new(DummyAcc));
            let mut ctx = PlanCtx::new(&mut vars, es::new_expr_context(vec![]));
            let eq_ab = new_function(
                &*ctx.expr_ctx,
                ast::EQ,
                new_field_type(mysql::TypeTiny),
                vec![
                    Expr::Column(col_a.clone()).into_ref(),
                    Expr::Column(col_b.clone()).into_ref(),
                ],
            )
            .unwrap();
            let left_cond = new_function(
                &*ctx.expr_ctx,
                ast::GT,
                new_field_type(mysql::TypeTiny),
                vec![
                    Expr::Column(col_a.clone()).into_ref(),
                    Expr::Constant(new_one()).into_ref(),
                ],
            )
            .unwrap();
            let right_cond = new_function(
                &*ctx.expr_ctx,
                ast::GT,
                new_field_type(mysql::TypeTiny),
                vec![
                    Expr::Column(col_b.clone()).into_ref(),
                    Expr::Constant(new_one()).into_ref(),
                ],
            )
            .unwrap();
            let other_cond = new_function(
                &*ctx.expr_ctx,
                ast::NE,
                new_field_type(mysql::TypeTiny),
                vec![
                    Expr::Column(col_a.clone()).into_ref(),
                    Expr::Column(col_b.clone()).into_ref(),
                ],
            )
            .unwrap();
            let sum_a = AggFuncDesc::from_base(
                BaseFuncDesc::from_parts(
                    ast::AggFuncSum.to_owned(),
                    vec![Expr::Column(col_a.clone()).into_ref()],
                    Some(Arc::new(new_field_type(mysql::TypeNewDecimal))),
                ),
                false,
            );
            let agg_id = build_join_agg(
                &mut ctx,
                JoinType::InnerJoin,
                sum_a,
                vec![Expr::Column(col_a.clone()).into_ref()],
            );
            let join_id = ctx.arena.get(agg_id).children()[0];
            {
                let join = ctx
                    .arena
                    .get_mut(join_id)
                    .as_any_mut()
                    .downcast_mut::<LogicalJoin>()
                    .unwrap();
                join.equal_conditions.push(eq_ab);
                join.left_conditions.push(left_cond);
                join.right_conditions.push(right_cond);
                join.other_conditions.push(other_cond);
            }
            let agg = ctx
                .arena
                .get(agg_id)
                .as_any()
                .downcast_ref::<LogicalAggregation>()
                .unwrap();
            let join = ctx
                .arena
                .get(join_id)
                .as_any()
                .downcast_ref::<LogicalJoin>()
                .unwrap();
            let (valid, left_aggs, right_aggs, left_gby, right_gby) =
                AggregationPushDownSolver.split_agg_funcs_and_gby_cols(&ctx, agg, join);
            assert!(valid);
            assert_eq!(left_aggs.len(), 1);
            assert!(right_aggs.is_empty());
            assert_eq!(left_gby.len(), 1);
            assert_eq!(left_gby[0].unique_id, 1);
            assert_eq!(right_gby.len(), 1);
            assert_eq!(right_gby[0].unique_id, 2);
        }
    }
}
