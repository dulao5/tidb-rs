//! go-file: pkg/planner/core/rule_aggregation_push_down.go
//!
//! `AggregationPushDownSolver` (block D09.9, Part 1): tries aggregation elimination first, then
//! merges a directly underlying `LogicalProjection` into the `LogicalAggregation` when there are
//! no side effects and `EvalType` stays compatible.
//!
//! - `oldAggEliminationCheck` is held on a stack-local [`AggregationEliminateChecker`] per
//!   `Optimize` call instead of on the global rule singleton (D09.9 spec §4.3 item 2, §8 item 1;
//!   upstream data race tracked as issue #346).
//! - Join-pushdown eligibility (`checkValidJoin`, `splitAggFuncsAndGbyCols` and its pure helpers)
//!   runs directly; only eligible join pushdowns return `blocked-by:D09.3` (D09.9 Part 2).
//! - `LogicalUnionAll` and `LogicalPartitionUnionAll` do not exist in `LogicalKind` yet (D09.5)
//!   and belong to D09.9 Part 3.

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_base::errors::RedactLogDisable;
use tidb_expression::aggregation::AggFuncDesc;
use tidb_expression::util::{
    column_substitute_impl, exprs_has_side_effects, extract_columns,
    extract_columns_from_expressions,
};
use tidb_expression::{Column, Expr, ExprRef, Schema};
use tidb_parser::ast::funcs as ast;

use crate::arena::PlanId;
use crate::base::{LogicalKind, LogicalOptRule, LogicalPlan};
use crate::core::rule_aggregation_elimination::AggregationEliminateChecker;
use crate::logicalop::{JoinType, LogicalAggregation, LogicalJoin, LogicalProjection};
use crate::planctx::PlanCtx;
use crate::util::ByItems;
use crate::util::logicaltrace::{TraceId, trace_id};
use crate::util::optimizetrace::LogicalOptimizeOp;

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
    // go: AggregationPushDownSolver.collectAggFuncs L1 [M-PLAN]
    fn collect_agg_funcs<'a>(
        &self,
        ctx: &PlanCtx<'_>,
        agg: &'a LogicalAggregation,
        join: &LogicalJoin,
    ) -> (bool, Vec<&'a AggFuncDesc>, Vec<&'a AggFuncDesc>) {
        let mut left_agg_funcs = Vec::new();
        let mut right_agg_funcs = Vec::new();
        let left_child = join.children()[0];
        let right_child = join.children()[1];
        let left_schema = ctx.arena.get(left_child).schema(&ctx.arena);
        let right_schema = ctx.arena.get(right_child).schema(&ctx.arena);
        for agg_func in &agg.agg_funcs {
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
                    left_agg_funcs.push(agg_func);
                }
                1 => {
                    if join.join_type == JoinType::LeftOuterJoin
                        && !self.check_all_args_column(agg_func)
                    {
                        return (false, Vec::new(), Vec::new());
                    }
                    right_agg_funcs.push(agg_func);
                }
                2 => {
                    // arguments are constant
                    match join.join_type {
                        JoinType::LeftOuterJoin => left_agg_funcs.push(agg_func),
                        JoinType::RightOuterJoin => right_agg_funcs.push(agg_func),
                        _ => right_agg_funcs.push(agg_func),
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

    // go: AggregationPushDownSolver.splitAggFuncsAndGbyCols L1 [M-PLAN]
    #[allow(clippy::type_complexity)]
    fn split_agg_funcs_and_gby_cols<'a>(
        &self,
        ctx: &PlanCtx<'_>,
        agg: &'a LogicalAggregation,
        join: &LogicalJoin,
    ) -> (
        bool,
        Vec<&'a AggFuncDesc>,
        Vec<&'a AggFuncDesc>,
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

    /// aggPushDown tries to push down aggregate functions.
    // go: AggregationPushDownSolver.aggPushDown L2 (stack-local AggregationEliminateChecker; join pushdown rewrite is D09.9 Part 2 / D09.3; union pushdown is D09.9 Part 3 / D09.5)
    pub(crate) fn agg_push_down(
        &self,
        ctx: &mut PlanCtx<'_>,
        checker: &mut AggregationEliminateChecker,
        mut p: PlanId,
        opt: &LogicalOptimizeOp,
    ) -> Result<PlanId, Error> {
        if ctx.arena.get(p).kind() == LogicalKind::Aggregation {
            if let Some(proj) = checker.try_to_eliminate_aggregation(ctx, p, opt)? {
                p = proj;
            } else {
                let child = ctx.arena.get(p).children()[0];
                match ctx.arena.get(child).kind() {
                    LogicalKind::Join if ctx.vars.allow_agg_push_down => {
                        let should_push = {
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
                            self.check_valid_join(join)
                                && self.split_agg_funcs_and_gby_cols(ctx, agg, join).0
                        };
                        if should_push {
                            // glue: blocked-by:D09.3 (AggregationPushDownSolver.aggPushDown join branch: Part 2 eager aggregation across LogicalJoin)
                            return Err(blocked(
                                "D09.3",
                                "AggregationPushDownSolver.aggPushDown (join)",
                            ));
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
                // LogicalUnionAll / LogicalPartitionUnionAll pushdown waits for D09.5 & D09.9 Part 3.
            }
        }
        let children = ctx.arena.get(p).children().to_vec();
        let mut new_children = Vec::with_capacity(children.len());
        for child in children {
            new_children.push(self.agg_push_down(ctx, checker, child, opt)?);
        }
        ctx.arena.get_mut(p).set_children(new_children);
        Ok(p)
    }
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
    use tidb_base::blocked::blocked_by;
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

        // 1. Eligible InnerJoin + SUM(a): unchanged when allow_agg_push_down=false,
        //    blocked-by:D09.3 when allow_agg_push_down=true.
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
                .expect("default allow_agg_push_down=false must not hit D09.3 join stub");
            assert_eq!(out, agg_id);

            ctx.vars.allow_agg_push_down = true;
            let err = AggregationPushDownSolver
                .optimize(&mut ctx, agg_id, &opt)
                .expect_err("eligible InnerJoin + SUM(a) must return blocked-by:D09.3");
            assert_eq!(blocked_by(&err), Some("D09.3"));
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
                .expect("Semi/AntiSemi join must not trigger D09.3 join pushdown stub");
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
                .expect("non-decomposable agg must not trigger D09.3 join pushdown stub");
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
                .expect("cross-input agg arg must not trigger D09.3 join pushdown stub");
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
                .expect(
                    "LeftOuterJoin non-column right arg must not trigger D09.3 join pushdown stub",
                );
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
