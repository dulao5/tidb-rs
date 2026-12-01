//! go-file: pkg/planner/core/rule_aggregation_push_down.go
//!
//! `AggregationPushDownSolver` (block D09.9, Part 1): tries aggregation elimination first, then
//! merges a directly underlying `LogicalProjection` into the `LogicalAggregation` when there are
//! no side effects and `EvalType` stays compatible.
//!
//! - `oldAggEliminationCheck` is held on a stack-local [`AggregationEliminateChecker`] per
//!   `Optimize` call instead of on the global rule singleton (D09.9 spec §4.3 item 2, §8 item 1;
//!   upstream data race tracked as issue #346).
//! - Join pushdown (`LogicalKind::Join` with `allow_agg_push_down`) belongs to D09.9 Part 2
//!   (`blocked-by:D09.3`).
//! - `LogicalUnionAll` and `LogicalPartitionUnionAll` do not exist in `LogicalKind` yet (D09.5)
//!   and belong to D09.9 Part 3.

use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_base::errors::RedactLogDisable;
use tidb_expression::ExprRef;
use tidb_expression::util::{column_substitute_impl, exprs_has_side_effects};

use crate::arena::PlanId;
use crate::base::{LogicalKind, LogicalOptRule, LogicalPlan};
use crate::core::rule_aggregation_elimination::AggregationEliminateChecker;
use crate::logicalop::{LogicalAggregation, LogicalProjection};
use crate::planctx::PlanCtx;
use crate::util::ByItems;
use crate::util::logicaltrace::{TraceId, trace_id};
use crate::util::optimizetrace::LogicalOptimizeOp;

/// AggregationPushDownSolver pushes down aggregation across join, projection, or union.
#[derive(Clone, Copy, Debug, Default)]
pub struct AggregationPushDownSolver;

impl AggregationPushDownSolver {
    /// aggPushDown tries to push down aggregate functions.
    // go: AggregationPushDownSolver.aggPushDown L2 (stack-local AggregationEliminateChecker; join pushdown is D09.9 Part 2 / D09.3; union pushdown is D09.9 Part 3 / D09.5)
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
                        // glue: blocked-by:D09.3 (AggregationPushDownSolver.aggPushDown join branch: Part 2 eager aggregation across LogicalJoin)
                        return Err(blocked(
                            "D09.3",
                            "AggregationPushDownSolver.aggPushDown (join)",
                        ));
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
        let err = SOLVER
            .agg_push_down(&mut ctx1, &mut checker_true, agg1, &opt)
            .expect_err("old_agg_elimination_check=true must hit D09.9 CheckCanConvertAggToProj");
        assert_eq!(blocked_by(&err), Some("D09.9"));

        // Interleaved Optimize on the exact same singleton starts with a fresh checker (false).
        let (out2, changed) = SOLVER
            .optimize(&mut ctx2, agg2, &opt)
            .expect("fresh Optimize must not observe old_agg_elimination_check=true");
        assert!(!changed);
        assert_eq!(ctx2.arena.get(out2).kind(), LogicalKind::Projection);
    }

    #[test]
    fn agg_push_down_join_branch_respects_allow_agg_push_down() {
        let mut vars = SessionVars::new(Box::new(DummyAcc));
        let mut ctx = PlanCtx::new(&mut vars, es::new_expr_context(vec![]));
        let col_a = Arc::new(Column {
            unique_id: 1,
            id: 1,
            ret_type: Arc::new(new_field_type(mysql::TypeLong)),
            orig_name: "test.t.a".to_owned(),
            ..Column::default()
        });
        let tbl = Arc::new(TableInfo {
            id: 100,
            name: CIStr::new("t"),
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
        let ds1 = ctx.arena.alloc(Box::new(DataSource::init(
            &ctx,
            Arc::clone(&tbl),
            CIStr::new("test"),
            tbl.columns.clone().unwrap(),
            new_schema(vec![Arc::clone(&col_a)]),
            0,
        )));
        let ds2 = ctx.arena.alloc(Box::new(DataSource::init(
            &ctx,
            Arc::clone(&tbl),
            CIStr::new("test"),
            tbl.columns.clone().unwrap(),
            new_schema(vec![Arc::clone(&col_a)]),
            0,
        )));
        let mut join = LogicalJoin::init(&mut ctx, 0);
        join.join_type = JoinType::InnerJoin;
        join.sp
            .set_schema(Some(new_schema(vec![Arc::clone(&col_a)])));
        join.set_children(vec![ds1, ds2]);
        let join_id = ctx.arena.alloc(Box::new(join));

        let sum_desc = AggFuncDesc::from_base(
            BaseFuncDesc::from_parts(
                ast::AggFuncSum.to_owned(),
                vec![Expr::Column((*col_a).clone()).into_ref()],
                Some(Arc::new(new_field_type(mysql::TypeNewDecimal))),
            ),
            false,
        );
        let mut agg = LogicalAggregation::init(vec![sum_desc], Vec::new(), &mut ctx, 0);
        agg.sp.set_schema(Some(new_schema(vec![col_a])));
        agg.set_children(vec![join_id]);
        let agg_id = ctx.arena.alloc(Box::new(agg));

        let opt = default_logical_optimize_option();
        ctx.vars.allow_agg_push_down = false;
        let (out, _) = AggregationPushDownSolver
            .optimize(&mut ctx, agg_id, &opt)
            .expect("default allow_agg_push_down=false must not hit D09.3 join stub");
        assert_eq!(out, agg_id);

        ctx.vars.allow_agg_push_down = true;
        let err = AggregationPushDownSolver
            .optimize(&mut ctx, agg_id, &opt)
            .expect_err("allow_agg_push_down=true over Join must return blocked-by:D09.3");
        assert_eq!(blocked_by(&err), Some("D09.3"));
    }
}
