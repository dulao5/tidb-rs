//! go-file: pkg/planner/core/rule_aggregation_elimination.go
//!
//! `AggregationEliminator` (block D09.9, Part 1): eliminates a `LogicalAggregation` grouped by a
//! unique key into a `LogicalProjection`, and strips `DISTINCT` from aggregate functions whose
//! arguments cover a unique key.
//!
//! - `oldAggEliminationCheck` is held on a stack-local [`AggregationEliminateChecker`] per
//!   `Optimize` call instead of on the global rule singleton (D09.9 spec §4.3 item 2, §8 item 1;
//!   upstream data race tracked as issue #346).
//! - `CheckCanConvertAggToProj` guards `old_agg_elimination_check` against eliminating an
//!   aggregation over an outer join when aggregate arguments reference the nullable side.

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::mysql::{self, NotNullFlag, has_not_null_flag};
use tidb_expression::aggregation::{AggFuncDesc, AggFunctionMode};
use tidb_expression::builtin_cast::{build_cast_function, wrap_with_cast_as_int};
use tidb_expression::constant::{new_one, new_zero};
use tidb_expression::expression::compose_dnf_condition;
use tidb_expression::util::extract_columns_from_expressions;
use tidb_expression::{
    BuildContext, Column, Constant, Expr, ExprRef, KeyInfo, Schema, key_info_string, new_schema,
};
use tidb_parser::ast::funcs as ast;
use tidb_types::datum::new_uint_datum;
use tidb_types::etc::FieldType;
use tidb_types::field_type::new_field_type;

use crate::arena::{PlanArena, PlanId, with_detached};
use crate::base::{LogicalKind, LogicalOptRule, LogicalPlan};
use crate::core::rule_util::new_function_internal_or_blocked;
use crate::logicalop::{JoinType, LogicalAggregation, LogicalJoin, LogicalProjection};
use crate::planctx::PlanCtx;
use crate::util::logicaltrace::{TraceId, trace_id};
use crate::util::optimizetrace::LogicalOptimizeOp;

/// AggregationEliminator is used to eliminate aggregation grouped by unique key.
#[derive(Clone, Copy, Debug, Default)]
pub struct AggregationEliminator;

/// Stack-local checker state (Go embeds `aggregationEliminateChecker` on the global rule
/// singletons `AggregationEliminator` and `AggregationPushDownSolver`; Rust instantiates it
/// per `Optimize` call to avoid cross-session shared mutable state, D09.9 spec §4.3).
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct AggregationEliminateChecker {
    /// Used for agg pushed down cases (D09.9 Part 2).
    pub(crate) old_agg_elimination_check: bool,
}

impl AggregationEliminateChecker {
    /// Creates a checker with `old_agg_elimination_check = false`.
    // glue: constructor for stack-local aggregationEliminateChecker (D09.9 spec §4.3)
    pub(crate) fn new() -> Self {
        Self {
            old_agg_elimination_check: false,
        }
    }

    /// tryToEliminateAggregation will eliminate aggregation grouped by unique key.
    /// e.g. select min(b) from t group by a. If a is a unique key, then this sql is equal to
    /// `select b from t group by a`.
    /// For count(expr), sum(expr), avg(expr), count(distinct expr, [expr...]) we may need to
    /// rewrite the expr.
    /// If we can eliminate agg successfully, we return `Ok(Some(proj_id))`. Else `Ok(None)`.
    // go: aggregationEliminateChecker.tryToEliminateAggregation L2 (Result for blocked propagation)
    pub(crate) fn try_to_eliminate_aggregation(
        &self,
        ctx: &mut PlanCtx<'_>,
        agg_id: PlanId,
        opt: &LogicalOptimizeOp,
    ) -> Result<Option<PlanId>, Error> {
        let mut ignored = Vec::new();
        self.try_to_eliminate_aggregation_tracked(ctx, agg_id, opt, &mut ignored)
    }

    // go-part: aggregationEliminateChecker.tryToEliminateAggregation
    fn try_to_eliminate_aggregation_tracked(
        &self,
        ctx: &mut PlanCtx<'_>,
        agg_id: PlanId,
        opt: &LogicalOptimizeOp,
        cleared_not_null_uids: &mut Vec<i64>,
    ) -> Result<Option<PlanId>, Error> {
        let (child_id, group_by_cols, agg_schema, agg_trace) = {
            let agg = ctx
                .arena
                .get(agg_id)
                .as_any()
                .downcast_ref::<LogicalAggregation>()
                .expect("a LogicalAggregation");
            for af in &agg.agg_funcs {
                // TODO(issue #9968): GROUP_CONCAT truncation depends on group_concat_max_len,
                // so elimination of GROUP_CONCAT is disabled here.
                if af.base.name == ast::AggFuncGroupConcat {
                    return Ok(None);
                }
            }
            (
                agg.children()[0],
                agg.get_group_by_cols(),
                agg.schema(&ctx.arena).clone(),
                trace_id(agg),
            )
        };
        let schema_by_groupby = new_schema(group_by_cols);
        let mut covered_by_unique_key = false;
        let mut unique_key: KeyInfo = Vec::new();
        for key in &ctx.arena.get(child_id).schema(&ctx.arena).keys {
            if schema_by_groupby.columns_indices(key).is_some() {
                covered_by_unique_key = true;
                unique_key = key.clone();
                break;
            }
        }
        if covered_by_unique_key {
            if self.old_agg_elimination_check {
                let can_convert = {
                    let agg = ctx
                        .arena
                        .get(agg_id)
                        .as_any()
                        .downcast_ref::<LogicalAggregation>()
                        .expect("a LogicalAggregation");
                    check_can_convert_agg_to_proj(&ctx.arena, agg)
                };
                if !can_convert {
                    return Ok(None);
                }
            }
            // GroupByCols has unique key, so this aggregation can be removed.
            let proj_opt = {
                let agg = ctx
                    .arena
                    .get(agg_id)
                    .as_any()
                    .downcast_ref::<LogicalAggregation>()
                    .expect("a LogicalAggregation");
                convert_agg_to_proj_tracked(ctx, agg, &agg_schema, cleared_not_null_uids)?
            };
            if let Some(mut proj) = proj_opt {
                proj.set_children(vec![child_id]);
                append_aggregation_eliminate_trace_step(
                    agg_trace,
                    trace_id(&proj),
                    &unique_key,
                    opt,
                );
                let proj_id = ctx.arena.alloc(Box::new(proj));
                return Ok(Some(proj_id));
            }
        }
        Ok(None)
    }

    /// tryToEliminateDistinct will eliminate distinct in the aggregation function if the
    /// aggregation args have unique key column.
    // go: aggregationEliminateChecker.tryToEliminateDistinct L1 [M-PLAN]
    pub(crate) fn try_to_eliminate_distinct(
        &self,
        ctx: &mut PlanCtx<'_>,
        agg_id: PlanId,
        opt: &LogicalOptimizeOp,
    ) {
        with_detached(ctx, agg_id, |node, ctx| {
            let agg = node
                .as_any_mut()
                .downcast_mut::<LogicalAggregation>()
                .expect("a LogicalAggregation");
            let child_id = agg.children()[0];
            let agg_trace = trace_id(agg);
            let child_schema = ctx.arena.get(child_id).schema(&ctx.arena);
            for af in &mut agg.agg_funcs {
                if af.has_distinct {
                    let mut cols = Vec::with_capacity(af.base.args.len());
                    let mut can_eliminate = true;
                    for arg in &af.base.args {
                        let Expr::Column(col) = &**arg else {
                            can_eliminate = false;
                            break;
                        };
                        cols.push(Arc::new(col.clone()));
                    }
                    if can_eliminate {
                        let mut distinct_by_unique_key = false;
                        let schema_by_distinct = new_schema(cols);
                        let mut unique_key: Option<&KeyInfo> = None;
                        for key in &child_schema.keys {
                            if schema_by_distinct.columns_indices(key).is_some() {
                                distinct_by_unique_key = true;
                                unique_key = Some(key);
                                break;
                            }
                        }
                        for key in &child_schema.unique_keys {
                            if schema_by_distinct.columns_indices(key).is_some() {
                                distinct_by_unique_key = true;
                                unique_key = Some(key);
                                break;
                            }
                        }
                        if distinct_by_unique_key {
                            af.has_distinct = false;
                            append_distinct_eliminate_trace_step(
                                agg_trace,
                                unique_key.expect("distinct_by_unique_key implies unique_key"),
                                af,
                                opt,
                            );
                        }
                    }
                }
            }
        });
    }
}

// go: appendAggregationEliminateTraceStep L1
fn append_aggregation_eliminate_trace_step(
    agg: TraceId,
    proj: TraceId,
    unique_key: &KeyInfo,
    opt: &LogicalOptimizeOp,
) {
    let reason = || {
        format!(
            "{} is a unique key",
            String::from_utf8_lossy(&key_info_string(unique_key))
        )
    };
    let action = || {
        format!(
            "{}_{} is simplified to a {}_{}",
            agg.0, agg.1, proj.0, proj.1
        )
    };
    opt.append_step_to_current(agg.1 as isize, agg.0, reason, action);
}

// go: appendDistinctEliminateTraceStep L1
fn append_distinct_eliminate_trace_step(
    agg: TraceId,
    unique_key: &KeyInfo,
    af: &AggFuncDesc,
    opt: &LogicalOptimizeOp,
) {
    let reason = || {
        format!(
            "{} is a unique key",
            String::from_utf8_lossy(&key_info_string(unique_key))
        )
    };
    let action = || {
        format!(
            "{}(distinct ...) is simplified to {}(...)",
            af.base.name, af.base.name
        )
    };
    opt.append_step_to_current(agg.1 as isize, agg.0, reason, action);
}

/// CheckCanConvertAggToProj checks whether a special old aggregation (which has already been
/// pushed down) can be converted to projection.
// go: CheckCanConvertAggToProj L1 [M-PLAN]
pub fn check_can_convert_agg_to_proj(arena: &PlanArena, agg: &LogicalAggregation) -> bool {
    let child = arena.get(agg.children()[0]);
    if let Some(join) = child.as_any().downcast_ref::<LogicalJoin>() {
        let mut may_null_schema: Option<&Schema> = None;
        if join.join_type == JoinType::LeftOuterJoin {
            may_null_schema = Some(arena.get(join.children()[1]).schema(arena));
        }
        if join.join_type == JoinType::RightOuterJoin {
            may_null_schema = Some(arena.get(join.children()[0]).schema(arena));
        }
        let Some(may_null_schema) = may_null_schema else {
            return true;
        };
        // Once agg function args have intersection with mayNullSchema, return false (elimination fails).
        let filter = |col: &Column| may_null_schema.contains(col);
        for fun in &agg.agg_funcs {
            let may_null_cols =
                extract_columns_from_expressions(Vec::new(), &fun.base.args, Some(&filter));
            if !may_null_cols.is_empty() {
                return false;
            }
        }
    }
    true
}

/// ConvertAggToProj converts aggregation to projection.
// go: ConvertAggToProj L2 (Result for blocked propagation; simulates Go's in-place NotNullFlag clear on shared aggFunc.RetTp via wrapCastFunction, M-FT)
pub fn convert_agg_to_proj(
    ctx: &PlanCtx<'_>,
    agg: &LogicalAggregation,
    schema: &Schema,
) -> Result<Option<LogicalProjection>, Error> {
    let mut ignored = Vec::new();
    convert_agg_to_proj_tracked(ctx, agg, schema, &mut ignored)
}

// go-part: ConvertAggToProj
fn convert_agg_to_proj_tracked(
    ctx: &PlanCtx<'_>,
    agg: &LogicalAggregation,
    schema: &Schema,
    cleared_not_null_uids: &mut Vec<i64>,
) -> Result<Option<LogicalProjection>, Error> {
    let mut proj = LogicalProjection::init(
        Vec::with_capacity(agg.agg_funcs.len()),
        ctx,
        agg.query_block_offset(),
    );
    let mut proj_schema = schema.clone();
    for (i, fun) in agg.agg_funcs.iter().enumerate() {
        let Some((expr, cleared_not_null)) = rewrite_expr(&*ctx.expr_ctx, fun)? else {
            return Ok(None);
        };
        if cleared_not_null && let Some(col) = proj_schema.columns.get_mut(i) {
            // Go aliasing (M-FT): `wrapCastFunction` passes `aggFunc.RetTp` (shared with
            // `agg.Schema().Columns[i].RetType` and ancestor column references) to
            // `BuildCastFunctionWithCheck`, which clears `NotNullFlag` in place when the
            // cast argument is nullable.
            cleared_not_null_uids.push(col.unique_id);
            Arc::make_mut(&mut Arc::make_mut(col).ret_type).del_flag(NotNullFlag);
        }
        proj.exprs.push(expr);
    }
    proj.sp.set_schema(Some(proj_schema));
    Ok(Some(proj))
}

/// rewriteExpr will rewrite the aggregate function to an expression that doesn't contain an
/// aggregate function. Returns `(expr, cleared_not_null)` where `cleared_not_null` tracks
/// Go's in-place `tp.DelFlag(NotNullFlag)` on `aggFunc.RetTp` inside `BuildCastFunction`.
// go: rewriteExpr L2 (Result for blocked propagation)
fn rewrite_expr(
    ctx: &dyn BuildContext,
    agg_func: &AggFuncDesc,
) -> Result<Option<(ExprRef, bool)>, Error> {
    match agg_func.base.name.as_str() {
        ast::AggFuncCount => {
            if agg_func.mode == AggFunctionMode::FinalMode
                && agg_func.base.args.len() == 1
                && has_not_null_flag(
                    agg_func.base.args[0]
                        .get_type(&*ctx.get_eval_ctx())
                        .get_flag(),
                )
            {
                let (expr, cleared) = wrap_cast_function_tracked(
                    ctx,
                    Arc::clone(&agg_func.base.args[0]),
                    &agg_func.base.ret_tp,
                )?;
                return Ok(Some((expr, cleared)));
            }
            Ok(Some((
                rewrite_count(ctx, &agg_func.base.args, &agg_func.base.ret_tp)?,
                false,
            )))
        }
        ast::AggFuncSum
        | ast::AggFuncAvg
        | ast::AggFuncFirstRow
        | ast::AggFuncMax
        | ast::AggFuncMin
        | ast::AggFuncGroupConcat => {
            let (expr, cleared) = wrap_cast_function_tracked(
                ctx,
                Arc::clone(&agg_func.base.args[0]),
                &agg_func.base.ret_tp,
            )?;
            Ok(Some((expr, cleared)))
        }
        ast::AggFuncBitAnd | ast::AggFuncBitOr | ast::AggFuncBitXor => Ok(Some(rewrite_bit_func(
            ctx,
            &agg_func.base.name,
            Arc::clone(&agg_func.base.args[0]),
            &agg_func.base.ret_tp,
        )?)),
        _ => Ok(None),
    }
}

// go: rewriteCount L2 (Result for internal build error)
fn rewrite_count(
    ctx: &dyn BuildContext,
    exprs: &[ExprRef],
    target_tp: &Arc<FieldType>,
) -> Result<ExprRef, Error> {
    // If is count(expr), we will change it to if(isnull(expr), 0, 1).
    // If is count(distinct x, y, z), we will change it to if(isnull(x) or isnull(y) or isnull(z), 0, 1).
    // If is count(expr not null), we will change it to constant 1.
    let mut is_null_exprs = Vec::with_capacity(exprs.len());
    for expr in exprs {
        if has_not_null_flag(expr.get_type(&*ctx.get_eval_ctx()).get_flag()) {
            is_null_exprs.push(Expr::Constant(new_zero()).into_ref());
        } else {
            let is_null_expr = new_function_internal_or_blocked(
                ctx,
                ast::IsNull,
                new_field_type(mysql::TypeTiny),
                vec![Arc::clone(expr)],
            )?
            .ok_or_else(|| {
                Error::plain("internal error: new_function_internal(isnull) returned None")
            })?;
            is_null_exprs.push(is_null_expr);
        }
    }

    let inner_expr = compose_dnf_condition(ctx, &is_null_exprs)
        .ok_or_else(|| Error::plain("internal error: compose_dnf_condition returned None"))?;
    let new_expr = new_function_internal_or_blocked(
        ctx,
        ast::If,
        (**target_tp).clone(),
        vec![
            inner_expr,
            Expr::Constant(new_zero()).into_ref(),
            Expr::Constant(new_one()).into_ref(),
        ],
    )?
    .ok_or_else(|| Error::plain("internal error: new_function_internal(if) returned None"))?;
    Ok(new_expr)
}

// go: rewriteBitFunc L2 (Result for internal build error; tracks Go's in-place NotNullFlag clear on targetTp, M-FT)
fn rewrite_bit_func(
    ctx: &dyn BuildContext,
    func_type: &str,
    arg: ExprRef,
    target_tp: &Arc<FieldType>,
) -> Result<(ExprRef, bool), Error> {
    // For not integer type. We need to cast(cast(arg as signed) as unsigned) to make the bit function work.
    let inner_cast = wrap_with_cast_as_int(ctx, arg)?;
    let (outer_cast, cleared_not_null) = wrap_cast_function_tracked(ctx, inner_cast, target_tp)?;
    // Go aliasing (M-FT): `wrapCastFunction` mutated `targetTp` in place when clearing NotNullFlag.
    let mut eff_target_tp = (**target_tp).clone();
    if cleared_not_null {
        eff_target_tp.del_flag(NotNullFlag);
    }
    let final_expr = if func_type != ast::AggFuncBitAnd {
        new_function_internal_or_blocked(
            ctx,
            ast::Ifnull,
            eff_target_tp,
            vec![outer_cast, Expr::Constant(new_zero()).into_ref()],
        )?
    } else {
        let outer_tp = outer_cast.get_type(&*ctx.get_eval_ctx()).into_owned();
        let max_u64 =
            Expr::Constant(Constant::new(new_uint_datum(u64::MAX), eff_target_tp)).into_ref();
        new_function_internal_or_blocked(ctx, ast::Ifnull, outer_tp, vec![outer_cast, max_u64])?
    }
    .ok_or_else(|| Error::plain("internal error: new_function_internal(ifnull) returned None"))?;
    Ok((final_expr, cleared_not_null))
}

/// wrapCastFunction will wrap a cast if the targetTp is not equal to the arg's.
// go: wrapCastFunction L2 (Result from BuildCastFunction; reports whether NotNullFlag was cleared on target_tp, M-FT)
fn wrap_cast_function_tracked(
    ctx: &dyn BuildContext,
    arg: ExprRef,
    target_tp: &FieldType,
) -> Result<(ExprRef, bool), Error> {
    let arg_tp = arg.get_type(&*ctx.get_eval_ctx());
    if arg_tp.equal(target_tp) {
        return Ok((arg, false));
    }
    let cleared = !has_not_null_flag(arg_tp.get_flag()) && has_not_null_flag(target_tp.get_flag());
    drop(arg_tp);
    Ok((build_cast_function(ctx, arg, target_tp.clone())?, cleared))
}

impl AggregationEliminator {
    // go-part: AggregationEliminator.Optimize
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
            crate::core::rule_aggregation_skew_rewrite::propagate_cleared_not_null(
                ctx,
                p,
                &cleared_not_null_uids[before_cleared..],
            );
        }
        if ctx.arena.get(p).kind() != LogicalKind::Aggregation {
            return Ok((p, plan_changed));
        }
        let checker = AggregationEliminateChecker::new();
        checker.try_to_eliminate_distinct(ctx, p, opt);
        if let Some(proj) =
            checker.try_to_eliminate_aggregation_tracked(ctx, p, opt, cleared_not_null_uids)?
        {
            return Ok((proj, plan_changed));
        }
        Ok((p, plan_changed))
    }
}

impl LogicalOptRule for AggregationEliminator {
    /// Optimize implements the base.LogicalOptRule.<0th> interface.
    // go: AggregationEliminator.Optimize L1 [M-PLAN, M-CTX]
    fn optimize(
        &self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        opt: &LogicalOptimizeOp,
    ) -> Result<(PlanId, bool), Error> {
        let mut cleared_not_null_uids = Vec::new();
        self.optimize_inner(ctx, p, opt, &mut cleared_not_null_uids)
    }

    /// Name implements the base.LogicalOptRule.<1st> interface.
    // go: AggregationEliminator.Name L1
    fn name(&self) -> &'static str {
        "aggregation_eliminate"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_base::mysql::{NotNullFlag, PriKeyFlag};
    use tidb_expression::Column;
    use tidb_expression::aggregation::BaseFuncDesc;
    use tidb_model::{ColumnInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_sessionctx::exprstatic as es;
    use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};

    use crate::logicalop::DataSource;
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

    #[test]
    fn rewrite_count_and_bit_func_eliminate_to_projection() {
        for (func_name, expected_fn) in [
            (ast::AggFuncCount, ast::If),
            (ast::AggFuncBitAnd, ast::Ifnull),
            (ast::AggFuncBitOr, ast::Ifnull),
        ] {
            let mut vars = SessionVars::new(Box::new(DummyAcc));
            let mut ctx = PlanCtx::new(&mut vars, es::new_expr_context(vec![]));
            let mut pk_ft = new_field_type(mysql::TypeLong);
            pk_ft.set_flag(NotNullFlag | PriKeyFlag);
            let col_a = Arc::new(Column {
                unique_id: 1,
                id: 1,
                ret_type: Arc::new(pk_ft.clone()),
                orig_name: "test.t.a".to_owned(),
                ..Column::default()
            });
            let col_b = Arc::new(Column {
                unique_id: 2,
                id: 2,
                ret_type: Arc::new(new_field_type(mysql::TypeLong)),
                orig_name: "test.t.b".to_owned(),
                ..Column::default()
            });
            let tbl = Arc::new(TableInfo {
                id: 100,
                name: CIStr::new("t"),
                pk_is_handle: true,
                columns: Some(vec![
                    Arc::new(ColumnInfo {
                        id: 1,
                        name: CIStr::new("a"),
                        offset: 0,
                        field_type: pk_ft,
                        state: StatePublic,
                        ..ColumnInfo::default()
                    }),
                    Arc::new(ColumnInfo {
                        id: 2,
                        name: CIStr::new("b"),
                        offset: 1,
                        field_type: new_field_type(mysql::TypeLong),
                        state: StatePublic,
                        ..ColumnInfo::default()
                    }),
                ]),
                state: StatePublic,
                ..TableInfo::default()
            });
            let mut ds_schema = new_schema(vec![Arc::clone(&col_a), Arc::clone(&col_b)]);
            ds_schema.keys.push(vec![Arc::clone(&col_a)]);
            let ds_id = ctx.arena.alloc(Box::new(DataSource::init(
                &ctx,
                Arc::clone(&tbl),
                CIStr::new("test"),
                tbl.columns.clone().unwrap(),
                ds_schema,
                0,
            )));
            let ret_tp = Arc::new(new_field_type(mysql::TypeLonglong));
            let desc = AggFuncDesc::from_base(
                BaseFuncDesc::from_parts(
                    func_name.to_owned(),
                    vec![Expr::Column((*col_b).clone()).into_ref()],
                    Some(Arc::clone(&ret_tp)),
                ),
                false,
            );
            let mut agg = LogicalAggregation::init(
                vec![desc],
                vec![Expr::Column((*col_a).clone()).into_ref()],
                &mut ctx,
                0,
            );
            agg.sp.set_schema(Some(new_schema(vec![Arc::new(Column {
                unique_id: 3,
                ret_type: ret_tp,
                ..Column::default()
            })])));
            agg.set_children(vec![ds_id]);
            let agg_id = ctx.arena.alloc(Box::new(agg));

            let (out, _) = AggregationEliminator
                .optimize(&mut ctx, agg_id, &default_logical_optimize_option())
                .unwrap_or_else(|e| panic!("{func_name} elimination must succeed, got: {e}"));
            let proj = ctx
                .arena
                .get(out)
                .as_any()
                .downcast_ref::<LogicalProjection>()
                .unwrap_or_else(|| panic!("{func_name} must eliminate to LogicalProjection"));
            assert_eq!(proj.exprs.len(), 1);
            assert_eq!(
                proj.exprs[0].as_scalar_function().unwrap().func_name.l,
                expected_fn,
                "{func_name} must rewrite to {expected_fn}"
            );
        }
    }

    #[test]
    fn check_can_convert_agg_to_proj_outer_join_nullable_side() {
        let mut vars = SessionVars::new(Box::new(DummyAcc));
        let mut ctx = PlanCtx::new(&mut vars, es::new_expr_context(vec![]));
        let col_l = Arc::new(Column {
            unique_id: 1,
            id: 1,
            ret_type: Arc::new(new_field_type(mysql::TypeLong)),
            orig_name: "test.t1.a".to_owned(),
            ..Column::default()
        });
        let col_r = Arc::new(Column {
            unique_id: 2,
            id: 2,
            ret_type: Arc::new(new_field_type(mysql::TypeLong)),
            orig_name: "test.t2.b".to_owned(),
            ..Column::default()
        });
        let make_ds = |ctx: &mut PlanCtx<'_>, id: i64, name: &str, col: &Arc<Column>| {
            let tbl = Arc::new(TableInfo {
                id,
                name: CIStr::new(name),
                columns: Some(vec![Arc::new(ColumnInfo {
                    id: col.id,
                    name: CIStr::new("c"),
                    offset: 0,
                    field_type: new_field_type(mysql::TypeLong),
                    state: StatePublic,
                    ..ColumnInfo::default()
                })]),
                state: StatePublic,
                ..TableInfo::default()
            });
            ctx.arena.alloc(Box::new(DataSource::init(
                ctx,
                Arc::clone(&tbl),
                CIStr::new("test"),
                tbl.columns.clone().unwrap(),
                new_schema(vec![Arc::clone(col)]),
                0,
            )))
        };
        let ds_l = make_ds(&mut ctx, 100, "t1", &col_l);
        let ds_r = make_ds(&mut ctx, 101, "t2", &col_r);

        for (join_type, agg_arg_col, expected) in [
            (JoinType::LeftOuterJoin, &col_r, false),
            (JoinType::LeftOuterJoin, &col_l, true),
            (JoinType::RightOuterJoin, &col_l, false),
            (JoinType::RightOuterJoin, &col_r, true),
            (JoinType::InnerJoin, &col_r, true),
        ] {
            let mut join = LogicalJoin::init(&mut ctx, 0);
            join.join_type = join_type;
            join.sp.set_schema(Some(new_schema(vec![
                Arc::clone(&col_l),
                Arc::clone(&col_r),
            ])));
            join.set_children(vec![ds_l, ds_r]);
            let join_id = ctx.arena.alloc(Box::new(join));

            let desc = AggFuncDesc::from_base(
                BaseFuncDesc::from_parts(
                    ast::AggFuncMin.to_owned(),
                    vec![Expr::Column((**agg_arg_col).clone()).into_ref()],
                    Some(Arc::new(new_field_type(mysql::TypeLong))),
                ),
                false,
            );
            let mut agg = LogicalAggregation::init(vec![desc], Vec::new(), &mut ctx, 0);
            agg.set_children(vec![join_id]);
            assert_eq!(
                check_can_convert_agg_to_proj(&ctx.arena, &agg),
                expected,
                "join_type={join_type:?} arg_uid={}",
                agg_arg_col.unique_id
            );
        }
    }
}
