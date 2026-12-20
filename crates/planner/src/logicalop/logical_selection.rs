//! go-file: pkg/planner/core/operator/logicalop/logical_selection.go
//!
//! `LogicalSelection`, a WHERE or HAVING filter. It has no schema of its own (`Schema()` is
//! the child's).

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::errors::RedactLogDisable;
use tidb_base::kv::StoreType;
use tidb_expr_pushdown::infer_pushdown::can_exprs_push_down;
use tidb_expression::chunk_executor::has_get_set_var_func;
use tidb_expression::constant_propagation::{propagate_constant, valid_compare_constant_predicate};
use tidb_expression::util::{
    contain_virtual_column, extract_columns_from_expressions, extract_cor_columns,
};
use tidb_expression::{Column, CorrelatedColumn, Expr, ExprRef};
use tidb_observe::plancodec::id::type_string_to_physical_id;

use crate::arena::PlanId;
use crate::base::{self, LogicalPlan, ReplaceMap};
use crate::core::constraint::delete_true_exprs;
use crate::core::rule_derive_topn_from_window::window_is_top_n;
use crate::core::rule_util::resolve_expr_and_replace;
use crate::logicalop::logical_join::conds2_table_dual;
use crate::logicalop::{BaseLogicalPlan, LogicalTopN, LogicalWindow, new_base_logical_plan};
use crate::planctx::PlanCtx;
use crate::util::ByItems;
use crate::util::logicaltrace::{TraceId, trace_id};
use crate::util::optimizetrace::LogicalOptimizeOp;

/// LogicalSelection represents a where or having predicate.
pub struct LogicalSelection {
    /// The embedded `BaseLogicalPlan`.
    pub base: BaseLogicalPlan,
    /// Originally the WHERE or ON condition is parsed into a single expression,
    /// but after we converted to CNF(Conjunctive normal form), it can be
    /// split into a list of AND conditions.
    pub conditions: Vec<ExprRef>,
}

impl LogicalSelection {
    /// Init initializes LogicalSelection.
    // go: LogicalSelection.Init L1 [M-SELF]
    pub fn init(conditions: Vec<ExprRef>, ctx: &PlanCtx<'_>, qb_offset: isize) -> LogicalSelection {
        LogicalSelection {
            base: new_base_logical_plan(ctx, "Selection", qb_offset),
            conditions,
        }
    }

    /// CanPushDown is utility function to check whether we can push down Selection to TiKV
    /// or TiFlash.
    // go: LogicalSelection.CanPushDown L1
    pub fn can_push_down(&self, ctx: &PlanCtx<'_>, store_tp: StoreType) -> Result<bool, Error> {
        Ok(!contain_virtual_column(&self.conditions)
            && self.can_push_to_cop(ctx, store_tp)
            && can_exprs_push_down(&ctx.push_down_ctx()?, &self.conditions, store_tp))
    }
}

impl LogicalPlan for LogicalSelection {
    crate::logical_plan_boilerplate!(Selection);

    /// ExtractFD implements the base.LogicalPlan.<22nd> interface.
    // go: LogicalSelection.ExtractFD L2 (M-PLAN; propagates is_null_rejected errors)
    fn extract_fd(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
    ) -> Result<crate::funcdep::FDSet, Error> {
        // basically extract the children's fdSet.
        let mut fds = crate::logicalop::base_logical_plan::extract_fd(self, ctx, this)?;
        // collect the output columns' unique ID.
        let mut output_cols_unique_ids = tidb_base::intset::new_fast_int_set(&[]);
        let mut notnull_cols_unique_ids = tidb_base::intset::new_fast_int_set(&[]);
        // eg: select t2.a, count(t2.b) from t1 join t2 using (a) where t1.a = 1
        // join's schema will miss t2.a while join.full schema has. since selection
        // itself doesn't contain schema, extracting schema should tell them apart.
        let columns = if let Some(join) = ctx
            .arena
            .downcast_ref::<crate::logicalop::LogicalJoin>(self.children()[0])
            && let Some(ref full_schema) = join.full_schema
        {
            &full_schema.columns
        } else {
            &self.schema(&ctx.arena).columns
        };
        for one in columns {
            output_cols_unique_ids.insert(one.unique_id as isize);
        }

        // extract the not null attributes from selection conditions.
        notnull_cols_unique_ids.union_with(
            &crate::util::funcdep_misc::extract_not_null_from_conds(
                &self.conditions,
                ctx,
                self.schema(&ctx.arena),
            )?,
        );

        // extract the constant cols from selection conditions.
        let const_unique_ids =
            crate::util::funcdep_misc::extract_constant_cols(&self.conditions, ctx, &mut fds);

        // extract equivalence cols.
        let equiv_unique_ids =
            crate::util::funcdep_misc::extract_equivalence_cols(&self.conditions, ctx, &mut fds);

        // apply operator's characteristic's FD setting.
        fds.make_not_null(notnull_cols_unique_ids);
        fds.add_constants(&const_unique_ids);
        for equiv in &equiv_unique_ids {
            fds.add_equivalence(&equiv[0], &equiv[1]);
        }
        fds.project_cols(&output_cols_unique_ids);
        // just trace it down in every operator for test checking.
        self.base.set_fds(fds.clone());
        Ok(fds)
    }

    /// BuildKeyInfo implements base.LogicalPlan.<4th> interface.
    // go: LogicalSelection.BuildKeyInfo L1 [M-PLAN]
    fn build_key_info(&mut self, ctx: &mut PlanCtx<'_>, _this: PlanId) -> Result<(), Error> {
        crate::logicalop::base_logical_plan::build_key_info(self, &ctx.arena);
        if self.base.max_one_row() {
            return Ok(());
        }
        let child_schema = ctx.arena.get(self.children()[0]).schema(&ctx.arena);
        let mut eq_cols = std::collections::HashSet::with_capacity(child_schema.columns.len());
        for cond in &self.conditions {
            if let tidb_expression::Expr::ScalarFunction(sf) = &**cond
                && sf.func_name.l == tidb_parser::ast::funcs::EQ
            {
                let args = sf.get_args();
                for (i, arg) in args.iter().enumerate() {
                    if let tidb_expression::Expr::Column(col) = &**arg {
                        let is_con = matches!(&*args[1 - i], tidb_expression::Expr::Constant(_));
                        let is_cor_col =
                            matches!(&*args[1 - i], tidb_expression::Expr::CorrelatedColumn(_));
                        if is_con || is_cor_col {
                            eq_cols.insert(col.unique_id);
                        }
                        break;
                    }
                }
            }
        }
        let max_one = crate::core::rule::util::build_key_info_misc::check_max_one_row_cond(
            &eq_cols,
            child_schema,
        );
        self.base.set_max_one_row(max_one);
        Ok(())
    }

    /// DeriveStats implements base.LogicalPlan.<11th> interface.
    // go: LogicalSelection.DeriveStats L1
    fn derive_stats(
        &mut self,
        _ctx: &mut PlanCtx<'_>,
        _this: PlanId,
        child_stats: &[Arc<crate::property::StatsInfo>],
        _col_groups: &[Vec<Arc<Column>>],
    ) -> Result<Arc<crate::property::StatsInfo>, Error> {
        if let Some(s) = self.base.plan.stats_info() {
            return Ok(Arc::clone(s));
        }
        let mut stats = child_stats[0].scale(crate::core::cost::SelectionFactor);
        stats.group_ndvs = Vec::new();
        let stats = Arc::new(stats);
        self.base.plan.set_stats(Some(Arc::clone(&stats)));
        Ok(stats)
    }

    /// PreparePossibleProperties implements base.LogicalPlan.<13th> interface.
    // go: LogicalSelection.PreparePossibleProperties L1
    fn prepare_possible_properties(
        &mut self,
        _arena: &crate::PlanArena,
        mut children_properties: Vec<Vec<Vec<Arc<Column>>>>,
    ) -> Vec<Vec<Arc<Column>>> {
        children_properties.swap_remove(0)
    }

    /// ExhaustPhysicalPlans implements base.LogicalPlan.<14th> interface.
    // go: LogicalSelection.ExhaustPhysicalPlans L1 [M-PLAN]
    fn exhaust_physical_plans(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        _this: PlanId,
        prop: &crate::property::PhysicalProperty,
    ) -> Result<(Vec<crate::PhysicalPlanRef>, bool), Error> {
        crate::core::exhaust_physical_plans::exhaust_physical_plans4_logical_selection(
            self, ctx, prop,
        )
    }

    /// ExplainInfo implements Plan interface.
    // go: LogicalSelection.ExplainInfo L1 [M-CTX]
    fn explain_info(&self, ctx: &PlanCtx<'_>) -> Result<String, Error> {
        let e_ctx = ctx.eval_ctx();
        let out =
            tidb_expression::explain::sorted_explain_expression_list(&*e_ctx, &self.conditions);
        Ok(String::from_utf8_lossy(&out).into_owned())
    }

    /// ReplaceExprColumns implements base.LogicalPlan interface.
    // go: LogicalSelection.ReplaceExprColumns L1 [M-EXPR]
    fn replace_expr_columns(&mut self, replace: &ReplaceMap) {
        for expr in self.conditions.iter_mut() {
            resolve_expr_and_replace(expr, replace);
        }
    }

    /// HashCode implements base.LogicalPlan.<0th> interface.
    // go: LogicalSelection.HashCode L1
    fn hash_code(&self) -> Result<Vec<u8>, Error> {
        // PlanType + SelectOffset + ConditionNum + [Conditions]
        // Conditions are commonly `ScalarFunction`s, whose hashcode usually has a
        // length larger than 20, so we pre-alloc 25 bytes for each expr's hashcode.
        let mut result = Vec::with_capacity(12 + self.conditions.len() * 25);
        crate::util::misc::encode_int_as_uint32(&mut result, type_string_to_physical_id(self.tp()));
        crate::util::misc::encode_int_as_uint32(&mut result, self.query_block_offset());
        crate::util::misc::encode_int_as_uint32(&mut result, self.conditions.len() as isize);

        let mut cond_hash_codes: Vec<&[u8]> = self
            .conditions
            .iter()
            .map(|expr| expr.hash_code())
            .collect();
        // Sort the conditions, so `a > 1 and a < 100` can equal to `a < 100 and a > 1`.
        cond_hash_codes.sort_unstable();

        for cond_hash_code in cond_hash_codes {
            crate::util::misc::encode_int_as_uint32(&mut result, cond_hash_code.len() as isize);
            result.extend_from_slice(cond_hash_code);
        }
        Ok(result)
    }

    /// PredicatePushDown implements base.LogicalPlan.<1st> interface.
    // go: LogicalSelection.PredicatePushDown L1 [M-PLAN]
    fn predicate_push_down(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        mut predicates: Vec<ExprRef>,
        opt: &LogicalOptimizeOp,
    ) -> Result<(Vec<ExprRef>, PlanId), Error> {
        predicates = delete_true_exprs(ctx, &predicates);
        self.conditions = delete_true_exprs(ctx, &self.conditions);
        let (can_be_push_down, can_not_be_push_down) = split_set_get_var_func(&self.conditions);
        let origin_conditions = can_be_push_down.clone();
        let mut pushed = can_be_push_down;
        pushed.extend(predicates);
        let child0 = self.children()[0];
        let (mut ret_conditions, child) = base::predicate_push_down(ctx, child0, pushed, opt)?;
        ret_conditions.extend(can_not_be_push_down);
        if !ret_conditions.is_empty() {
            self.conditions = propagate_constant(&ctx.expr_ctx, &ret_conditions);
            // Return table dual when filter is constant false or null.
            // Go: p.Children()[0] is still the old child here (PredicatePushDown's result
            // `child` is dropped when the selection stays).
            let schema = self.schema(&ctx.arena).clone();
            let qb = self.query_block_offset();
            if let Some(dual) = conds2_table_dual(ctx, schema, qb, &self.conditions) {
                append_table_dual_trace_step(ctx, trace_id(self), dual, &self.conditions, opt);
                return Ok((Vec::new(), dual));
            }
            return Ok((Vec::new(), this));
        }
        append_selection_predicate_push_down_trace_step(self, ctx, &origin_conditions, opt);
        Ok((Vec::new(), child))
    }

    /// PruneColumns implements base.LogicalPlan.<2nd> interface.
    // go: LogicalSelection.PruneColumns L1 [M-PLAN]
    fn prune_columns(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        mut parent_used_cols: Vec<Arc<Column>>,
        opt: &LogicalOptimizeOp,
    ) -> Result<PlanId, Error> {
        let child = self.children()[0];
        parent_used_cols =
            extract_columns_from_expressions(parent_used_cols, &self.conditions, None);
        self.children_mut()[0] = base::prune_columns(ctx, child, parent_used_cols, opt)?;
        Ok(this)
    }

    /// DeriveTopN implements the base.LogicalPlan.<6th> interface.
    // go: LogicalSelection.DeriveTopN L1 [M-PLAN, M-SELF]
    fn derive_top_n(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        opt: &LogicalOptimizeOp,
    ) -> Result<PlanId, Error> {
        let (window_is_top_n, limit_value) = window_is_top_n(self, ctx);
        if window_is_top_n {
            let child = self.children()[0];
            let window = ctx
                .arena
                .downcast_ref::<LogicalWindow>(child)
                .expect("windowIsTopN checked the child is a LogicalWindow");
            let grand_child = window.children()[0];
            // Build order by for derived Limit
            let mut by_items = Vec::with_capacity(window.order_by.len());
            for col in &window.order_by {
                by_items.push(ByItems {
                    expr: Arc::new(Expr::Column(Column::clone(&col.col))),
                    desc: col.desc,
                });
            }
            let partition_by = window.get_partition_by().to_vec();
            let window_trace = trace_id(window);
            // Build derived Limit
            let qb_offset = ctx.arena.get(grand_child).query_block_offset();
            let mut derived_top_n = LogicalTopN::init(by_items, 0, limit_value, ctx, qb_offset);
            derived_top_n.partition_by = partition_by;
            derived_top_n.set_children(vec![grand_child]);
            let derived_top_n = ctx.arena.alloc(Box::new(derived_top_n));
            /* return select->datasource->topN->window */
            ctx.arena.get_mut(child).set_children(vec![derived_top_n]);
            self.set_children(vec![child]);
            append_derived_top_n_trace(trace_id(self), window_trace, opt);
            return Ok(this);
        }
        Ok(this)
    }

    /// PullUpConstantPredicates implements the base.LogicalPlan.<9th> interface.
    // go: LogicalSelection.PullUpConstantPredicates L1
    fn pull_up_constant_predicates(&self, ctx: &PlanCtx<'_>) -> Vec<ExprRef> {
        let mut result = Vec::new();
        let ectx = ctx.eval_ctx();
        for candidate_predicate in &self.conditions {
            // the candidate predicate should be a constant and compare predicate
            let m = valid_compare_constant_predicate(&*ectx, candidate_predicate);
            if m {
                result.push(Arc::clone(candidate_predicate));
            }
        }
        result
    }

    /// ExtractCorrelatedCols implements base.LogicalPlan.<15th> interface.
    // go: LogicalSelection.ExtractCorrelatedCols L1
    fn extract_correlated_cols(&self) -> Vec<Arc<CorrelatedColumn>> {
        let mut cor_cols = Vec::with_capacity(self.conditions.len());
        for cond in &self.conditions {
            cor_cols.extend(extract_cor_columns(cond));
        }
        cor_cols
    }

    /// ConvertOuterToInnerJoin implements base.LogicalPlan.<24th> interface.
    // go: LogicalSelection.ConvertOuterToInnerJoin L1
    fn convert_outer_to_inner_join(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        mut predicates: Vec<ExprRef>,
    ) -> Result<PlanId, Error> {
        predicates.extend(self.conditions.iter().cloned());
        let combined_cond = predicates;
        let mut child = self.children()[0];
        child = base::convert_outer_to_inner_join(ctx, child, combined_cond)?;
        self.set_children(vec![child]);
        Ok(this)
    }
}

// go: splitSetGetVarFunc L1
fn split_set_get_var_func(filters: &[ExprRef]) -> (Vec<ExprRef>, Vec<ExprRef>) {
    let mut can_be_push_down = Vec::with_capacity(filters.len());
    let mut can_not_be_push_down = Vec::with_capacity(filters.len());
    for expr in filters {
        if has_get_set_var_func(expr) {
            can_not_be_push_down.push(Arc::clone(expr));
        } else {
            can_be_push_down.push(Arc::clone(expr));
        }
    }
    (can_be_push_down, can_not_be_push_down)
}

/// The trace text of a condition list.
// glue: the shared loop of the trace closures below (Go repeats it inline)
fn conds_string(ctx: &PlanCtx<'_>, conditions: &[ExprRef]) -> String {
    let ectx = ctx.eval_ctx();
    let mut buffer = String::new();
    for (i, cond) in conditions.iter().enumerate() {
        if i > 0 {
            buffer.push(',');
        }
        buffer.push_str(&String::from_utf8_lossy(
            &cond.string_with_ctx(&*ectx, RedactLogDisable),
        ));
    }
    buffer
}

/// AppendTableDualTraceStep appends a trace step for replacing a plan with a dual table.
// go: AppendTableDualTraceStep L1 [M-CTX]
pub fn append_table_dual_trace_step(
    ctx: &PlanCtx<'_>,
    replaced: TraceId,
    dual: PlanId,
    conditions: &[ExprRef],
    opt: &LogicalOptimizeOp,
) {
    let dual = trace_id(ctx.arena.get(dual));
    let action = || {
        format!(
            "{}_{} is replaced by {}_{}",
            replaced.0, replaced.1, dual.0, dual.1
        )
    };
    let reason = || {
        format!(
            "The conditions[{}] are constant false or null",
            conds_string(ctx, conditions)
        )
    };
    opt.append_step_to_current(dual.1 as isize, dual.0, reason, action);
}

// go: appendSelectionPredicatePushDownTraceStep L1 [M-CTX]
fn append_selection_predicate_push_down_trace_step(
    p: &LogicalSelection,
    ctx: &PlanCtx<'_>,
    conditions: &[ExprRef],
    opt: &LogicalOptimizeOp,
) {
    let (tp, id) = trace_id(p);
    let action = || format!("{tp}_{id} is removed");
    if !conditions.is_empty() {
        let reason = || {
            format!(
                "The conditions[{}] in {tp}_{id} are pushed down",
                conds_string(ctx, conditions)
            )
        };
        opt.append_step_to_current(id as isize, tp, reason, action);
    } else {
        opt.append_step_to_current(id as isize, tp, String::new, action);
    }
}

/// `topN` is Go's argument (the Selection that `DeriveTopN` passes) and `child` its
/// `Children()[0]` (the window), both read by the caller.
// go: appendDerivedTopNTrace L1 [M-CTX]
fn append_derived_top_n_trace(top_n: TraceId, child: TraceId, opt: &LogicalOptimizeOp) {
    let action = || {
        format!(
            "{}_{} top N added below  {}_{} ",
            top_n.0, top_n.1, child.0, child.1
        )
    };
    let reason = || format!("{} filter on row number", top_n.0);
    opt.append_step_to_current(top_n.1 as isize, top_n.0, reason, action);
}
