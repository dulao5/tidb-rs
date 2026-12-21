//! go-file: pkg/planner/core/rule_max_min_eliminate.go
//!
//! `MaxMinEliminator` (block D09.9, Parts 1 and 2): eliminates single `MAX`/`MIN` scalar aggregations
//! into `Agg -> Limit 1 -> Sort -> [Selection(not(isnull(x)))] -> Child`, and splits multi-agg
//! `MAX`/`MIN` queries whose columns can each use an index.
//!
//! - `composeAggsByInnerJoin` and `appendEliminateMultiMinMaxTraceStep` (D09.9 Part 2) came with
//!   the join reorder (D09.10, spec `specs/D09.10-join-reorder/spec.md` §3.1).
//! - `LogicalCTE` does not exist in `LogicalKind` yet (D09.5); the CTE skip at the top of
//!   `eliminateMaxMin` is added when D09.5 introduces `LogicalCTE` (D09.9 spec §5).
//! - At `detach_cond_and_build_range_for_index` and `prune_columns` (where Go swallows errors),
//!   a `blocked` error is propagated upward while non-blocked errors follow Go (D09.9 spec §4.4,
//!   §10.3A).

use std::fmt::Write as _;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_base::mysql::{self, has_not_null_flag};
use tidb_expression::util::extract_columns;
use tidb_expression::{Column, Expr, ExprRef, new_schema};
use tidb_parser::ast::funcs as ast;
use tidb_types::field_type::new_field_type;

use crate::arena::PlanId;
use crate::base::{self, LogicalKind, LogicalOptRule, LogicalPlan};
use crate::core::rule_util::new_function_internal_or_blocked;
use crate::logicalop::logical_join::build_logical_join_schema;
use crate::logicalop::{
    DataSource, JoinType, LogicalAggregation, LogicalJoin, LogicalLimit, LogicalSchemaProducer,
    LogicalSelection, LogicalSort, new_base_logical_plan,
};
use crate::planctx::PlanCtx;
use crate::ranger::detacher::{detach_cond_and_build_range_for_index, detach_conds_for_column};
use crate::util::ByItems;
use crate::util::logicaltrace::{TraceId, trace_id};
use crate::util::optimizetrace::LogicalOptimizeOp;

/// MaxMinEliminator tries to eliminate max/min aggregate function.
/// For SQL like `select max(id) from t;`, we could optimize it to
/// `select max(id) from (select id from t order by id desc limit 1 where id is not null) t;`.
/// For SQL like `select min(id) from t;`, we could optimize it to
/// `select min(id) from (select id from t order by id limit 1 where id is not null) t;`.
/// For SQL like `select max(id), min(id) from t;`, we could optimize it to the cartesianJoin
/// result of the two queries above if `id` has an index.
#[derive(Clone, Copy, Debug, Default)]
pub struct MaxMinEliminator;

impl MaxMinEliminator {
    /// composeAggsByInnerJoin composes the scalar aggregations by cartesianJoin.
    // go: MaxMinEliminator.composeAggsByInnerJoin L1 [M-PLAN]
    fn compose_aggs_by_inner_join(
        &self,
        ctx: &mut PlanCtx<'_>,
        origin_agg: PlanId,
        aggs: &[PlanId],
        opt: &LogicalOptimizeOp,
    ) -> PlanId {
        let mut plan = aggs[0];
        let mut joins = Vec::new();
        for &agg in &aggs[1..] {
            let offset = ctx.arena.get(plan).query_block_offset();
            let mut join = LogicalJoin::init(ctx, offset);
            join.join_type = JoinType::InnerJoin;
            join.set_children(vec![plan, agg]);
            let schema = build_logical_join_schema(JoinType::InnerJoin, &join, &ctx.arena);
            join.sp.set_schema(Some(schema));
            join.cartesian_join = true;
            joins.push(trace_id(&join));
            plan = ctx.arena.alloc(Box::new(join));
        }
        let origin = trace_id(ctx.arena.get(origin_agg));
        let agg_traces: Vec<TraceId> = aggs.iter().map(|&a| trace_id(ctx.arena.get(a))).collect();
        append_eliminate_multi_min_max_trace_step(origin, &agg_traces, &joins, opt);
        plan
    }

    /// checkColCanUseIndex checks whether there is an AccessPath satisfying:
    /// 1. all of the selection's conditions can be pushed down as AccessConds of the path.
    /// 2. the path can keep order for `col` after pushing down the conditions.
    // go: MaxMinEliminator.checkColCanUseIndex L2 (Result for blocked propagation from ranger)
    fn check_col_can_use_index(
        &self,
        ctx: &PlanCtx<'_>,
        plan: PlanId,
        col: &Column,
        mut conditions: Vec<ExprRef>,
    ) -> Result<bool, Error> {
        let node = ctx.arena.get(plan);
        match node.kind() {
            LogicalKind::Selection => {
                let sel = node
                    .as_any()
                    .downcast_ref::<LogicalSelection>()
                    .expect("a LogicalSelection");
                conditions.extend(sel.conditions.iter().cloned());
                let child = sel.children()[0];
                self.check_col_can_use_index(ctx, child, col, conditions)
            }
            LogicalKind::DataSource => {
                let ds = node
                    .as_any()
                    .downcast_ref::<DataSource>()
                    .expect("a DataSource");
                let rctx = ctx.ranger_ctx();
                // Check whether there is an AccessPath that can use index for col.
                for path in &ds.all_possible_access_paths {
                    if path.is_int_handle_path {
                        // Since table path can contain accessConds of at most one column,
                        // we only need to check if all of the conditions can be pushed down as
                        // accessConds and `col` is the handle column.
                        if let Some(hc) = &ds.handle_cols
                            && let Some(hcol) = hc.get_col(0)
                            && col.equal_column(&Expr::Column((**hcol).clone()))
                        {
                            let (_, filter_conds) =
                                detach_conds_for_column(&rctx, &conditions, col);
                            if !filter_conds.is_empty() {
                                return Ok(false);
                            }
                            return Ok(true);
                        }
                    } else {
                        let full_cols_owned: Vec<Arc<Column>>;
                        let (index_cols, index_col_len): (&[Arc<Column>], &[isize]) =
                            if path.is_common_handle_path {
                                (&ds.common_handle_cols, &ds.common_handle_lens)
                            } else {
                                full_cols_owned = path
                                    .full_idx_cols
                                    .iter()
                                    .map_while(|c| c.as_ref().map(Arc::clone))
                                    .collect();
                                let prefix_len =
                                    full_cols_owned.len().min(path.full_idx_col_lens.len());
                                (
                                    &full_cols_owned[..prefix_len],
                                    &path.full_idx_col_lens[..prefix_len],
                                )
                            };
                        // 1. whether all of the conditions can be pushed down as accessConds.
                        // 2. whether the AccessPath can satisfy the order property of `col` with
                        //    these accessConds.
                        let result = match detach_cond_and_build_range_for_index(
                            &rctx,
                            &conditions,
                            index_cols,
                            index_col_len,
                            ctx.vars.range_max_size,
                        ) {
                            Ok(r) => r,
                            Err(e) if blocked_by(&e).is_some() => return Err(e),
                            Err(_) => continue,
                        };
                        if !result.remained_conds.is_empty() {
                            continue;
                        }
                        let eq_cond_count = result.eq_cond_count.max(0) as usize;
                        for i in 0..=eq_cond_count {
                            let candidate = if path.is_common_handle_path {
                                ds.common_handle_cols.get(i).map(|c| c.as_ref())
                            } else {
                                path.full_idx_cols.get(i).and_then(|c| c.as_deref())
                            };
                            if let Some(idx_col) = candidate
                                && col.equal_column(&Expr::Column(idx_col.clone()))
                            {
                                return Ok(true);
                            }
                        }
                    }
                }
                Ok(false)
            }
            _ => Ok(false),
        }
    }

    /// cloneSubPlans shallow clones the subPlan. We only consider `Selection` and `DataSource`
    /// here, because we have restricted the subPlan in `checkColCanUseIndex`.
    // go: MaxMinEliminator.cloneSubPlans L1 [M-PLAN, M-SHARE]
    pub(crate) fn clone_sub_plans(&self, ctx: &mut PlanCtx<'_>, plan: PlanId) -> PlanId {
        match ctx.arena.get(plan).kind() {
            LogicalKind::Selection => {
                let (new_conditions, qb_offset, child) = {
                    let sel = ctx
                        .arena
                        .get(plan)
                        .as_any()
                        .downcast_ref::<LogicalSelection>()
                        .expect("a LogicalSelection");
                    (
                        sel.conditions.clone(),
                        sel.query_block_offset(),
                        sel.children()[0],
                    )
                };
                // Allocate Selection plan ID before recursing (Go order, D09.9 spec §4.2).
                let mut sel = LogicalSelection::init(new_conditions, ctx, qb_offset);
                let cloned_child = self.clone_sub_plans(ctx, child);
                sel.set_children(vec![cloned_child]);
                ctx.arena.alloc(Box::new(sel))
            }
            LogicalKind::DataSource => {
                let new_ds = {
                    let ds = ctx
                        .arena
                        .get(plan)
                        .as_any()
                        .downcast_ref::<DataSource>()
                        .expect("a DataSource");
                    clone_data_source(ds, ctx)
                };
                ctx.arena.alloc(Box::new(new_ds))
            }
            _ => unreachable!(
                "cloneSubPlans only handles LogicalSelection and DataSource (checked by checkColCanUseIndex)"
            ),
        }
    }

    /// splitAggFuncAndCheckIndices splits the agg to multiple aggs and checks whether each agg
    /// needs a sort after the transformation.
    // go: MaxMinEliminator.splitAggFuncAndCheckIndices L2 (Result for blocked propagation from ranger/prune_columns)
    fn split_agg_func_and_check_indices(
        &self,
        ctx: &mut PlanCtx<'_>,
        agg_id: PlanId,
        opt: &LogicalOptimizeOp,
    ) -> Result<Option<Vec<PlanId>>, Error> {
        let (agg_funcs, child_id, qb_offset, agg_schema_cols) = {
            let agg = ctx
                .arena
                .get(agg_id)
                .as_any()
                .downcast_ref::<LogicalAggregation>()
                .expect("a LogicalAggregation");
            (
                agg.agg_funcs.clone(),
                agg.children()[0],
                agg.query_block_offset(),
                agg.schema(&ctx.arena).columns.clone(),
            )
        };
        for f in &agg_funcs {
            // We must make sure the args of max/min is a simple single column.
            let Expr::Column(col) = &*f.base.args[0] else {
                return Ok(None);
            };
            if !self.check_col_can_use_index(ctx, child_id, col, Vec::new())? {
                return Ok(None);
            }
        }
        let mut aggs = Vec::with_capacity(agg_funcs.len());
        // We can split the aggregation only if all of the aggFuncs pass the check.
        for (i, f) in agg_funcs.into_iter().enumerate() {
            // Allocate newAgg plan ID before cloning subplans (Go order, D09.9 spec §4.2).
            let mut new_agg = LogicalAggregation::init(vec![f], Vec::new(), ctx, qb_offset);
            let cloned_child = self.clone_sub_plans(ctx, child_id);
            new_agg.set_children(vec![cloned_child]);
            let col = Arc::clone(&agg_schema_cols[i]);
            new_agg
                .sp
                .set_schema(Some(new_schema(vec![Arc::clone(&col)])));
            let new_agg_id = ctx.arena.alloc(Box::new(new_agg));
            let pruned = match base::prune_columns(ctx, new_agg_id, vec![col], opt) {
                Ok(p) => p,
                Err(e) if blocked_by(&e).is_some() => return Err(e),
                Err(_) => return Ok(None),
            };
            assert_eq!(
                ctx.arena.get(pruned).kind(),
                LogicalKind::Aggregation,
                "splitAggFuncAndCheckIndices: PruneColumns did not return LogicalAggregation"
            );
            aggs.push(pruned);
        }
        Ok(Some(aggs))
    }

    /// eliminateSingleMaxMin tries to convert a single max/min to Limit+Sort operators.
    // go: MaxMinEliminator.eliminateSingleMaxMin L2 (Result for NewFunctionInternal blocked/internal errors)
    fn eliminate_single_max_min(
        &self,
        ctx: &mut PlanCtx<'_>,
        agg_id: PlanId,
        opt: &LogicalOptimizeOp,
    ) -> Result<PlanId, Error> {
        let (f_arg0, f_name, orig_child, qb_offset, agg_trace) = {
            let agg = ctx
                .arena
                .get(agg_id)
                .as_any()
                .downcast_ref::<LogicalAggregation>()
                .expect("a LogicalAggregation");
            let f = &agg.agg_funcs[0];
            (
                Arc::clone(&f.base.args[0]),
                f.base.name.clone(),
                agg.children()[0],
                agg.query_block_offset(),
                trace_id(agg),
            )
        };
        let mut child = orig_child;
        let mut sel_trace: Option<TraceId> = None;
        let mut sort_trace: Option<TraceId> = None;

        // If there's no column in f.GetArgs()[0], we still need limit and read data from real
        // table because the result should be NULL if the input is empty.
        if !extract_columns(&f_arg0).is_empty() {
            // If it can be NULL, we need to filter NULL out first.
            if !has_not_null_flag(f_arg0.get_type(&*ctx.eval_ctx()).get_flag()) {
                let mut sel = LogicalSelection::init(Vec::new(), ctx, qb_offset);
                let is_null_func = new_function_internal_or_blocked(
                    &*ctx.expr_ctx,
                    ast::IsNull,
                    new_field_type(mysql::TypeTiny),
                    vec![Arc::clone(&f_arg0)],
                )?
                .ok_or_else(|| {
                    Error::plain("internal error: new_function_internal(isnull) returned None")
                })?;
                let not_null_func = new_function_internal_or_blocked(
                    &*ctx.expr_ctx,
                    ast::UnaryNot,
                    new_field_type(mysql::TypeTiny),
                    vec![is_null_func],
                )?
                .ok_or_else(|| {
                    Error::plain("internal error: new_function_internal(not) returned None")
                })?;
                sel.conditions = vec![not_null_func];
                sel.set_children(vec![orig_child]);
                sel_trace = Some(trace_id(&sel));
                child = ctx.arena.alloc(Box::new(sel));
            }

            // Add Sort and Limit operators.
            // For max function, the sort order should be desc.
            let desc = f_name == ast::AggFuncMax;
            // Compose Sort operator.
            let mut sort = LogicalSort::init(vec![ByItems { expr: f_arg0, desc }], ctx, qb_offset);
            sort.set_children(vec![child]);
            sort_trace = Some(trace_id(&sort));
            child = ctx.arena.alloc(Box::new(sort));
        }

        // Compose Limit operator.
        let mut li = LogicalLimit::init(0, 1, ctx, qb_offset);
        li.set_children(vec![child]);
        let li_trace = trace_id(&li);
        let li_id = ctx.arena.alloc(Box::new(li));

        // If no data in the child, we need to return NULL instead of empty. This cannot be done by
        // sort and limit themselves. Since now there would be at most one row returned, the
        // remained agg operator is not expensive anymore.
        ctx.arena.get_mut(agg_id).set_children(vec![li_id]);
        append_eliminate_single_max_min_trace(
            agg_trace, &f_name, sel_trace, sort_trace, li_trace, opt,
        );
        Ok(agg_id)
    }

    /// eliminateMaxMin tries to convert max/min to Limit+Sort operators.
    // go: MaxMinEliminator.eliminateMaxMin L2 (Result for blocked propagation)
    fn eliminate_max_min(
        &self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        opt: &LogicalOptimizeOp,
    ) -> Result<PlanId, Error> {
        // CTE's logical optimization is independent.
        if ctx.arena.get(p).kind() == LogicalKind::CTE {
            return Ok(p);
        }
        let children = ctx.arena.get(p).children().to_vec();
        let mut new_children = Vec::with_capacity(children.len());
        for child in children {
            new_children.push(self.eliminate_max_min(ctx, child, opt)?);
        }
        ctx.arena.get_mut(p).set_children(new_children);
        if ctx.arena.get(p).kind() == LogicalKind::Aggregation {
            let agg_funcs_len = {
                let agg = ctx
                    .arena
                    .get(p)
                    .as_any()
                    .downcast_ref::<LogicalAggregation>()
                    .expect("a LogicalAggregation");
                if !agg.group_by_items.is_empty() {
                    return Ok(p);
                }
                // Make sure that all of the aggFuncs are Max or Min.
                for agg_func in &agg.agg_funcs {
                    if agg_func.base.name != ast::AggFuncMax
                        && agg_func.base.name != ast::AggFuncMin
                    {
                        return Ok(p);
                    }
                }
                // Limit+Sort operators are sorted by value, but ENUM/SET field types are sorted by name.
                let cols = agg.get_used_cols();
                for col in &cols {
                    let tp = col.ret_type.get_type();
                    if tp == mysql::TypeEnum || tp == mysql::TypeSet {
                        return Ok(p);
                    }
                }
                agg.agg_funcs.len()
            };
            if agg_funcs_len == 1 {
                // If there is only one aggFunc, we don't need to guarantee that the child of it is
                // a data source, or whether the sort can be eliminated. This transformation won't
                // be worse than previous.
                return self.eliminate_single_max_min(ctx, p, opt);
            }
            // If we have more than one aggFunc, we can eliminate this agg only if all of the
            // aggFuncs can benefit from their column's index.
            let Some(mut aggs) = self.split_agg_func_and_check_indices(ctx, p, opt)? else {
                return Ok(p);
            };
            for agg_i in &mut aggs {
                *agg_i = self.eliminate_single_max_min(ctx, *agg_i, opt)?;
            }
            return Ok(self.compose_aggs_by_inner_join(ctx, p, &aggs, opt));
        }
        Ok(p)
    }
}

/// Quick clone of a `DataSource` inside `MaxMinEliminator.cloneSubPlans` (Go: `newDs := *p`,
/// then fresh `BaseLogicalPlan`, `Schema.Clone` (without the unique keys), copied `Columns`, copied `AllPossibleAccessPaths`
/// and `PossibleAccessPaths` pointing to all paths; D09.9 spec §4.6).
// go-part: MaxMinEliminator.cloneSubPlans (DataSource shallow clone) L2 [M-SHARE]
fn clone_data_source(ds: &DataSource, ctx: &PlanCtx<'_>) -> DataSource {
    let all_access_paths = ds.all_possible_access_paths.clone();
    let possible_access_paths = all_access_paths.clone();
    DataSource {
        base: new_base_logical_plan(ctx, ds.tp(), ds.query_block_offset()),
        // `Schema.Clone` keeps the keys but not the unique keys.
        sp: LogicalSchemaProducer::new(Some(ds.schema(&ctx.arena).clone_schema())),
        is_cluster_table: ds.is_cluster_table,
        table: ds.table.as_ref().map(Arc::clone),
        table_info: Arc::clone(&ds.table_info),
        columns: ds.columns.clone(),
        db_name: ds.db_name.clone(),
        table_as_name: ds.table_as_name.clone(),
        pushed_down_conds: ds.pushed_down_conds.clone(),
        all_conds: ds.all_conds.clone(),
        possible_access_paths,
        all_possible_access_paths: all_access_paths,
        partition_def_idx: ds.partition_def_idx,
        physical_table_id: ds.physical_table_id,
        partition_names: ds.partition_names.clone(),
        handle_cols: ds.handle_cols.clone(),
        un_mutable_handle_cols: ds.un_mutable_handle_cols.clone(),
        tbl_cols: ds.tbl_cols.clone(),
        cached_part_names: std::sync::OnceLock::new(),
        tbl_cols_by_id: ds.tbl_cols_by_id.clone(),
        common_handle_cols: ds.common_handle_cols.clone(),
        common_handle_lens: ds.common_handle_lens.clone(),
        prefer_store_type: ds.prefer_store_type,
        prefer_partitions: ds.prefer_partitions.clone(),
        sample_info: ds.sample_info.clone(),
        index_hints: ds.index_hints.clone(),
        index_merge_hints: ds.index_merge_hints.clone(),
        is_for_update_read: ds.is_for_update_read,
        contain_expr_prefix_uk: ds.contain_expr_prefix_uk,
        cols_requiring_full_len: ds.cols_requiring_full_len.clone(),
        cols_requiring_full_len_set: ds.cols_requiring_full_len_set,
        access_path_min_selectivity: ds.access_path_min_selectivity,
        interesting_columns: ds.interesting_columns.clone(),
        statistic_table: ds.statistic_table.as_ref().map(Arc::clone),
        table_stats: ds.table_stats.as_ref().map(Arc::clone),
        tbl_col_hists: ds.tbl_col_hists.as_ref().map(Arc::clone),
    }
}

// go: appendEliminateSingleMaxMinTrace L1
fn append_eliminate_single_max_min_trace(
    agg: TraceId,
    agg_func_name: &str,
    sel: Option<TraceId>,
    sort: Option<TraceId>,
    limit: TraceId,
    opt: &LogicalOptimizeOp,
) {
    let action = || {
        let mut buffer = String::new();
        if let Some(sel) = sel {
            let _ = write!(buffer, "add {}_{},", sel.0, sel.1);
        }
        if let Some(sort) = sort {
            let _ = write!(buffer, "add {}_{},", sort.0, sort.1);
        }
        let _ = write!(
            buffer,
            "add {}_{} during eliminating {}_{} {agg_func_name} function",
            limit.0, limit.1, agg.0, agg.1
        );
        buffer
    };
    let reason = || {
        let mut buffer = format!(
            "{}_{} has only one function[{agg_func_name}] without group by",
            agg.0, agg.1
        );
        if sel.is_some() {
            let _ = write!(
                buffer,
                ", the columns in {}_{} shouldn't be NULL and needs NULL to be filtered out",
                agg.0, agg.1
            );
        }
        if sort.is_some() {
            let _ = write!(
                buffer,
                ", the columns in {}_{} should be sorted",
                agg.0, agg.1
            );
        }
        buffer
    };
    opt.append_step_to_current(agg.1 as isize, agg.0, reason, action);
}

// go: appendEliminateMultiMinMaxTraceStep L1
fn append_eliminate_multi_min_max_trace_step(
    origin_agg: TraceId,
    aggs: &[TraceId],
    joins: &[TraceId],
    opt: &LogicalOptimizeOp,
) {
    let action = || {
        let mut buffer = format!("{}_{} splited into [", origin_agg.0, origin_agg.1);
        for (i, agg) in aggs.iter().enumerate() {
            if i > 0 {
                buffer.push(',');
            }
            let _ = write!(buffer, "{}_{}", agg.0, agg.1);
        }
        buffer.push_str("], and add [");
        for (i, join) in joins.iter().enumerate() {
            if i > 0 {
                buffer.push(',');
            }
            let _ = write!(buffer, "{}_{}", join.0, join.1);
        }
        let _ = write!(
            buffer,
            "] to connect them during eliminating {}_{} multi min/max functions",
            origin_agg.0, origin_agg.1
        );
        buffer
    };
    let reason = || {
        let mut buffer =
            String::from("each column is sorted and can benefit from index/primary key in [");
        for (i, agg) in aggs.iter().enumerate() {
            if i > 0 {
                buffer.push(',');
            }
            let _ = write!(buffer, "{}_{}", agg.0, agg.1);
        }
        buffer.push_str("] and none of them has group by clause");
        buffer
    };
    opt.append_step_to_current(origin_agg.1 as isize, origin_agg.0, reason, action);
}

impl LogicalOptRule for MaxMinEliminator {
    /// Optimize implements base.LogicalOptRule.<0th> interface.
    // go: MaxMinEliminator.Optimize L1 [M-PLAN, M-CTX]
    fn optimize(
        &self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        opt: &LogicalOptimizeOp,
    ) -> Result<(PlanId, bool), Error> {
        let plan_changed = false;
        let res = self.eliminate_max_min(ctx, p, opt)?;
        Ok((res, plan_changed))
    }

    /// Name implements base.LogicalOptRule.<1st> interface.
    // go: MaxMinEliminator.Name L1
    fn name(&self) -> &'static str {
        "max_min_eliminate"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_base::kv::TiKV;
    use tidb_expression::Constant;
    use tidb_expression::scalar_function::new_function;
    use tidb_model::{ColumnInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_parser::types::UnspecifiedLength;
    use tidb_sessionctx::exprstatic as es;
    use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
    use tidb_types::datum::new_int_datum;

    use crate::core::stats::PathAliases;
    use crate::util::AccessPath;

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

    fn make_col(uid: i64, id: i64, name: &str) -> Arc<Column> {
        Arc::new(Column {
            unique_id: uid,
            id,
            ret_type: Arc::new(new_field_type(mysql::TypeLong)),
            orig_name: name.to_owned(),
            ..Column::default()
        })
    }

    fn make_ds(ctx: &mut PlanCtx<'_>, col_a: Arc<Column>, col_b: Arc<Column>) -> PlanId {
        let idx_b = Arc::new(IndexInfo {
            id: 1,
            name: CIStr::new("idx_b"),
            columns: Some(vec![IndexColumn {
                name: CIStr::new("b"),
                offset: 1,
                length: UnspecifiedLength,
                use_changing_type: false,
            }]),
            state: StatePublic,
            ..IndexInfo::default()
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
                    field_type: new_field_type(mysql::TypeLong),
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
            indices: Some(vec![Arc::clone(&idx_b)]),
            state: StatePublic,
            ..TableInfo::default()
        });
        let schema = new_schema(vec![Arc::clone(&col_a), Arc::clone(&col_b)]);
        let mut ds = DataSource::init(
            ctx,
            Arc::clone(&tbl),
            CIStr::new("test"),
            tbl.columns.clone().unwrap(),
            schema,
            0,
        );
        let p_table = AccessPath {
            is_int_handle_path: true,
            store_type: TiKV,
            ..AccessPath::default()
        };
        let p_idx = AccessPath {
            index: Some(idx_b),
            full_idx_cols: vec![Some(col_b)],
            full_idx_col_lens: vec![UnspecifiedLength],
            store_type: TiKV,
            ..AccessPath::default()
        };
        // Original DataSource has pruned possible_access_paths to only 1 path,
        // while all_possible_access_paths has both.
        ds.possible_access_paths = vec![p_table.clone()];
        ds.all_possible_access_paths = vec![p_table, p_idx];
        ctx.arena.alloc(Box::new(ds))
    }

    #[test]
    fn clone_sub_plans_preserves_plan_id_order_and_all_access_paths() {
        let mut vars = SessionVars::new(Box::new(DummyAcc));
        let mut ctx = PlanCtx::new(&mut vars, es::new_expr_context(vec![]));
        let col_a = make_col(1, 1, "test.t.a");
        let col_b = make_col(2, 2, "test.t.b");
        let ds_id = make_ds(&mut ctx, col_a, col_b);
        let mut sel = LogicalSelection::init(Vec::new(), &ctx, 0);
        sel.set_children(vec![ds_id]);
        let sel_id = ctx.arena.alloc(Box::new(sel));

        let cloned_sel_id = MaxMinEliminator.clone_sub_plans(&mut ctx, sel_id);
        let cloned_sel = ctx.arena.get(cloned_sel_id);
        let cloned_ds_id = cloned_sel.children()[0];
        let cloned_ds = ctx
            .arena
            .get(cloned_ds_id)
            .as_any()
            .downcast_ref::<DataSource>()
            .expect("cloned child is DataSource");

        // D09.9 spec §4.2 & §7.3: Selection is allocated before recursing to DataSource.
        assert!(
            cloned_sel.id() < cloned_ds.id(),
            "expected cloned Selection id ({}) < cloned DataSource id ({})",
            cloned_sel.id(),
            cloned_ds.id()
        );
        // D09.9 spec §4.6 & §7.3: PossibleAccessPaths equals AllPossibleAccessPaths.
        assert_eq!(cloned_ds.all_possible_access_paths.len(), 2);
        assert_eq!(cloned_ds.possible_access_paths.len(), 2);
        // D10.2 PathAliases restores the identity mapping cleanly.
        assert!(PathAliases::path_aliases_of(cloned_ds).is_ok());
    }

    #[test]
    fn check_col_can_use_index_builds_the_in_of_merged_points() {
        let mut vars = SessionVars::new(Box::new(DummyAcc));
        let mut ctx = PlanCtx::new(&mut vars, es::new_expr_context(vec![]));
        let col_a = make_col(1, 1, "test.t.a");
        let col_b = make_col(2, 2, "test.t.b");
        let ds_id = make_ds(&mut ctx, col_a, Arc::clone(&col_b));

        // Build `(b = 1 OR b = 2) AND (b = 2 OR b = 1 OR b = 3)`:
        // ranger intersects the two multi-point DNF items on `b` into `{1, 2}` and calls
        // `points2_eq_or_in_cond` -> `new_function("in")` (the IN function class, D08.9; a
        // boundary error until it was ported, which the rule propagates instead of swallowing).
        // Every condition is an access condition of `idx_b`, whose first column is `b`.
        let b_expr = Expr::Column((*col_b).clone()).into_ref();
        let c1 = Expr::Constant(Constant::new(
            new_int_datum(1),
            new_field_type(mysql::TypeLonglong),
        ))
        .into_ref();
        let c2 = Expr::Constant(Constant::new(
            new_int_datum(2),
            new_field_type(mysql::TypeLonglong),
        ))
        .into_ref();
        let c3 = Expr::Constant(Constant::new(
            new_int_datum(3),
            new_field_type(mysql::TypeLonglong),
        ))
        .into_ref();
        let eq1 = new_function(
            &*ctx.expr_ctx,
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![Arc::clone(&b_expr), c1],
        )
        .unwrap();
        let eq2 = new_function(
            &*ctx.expr_ctx,
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![Arc::clone(&b_expr), c2],
        )
        .unwrap();
        let eq3 = new_function(
            &*ctx.expr_ctx,
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![b_expr, c3],
        )
        .unwrap();
        let or1 = new_function(
            &*ctx.expr_ctx,
            ast::LogicOr,
            new_field_type(mysql::TypeTiny),
            vec![Arc::clone(&eq1), Arc::clone(&eq2)],
        )
        .unwrap();
        let or2_inner = new_function(
            &*ctx.expr_ctx,
            ast::LogicOr,
            new_field_type(mysql::TypeTiny),
            vec![eq2, eq3],
        )
        .unwrap();
        let or2 = new_function(
            &*ctx.expr_ctx,
            ast::LogicOr,
            new_field_type(mysql::TypeTiny),
            vec![eq1, or2_inner],
        )
        .unwrap();

        let can = MaxMinEliminator
            .check_col_can_use_index(&ctx, ds_id, &col_b, vec![or1, or2])
            .expect("the ranger builds the IN of the merged points");
        assert!(can);
    }

    #[test]
    fn check_col_can_use_index_handles_pruned_trailing_index_column_without_panicking() {
        let mut vars = SessionVars::new(Box::new(DummyAcc));
        let mut ctx = PlanCtx::new(&mut vars, es::new_expr_context(vec![]));
        let col_a = make_col(1, 1, "test.t.a");
        let col_b = make_col(2, 2, "test.t.b");
        let col_c = make_col(3, 3, "test.t.c");
        let ds_id = make_ds(&mut ctx, Arc::clone(&col_a), Arc::clone(&col_b));

        // Simulate column pruning removing the trailing index column: FullIdxCols = [Some(col_b), None].
        {
            let ds = ctx
                .arena
                .get_mut(ds_id)
                .as_any_mut()
                .downcast_mut::<DataSource>()
                .unwrap();
            let idx_path = ds
                .all_possible_access_paths
                .iter_mut()
                .find(|p| !p.is_int_handle_path)
                .unwrap();
            idx_path.full_idx_cols = vec![Some(Arc::clone(&col_b)), None];
            idx_path.full_idx_col_lens = vec![-1, -1];
        }

        // Leading column `col_b` still matches the index without panicking on trailing `None`.
        assert!(
            MaxMinEliminator
                .check_col_can_use_index(&ctx, ds_id, &col_b, Vec::new())
                .unwrap()
        );
        // Unrelated column `col_c` returns false without panicking even with `b = 1` equality
        // pushing `eq_cond_count` onto the pruned slot `index 1`.
        let eq_b = new_function(
            &*ctx.expr_ctx,
            ast::EQ,
            new_field_type(mysql::TypeTiny),
            vec![
                Expr::Column((*col_b).clone()).into_ref(),
                Expr::Constant(Constant::new(
                    new_int_datum(1),
                    new_field_type(mysql::TypeLonglong),
                ))
                .into_ref(),
            ],
        )
        .unwrap();
        assert!(
            !MaxMinEliminator
                .check_col_can_use_index(&ctx, ds_id, &col_c, vec![eq_b])
                .unwrap()
        );
    }
}
