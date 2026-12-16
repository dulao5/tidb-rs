//! go-file: pkg/planner/core/operator/logicalop/logical_apply.go
//!
//! `LogicalApply`: correlated subquery apply operator (block D09.6).

use std::collections::HashMap;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::mysql::TypeTiny;
use tidb_expression::scalar_function::new_function_internal;
use tidb_expression::{Column, CorrelatedColumn, Expr, ExprRef, Schema};
use tidb_parser::ast::funcs as ast_funcs;
use tidb_types::field_type::new_field_type;

use crate::arena::{PlanArena, PlanId};
use crate::base::{self, LogicalKind, LogicalPlan, ReplaceMap};
use crate::cardinality::cross_estimation::SelectionFactor;
use crate::cardinality::join::estimate_full_join_row_count;
use crate::cardinality::ndv::estimate_cols_ndv_with_matched_len;
use crate::logicalop::base_logical_plan::{self, BaseLogicalPlan};
use crate::logicalop::logical_join::{JoinType, LogicalJoin};
use crate::logicalop::logical_schema_producer::LogicalSchemaProducer;
use crate::physicalop::PhysicalPlanRef;
use crate::planctx::PlanCtx;
use crate::property::{GroupNDV, PhysicalProperty, StatsInfo};
use crate::util::coreusage::extract_cor_columns_by_schema4_logical_plan;
use crate::util::fixcontrol::{Fix45822, get_bool_with_default};
use crate::util::logicaltrace::{apply_eliminate_trace_step, trace_id};
use crate::util::optimizetrace::LogicalOptimizeOp;

/// `plancodec.TypeApply`.
pub const TYPE_APPLY: &str = "Apply";

/// LogicalApply gets one row from outer executor and gets one row from inner executor
/// according to outer row.
#[derive(Debug)]
pub struct LogicalApply {
    /// Embedded `LogicalJoin`.
    pub join: LogicalJoin,

    /// Correlated columns referenced by the inner child from the outer child.
    pub cor_cols: Vec<Arc<CorrelatedColumn>>,
    /// NoDecorrelate is from `/*+ no_decorrelate() */` hint.
    pub no_decorrelate: bool,
    /// IsLateral indicates this Apply came from a LATERAL join (not a scalar correlated subquery).
    pub is_lateral: bool,
}

impl Deref for LogicalApply {
    type Target = LogicalJoin;

    // glue: M-SELF (Go struct embedding of LogicalJoin)
    fn deref(&self) -> &LogicalJoin {
        &self.join
    }
}

impl DerefMut for LogicalApply {
    // glue: M-SELF (Go struct embedding of LogicalJoin)
    fn deref_mut(&mut self) -> &mut LogicalJoin {
        &mut self.join
    }
}

impl LogicalApply {
    /// Init initializes LogicalApply.
    // go: LogicalApply.Init L1 [M-SELF, M-CTX]
    pub fn init(ctx: &mut PlanCtx<'_>, offset: isize) -> LogicalApply {
        let mut join = LogicalJoin::init(ctx, offset);
        join.base.plan.set_tp(TYPE_APPLY);
        LogicalApply {
            join,
            cor_cols: Vec::new(),
            no_decorrelate: false,
            is_lateral: false,
        }
    }

    /// Wraps an already-constructed `LogicalJoin` as a `LogicalApply` (`ap.SetTP(TypeApply)`).
    // glue: Go composite literal `&LogicalApply{LogicalJoin: *join, NoDecorrelate: ...}`
    pub fn from_join(mut join: LogicalJoin, no_decorrelate: bool) -> LogicalApply {
        join.base.plan.set_tp(TYPE_APPLY);
        LogicalApply {
            join,
            cor_cols: Vec::new(),
            no_decorrelate,
            is_lateral: false,
        }
    }

    /// CanPullUpAgg checks if an apply can pull an aggregation up.
    // go: LogicalApply.CanPullUpAgg L1 [M-PLAN]
    pub fn can_pull_up_agg(&self, arena: &PlanArena) -> bool {
        if self.join.join_type != JoinType::InnerJoin
            && self.join.join_type != JoinType::LeftOuterJoin
        {
            return false;
        }
        if self.join.equal_conditions.len()
            + self.join.left_conditions.len()
            + self.join.right_conditions.len()
            + self.join.other_conditions.len()
            > 0
        {
            return false;
        }
        !arena
            .get(self.join.base.children[0])
            .schema(arena)
            .keys
            .is_empty()
    }

    /// DeCorColFromEqExpr checks whether it's an equal condition of form `col = correlated col`.
    /// If so we will change the decorrelated column to normal column to make a new equal condition.
    // go: LogicalApply.DeCorColFromEqExpr L1 [M-CTX, M-PLAN]
    pub fn decor_col_from_eq_expr(&self, ctx: &PlanCtx<'_>, expr: &ExprRef) -> Option<ExprRef> {
        let sf = expr.as_scalar_function()?;
        if sf.func_name.l != ast_funcs::EQ {
            return None;
        }
        let args = sf.get_args();
        if args.len() != 2 {
            return None;
        }
        let self_schema = self.schema(&ctx.arena);
        if matches!(&*args[0], Expr::Column(_)) && matches!(&*args[1], Expr::CorrelatedColumn(_)) {
            let ret = args[1].decorrelate(self_schema);
            if matches!(&*ret, Expr::CorrelatedColumn(_)) {
                return None;
            }
            // Make sure the equal condition's left side is the join's left join key, right is the right key.
            return new_function_internal(
                &*ctx.expr_ctx,
                ast_funcs::EQ,
                new_field_type(TypeTiny),
                vec![ret, Arc::clone(&args[0])],
            );
        }
        if matches!(&*args[0], Expr::CorrelatedColumn(_)) && matches!(&*args[1], Expr::Column(_)) {
            let ret = args[0].decorrelate(self_schema);
            if matches!(&*ret, Expr::CorrelatedColumn(_)) {
                return None;
            }
            return new_function_internal(
                &*ctx.expr_ctx,
                ast_funcs::EQ,
                new_field_type(TypeTiny),
                vec![ret, Arc::clone(&args[1])],
            );
        }
        None
    }

    // go: LogicalApply.getGroupNDVs L1
    fn get_group_ndvs(
        &self,
        col_groups: &[Vec<Arc<Column>>],
        child_stats: &[Arc<StatsInfo>],
    ) -> Vec<GroupNDV> {
        if !col_groups.is_empty()
            && matches!(
                self.join.join_type,
                JoinType::LeftOuterSemiJoin
                    | JoinType::AntiLeftOuterSemiJoin
                    | JoinType::LeftOuterJoin
            )
        {
            return child_stats[0].group_ndvs.clone();
        }
        Vec::new()
    }
}

/// findChildFullSchema returns the FullSchema of p if it is a LogicalJoin or LogicalApply
/// (possibly wrapped by LogicalSelection from ON clauses). Used during column pruning to
/// find redundant USING/NATURAL columns from the left child so that LATERAL correlation
/// extraction sees them.
// go: findChildFullSchema L1 [M-PLAN]
fn find_child_full_schema(arena: &PlanArena, mut p: PlanId) -> Option<&Schema> {
    loop {
        let node = arena.get(p);
        match node.kind() {
            LogicalKind::Join => {
                let x = arena.downcast_ref::<LogicalJoin>(p).expect("LogicalJoin");
                return x.full_schema.as_ref();
            }
            LogicalKind::Apply => {
                let x = arena.downcast_ref::<LogicalApply>(p).expect("LogicalApply");
                return x.join.full_schema.as_ref();
            }
            LogicalKind::Selection => {
                let children = node.children();
                if children.len() != 1 {
                    return None;
                }
                p = children[0];
            }
            _ => return None,
        }
    }
}

// go-exception: EXC.B LogicalApply.Hash64 (cascades base.HashEquals; D08.1 spec §4 item 2)
// go-exception: EXC.B LogicalApply.Equals (cascades base.HashEquals; D08.1 spec §4 item 2)

impl LogicalPlan for LogicalApply {
    // glue: M-SELF (LogicalApply embeds LogicalJoin which embeds BaseLogicalPlan + LogicalSchemaProducer)
    fn kind(&self) -> LogicalKind {
        LogicalKind::Apply
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }
    fn base(&self) -> &BaseLogicalPlan {
        &self.join.base
    }
    fn base_mut(&mut self) -> &mut BaseLogicalPlan {
        &mut self.join.base
    }
    fn schema_producer(&self) -> Option<&LogicalSchemaProducer> {
        Some(&self.join.sp)
    }
    fn schema_producer_mut(&mut self) -> Option<&mut LogicalSchemaProducer> {
        Some(&mut self.join.sp)
    }

    /// ExplainInfo implements Plan interface.
    // go: LogicalApply.ExplainInfo L1
    fn explain_info(&self, ctx: &PlanCtx<'_>) -> Result<String, Error> {
        self.join.explain_info(ctx)
    }

    /// ExtractFD implements the base.LogicalPlan.<22nd> interface.
    // go: LogicalApply.ExtractFD L1 [M-PLAN, M-MAPORDER]
    fn extract_fd(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        _this: PlanId,
    ) -> Result<crate::funcdep::FDSet, Error> {
        let inner_plan = self.join.base.children[1];
        // build the join correlated equal condition for apply join, this equal condition is used for deriving the transitive FD between outer and inner side.
        let correlated_cols =
            crate::util::coreusage::extract_correlated_cols4_logical_plan(&ctx.arena, inner_plan);
        let mut seen = std::collections::HashSet::with_capacity(correlated_cols.len());
        let mut deduplicated_cor_cols = Vec::with_capacity(correlated_cols.len());
        for cc in correlated_cols {
            if seen.insert(cc.column.unique_id) {
                deduplicated_cor_cols.push(cc);
            }
        }
        let mut eq_cond = Vec::with_capacity(4);
        // for case like select (select t1.a from t2) from t1. <t1.a> will be assigned with new UniqueID after sub query projection is built.
        // we should distinguish them out, building the equivalence relationship from inner <t1.a> == outer <t1.a> in the apply-join for FD derivation.
        let inner_cols = ctx.arena.get(inner_plan).schema(&ctx.arena).columns.clone();
        for cc in &deduplicated_cor_cols {
            // for every correlated column, find the connection with the inner newly built column.
            for col in &inner_cols {
                if cc.column.unique_id == col.correlated_col_unique_id {
                    let ccc = Arc::new(Expr::Column(cc.column.clone()));
                    if let Some(cond) = new_function_internal(
                        &*ctx.expr_ctx,
                        ast_funcs::EQ,
                        new_field_type(TypeTiny),
                        vec![ccc, Arc::new(Expr::Column((**col).clone()))],
                    ) {
                        eq_cond.push(cond);
                    }
                }
            }
        }
        match self.join.join_type {
            JoinType::InnerJoin => self.join.extract_fd_for_inner_join(ctx, &eq_cond),
            JoinType::LeftOuterJoin | JoinType::RightOuterJoin => {
                self.join.extract_fd_for_outer_join(ctx, &eq_cond)
            }
            JoinType::SemiJoin => self.join.extract_fd_for_semi_join(ctx, &eq_cond),
            _ => Ok(crate::funcdep::FDSet::default()),
        }
    }

    /// ReplaceExprColumns implements base.LogicalPlan interface.
    // go: LogicalApply.ReplaceExprColumns L1
    fn replace_expr_columns(&mut self, replace: &ReplaceMap) {
        self.join.replace_expr_columns(replace);
        for co_col in &mut self.cor_cols {
            if let Some(dst) = replace.get(co_col.column.hash_code()) {
                // Keep `co_col.slot` intact so it continues to match inner `Expr::CorrelatedColumn`
                // references rewritten by `resolve_expr_and_replace` (Go: `coCol.Column = *dst`).
                Arc::make_mut(co_col).column = (**dst).clone();
            }
        }
    }

    /// PredicatePushDown is promoted from embedded `LogicalJoin`.
    // glue: Go promoted method LogicalJoin.PredicatePushDown
    fn predicate_push_down(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        predicates: Vec<ExprRef>,
        opt: &LogicalOptimizeOp,
    ) -> Result<(Vec<ExprRef>, PlanId), Error> {
        self.join.predicate_push_down(ctx, this, predicates, opt)
    }

    /// PruneColumns implements base.LogicalPlan.<2nd> interface.
    // go: LogicalApply.PruneColumns L1 [M-PLAN, M-CTX]
    fn prune_columns(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        parent_used_cols: Vec<Arc<Column>>,
        opt: &LogicalOptimizeOp,
    ) -> Result<PlanId, Error> {
        let (mut left_cols, right_cols) = self
            .join
            .extract_used_cols(&ctx.arena, parent_used_cols.clone());
        let allow_eliminate_apply =
            get_bool_with_default(&ctx.vars.state.optimizer_fix_control, Fix45822, true);
        // IMPORTANT: We can only eliminate Apply for scalar correlated subqueries (which have
        // MaxOneRow guarantee). For LATERAL joins (IsLateral=true), the subquery may return
        // multiple rows per left row, so eliminating the Apply would change result multiplicity.
        if allow_eliminate_apply
            && !self.is_lateral
            && right_cols.is_empty()
            && self.join.join_type == JoinType::LeftOuterJoin
        {
            let child1_tid = trace_id(ctx.arena.get(self.join.base.children[1]));
            apply_eliminate_trace_step(child1_tid, opt);
            let result_plan = self.join.base.children[0];
            return base::prune_columns(ctx, result_plan, parent_used_cols, opt);
        }

        // column pruning for child-1.
        let child1 = self.join.base.children[1];
        let new_child1 = base::prune_columns(ctx, child1, right_cols, opt)?;
        self.join.base.children[1] = new_child1;

        // Use FullSchema when available to capture redundant USING/NATURAL columns.
        let child0 = self.join.base.children[0];
        let outer_schema = find_child_full_schema(&ctx.arena, child0)
            .unwrap_or_else(|| ctx.arena.get(child0).schema(&ctx.arena))
            .clone_schema();
        self.cor_cols =
            extract_cor_columns_by_schema4_logical_plan(&ctx.arena, new_child1, &outer_schema);
        for col in &self.cor_cols {
            left_cols.push(Arc::new(col.column.clone()));
        }

        // column pruning for child-0.
        let new_child0 = base::prune_columns(ctx, child0, left_cols, opt)?;
        self.join.base.children[0] = new_child0;
        self.join.merge_schema(&ctx.arena);
        Ok(this)
    }

    /// BuildKeyInfo is promoted from embedded `LogicalJoin`, then recomputes `max_one_row`
    /// using `LogicalKind::Apply` (matching Go's `BaseLogicalPlan.BuildKeyInfo` dispatch on
    /// `p.self`, where Apply inherits `child0`'s `max_one_row` rather than `child0 && child1`).
    // glue: Go promoted method LogicalJoin.BuildKeyInfo (with BaseLogicalPlan.BuildKeyInfo self = LogicalApply)
    fn build_key_info(&mut self, ctx: &mut PlanCtx<'_>, _this: PlanId) -> Result<(), Error> {
        self.join.build_key_info(&mut ctx.arena);
        base_logical_plan::build_key_info(self, &ctx.arena);
        Ok(())
    }

    /// PushDownTopN is promoted from embedded `LogicalJoin`.
    // glue: Go promoted method LogicalJoin.PushDownTopN
    fn push_down_top_n(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        top_n: Option<PlanId>,
        opt: &LogicalOptimizeOp,
    ) -> Result<PlanId, Error> {
        self.join.push_down_top_n(ctx, this, top_n, opt)
    }

    /// ConstantPropagation is promoted from embedded `LogicalJoin`.
    // glue: Go promoted method LogicalJoin.ConstantPropagation
    fn constant_propagation(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        parent: Option<PlanId>,
        current_child_idx: usize,
        opt: &LogicalOptimizeOp,
    ) -> Result<Option<PlanId>, Error> {
        self.join
            .constant_propagation(ctx, this, parent, current_child_idx, opt)
    }

    /// ConvertOuterToInnerJoin is promoted from embedded `LogicalJoin`.
    // glue: Go promoted method LogicalJoin.ConvertOuterToInnerJoin
    fn convert_outer_to_inner_join(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        predicates: Vec<ExprRef>,
    ) -> Result<PlanId, Error> {
        self.join.convert_outer_to_inner_join(ctx, this, predicates)
    }

    /// PreparePossibleProperties is promoted from embedded `LogicalJoin`.
    // glue: Go promoted method LogicalJoin.PreparePossibleProperties
    fn prepare_possible_properties(
        &mut self,
        arena: &PlanArena,
        children_properties: Vec<Vec<Vec<Arc<Column>>>>,
    ) -> Vec<Vec<Arc<Column>>> {
        self.join
            .prepare_possible_properties(arena, children_properties)
    }

    /// DeriveStats implements base.LogicalPlan.<11th> interface.
    // go: LogicalApply.DeriveStats L1 [M-PLAN, M-CTX]
    fn derive_stats(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        _this: PlanId,
        child_stats: &[Arc<StatsInfo>],
        col_groups: &[Vec<Arc<Column>>],
    ) -> Result<Arc<StatsInfo>, Error> {
        if let Some(existing) = self.join.base.plan.stats_info() {
            let mut updated = (**existing).clone();
            updated.group_ndvs = self.get_group_ndvs(col_groups, child_stats);
            let arc = Arc::new(updated);
            self.join.base.plan.set_stats(Some(Arc::clone(&arc)));
            return Ok(arc);
        }
        let left_profile = &child_stats[0];
        let right_profile = &child_stats[1];
        let child0 = self.join.base.children[0];
        let child1 = self.join.base.children[1];
        let child0_schema = ctx.arena.get(child0).schema(&ctx.arena);
        let child1_schema = ctx.arena.get(child1).schema(&ctx.arena);

        let mut row_count = left_profile.row_count;
        if self.is_lateral
            && (self.join.join_type == JoinType::InnerJoin
                || self.join.join_type == JoinType::LeftOuterJoin)
        {
            let (left_join_keys, right_join_keys, _, _) = self.join.get_join_keys();
            if !left_join_keys.is_empty() {
                self.join.equal_cond_out_cnt = estimate_full_join_row_count(
                    ctx,
                    false,
                    left_profile,
                    right_profile,
                    &left_join_keys,
                    &right_join_keys,
                    child0_schema,
                    child1_schema,
                    &[],
                    &[],
                );
                row_count = self.join.equal_cond_out_cnt;
            } else if !self.cor_cols.is_empty() {
                let outer_cols: Vec<Arc<Column>> = self
                    .cor_cols
                    .iter()
                    .map(|c| Arc::new(c.column.clone()))
                    .collect();
                let left_schema =
                    find_child_full_schema(&ctx.arena, child0).unwrap_or(child0_schema);
                let (outer_ndv, _) =
                    estimate_cols_ndv_with_matched_len(&outer_cols, left_schema, left_profile);
                row_count = left_profile.row_count * right_profile.row_count / outer_ndv.max(1.0);
            } else {
                row_count = left_profile.row_count * right_profile.row_count;
            }
            if self.join.join_type == JoinType::LeftOuterJoin {
                row_count = row_count.max(left_profile.row_count);
            }
        } else if self.is_lateral
            && (self.join.join_type == JoinType::SemiJoin
                || self.join.join_type == JoinType::AntiSemiJoin)
        {
            row_count *= SelectionFactor;
        }

        let self_schema = self.schema(&ctx.arena);
        let mut col_ndvs = HashMap::with_capacity(self_schema.len());
        for (&id, &c) in &left_profile.col_ndvs {
            col_ndvs.insert(id, c);
        }
        if self.join.join_type == JoinType::LeftOuterSemiJoin
            || self.join.join_type == JoinType::AntiLeftOuterSemiJoin
        {
            if let Some(last) = self_schema.columns.last() {
                col_ndvs.insert(last.unique_id, 2.0);
            }
        } else {
            for col in self_schema.columns.iter().skip(child0_schema.len()) {
                col_ndvs.insert(col.unique_id, left_profile.row_count);
            }
        }
        let stats = Arc::new(StatsInfo {
            row_count,
            col_ndvs,
            group_ndvs: self.get_group_ndvs(col_groups, child_stats),
            ..Default::default()
        });
        self.join.base.plan.set_stats(Some(Arc::clone(&stats)));
        Ok(stats)
    }

    /// ExtractColGroups implements base.LogicalPlan.<12th> interface.
    // go: LogicalApply.ExtractColGroups L1 [M-PLAN]
    fn extract_col_groups(
        &self,
        arena: &PlanArena,
        col_groups: &[Vec<Arc<Column>>],
    ) -> Vec<Vec<Arc<Column>>> {
        let outer_schema = if matches!(
            self.join.join_type,
            JoinType::LeftOuterJoin | JoinType::LeftOuterSemiJoin | JoinType::AntiLeftOuterSemiJoin
        ) {
            Some(arena.get(self.join.base.children[0]).schema(arena))
        } else {
            None
        };
        let Some(outer_schema) = outer_schema else {
            return Vec::new();
        };
        if col_groups.is_empty() {
            return Vec::new();
        }
        let (_, offsets) = outer_schema.extract_col_groups(col_groups);
        let Some(offsets) = offsets else {
            return Vec::new();
        };
        if offsets.is_empty() {
            return Vec::new();
        }
        offsets
            .into_iter()
            .map(|offset| col_groups[offset].clone())
            .collect()
    }

    /// ExhaustPhysicalPlans implements base.LogicalPlan.<14th> interface.
    // go: LogicalApply.ExhaustPhysicalPlans L1 [M-CTX]
    fn exhaust_physical_plans(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        _this: PlanId,
        prop: &PhysicalProperty,
    ) -> Result<(Vec<PhysicalPlanRef>, bool), Error> {
        crate::core::exhaust_physical_plans::exhaust_physical_plans4_logical_apply(self, ctx, prop)
    }

    /// ExtractCorrelatedCols implements base.LogicalPlan.<15th> interface.
    // glue: LogicalApply without arena (prefer extract_correlated_cols_in)
    fn extract_correlated_cols(&self) -> Vec<Arc<CorrelatedColumn>> {
        self.join.extract_correlated_cols()
    }

    /// ExtractCorrelatedCols with arena access: removes correlated columns bound by child[0].
    // go: LogicalApply.ExtractCorrelatedCols L1 [M-PLAN]
    fn extract_correlated_cols_in(&self, arena: &PlanArena) -> Vec<Arc<CorrelatedColumn>> {
        let mut cor_cols = self.join.extract_correlated_cols();
        let left_schema = arena.get(self.join.base.children[0]).schema(arena);
        cor_cols.retain(|c| !left_schema.contains(&c.column));
        cor_cols
    }
}
