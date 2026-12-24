//! go-file: pkg/planner/core/operator/logicalop/logical_join.go
//!
//! `LogicalJoin`: the logical join operator (the join builder, block D09.3 part A:
//! `specs/D09.3-join-build/spec.md` §3.1). `Conds2TableDual` and `AppendAddSelectionTraceStep`
//! came earlier with the single-table predicate push down (VS1-23).
//!
//! Mapping (spec §4.1, §4.2):
//! - `JoinType` is a `#[repr(u8)]` enum with Go's values (`conflict_detector.go` depends on
//!   them); Go's `init()` assertion is a compile-time assertion.
//! - `EqualConditions` / `NAEQConditions` (`[]*expression.ScalarFunction`) are `Vec<ExprRef>`
//!   whose elements are all scalar functions (asserted where they are read).
//! - `HintInfo *utilhint.PlanHints` is `Option<Arc<PlanHints>>` (set only when a hint is used).
//! - The interface methods Go overrides are all written out (spec §4.2 item 3): the ones whose
//!   blocks are not ported return their block's `blocked(...)` instead of falling back to the
//!   `BaseLogicalPlan` default. `ExtractCorrelatedCols`, `ExtractColGroups` and
//!   `PreparePossibleProperties` are ported (their trait methods return no `Result`, and
//!   their dependencies are ready; spec §5 item 3).
//! - Cascades-only methods (`Shallow`, `ExtractJoinKeys`) are not ported (`EXC.B`).
//! - Part B (logical optimization: predicate push down, constant propagation, the outer to
//!   inner join conversion, column pruning, TopN push down; spec §3.2, §10) is ported. Part C
//!   (`Decorrelate`, `ColumnSubstituteAll`) comes with its task; part E (the MPP hint checks,
//!   `core/logical_plan_builder.rs`) came with the physical join plans (VS-Join work item
//!   VSJ-03), which `ExhaustPhysicalPlans` calls.

use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_base::errors::RedactLogDisable;
use tidb_base::mysql::{TypeTiny, has_not_null_flag};
use tidb_expression::aggregation::new_agg_func_desc;
use tidb_expression::constant_fold::maybe_over_optimized4_plan_cache;
use tidb_expression::constant_propagation::{prop_const_over_outer_join, propagate_constant};
use tidb_expression::expression::is_eq_cond_from_in;
use tidb_expression::scalar_function::{new_function, new_function_internal};
use tidb_expression::schema::expr_from_schema;
use tidb_expression::util::{
    build_not_null_expr, column_substitute_all, derive_relaxed_filters_from_dnf, extract_columns,
    extract_cor_columns, extract_filters_from_dnfs, remove_dup_exprs,
};
use tidb_expression::{
    Column, CorrelatedColumn, Expr, ExprRef, Schema, column2_exprs, merge_schema, new_schema,
    scalar_funcs_2_exprs, sort_columns,
};
use tidb_parser::ast::funcs as ast_funcs;
use tidb_sessionctx::stmtctx::type_ctx_or_default;
use tidb_types::datum::Datum;
use tidb_types::field_name::NameSlice;
use tidb_types::field_type::new_field_type;

use crate::arena::{PlanArena, PlanId};
use crate::base::{self, LogicalKind, LogicalPlan, ReplaceMap};
use crate::cardinality::cross_estimation::SelectionFactor;
use crate::core::constraint::delete_true_exprs_by_schema;
use crate::core::rule::rule_build_key_info::build_key_info;
use crate::core::rule_util::resolve_expr_and_replace;
use crate::hint::hint::{
    PlanHints, PreferBCJoin, PreferHJBuild, PreferHJProbe, PreferHashJoin, PreferINLHJ, PreferINLJ,
    PreferINLMJ, PreferLeftAsHJBuild, PreferLeftAsHJProbe, PreferLeftAsINLHJInner,
    PreferLeftAsINLJInner, PreferLeftAsINLMJInner, PreferMergeJoin, PreferNoHashJoin,
    PreferNoIndexHashJoin, PreferNoIndexJoin, PreferNoIndexMergeJoin, PreferNoMergeJoin,
    PreferRewriteSemiJoin, PreferRightAsHJBuild, PreferRightAsHJProbe, PreferRightAsINLHJInner,
    PreferRightAsINLJInner, PreferRightAsINLMJInner, PreferShuffleJoin,
};
use crate::logicalop::base_logical_plan::{BaseLogicalPlan, new_base_logical_plan};
use crate::logicalop::logical_plans_misc::add_selection;
use crate::logicalop::logical_schema_producer::{self, LogicalSchemaProducer};
use crate::logicalop::logical_selection::append_table_dual_trace_step;
use crate::logicalop::{
    LogicalAggregation, LogicalProjection, LogicalSelection, LogicalSort, LogicalTableDual,
    LogicalTopN,
};
use crate::physicalop::PhysicalPlanRef;
use crate::planctx::PlanCtx;
use crate::property::{
    GroupNDV, MPPPartitionColumn, PhysicalProperty, StatsInfo, get_collate_id_by_name_for_partition,
};
use crate::util::ByItems;
use crate::util::logicaltrace::{TraceId, trace_id};
use crate::util::misc::extract_table_alias;
use crate::util::null_misc::{is_null_rejected, reset_not_null_flag};
use crate::util::optimizetrace::LogicalOptimizeOp;

/// `plancodec.TypeJoin` (D14.2).
pub const TYPE_JOIN: &str = "Join";

/// JoinType contains CrossJoin, InnerJoin, LeftOuterJoin, RightOuterJoin, SemiJoin, AntiJoin.
#[repr(u8)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum JoinType {
    /// InnerJoin means inner join.
    #[default]
    InnerJoin = 0,
    /// LeftOuterJoin means left join.
    LeftOuterJoin = 1,
    /// RightOuterJoin means right join.
    RightOuterJoin = 2,
    /// SemiJoin means if row a in table A matches some rows in B, just output a.
    SemiJoin = 3,
    /// AntiSemiJoin means if row a in table A does not match any row in B, then output a.
    AntiSemiJoin = 4,
    /// LeftOuterSemiJoin means if row a in table A matches some rows in B, output (a, true), otherwise, output (a, false).
    LeftOuterSemiJoin = 5,
    /// AntiLeftOuterSemiJoin means if row a in table A matches some rows in B, output (a, false), otherwise, output (a, true).
    AntiLeftOuterSemiJoin = 6,
}

// NOTE: keep JoinType value unchanged, because they are used in conflict_detector.go
// go: init L2 (compile-time assertion instead of intest.Assert at init)
const _: () = assert!(
    JoinType::InnerJoin as u8 == 0
        && JoinType::LeftOuterJoin as u8 == 1
        && JoinType::RightOuterJoin as u8 == 2
        && JoinType::SemiJoin as u8 == 3
        && JoinType::AntiSemiJoin as u8 == 4
        && JoinType::LeftOuterSemiJoin as u8 == 5
        && JoinType::AntiLeftOuterSemiJoin as u8 == 6
);

impl JoinType {
    /// IsOuterJoin returns if this joiner is an outer joiner
    // go: JoinType.IsOuterJoin L1
    pub fn is_outer_join(self) -> bool {
        self == JoinType::LeftOuterJoin
            || self == JoinType::RightOuterJoin
            || self == JoinType::LeftOuterSemiJoin
            || self == JoinType::AntiLeftOuterSemiJoin
    }

    /// IsSemiJoin returns if this joiner is a semi/anti-semi joiner
    // go: JoinType.IsSemiJoin L1
    pub fn is_semi_join(self) -> bool {
        self == JoinType::SemiJoin
            || self == JoinType::AntiSemiJoin
            || self == JoinType::LeftOuterSemiJoin
            || self == JoinType::AntiLeftOuterSemiJoin
    }

    /// `String()` (`M-NAME`). Go's default arm ("unsupported join type") cannot be reached:
    /// the enum has no other value.
    // go: JoinType.String L1 [M-NAME]
    pub fn string(self) -> &'static str {
        match self {
            JoinType::InnerJoin => "inner join",
            JoinType::LeftOuterJoin => "left outer join",
            JoinType::RightOuterJoin => "right outer join",
            JoinType::SemiJoin => "semi join",
            JoinType::AntiSemiJoin => "anti semi join",
            JoinType::LeftOuterSemiJoin => "left outer semi join",
            JoinType::AntiLeftOuterSemiJoin => "anti left outer semi join",
        }
    }
}

/// LogicalJoin is the logical join plan.
#[derive(Debug)]
pub struct LogicalJoin {
    /// Embedded `BaseLogicalPlan` (via `LogicalSchemaProducer`).
    pub base: BaseLogicalPlan,
    /// Embedded `LogicalSchemaProducer`.
    pub sp: LogicalSchemaProducer,

    pub join_type: JoinType,
    pub reordered: bool,
    pub cartesian_join: bool,
    pub straight_join: bool,

    /// HintInfo stores the join algorithm hint information specified by client.
    pub hint_info: Option<Arc<PlanHints>>,
    pub prefer_join_type: u64,
    pub prefer_join_order: bool,
    pub left_prefer_join_type: u64,
    pub right_prefer_join_type: u64,

    /// Every element is a `*expression.ScalarFunction`.
    pub equal_conditions: Vec<ExprRef>,
    /// NAEQConditions means null aware equal conditions, which is used for null aware semi
    /// joins. Every element is a `*expression.ScalarFunction`.
    pub na_eq_conditions: Vec<ExprRef>,
    pub left_conditions: Vec<ExprRef>,
    pub right_conditions: Vec<ExprRef>,
    pub other_conditions: Vec<ExprRef>,

    pub left_properties: Vec<Vec<Arc<Column>>>,
    pub right_properties: Vec<Vec<Arc<Column>>>,

    /// DefaultValues is only used for left/right outer join, which is values the inner row's should be when the outer table
    /// doesn't match any inner table's row.
    /// That it's nil just means the default values is a slice of NULL.
    /// Currently, only `aggregation push down` phase will set this.
    pub default_values: Vec<Datum>,

    /// FullSchema contains all the columns that the Join can output. It's ordered as [outer schema..., inner schema...].
    /// This is useful for natural joins and "using" joins. In these cases, the join key columns from the
    /// inner side (or the right side when it's an inner join) will not be in the schema of Join.
    /// But upper operators should be able to find those "redundant" columns, and the user also can specifically select
    /// those columns, so we put the "redundant" columns here to make them be able to be found.
    ///
    /// For example:
    /// create table t1(a int, b int); create table t2(a int, b int);
    /// select * from t1 join t2 using (b);
    /// schema of the Join will be [t1.b, t1.a, t2.a]; FullSchema will be [t1.a, t1.b, t2.a, t2.b].
    ///
    /// We record all columns and keep them ordered is for correctly handling SQLs like
    /// select t1.*, t2.* from t1 join t2 using (b);
    /// (*PlanBuilder).unfoldWildStar() handles the schema for such case.
    pub full_schema: Option<Schema>,
    pub full_names: NameSlice,

    /// PreferCorrelate is set to true when this SemiJoin originated from a non-correlated
    /// IN subquery during the correlate alternative round, indicating that the CorrelateSolver
    /// should convert it back to a correlated Apply with index lookups.
    pub prefer_correlate: bool,

    /// EqualCondOutCnt indicates the estimated count of joined rows after evaluating `EqualConditions`.
    pub equal_cond_out_cnt: f64,

    /// FromDecorrelatedApply marks joins that come from decorrelating an Apply in the
    /// first logical round. It is only used to decide whether an equivalent same-order
    /// PhysicalIndexJoin candidate has already been generated.
    pub from_decorrelated_apply: bool,
}

// go-exception: EXC.B LogicalJoin.Shallow (only called by legacy cascades transformation rules; tidb-rs does not support cascades planner)
// go-exception: EXC.B LogicalJoin.ExtractJoinKeys (only called by legacy cascades transformation rules; tidb-rs does not support cascades planner)

/// The `*expression.ScalarFunction` of an element of `EqualConditions` / `NAEQConditions`.
// glue: M-IFACE (the slice's element type is *expression.ScalarFunction)
fn eq_cond_args(expr: &ExprRef) -> &[ExprRef] {
    expr.as_scalar_function()
        .expect("an equal condition is a scalar function")
        .get_args()
}

/// `expr.GetArgs()[i].(*expression.Column)` of an equal condition (Go panics when the argument
/// is not a column, as does this).
// glue: M-IFACE (type assertion to *expression.Column)
fn eq_cond_col(expr: &ExprRef, i: usize) -> Arc<Column> {
    Arc::new(
        eq_cond_args(expr)[i]
            .as_column()
            .expect("an equal condition argument is a column")
            .clone(),
    )
}

impl LogicalJoin {
    /// Init initializes LogicalJoin. Go's `Init` has a value receiver over a struct literal
    /// whose other fields the caller sets; here they start at their zero values and the
    /// caller sets them on the result (Go's literal allocates no id, so the order of the plan
    /// ids is the same).
    // go: LogicalJoin.Init L2 (the caller sets the literal's fields after Init)
    pub fn init(ctx: &mut PlanCtx<'_>, offset: isize) -> LogicalJoin {
        LogicalJoin {
            base: new_base_logical_plan(ctx, TYPE_JOIN, offset),
            sp: LogicalSchemaProducer::default(),
            join_type: JoinType::InnerJoin,
            reordered: false,
            cartesian_join: false,
            straight_join: false,
            hint_info: None,
            prefer_join_type: 0,
            prefer_join_order: false,
            left_prefer_join_type: 0,
            right_prefer_join_type: 0,
            equal_conditions: Vec::new(),
            na_eq_conditions: Vec::new(),
            left_conditions: Vec::new(),
            right_conditions: Vec::new(),
            other_conditions: Vec::new(),
            left_properties: Vec::new(),
            right_properties: Vec::new(),
            default_values: Vec::new(),
            full_schema: None,
            full_names: NameSlice::new(),
            prefer_correlate: false,
            equal_cond_out_cnt: 0.0,
            from_decorrelated_apply: false,
        }
    }

    /// BuildKeyInfo implements the base.LogicalPlan.<4th> interface. The children's schemas
    /// are read from the arena; the own schema must be set (`MergeSchema`).
    // go: LogicalJoin.BuildKeyInfo L1 [M-PLAN]
    pub fn build_key_info(&mut self, arena: &mut PlanArena) {
        logical_schema_producer::build_key_info(self, arena);
        let child0 = self.children()[0];
        let child1 = self.children()[1];
        match self.join_type {
            JoinType::SemiJoin
            | JoinType::LeftOuterSemiJoin
            | JoinType::AntiSemiJoin
            | JoinType::AntiLeftOuterSemiJoin => {
                let keys = arena.get(child0).schema(arena).clone_schema().keys;
                self.schema_mut(arena).keys = keys;
            }
            JoinType::InnerJoin | JoinType::LeftOuterJoin | JoinType::RightOuterJoin => {
                // If there is no equal conditions, then cartesian product can't be prevented and unique key information will destroy.
                if self.equal_conditions.is_empty() {
                    return;
                }
                let mut l_ok = false;
                let mut r_ok = false;
                // Such as 'select * from t1 join t2 where t1.a = t2.a and t1.b = t2.b'.
                // If one sides (a, b) is a unique key, then the unique key information is remained.
                // But we don't consider this situation currently.
                // Only key made by one column is considered now.
                let l_keys = arena.get(child0).schema(arena).keys.clone();
                let r_keys = arena.get(child1).schema(arena).keys.clone();
                for expr in &self.equal_conditions {
                    let args = eq_cond_args(expr);
                    let ln = args[0].as_column().expect("column");
                    let rn = args[1].as_column().expect("column");
                    for key in &l_keys {
                        if key.len() == 1 && key[0].equal(&Expr::Column(ln.clone())) {
                            l_ok = true;
                            break;
                        }
                    }
                    for key in &r_keys {
                        if key.len() == 1 && key[0].equal(&Expr::Column(rn.clone())) {
                            r_ok = true;
                            break;
                        }
                    }
                }
                // For inner join, if one side of one equal condition is unique key,
                // another side's unique key information will all be reserved.
                // If it's an outer join, NULL value will fill some position, which will destroy the unique key information.
                if l_ok && self.join_type != JoinType::LeftOuterJoin {
                    self.schema_mut(arena).keys.extend(r_keys.iter().cloned());
                }
                if r_ok && self.join_type != JoinType::RightOuterJoin {
                    self.schema_mut(arena).keys.extend(l_keys.iter().cloned());
                }
            }
        }
    }

    /// ExtractFD implements the base.LogicalPlan.<22th> interface.
    // go: LogicalJoin.ExtractFD L1 [M-PLAN]
    pub fn extract_fd(&mut self, ctx: &mut PlanCtx<'_>) -> Result<crate::funcdep::FDSet, Error> {
        match self.join_type {
            JoinType::InnerJoin => self.extract_fd_for_inner_join(ctx, &[]),
            JoinType::LeftOuterJoin | JoinType::RightOuterJoin => {
                self.extract_fd_for_outer_join(ctx, &[])
            }
            JoinType::SemiJoin => self.extract_fd_for_semi_join(ctx, &[]),
            _ => Ok(crate::funcdep::FDSet::default()),
        }
    }

    /// IsNAAJ checks if the join is a non-adjacent-join.
    // go: LogicalJoin.IsNAAJ L1
    pub fn is_naaj(&self) -> bool {
        !self.na_eq_conditions.is_empty()
    }

    /// ExtractFDForSemiJoin extracts FD for semi join.
    // go: LogicalJoin.ExtractFDForSemiJoin L2 (M-PLAN; propagates is_null_rejected errors)
    pub fn extract_fd_for_semi_join(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        filters_from_apply: &[ExprRef],
    ) -> Result<crate::funcdep::FDSet, Error> {
        // 1: since semi join will keep part or all rows of the outer table, its outer FD can be saved.
        // 2: the un-projected column will be left for the upper layer projection or already be pruned from bottom up.
        let child0 = self.base.children[0];
        let child1 = self.base.children[1];
        let mut fds = base::extract_fd(ctx, child0)?;
        let _ = base::extract_fd(ctx, child1)?;

        let mut all_conds = Vec::with_capacity(
            self.equal_conditions.len() + self.other_conditions.len() + filters_from_apply.len(),
        );
        all_conds.extend(self.equal_conditions.iter().cloned());
        all_conds.extend(self.other_conditions.iter().cloned());
        all_conds.extend(filters_from_apply.iter().cloned());
        let not_null_cols_from_filters = crate::util::funcdep_misc::extract_not_null_from_conds(
            &all_conds,
            ctx,
            self.schema(&ctx.arena),
        )?;

        let const_unique_ids =
            crate::util::funcdep_misc::extract_constant_cols(&self.left_conditions, ctx, &mut fds);

        fds.make_not_null(not_null_cols_from_filters);
        fds.add_constants(&const_unique_ids);
        self.base.set_fds(fds.clone());
        Ok(fds)
    }

    /// ExtractFDForInnerJoin extracts FD for inner join.
    // go: LogicalJoin.ExtractFDForInnerJoin L2 (M-PLAN; propagates is_null_rejected errors)
    pub fn extract_fd_for_inner_join(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        filters_from_apply: &[ExprRef],
    ) -> Result<crate::funcdep::FDSet, Error> {
        let child0 = self.base.children[0];
        let child1 = self.base.children[1];
        let right_fd = base::extract_fd(ctx, child1)?;
        let mut fds = base::extract_fd(ctx, child0)?;
        fds.make_cartesian_product(&right_fd);

        // some join eq conditions are stored in the OtherConditions.
        let mut all_conds = Vec::with_capacity(
            self.equal_conditions.len() + self.other_conditions.len() + filters_from_apply.len(),
        );
        all_conds.extend(self.equal_conditions.iter().cloned());
        all_conds.extend(self.other_conditions.iter().cloned());
        all_conds.extend(filters_from_apply.iter().cloned());
        let not_null_cols_from_filters = crate::util::funcdep_misc::extract_not_null_from_conds(
            &all_conds,
            ctx,
            self.schema(&ctx.arena),
        )?;

        let const_unique_ids =
            crate::util::funcdep_misc::extract_constant_cols(&all_conds, ctx, &mut fds);

        let equiv_unique_ids =
            crate::util::funcdep_misc::extract_equivalence_cols(&all_conds, ctx, &mut fds);

        fds.make_not_null(not_null_cols_from_filters);
        fds.add_constants(&const_unique_ids);
        for equiv in &equiv_unique_ids {
            fds.add_equivalence(&equiv[0], &equiv[1]);
        }
        // merge the not-null-cols/registered-map from both side together.
        fds.not_null_cols.union_with(&right_fd.not_null_cols);
        for (k, v) in &right_fd.hash_code_to_unique_id {
            // If there's same constant in the different subquery, we might go into this branch.
            fds.hash_code_to_unique_id.entry(k.clone()).or_insert(*v);
        }
        let (mut i, mut ok) = right_fd.group_by_cols.next(0);
        while ok {
            fds.group_by_cols.insert(i);
            (i, ok) = right_fd.group_by_cols.next(i + 1);
        }
        fds.has_agg_built = fds.has_agg_built || right_fd.has_agg_built;
        self.base.set_fds(fds.clone());
        Ok(fds)
    }

    /// ExtractFDForOuterJoin extracts FD for outer join.
    // go: LogicalJoin.ExtractFDForOuterJoin L2 (M-PLAN; propagates is_null_rejected errors)
    pub fn extract_fd_for_outer_join(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        filters_from_apply: &[ExprRef],
    ) -> Result<crate::funcdep::FDSet, Error> {
        let child0 = self.base.children[0];
        let child1 = self.base.children[1];
        let mut outer_fd = base::extract_fd(ctx, child0)?;
        let mut inner_fd = base::extract_fd(ctx, child1)?;
        let mut inner_condition: &[ExprRef] = &self.right_conditions;
        let mut outer_condition: &[ExprRef] = &self.left_conditions;
        let mut outer_cols = tidb_base::intset::new_fast_int_set(&[]);
        let mut inner_cols = tidb_base::intset::new_fast_int_set(&[]);
        for col in &ctx.arena.get(child0).schema(&ctx.arena).columns {
            outer_cols.insert(col.unique_id as isize);
        }
        for col in &ctx.arena.get(child1).schema(&ctx.arena).columns {
            inner_cols.insert(col.unique_id as isize);
        }
        if self.join_type == JoinType::RightOuterJoin {
            std::mem::swap(&mut inner_fd, &mut outer_fd);
            inner_condition = &self.left_conditions;
            outer_condition = &self.right_conditions;
            std::mem::swap(&mut inner_cols, &mut outer_cols);
        }

        let mut all_conds = Vec::with_capacity(
            self.equal_conditions.len()
                + self.other_conditions.len()
                + inner_condition.len()
                + outer_condition.len()
                + filters_from_apply.len(),
        );
        all_conds.extend(self.equal_conditions.iter().cloned());
        all_conds.extend(self.other_conditions.iter().cloned());
        all_conds.extend(inner_condition.iter().cloned());
        all_conds.extend(outer_condition.iter().cloned());
        all_conds.extend(filters_from_apply.iter().cloned());
        let not_null_cols_from_filters = crate::util::funcdep_misc::extract_not_null_from_conds(
            &all_conds,
            ctx,
            self.schema(&ctx.arena),
        )?;

        let mut filter_fd = crate::funcdep::FDSet::default();

        let const_unique_ids =
            crate::util::funcdep_misc::extract_constant_cols(&all_conds, ctx, &mut filter_fd);

        let equiv_unique_ids =
            crate::util::funcdep_misc::extract_equivalence_cols(&all_conds, ctx, &mut filter_fd);

        filter_fd.add_constants(&const_unique_ids);
        let mut equiv_outer_unique_ids = tidb_base::intset::new_fast_int_set(&[]);
        let mut equiv_across_num = 0usize;
        for equiv in &equiv_unique_ids {
            filter_fd.add_equivalence(&equiv[0], &equiv[1]);
            if equiv[0].subset_of(&outer_cols) && equiv[1].subset_of(&inner_cols) {
                equiv_outer_unique_ids.union_with(&equiv[0]);
                equiv_across_num += 1;
                continue;
            }
            if equiv[0].subset_of(&inner_cols) && equiv[1].subset_of(&outer_cols) {
                equiv_outer_unique_ids.union_with(&equiv[1]);
                equiv_across_num += 1;
            }
        }
        filter_fd.make_not_null(not_null_cols_from_filters);

        // pre-perceive the filters for the convenience judgement of 3.3.1.
        let mut opt = crate::funcdep::ArgOpts::default();
        if equiv_across_num > 0 {
            // find the equivalence FD across left and right cols.
            let mut out_condition_cols = Vec::new();
            if !outer_condition.is_empty() {
                out_condition_cols.extend(tidb_expression::util::extract_columns_from_expressions(
                    Vec::new(),
                    outer_condition,
                    None,
                ));
            }
            if !self.other_conditions.is_empty() {
                // other condition may contain right side cols, it doesn't affect the judgement of intersection of non-left-equiv cols.
                out_condition_cols.extend(tidb_expression::util::extract_columns_from_expressions(
                    Vec::new(),
                    &self.other_conditions,
                    None,
                ));
            }
            let mut outer_condition_unique_ids = tidb_base::intset::new_fast_int_set(&[]);
            for col in out_condition_cols {
                outer_condition_unique_ids.insert(col.unique_id as isize);
            }
            // judge whether left filters is on non-left-equiv cols.
            if outer_condition_unique_ids
                .intersects(&outer_cols.difference(&equiv_outer_unique_ids))
            {
                opt.skip_fd_rule_331 = true;
            }
        } else {
            // if there is none across equivalence condition, skip rule 3.3.1.
            opt.skip_fd_rule_331 = true;
        }

        opt.only_inner_filter = self.equal_conditions.is_empty()
            && outer_condition.is_empty()
            && self.other_conditions.is_empty();
        if opt.only_inner_filter {
            // if one of the inner condition is constant false, the inner side are all null, left make constant all of that.
            for one in inner_condition {
                if let Expr::Constant(c) = &**one
                    && c.deferred_expr.is_none()
                    && c.param_marker.is_none()
                {
                    let (is_true, err) = c.value.to_bool(&ctx.vars.stmt_ctx().type_ctx());
                    if err.is_ok() && is_true == 0 {
                        // c is false
                        opt.inner_is_false = true;
                    }
                }
            }
        }

        outer_fd.make_outer_join(&inner_fd, &filter_fd, &outer_cols, &inner_cols, &opt);
        self.base.set_fds(outer_fd.clone());
        Ok(outer_fd)
    }

    /// GetJoinKeys extracts join keys(columns) from EqualConditions. It returns left join keys, right
    /// join keys and an `isNullEQ` array which means the `joinKey[i]` is a `NullEQ` function. The `hasNullEQ`
    /// means whether there is a `NullEQ` of a join key.
    // go: LogicalJoin.GetJoinKeys L1
    #[allow(clippy::type_complexity)]
    pub fn get_join_keys(&self) -> (Vec<Arc<Column>>, Vec<Arc<Column>>, Vec<bool>, bool) {
        let mut left_keys = Vec::new();
        let mut right_keys = Vec::new();
        let mut is_null_eq = Vec::new();
        let mut has_null_eq = false;
        for expr in &self.equal_conditions {
            left_keys.push(eq_cond_col(expr, 0));
            right_keys.push(eq_cond_col(expr, 1));
            let name = &expr
                .as_scalar_function()
                .expect("scalar function")
                .func_name
                .l;
            is_null_eq.push(name == ast_funcs::NullEQ);
            has_null_eq = has_null_eq || name == ast_funcs::NullEQ;
        }
        (left_keys, right_keys, is_null_eq, has_null_eq)
    }

    /// GetNAJoinKeys extracts join keys(columns) from NAEqualCondition.
    // go: LogicalJoin.GetNAJoinKeys L1
    pub fn get_na_join_keys(&self) -> (Vec<Arc<Column>>, Vec<Arc<Column>>) {
        let mut left_keys = Vec::new();
        let mut right_keys = Vec::new();
        for expr in &self.na_eq_conditions {
            left_keys.push(eq_cond_col(expr, 0));
            right_keys.push(eq_cond_col(expr, 1));
        }
        (left_keys, right_keys)
    }

    /// GetPotentialPartitionKeys return potential partition keys for join, the potential partition keys are
    /// the join keys of EqualConditions
    // go: LogicalJoin.GetPotentialPartitionKeys L1
    pub fn get_potential_partition_keys(
        &self,
    ) -> (Vec<MPPPartitionColumn>, Vec<MPPPartitionColumn>) {
        let mut left_keys = Vec::new();
        let mut right_keys = Vec::new();
        for expr in &self.equal_conditions {
            let (_, coll) = expr
                .as_scalar_function()
                .expect("scalar function")
                .charset_and_collation();
            let collate_id = get_collate_id_by_name_for_partition(coll);
            left_keys.push(MPPPartitionColumn {
                col: eq_cond_col(expr, 0),
                collate_id,
            });
            right_keys.push(MPPPartitionColumn {
                col: eq_cond_col(expr, 1),
                collate_id,
            });
        }
        (left_keys, right_keys)
    }

    /// AttachOnConds extracts on conditions for join and set the `EqualConditions`, `LeftConditions`, `RightConditions` and
    /// `OtherConditions` by the result of extract. The children are read from the arena (the
    /// join itself is not in it, or is detached).
    // go: LogicalJoin.AttachOnConds L1 [M-CTX]
    pub fn attach_on_conds(
        &mut self,
        ctx: &PlanCtx<'_>,
        on_conds: &[ExprRef],
    ) -> Result<(), Error> {
        let (eq, left, right, other) =
            self.extract_on_condition_of_children(ctx, on_conds, false, false)?;
        self.append_join_conds(eq, left, right, other);
        Ok(())
    }

    /// AppendJoinConds appends new join conditions.
    // go: LogicalJoin.AppendJoinConds L1
    pub fn append_join_conds(
        &mut self,
        mut eq: Vec<ExprRef>,
        mut left: Vec<ExprRef>,
        mut right: Vec<ExprRef>,
        mut other: Vec<ExprRef>,
    ) {
        eq.append(&mut self.equal_conditions);
        self.equal_conditions = eq;
        left.append(&mut self.left_conditions);
        self.left_conditions = left;
        right.append(&mut self.right_conditions);
        self.right_conditions = right;
        other.append(&mut self.other_conditions);
        self.other_conditions = other;
    }

    /// MergeSchema merge the schema of left and right child of join.
    // go: LogicalJoin.MergeSchema L1 [M-PLAN]
    pub fn merge_schema(&mut self, arena: &PlanArena) {
        let schema = build_logical_join_schema(self.join_type, &*self, arena);
        self.sp.set_schema(Some(schema));
    }

    // go: LogicalJoin.getGroupNDVs L1
    fn get_group_ndvs(
        &self,
        col_groups: &[Vec<Arc<Column>>],
        child_stats: &[Arc<StatsInfo>],
    ) -> Vec<GroupNDV> {
        let mut outer_idx: isize = -1;
        if self.join_type == JoinType::LeftOuterJoin
            || self.join_type == JoinType::LeftOuterSemiJoin
            || self.join_type == JoinType::AntiLeftOuterSemiJoin
        {
            outer_idx = 0;
        } else if self.join_type == JoinType::RightOuterJoin {
            outer_idx = 1;
        }
        if outer_idx >= 0 && !col_groups.is_empty() {
            return child_stats[outer_idx as usize].group_ndvs.clone();
        }
        Vec::new()
    }

    /// PreferAny checks whether the join type is in the joinFlags.
    // go: LogicalJoin.PreferAny L1
    pub fn prefer_any(&self, join_flags: &[u64]) -> bool {
        for &flag in join_flags {
            if self.prefer_join_type & flag > 0 {
                return true;
            }
        }
        false
    }

    /// ExtractOnCondition divide conditions in CNF of join node into 4 groups.
    /// These conditions can be where conditions, join conditions, or collection of both.
    /// If deriveLeft/deriveRight is set, we would try to derive more conditions for left/right plan.
    ///
    /// Returns `(eqCond, leftCond, rightCond, otherCond)`; `eqCond`'s elements are scalar
    /// functions. `Err` only for a `blocked` boundary (the null-reject proof, or building the
    /// `eq` / `nulleq` function, where Go's `NewFunctionInternal` returns nil and the type
    /// assertion panics).
    // go: LogicalJoin.ExtractOnCondition L2 (an error building eq/nulleq is returned; Go's nil result would panic at the type assertion)
    #[allow(clippy::type_complexity)]
    pub fn extract_on_condition(
        &mut self,
        ctx: &PlanCtx<'_>,
        conditions: &[ExprRef],
        left_schema: &Schema,
        right_schema: &Schema,
        derive_left: bool,
        derive_right: bool,
    ) -> Result<(Vec<ExprRef>, Vec<ExprRef>, Vec<ExprRef>, Vec<ExprRef>), Error> {
        let mut eq_cond: Vec<ExprRef> = Vec::new();
        let mut left_cond: Vec<ExprRef> = Vec::new();
        let mut right_cond: Vec<ExprRef> = Vec::new();
        let mut other_cond: Vec<ExprRef> = Vec::new();
        'conds: for expr in conditions {
            // For queries like `select a in (select a from s where s.b = t.b) from t`,
            // if subquery is empty caused by `s.b = t.b`, the result should always be
            // false even if t.a is null or s.a is null. To make this join "empty aware",
            // we should differentiate `t.a = s.a` from other column equal conditions, so
            // we put it into OtherConditions instead of EqualConditions of join.
            if is_eq_cond_from_in(expr) {
                other_cond.push(Arc::clone(expr));
                continue;
            }
            if let Some(binop) = expr.as_scalar_function()
                && binop.get_args().len() == 2
                && let (Some(a0), Some(a1)) = (
                    binop.get_args()[0].as_column(),
                    binop.get_args()[1].as_column(),
                )
            {
                let (mut arg0, mut arg1) = (&binop.get_args()[0], &binop.get_args()[1]);
                let mut left_col = left_schema.retrieve_column(a0);
                let mut right_col = right_schema.retrieve_column(a1);
                if left_col.is_none() || right_col.is_none() {
                    left_col = left_schema.retrieve_column(a1);
                    right_col = right_schema.retrieve_column(a0);
                    std::mem::swap(&mut arg0, &mut arg1);
                }
                if let (Some(left_col), Some(right_col)) = (left_col, right_col) {
                    // Go appends BuildNotNullExpr's result as is; it is nil only when
                    // NewFunctionInternal fails, which `not(isnull(col))` does not.
                    if derive_left
                        && is_null_rejected(ctx, left_schema, expr, true)?
                        && !has_not_null_flag(left_col.ret_type.get_flag())
                        && let Some(not_null_expr) = build_not_null_expr(
                            &*ctx.expr_ctx,
                            &Arc::new(Expr::Column((**left_col).clone())),
                        )
                    {
                        left_cond.push(not_null_expr);
                    }
                    if derive_right
                        && is_null_rejected(ctx, right_schema, expr, true)?
                        && !has_not_null_flag(right_col.ret_type.get_flag())
                        && let Some(not_null_expr) = build_not_null_expr(
                            &*ctx.expr_ctx,
                            &Arc::new(Expr::Column((**right_col).clone())),
                        )
                    {
                        right_cond.push(not_null_expr);
                    }
                    if binop.func_name.l == ast_funcs::EQ || binop.func_name.l == ast_funcs::NullEQ
                    {
                        let cond = new_function(
                            &*ctx.expr_ctx,
                            &binop.func_name.l,
                            new_field_type(TypeTiny),
                            vec![Arc::clone(arg0), Arc::clone(arg1)],
                        )?;
                        assert!(cond.as_scalar_function().is_some(), "eq condition");
                        eq_cond.push(cond);
                        continue 'conds;
                    }
                }
            }
            let columns = extract_columns(expr);
            // `columns` may be empty, if the condition is like `correlated_column op constant`, or `constant`,
            // push this kind of constant condition down according to join type.
            if columns.is_empty() {
                self.push_down_const_expr(
                    expr,
                    &mut left_cond,
                    &mut right_cond,
                    derive_left || derive_right,
                );
                continue;
            }
            let (mut all_from_left, mut all_from_right) = (true, true);
            for col in &columns {
                if !left_schema.contains(col) {
                    all_from_left = false;
                }
                if !right_schema.contains(col) {
                    all_from_right = false;
                }
            }
            if all_from_right {
                right_cond.push(Arc::clone(expr));
            } else if all_from_left {
                left_cond.push(Arc::clone(expr));
            } else {
                // Relax expr to two supersets: leftRelaxedCond and rightRelaxedCond, the expression now is
                // `expr AND leftRelaxedCond AND rightRelaxedCond`. Motivation is to push filters down to
                // children as much as possible.
                if derive_left
                    && let Some(left_relaxed_cond) =
                        derive_relaxed_filters_from_dnf(&*ctx.expr_ctx, expr, left_schema)
                {
                    left_cond.push(left_relaxed_cond);
                }
                if derive_right
                    && let Some(right_relaxed_cond) =
                        derive_relaxed_filters_from_dnf(&*ctx.expr_ctx, expr, right_schema)
                {
                    right_cond.push(right_relaxed_cond);
                }
                other_cond.push(Arc::clone(expr));
            }
        }
        Ok((eq_cond, left_cond, right_cond, other_cond))
    }

    /// pushDownConstExpr checks if the condition is from filter condition, if true, push it down to both
    /// children of join, whatever the join type is; if false, push it down to inner child of outer join,
    /// and both children of non-outer-join.
    // go: LogicalJoin.pushDownConstExpr L1
    fn push_down_const_expr(
        &mut self,
        expr: &ExprRef,
        left_cond: &mut Vec<ExprRef>,
        right_cond: &mut Vec<ExprRef>,
        filter_cond: bool,
    ) {
        match self.join_type {
            JoinType::LeftOuterJoin
            | JoinType::LeftOuterSemiJoin
            | JoinType::AntiLeftOuterSemiJoin => {
                if filter_cond {
                    left_cond.push(Arc::clone(expr));
                    // Append the expr to right join condition instead of `rightCond`, to make it able to be
                    // pushed down to children of join.
                    self.right_conditions.push(Arc::clone(expr));
                } else {
                    right_cond.push(Arc::clone(expr));
                }
            }
            JoinType::RightOuterJoin => {
                if filter_cond {
                    right_cond.push(Arc::clone(expr));
                    self.left_conditions.push(Arc::clone(expr));
                } else {
                    left_cond.push(Arc::clone(expr));
                }
            }
            JoinType::SemiJoin | JoinType::InnerJoin => {
                left_cond.push(Arc::clone(expr));
                right_cond.push(Arc::clone(expr));
            }
            JoinType::AntiSemiJoin => {
                if filter_cond {
                    left_cond.push(Arc::clone(expr));
                }
                right_cond.push(Arc::clone(expr));
            }
        }
    }

    /// extractOnCondition over the children's schemas (read from the arena).
    // go: LogicalJoin.extractOnCondition L1 [M-PLAN]
    #[allow(clippy::type_complexity)]
    fn extract_on_condition_of_children(
        &mut self,
        ctx: &PlanCtx<'_>,
        conditions: &[ExprRef],
        derive_left: bool,
        derive_right: bool,
    ) -> Result<(Vec<ExprRef>, Vec<ExprRef>, Vec<ExprRef>, Vec<ExprRef>), Error> {
        let left_schema = ctx.arena.get(self.children()[0]).schema(&ctx.arena);
        let right_schema = ctx.arena.get(self.children()[1]).schema(&ctx.arena);
        self.extract_on_condition(
            ctx,
            conditions,
            left_schema,
            right_schema,
            derive_left,
            derive_right,
        )
    }

    /// SetPreferredJoinTypeAndOrder sets the preferred join type and order for the LogicalJoin.
    // go: LogicalJoin.SetPreferredJoinTypeAndOrder L1
    pub fn set_preferred_join_type_and_order(
        &mut self,
        ctx: &PlanCtx<'_>,
        hint_info: Option<&Arc<PlanHints>>,
    ) {
        let Some(hint_info) = hint_info else {
            return;
        };

        let lhs_alias = extract_table_alias(
            ctx.arena.get(self.children()[0]),
            &ctx.arena,
            self.query_block_offset(),
            ctx.vars,
        );
        let rhs_alias = extract_table_alias(
            ctx.arena.get(self.children()[1]),
            &ctx.arena,
            self.query_block_offset(),
            ctx.vars,
        );
        let lhs = [lhs_alias.as_ref()];
        let rhs = [rhs_alias.as_ref()];
        if hint_info.if_prefer_merge_join(&lhs) {
            self.prefer_join_type |= PreferMergeJoin;
            self.left_prefer_join_type |= PreferMergeJoin;
        }
        if hint_info.if_prefer_merge_join(&rhs) {
            self.prefer_join_type |= PreferMergeJoin;
            self.right_prefer_join_type |= PreferMergeJoin;
        }
        if hint_info.if_prefer_no_merge_join(&lhs) {
            self.prefer_join_type |= PreferNoMergeJoin;
            self.left_prefer_join_type |= PreferNoMergeJoin;
        }
        if hint_info.if_prefer_no_merge_join(&rhs) {
            self.prefer_join_type |= PreferNoMergeJoin;
            self.right_prefer_join_type |= PreferNoMergeJoin;
        }
        if hint_info.if_prefer_broadcast_join(&lhs) {
            self.prefer_join_type |= PreferBCJoin;
            self.left_prefer_join_type |= PreferBCJoin;
        }
        if hint_info.if_prefer_broadcast_join(&rhs) {
            self.prefer_join_type |= PreferBCJoin;
            self.right_prefer_join_type |= PreferBCJoin;
        }
        if hint_info.if_prefer_shuffle_join(&lhs) {
            self.prefer_join_type |= PreferShuffleJoin;
            self.left_prefer_join_type |= PreferShuffleJoin;
        }
        if hint_info.if_prefer_shuffle_join(&rhs) {
            self.prefer_join_type |= PreferShuffleJoin;
            self.right_prefer_join_type |= PreferShuffleJoin;
        }
        if hint_info.if_prefer_hash_join(&lhs) {
            self.prefer_join_type |= PreferHashJoin;
            self.left_prefer_join_type |= PreferHashJoin;
        }
        if hint_info.if_prefer_hash_join(&rhs) {
            self.prefer_join_type |= PreferHashJoin;
            self.right_prefer_join_type |= PreferHashJoin;
        }
        if hint_info.if_prefer_no_hash_join(&lhs) {
            self.prefer_join_type |= PreferNoHashJoin;
            self.left_prefer_join_type |= PreferNoHashJoin;
        }
        if hint_info.if_prefer_no_hash_join(&rhs) {
            self.prefer_join_type |= PreferNoHashJoin;
            self.right_prefer_join_type |= PreferNoHashJoin;
        }
        if hint_info.if_prefer_inlj(&lhs) {
            self.prefer_join_type |= PreferLeftAsINLJInner;
            self.left_prefer_join_type |= PreferINLJ;
        }
        if hint_info.if_prefer_inlj(&rhs) {
            self.prefer_join_type |= PreferRightAsINLJInner;
            self.right_prefer_join_type |= PreferINLJ;
        }
        if hint_info.if_prefer_inlhj(&lhs) {
            self.prefer_join_type |= PreferLeftAsINLHJInner;
            self.left_prefer_join_type |= PreferINLHJ;
        }
        if hint_info.if_prefer_inlhj(&rhs) {
            self.prefer_join_type |= PreferRightAsINLHJInner;
            self.right_prefer_join_type |= PreferINLHJ;
        }
        if hint_info.if_prefer_inlmj(&lhs) {
            self.prefer_join_type |= PreferLeftAsINLMJInner;
            self.left_prefer_join_type |= PreferINLMJ;
        }
        if hint_info.if_prefer_inlmj(&rhs) {
            self.prefer_join_type |= PreferRightAsINLMJInner;
            self.right_prefer_join_type |= PreferINLMJ;
        }
        if hint_info.if_prefer_no_index_join(&lhs) {
            self.prefer_join_type |= PreferNoIndexJoin;
            self.left_prefer_join_type |= PreferNoIndexJoin;
        }
        if hint_info.if_prefer_no_index_join(&rhs) {
            self.prefer_join_type |= PreferNoIndexJoin;
            self.right_prefer_join_type |= PreferNoIndexJoin;
        }
        if hint_info.if_prefer_no_index_hash_join(&lhs) {
            self.prefer_join_type |= PreferNoIndexHashJoin;
            self.left_prefer_join_type |= PreferNoIndexHashJoin;
        }
        if hint_info.if_prefer_no_index_hash_join(&rhs) {
            self.prefer_join_type |= PreferNoIndexHashJoin;
            self.right_prefer_join_type |= PreferNoIndexHashJoin;
        }
        if hint_info.if_prefer_no_index_merge_join(&lhs) {
            self.prefer_join_type |= PreferNoIndexMergeJoin;
            self.left_prefer_join_type |= PreferNoIndexMergeJoin;
        }
        if hint_info.if_prefer_no_index_merge_join(&rhs) {
            self.prefer_join_type |= PreferNoIndexMergeJoin;
            self.right_prefer_join_type |= PreferNoIndexMergeJoin;
        }
        if hint_info.if_prefer_hj_build(&lhs) {
            self.prefer_join_type |= PreferLeftAsHJBuild;
            self.left_prefer_join_type |= PreferHJBuild;
        }
        if hint_info.if_prefer_hj_build(&rhs) {
            self.prefer_join_type |= PreferRightAsHJBuild;
            self.right_prefer_join_type |= PreferHJBuild;
        }
        if hint_info.if_prefer_hj_probe(&lhs) {
            self.prefer_join_type |= PreferLeftAsHJProbe;
            self.left_prefer_join_type |= PreferHJProbe;
        }
        if hint_info.if_prefer_hj_probe(&rhs) {
            self.prefer_join_type |= PreferRightAsHJProbe;
            self.right_prefer_join_type |= PreferHJProbe;
        }
        let mut has_conflict = false;
        if !ctx.vars.enable_advanced_join_hint || ctx.vars.stmt_ctx().stmt_hints.straight_join_order
        {
            if contain_different_join_types(self.prefer_join_type) {
                has_conflict = true;
            }
        } else if ctx.vars.enable_advanced_join_hint
            && (contain_different_join_types(self.left_prefer_join_type)
                || contain_different_join_types(self.right_prefer_join_type))
        {
            has_conflict = true;
        }
        if has_conflict {
            ctx.vars
                .stmt_ctx()
                .set_hint_warning("Join hints are conflict, you can only specify one type of join");
            self.prefer_join_type = 0;
        }
        // set the join order
        if !hint_info.leading_join_order.is_empty() {
            self.prefer_join_order = PlanHints::match_table_name(
                &[lhs_alias.as_ref(), rhs_alias.as_ref()],
                &hint_info.leading_join_order,
            );
        }
        // set hintInfo for further usage if this hint info can be used.
        if self.prefer_join_type != 0 || self.prefer_join_order {
            self.hint_info = Some(Arc::clone(hint_info));
        }
    }

    /// SetPreferredJoinType generates hint information for the logicalJoin based on the hint information of its left and right children.
    // go: LogicalJoin.SetPreferredJoinType L1 [M-CTX]
    pub fn set_preferred_join_type(&mut self, ctx: &PlanCtx<'_>) {
        if self.left_prefer_join_type == 0 && self.right_prefer_join_type == 0 {
            return;
        }
        self.prefer_join_type =
            set_preferred_join_type_from_one_side(self.left_prefer_join_type, true)
                | set_preferred_join_type_from_one_side(self.right_prefer_join_type, false);
        if contain_different_join_types(self.prefer_join_type) {
            ctx.vars.stmt_ctx().set_hint_warning(
                "Join hints conflict after join reorder phase, you can only specify one type of join",
            );
            self.prefer_join_type = 0;
        }
    }

    /// `Conds2TableDual(p, conds)` with the join's schema and query block offset.
    // glue: M-CTX (Go passes the plan to Conds2TableDual)
    fn conds_to_table_dual(&self, ctx: &mut PlanCtx<'_>, conds: &[ExprRef]) -> Option<PlanId> {
        let schema = self.schema(&ctx.arena).clone();
        conds2_table_dual(ctx, schema, self.query_block_offset(), conds)
    }

    /// ExtractUsedCols extracts all the needed columns. The children are read from the arena.
    // go: LogicalJoin.ExtractUsedCols L1 [M-PLAN, M-IFACE]
    pub fn extract_used_cols(
        &self,
        arena: &PlanArena,
        mut parent_used_cols: Vec<Arc<Column>>,
    ) -> (Vec<Arc<Column>>, Vec<Arc<Column>>) {
        for eq_cond in &self.equal_conditions {
            parent_used_cols.extend(extract_columns(eq_cond));
        }
        for left_cond in &self.left_conditions {
            parent_used_cols.extend(extract_columns(left_cond));
        }
        for right_cond in &self.right_conditions {
            parent_used_cols.extend(extract_columns(right_cond));
        }
        for other_cond in &self.other_conditions {
            parent_used_cols.extend(extract_columns(other_cond));
        }
        for naeq_cond in &self.na_eq_conditions {
            parent_used_cols.extend(extract_columns(naeq_cond));
        }
        let l_child = self.children()[0];
        let r_child = self.children()[1];
        let l_schema = arena.get(l_child).schema(arena);
        let r_schema = arena.get(r_child).schema(arena);
        // parentused col = t2.a
        // leftChild schema = t1.a(t2.a) + and others
        // rightChild schema = t3 related + and others
        let l_full_schema = arena
            .downcast_ref::<LogicalJoin>(l_child)
            .and_then(|join| join.full_schema.as_ref());
        let r_full_schema = arena
            .downcast_ref::<LogicalJoin>(r_child)
            .and_then(|join| join.full_schema.as_ref());
        let mut left_cols = Vec::new();
        let mut right_cols = Vec::new();
        for col in parent_used_cols {
            if l_schema.contains(&col) || l_full_schema.is_some_and(|s| s.contains(&col)) {
                left_cols.push(col);
            } else if r_schema.contains(&col) || r_full_schema.is_some_and(|s| s.contains(&col)) {
                right_cols.push(col);
            }
        }
        (left_cols, right_cols)
    }

    /// pushDownTopNToChild will push a topN to one child of join. The idx stands for join child index. 0 is for left child.
    /// When it's outer join and there's unique key information. The TopN can be totally pushed down to the join.
    /// We just need reserve the ORDER informaion
    // go: LogicalJoin.pushDownTopNToChild L1 [M-PLAN, M-INT]
    fn push_down_top_n_to_child(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        top_n: Option<PlanId>,
        idx: usize,
        opt: &LogicalOptimizeOp,
    ) -> Result<(PlanId, bool), Error> {
        let child = self.children()[idx];
        let Some(top_n) = top_n else {
            return Ok((base::push_down_top_n(ctx, child, None, opt)?, false));
        };

        let t = ctx
            .arena
            .downcast_ref::<LogicalTopN>(top_n)
            .expect("LogicalTopN");
        let child_schema = ctx.arena.get(child).schema(&ctx.arena);
        let mut all_in_child = true;
        'by_items: for by in &t.by_items {
            let cols = extract_columns(&by.expr);
            for col in &cols {
                if !child_schema.contains(col) {
                    all_in_child = false;
                    break 'by_items;
                }
            }
        }
        if !all_in_child {
            return Ok((base::push_down_top_n(ctx, child, None, opt)?, false));
        }
        // Go adds the uint64 values with wrap-around (M-INT).
        let (mut count, mut offset) = (t.count.wrapping_add(t.offset), 0u64);
        let mut self_eliminated = false;
        if self.join_type == JoinType::LeftOuterJoin {
            let inner_child = self.children()[1];
            let mut inner_join_key = Vec::with_capacity(self.equal_conditions.len());
            let mut is_null_eq = false;
            for eq_cond in &self.equal_conditions {
                inner_join_key.push(eq_cond_col(eq_cond, 1));
                if eq_cond
                    .as_scalar_function()
                    .expect("scalar function")
                    .func_name
                    .l
                    == ast_funcs::NullEQ
                {
                    is_null_eq = true;
                }
            }
            // If it's unique key(unique with not null), we can push the offset down safely whatever the join key is normal eq or nulleq.
            // If the join key is nulleq, then we can only push the offset down when the inner side is unique key.
            // Only when the join key is normal eq, we can push the offset down when the inner side is unique(could be null).
            let inner_schema = ctx.arena.get(inner_child).schema(&ctx.arena);
            if inner_schema.is_unique(true, &inner_join_key)
                || (!is_null_eq && inner_schema.is_unique(false, &inner_join_key))
            {
                (count, offset) = (t.count, t.offset);
                self_eliminated = true;
            }
        } else if self.join_type == JoinType::RightOuterJoin {
            let inner_child = self.children()[0];
            let mut inner_join_key = Vec::with_capacity(self.equal_conditions.len());
            let mut is_null_eq = false;
            for eq_cond in &self.equal_conditions {
                inner_join_key.push(eq_cond_col(eq_cond, 0));
                if eq_cond
                    .as_scalar_function()
                    .expect("scalar function")
                    .func_name
                    .l
                    == ast_funcs::NullEQ
                {
                    is_null_eq = true;
                }
            }
            let inner_schema = ctx.arena.get(inner_child).schema(&ctx.arena);
            if inner_schema.is_unique(true, &inner_join_key)
                || (!is_null_eq && inner_schema.is_unique(false, &inner_join_key))
            {
                (count, offset) = (t.count, t.offset);
                self_eliminated = true;
            }
        }

        let by_items: Vec<ByItems> = t.by_items.iter().map(ByItems::clone_item).collect();
        let prefer_limit_to_cop = t.prefer_limit_to_cop;
        let qb_offset = t.query_block_offset();
        let mut new_top_n = LogicalTopN::init(by_items, offset, count, ctx, qb_offset);
        new_top_n.prefer_limit_to_cop = prefer_limit_to_cop;
        append_top_n_push_down_join_trace_step(self, ctx, &new_top_n, idx, opt);
        let new_top_n = ctx.arena.alloc(Box::new(new_top_n));
        Ok((
            base::push_down_top_n(ctx, child, Some(new_top_n), opt)?,
            self_eliminated,
        ))
    }

    /// updateEQCond will extract the arguments of a equal condition that connect two expressions.
    // go: LogicalJoin.updateEQCond L1 [M-PLAN, M-IFACE]
    fn update_eq_cond(&mut self, ctx: &mut PlanCtx<'_>) {
        let (l_child, r_child) = (self.children()[0], self.children()[1]);
        let mut l_keys: Vec<ExprRef> = Vec::new();
        let mut r_keys: Vec<ExprRef> = Vec::new();
        let mut l_na_keys: Vec<ExprRef> = Vec::new();
        let mut r_na_keys: Vec<ExprRef> = Vec::new();
        // We need two steps here:
        // step1: try best to extract normal EQ condition from OtherCondition to join EqualConditions.
        for i in (0..self.other_conditions.len()).rev() {
            let mut need2_remove = false;
            if let Some(eq_cond) = self.other_conditions[i].as_scalar_function()
                && eq_cond.func_name.l == ast_funcs::EQ
            {
                // If it is a column equal condition converted from `[not] in (subq)`, do not move it
                // to EqualConditions, and keep it in OtherConditions. Reference comments in `extractOnCondition`
                // for detailed reasons.
                if is_eq_cond_from_in(&self.other_conditions[i]) {
                    continue;
                }
                let (l_expr, r_expr) = (&eq_cond.get_args()[0], &eq_cond.get_args()[1]);
                let l_schema = ctx.arena.get(l_child).schema(&ctx.arena);
                let r_schema = ctx.arena.get(r_child).schema(&ctx.arena);
                if expr_from_schema(l_expr, l_schema) && expr_from_schema(r_expr, r_schema) {
                    l_keys.push(Arc::clone(l_expr));
                    r_keys.push(Arc::clone(r_expr));
                    need2_remove = true;
                } else if expr_from_schema(l_expr, r_schema) && expr_from_schema(r_expr, l_schema) {
                    l_keys.push(Arc::clone(r_expr));
                    r_keys.push(Arc::clone(l_expr));
                    need2_remove = true;
                }
            }
            if need2_remove {
                self.other_conditions.remove(i);
            }
        }
        // eg: explain select * from t1, t3 where t1.a+1 = t3.a;
        // tidb only accept the join key in EqualCondition as a normal column (join OP take granted for that)
        // so once we found the left and right children's schema can supply the all columns in complicated EQ condition that used by left/right key.
        // we will add a layer of projection here to convert the complicated expression of EQ's left or right side to be a normal column.
        self.adjust_key_form(ctx, l_keys, r_keys, false);

        // Step2: when step1 is finished, then we can determine whether we need to extract NA-EQ from OtherCondition to NAEQConditions.
        // when there are still no EqualConditions, let's try to be a NAAJ.
        // todo: by now, when there is already a normal EQ condition, just keep NA-EQ as other-condition filters above it.
        // eg: select * from stu where stu.name not in (select name from exam where exam.stu_id = stu.id);
        // combination of <stu.name NAEQ exam.name> and <exam.stu_id EQ stu.id> for join key is little complicated for now.
        let can_be_naaj = (self.join_type == JoinType::AntiSemiJoin
            || self.join_type == JoinType::AntiLeftOuterSemiJoin)
            && self.equal_conditions.is_empty();
        if can_be_naaj && ctx.vars.optimizer_enable_naaj {
            let mut other_cond = Vec::new();
            for i in 0..self.other_conditions.len() {
                if let Some(eq_cond) = self.other_conditions[i].as_scalar_function()
                    && eq_cond.func_name.l == ast_funcs::EQ
                    && is_eq_cond_from_in(&self.other_conditions[i])
                {
                    // here must be a EQCondFromIn.
                    let (l_expr, r_expr) = (&eq_cond.get_args()[0], &eq_cond.get_args()[1]);
                    let l_schema = ctx.arena.get(l_child).schema(&ctx.arena);
                    let r_schema = ctx.arena.get(r_child).schema(&ctx.arena);
                    if expr_from_schema(l_expr, l_schema) && expr_from_schema(r_expr, r_schema) {
                        l_na_keys.push(Arc::clone(l_expr));
                        r_na_keys.push(Arc::clone(r_expr));
                    } else if expr_from_schema(l_expr, r_schema)
                        && expr_from_schema(r_expr, l_schema)
                    {
                        l_na_keys.push(Arc::clone(r_expr));
                        r_na_keys.push(Arc::clone(l_expr));
                    }
                    continue;
                }
                other_cond.push(Arc::clone(&self.other_conditions[i]));
            }
            self.other_conditions = other_cond;
            // here is for cases like: select (a+1, b*3) not in (select a,b from t2) from t1.
            self.adjust_key_form(ctx, l_na_keys, r_na_keys, true);
        }
    }

    /// The `adjustKeyForm` closure of `updateEQCond`.
    // glue: closure of LogicalJoin.updateEQCond (it captures the join)
    fn adjust_key_form(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        left_keys: Vec<ExprRef>,
        right_keys: Vec<ExprRef>,
        is_na: bool,
    ) {
        if left_keys.is_empty() {
            return;
        }
        let (mut need_l_proj, mut need_r_proj) = (false, false);
        for i in 0..left_keys.len() {
            let l_ok = left_keys[i].as_column().is_some();
            let r_ok = right_keys[i].as_column().is_some();
            need_l_proj = need_l_proj || !l_ok;
            need_r_proj = need_r_proj || !r_ok;
        }

        let l_proj = if need_l_proj {
            Some(self.get_proj(ctx, 0))
        } else {
            None
        };
        let r_proj = if need_r_proj {
            Some(self.get_proj(ctx, 1))
        } else {
            None
        };
        for (l_key, r_key) in left_keys.into_iter().zip(right_keys) {
            let mut l_key = l_key;
            let mut r_key = r_key;
            if let Some(l_proj) = l_proj {
                l_key = append_expr_to_proj(ctx, l_proj, l_key);
            }
            if let Some(r_proj) = r_proj {
                r_key = append_expr_to_proj(ctx, r_proj, r_key);
            }
            // Go type-asserts the result to *ScalarFunction, which panics on a nil result.
            let eq_cond = new_function_internal(
                &*ctx.expr_ctx,
                ast_funcs::EQ,
                new_field_type(TypeTiny),
                vec![l_key, r_key],
            )
            .expect("interface conversion: expression.Expression is nil, not *expression.ScalarFunction");
            assert!(
                eq_cond.as_scalar_function().is_some(),
                "interface conversion: expression.Expression is not *expression.ScalarFunction"
            );
            if is_na {
                self.na_eq_conditions.push(eq_cond);
            } else {
                self.equal_conditions.push(eq_cond);
            }
        }
    }

    /// getProj returns the projection child `idx`, putting a new projection above the child
    /// when it is not one. Returns the projection's id.
    // go: LogicalJoin.getProj L1 [M-PLAN, M-IFACE]
    fn get_proj(&mut self, ctx: &mut PlanCtx<'_>, idx: usize) -> PlanId {
        let child = self.children()[idx];
        if ctx.arena.get(child).kind() == LogicalKind::Projection {
            return child;
        }
        let child_node = ctx.arena.get(child);
        let child_schema = child_node.schema(&ctx.arena);
        let mut exprs = Vec::with_capacity(child_schema.len());
        for col in &child_schema.columns {
            exprs.push(Arc::new(Expr::Column((**col).clone())));
        }
        let schema = child_schema.clone_schema();
        let qb_offset = child_node.query_block_offset();
        let mut proj = LogicalProjection::init(exprs, ctx, qb_offset);
        proj.sp.set_schema(Some(schema));
        proj.set_children(vec![child]);
        let proj = ctx.arena.alloc(Box::new(proj));
        self.children_mut()[idx] = proj;
        proj
    }

    /// outerJoinPropConst propagates constant equal and column equal conditions over outer join.
    /// `Err` only for a `blocked` boundary of `AttachOnConds`.
    // go: LogicalJoin.outerJoinPropConst L2 (returns Result: a blocked error of AttachOnConds goes up)
    fn outer_join_prop_const(
        &mut self,
        ctx: &PlanCtx<'_>,
        predicates: Vec<ExprRef>,
    ) -> Result<Vec<ExprRef>, Error> {
        let mut outer_table = self.children()[0];
        let mut inner_table = self.children()[1];
        if self.join_type == JoinType::RightOuterJoin {
            std::mem::swap(&mut inner_table, &mut outer_table);
        }
        let len_join_conds = self.equal_conditions.len()
            + self.left_conditions.len()
            + self.right_conditions.len()
            + self.other_conditions.len();
        let mut join_conds = Vec::with_capacity(len_join_conds);
        join_conds.append(&mut self.equal_conditions);
        join_conds.append(&mut self.left_conditions);
        join_conds.append(&mut self.right_conditions);
        join_conds.append(&mut self.other_conditions);
        let null_sensitive = self.join_type == JoinType::AntiLeftOuterSemiJoin
            || self.join_type == JoinType::LeftOuterSemiJoin;
        let outer_table_schema = ctx.arena.get(outer_table).schema(&ctx.arena);
        let inner_table_schema = ctx.arena.get(inner_table).schema(&ctx.arena);
        let (join_conds, predicates) = prop_const_over_outer_join(
            &ctx.expr_ctx,
            &join_conds,
            &predicates,
            outer_table_schema,
            inner_table_schema,
            null_sensitive,
        );
        self.attach_on_conds(ctx, &join_conds)?;
        Ok(predicates)
    }

    /// SemiJoinRewrites rewrites semi join to inner join with aggregation.
    /// Note: This rewriter is only used for exists subquery.
    /// And it also requires the hint `SEMI_JOIN_REWRITE` or variable tidb_opt_enable_sem_join_rewrite
    /// to be set.
    /// For example:
    ///
    /// ```text
    /// select * from t where exists (select /*+ SEMI_JOIN_REWRITE() */ * from s where s.a = t.a);
    /// ```
    ///
    /// will be rewriten to:
    ///
    /// ```text
    /// select * from t join (select a from s group by a) s on t.a = s.a;
    /// ```
    ///
    /// `this` is `p.Self()`. Returns early when `self` is the embedded `LogicalJoin` of a
    /// `LogicalApply` (matching Go's `if _, ok := p.Self().(*LogicalApply); ok`).
    /// Decorrelate will try to decorrelate all join conditions against `schema`.
    // go: LogicalJoin.Decorrelate L1
    pub fn decorrelate(&mut self, schema: &Schema) {
        for cond in &mut self.left_conditions {
            *cond = cond.decorrelate(schema);
        }
        for cond in &mut self.right_conditions {
            *cond = cond.decorrelate(schema);
        }
        for cond in &mut self.other_conditions {
            *cond = cond.decorrelate(schema);
        }
        for cond in &mut self.equal_conditions {
            *cond = cond.decorrelate(schema);
            debug_assert!(cond.as_scalar_function().is_some());
        }
    }

    /// ColumnSubstituteAll is used in projection elimination in apply de-correlation.
    /// Substitutions for all conditions should be successful, otherwise, we should keep all
    /// conditions unchanged.
    // go: LogicalJoin.ColumnSubstituteAll L1 [M-PLAN, M-CTX]
    pub fn column_substitute_all(
        &mut self,
        ctx: &PlanCtx<'_>,
        schema: &Schema,
        exprs: &[ExprRef],
    ) -> bool {
        let mut cp_left = self.left_conditions.clone();
        let mut cp_right = self.right_conditions.clone();
        let mut cp_other = self.other_conditions.clone();
        let mut cp_equal = self.equal_conditions.clone();

        let expr_ctx = &*ctx.expr_ctx;
        for cond in &mut cp_left {
            let (has_fail, new_cond) = column_substitute_all(expr_ctx, cond, schema, exprs);
            if has_fail {
                return true;
            }
            *cond = new_cond;
        }
        for cond in &mut cp_right {
            let (has_fail, new_cond) = column_substitute_all(expr_ctx, cond, schema, exprs);
            if has_fail {
                return true;
            }
            *cond = new_cond;
        }
        for cond in &mut cp_other {
            let (has_fail, new_cond) = column_substitute_all(expr_ctx, cond, schema, exprs);
            if has_fail {
                return true;
            }
            *cond = new_cond;
        }
        for cond in &mut cp_equal {
            let (has_fail, new_cond) = column_substitute_all(expr_ctx, cond, schema, exprs);
            if has_fail {
                return true;
            }
            assert!(
                new_cond.as_scalar_function().is_some(),
                "substituted equal condition must remain a ScalarFunction"
            );
            *cond = new_cond;
        }

        // If all substituted, change them atomically here.
        self.left_conditions = cp_left;
        self.right_conditions = cp_right;
        self.other_conditions = cp_other;
        self.equal_conditions = cp_equal;

        let left_schema = ctx.arena.get(self.children()[0]).schema(&ctx.arena);
        let right_schema = ctx.arena.get(self.children()[1]).schema(&ctx.arena);
        for i in (0..self.equal_conditions.len()).rev() {
            let new_cond = Arc::clone(&self.equal_conditions[i]);

            // If the columns used in the new filter all come from the left child,
            // we can push this filter to it.
            if expr_from_schema(&new_cond, left_schema) {
                self.left_conditions.push(new_cond);
                self.equal_conditions.remove(i);
                continue;
            }

            // If the columns used in the new filter all come from the right child,
            // we can push this filter to it.
            if expr_from_schema(&new_cond, right_schema) {
                self.right_conditions.push(new_cond);
                self.equal_conditions.remove(i);
                continue;
            }

            let args = eq_cond_args(&new_cond);
            let lhs_is_col = args[0].as_column().is_some();
            let rhs_is_col = args[1].as_column().is_some();

            // If the columns used in the new filter are not all expression.Column,
            // we can not use it as join's equal condition.
            if !(lhs_is_col && rhs_is_col) {
                self.other_conditions.push(new_cond);
                self.equal_conditions.remove(i);
                continue;
            }

            self.equal_conditions[i] = new_cond;
        }
        false
    }

    // go: LogicalJoin.SemiJoinRewrite L1 [M-SELF, M-PLAN]
    pub fn semi_join_rewrite(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
    ) -> Result<PlanId, Error> {
        // If it's not a join, or not a (outer) semi join. We just return it since no optimization is needed.
        // Actually the check of the preferRewriteSemiJoin is a superset of checking the join type. We remain them for a better understanding.
        if !(self.join_type == JoinType::SemiJoin || self.join_type == JoinType::LeftOuterSemiJoin)
        {
            return Ok(this);
        }
        // If this is a LogicalApply (correlated semi-join), do not rewrite it here.
        if self.base.plan.tp() == crate::logicalop::logical_apply::TYPE_APPLY {
            return Ok(this);
        }
        // Get by hint or session variable.
        if (self.prefer_join_type & PreferRewriteSemiJoin) == 0
            && !ctx.vars.enable_semi_join_rewrite
        {
            return Ok(this);
        }
        // The preferRewriteSemiJoin flag only be used here. We should reset it in order to not affect other parts.
        self.prefer_join_type &= !PreferRewriteSemiJoin;

        if self.join_type == JoinType::LeftOuterSemiJoin {
            ctx.vars
                .stmt_ctx()
                .set_hint_warning("SEMI_JOIN_REWRITE() is inapplicable for LeftOuterSemiJoin.");
            return Ok(this);
        }

        // If we have jumped the above if condition. We can make sure that the current join is a non-correlated one.

        // If there's left condition or other condition, we cannot rewrite
        if !self.left_conditions.is_empty() || !self.other_conditions.is_empty() {
            ctx.vars.stmt_ctx().set_hint_warning(
                "SEMI_JOIN_REWRITE() is inapplicable for SemiJoin with left conditions or other conditions.",
            );
            return Ok(this);
        }

        let mut inner_child = self.children()[1];

        // If there's right conditions:
        //   - If it's semi join, then right condition should be pushed.
        //   - If it's outer semi join, then it still should be pushed since the outer join should not remain any cond of the inner side.
        // But the aggregation we added may block the predicate push down since we've not maintained the functional dependency to pass the equiv class to guide the push down.
        // So we create a selection before we build the aggregation.
        if !self.right_conditions.is_empty() {
            let qb_offset = ctx.arena.get(inner_child).query_block_offset();
            let mut sel = LogicalSelection::init(self.right_conditions.clone(), ctx, qb_offset);
            sel.set_children(vec![inner_child]);
            inner_child = ctx.arena.alloc(Box::new(sel));
        }

        let qb_offset = ctx.arena.get(self.children()[1]).query_block_offset();
        let mut sub_agg = LogicalAggregation::init(
            Vec::with_capacity(self.equal_conditions.len()),
            Vec::with_capacity(self.equal_conditions.len()),
            ctx,
            qb_offset,
        );

        let mut agg_output_cols = Vec::with_capacity(self.equal_conditions.len());
        for eq_cond in &self.equal_conditions {
            let inner_col = eq_cond_col(eq_cond, 1);
            let inner_col_expr: ExprRef = Arc::new(Expr::Column((*inner_col).clone()));
            let first_row = new_agg_func_desc(
                &*ctx.expr_ctx,
                ast_funcs::AggFuncFirstRow,
                vec![Arc::clone(&inner_col_expr)],
                false,
            )?;
            sub_agg.agg_funcs.push(first_row);
            sub_agg.group_by_items.push(inner_col_expr);
            agg_output_cols.push(inner_col);
        }
        sub_agg.set_children(vec![inner_child]);
        let mut sub_agg_schema = new_schema(agg_output_cols);
        sub_agg.build_self_key_info(&mut sub_agg_schema);
        let sub_agg_schema_clone = sub_agg_schema.clone_schema();
        sub_agg.sp.set_schema(Some(sub_agg_schema));
        let sub_agg = ctx.arena.alloc(Box::new(sub_agg));

        let mut inner_join = LogicalJoin::init(ctx, self.query_block_offset());
        inner_join.join_type = JoinType::InnerJoin;
        inner_join.hint_info = self.hint_info.clone();
        inner_join.prefer_join_type = self.prefer_join_type;
        inner_join.prefer_join_order = self.prefer_join_order;
        inner_join.equal_conditions = Vec::with_capacity(self.equal_conditions.len());
        let child0 = self.children()[0];
        inner_join.set_children(vec![child0, sub_agg]);
        let child0_schema = ctx.arena.get(child0).schema(&ctx.arena).clone_schema();
        inner_join.sp.set_schema(merge_schema(
            Some(&child0_schema),
            Some(&sub_agg_schema_clone),
        ));
        inner_join.attach_on_conds(ctx, &scalar_funcs_2_exprs(&self.equal_conditions))?;
        let inner_join = ctx.arena.alloc(Box::new(inner_join));
        let mut proj = LogicalProjection::init(
            column2_exprs(&child0_schema.columns),
            ctx,
            self.query_block_offset(),
        );
        proj.set_children(vec![inner_join]);
        proj.sp.set_schema(Some(child0_schema));
        Ok(ctx.arena.alloc(Box::new(proj)))
    }
}

impl LogicalPlan for LogicalJoin {
    crate::logical_plan_boilerplate!(Join, producer);

    // glue: dispatch to LogicalJoin::build_key_info
    fn build_key_info(&mut self, ctx: &mut PlanCtx<'_>, _this: PlanId) -> Result<(), Error> {
        LogicalJoin::build_key_info(self, &mut ctx.arena);
        Ok(())
    }

    // glue: dispatch to LogicalJoin::extract_fd
    fn extract_fd(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        _this: PlanId,
    ) -> Result<crate::funcdep::FDSet, Error> {
        LogicalJoin::extract_fd(self, ctx)
    }

    /// ExplainInfo implements Plan interface.
    ///
    /// `%v` of `p.EqualConditions` (`[]*ScalarFunction`) is `[` and each element's
    /// `String()` separated by spaces, then `]`.
    // go: LogicalJoin.ExplainInfo L1 [M-CTX]
    fn explain_info(&self, ctx: &PlanCtx<'_>) -> Result<String, Error> {
        let eval_ctx = ctx.eval_ctx();
        let mut buffer = String::from(self.join_type.string());
        if !self.equal_conditions.is_empty() {
            buffer.push_str(", equal:[");
            for (i, cond) in self.equal_conditions.iter().enumerate() {
                if i != 0 {
                    buffer.push(' ');
                }
                let sf = cond.as_scalar_function().expect("eq condition");
                buffer.push_str(&String::from_utf8_lossy(&sf.to_string()));
            }
            buffer.push(']');
        }
        if !self.left_conditions.is_empty() {
            let s = tidb_expression::explain::sorted_explain_expression_list(
                &*eval_ctx,
                &self.left_conditions,
            );
            buffer.push_str(", left cond:");
            buffer.push_str(&String::from_utf8_lossy(&s));
        }
        if !self.right_conditions.is_empty() {
            let s = tidb_expression::explain::sorted_explain_expression_list(
                &*eval_ctx,
                &self.right_conditions,
            );
            buffer.push_str(", right cond:");
            buffer.push_str(&String::from_utf8_lossy(&s));
        }
        if !self.other_conditions.is_empty() {
            let s = tidb_expression::explain::sorted_explain_expression_list(
                &*eval_ctx,
                &self.other_conditions,
            );
            buffer.push_str(", other cond:");
            buffer.push_str(&String::from_utf8_lossy(&s));
        }
        Ok(buffer)
    }

    /// ReplaceExprColumns implements base.LogicalPlan interface.
    // go: LogicalJoin.ReplaceExprColumns L1 [M-EXPR]
    fn replace_expr_columns(&mut self, replace: &ReplaceMap) {
        for equal_expr in &mut self.equal_conditions {
            resolve_expr_and_replace(equal_expr, replace);
            assert!(equal_expr.as_scalar_function().is_some(), "eq condition");
        }
        for left_expr in &mut self.left_conditions {
            resolve_expr_and_replace(left_expr, replace);
        }
        for right_expr in &mut self.right_conditions {
            resolve_expr_and_replace(right_expr, replace);
        }
        for other_expr in &mut self.other_conditions {
            resolve_expr_and_replace(other_expr, replace);
        }
    }

    /// PredicatePushDown implements the base.LogicalPlan.<1st> interface.
    ///
    /// An `Err` is a `blocked` boundary (`IsNullRejected`, `ExtractOnCondition`, or the key
    /// information of a child), where Go has no error. Go ignores an error of
    /// `SemiJoinRewrite` and returns the join; a `blocked` error goes up instead (spec §4.3).
    // go: LogicalJoin.PredicatePushDown L2 (blocked errors go up, see above)
    fn predicate_push_down(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        mut predicates: Vec<ExprRef>,
        opt: &LogicalOptimizeOp,
    ) -> Result<(Vec<ExprRef>, PlanId), Error> {
        simplify_outer_join(self, ctx, &predicates)?;
        let mut ret: Vec<ExprRef> = Vec::new();
        let mut left_cond: Vec<ExprRef>;
        let mut right_cond: Vec<ExprRef>;
        match self.join_type {
            JoinType::LeftOuterJoin
            | JoinType::LeftOuterSemiJoin
            | JoinType::AntiLeftOuterSemiJoin => {
                predicates = self.outer_join_prop_const(ctx, predicates)?;
                if let Some(dual) = self.conds_to_table_dual(ctx, &predicates) {
                    append_table_dual_trace_step(ctx, trace_id(&*self), dual, &predicates, opt);
                    return Ok((ret, dual));
                }
                // Handle where conditions
                predicates = extract_filters_from_dnfs(&*ctx.expr_ctx, predicates);
                // Only derive left where condition, because right where condition cannot be pushed down
                let (equal_cond, left_push_cond, right_push_cond, other_cond) =
                    self.extract_on_condition_of_children(ctx, &predicates, true, false)?;
                left_cond = left_push_cond;
                // Handle join conditions, only derive right join condition, because left join condition cannot be pushed down
                let (_, derived_right_join_cond) = {
                    let left_schema = ctx.arena.get(self.children()[0]).schema(&ctx.arena);
                    let right_schema = ctx.arena.get(self.children()[1]).schema(&ctx.arena);
                    derive_other_conditions(self, ctx, left_schema, right_schema, false, true)?
                };
                right_cond = std::mem::take(&mut self.right_conditions);
                right_cond.extend(derived_right_join_cond);
                ret = scalar_funcs_2_exprs(&equal_cond);
                ret.extend(other_cond);
                ret.extend(right_push_cond);
            }
            JoinType::RightOuterJoin => {
                predicates = self.outer_join_prop_const(ctx, predicates)?;
                if let Some(dual) = self.conds_to_table_dual(ctx, &predicates) {
                    append_table_dual_trace_step(ctx, trace_id(&*self), dual, &predicates, opt);
                    return Ok((ret, dual));
                }
                // Handle where conditions
                predicates = extract_filters_from_dnfs(&*ctx.expr_ctx, predicates);
                // Only derive right where condition, because left where condition cannot be pushed down
                let (equal_cond, left_push_cond, right_push_cond, other_cond) =
                    self.extract_on_condition_of_children(ctx, &predicates, false, true)?;
                right_cond = right_push_cond;
                // Handle join conditions, only derive left join condition, because right join condition cannot be pushed down
                let (derived_left_join_cond, _) = {
                    let left_schema = ctx.arena.get(self.children()[0]).schema(&ctx.arena);
                    let right_schema = ctx.arena.get(self.children()[1]).schema(&ctx.arena);
                    derive_other_conditions(self, ctx, left_schema, right_schema, true, false)?
                };
                left_cond = std::mem::take(&mut self.left_conditions);
                left_cond.extend(derived_left_join_cond);
                ret = scalar_funcs_2_exprs(&equal_cond);
                ret.extend(other_cond);
                ret.extend(left_push_cond);
            }
            JoinType::SemiJoin | JoinType::InnerJoin => {
                let mut temp_cond = Vec::with_capacity(
                    self.left_conditions.len()
                        + self.right_conditions.len()
                        + self.equal_conditions.len()
                        + self.other_conditions.len()
                        + predicates.len(),
                );
                temp_cond.extend(self.left_conditions.iter().cloned());
                temp_cond.extend(self.right_conditions.iter().cloned());
                temp_cond.extend(scalar_funcs_2_exprs(&self.equal_conditions));
                temp_cond.extend(self.other_conditions.iter().cloned());
                temp_cond.extend(predicates);
                temp_cond = extract_filters_from_dnfs(&*ctx.expr_ctx, temp_cond);
                temp_cond = propagate_constant(&ctx.expr_ctx, &temp_cond);
                // Return table dual when filter is constant false or null.
                if let Some(dual) = self.conds_to_table_dual(ctx, &temp_cond) {
                    append_table_dual_trace_step(ctx, trace_id(&*self), dual, &temp_cond, opt);
                    return Ok((ret, dual));
                }
                let (equal_cond, left_push_cond, right_push_cond, other_cond) =
                    self.extract_on_condition_of_children(ctx, &temp_cond, true, true)?;
                self.left_conditions = Vec::new();
                self.right_conditions = Vec::new();
                self.equal_conditions = equal_cond;
                self.other_conditions = other_cond;
                left_cond = left_push_cond;
                right_cond = right_push_cond;
            }
            JoinType::AntiSemiJoin => {
                predicates = propagate_constant(&ctx.expr_ctx, &predicates);
                // Return table dual when filter is constant false or null.
                if let Some(dual) = self.conds_to_table_dual(ctx, &predicates) {
                    append_table_dual_trace_step(ctx, trace_id(&*self), dual, &predicates, opt);
                    return Ok((ret, dual));
                }
                // `predicates` should only contain left conditions or constant filters.
                let (_, left_push_cond, right_push_cond, _) =
                    self.extract_on_condition_of_children(ctx, &predicates, true, true)?;
                // Do not derive `is not null` for anti join, since it may cause wrong results.
                // For example:
                // `select * from t t1 where t1.a not in (select b from t t2)` does not imply `t2.b is not null`,
                // `select * from t t1 where t1.a not in (select a from t t2 where t1.b = t2.b` does not imply `t1.b is not null`,
                // `select * from t t1 where not exists (select * from t t2 where t2.a = t1.a)` does not imply `t1.a is not null`,
                left_cond = left_push_cond;
                right_cond = std::mem::take(&mut self.right_conditions);
                right_cond.extend(right_push_cond);
            }
        }
        left_cond = remove_dup_exprs(left_cond);
        right_cond = remove_dup_exprs(right_cond);
        let eval_ctx = ctx.eval_ctx();
        let right_child = self.children()[1];
        let left_child = self.children()[0];
        right_cond = delete_true_exprs_by_schema(
            &*eval_ctx,
            ctx.arena.get(right_child).schema(&ctx.arena),
            right_cond,
        );
        left_cond = delete_true_exprs_by_schema(
            &*eval_ctx,
            ctx.arena.get(left_child).schema(&ctx.arena),
            left_cond,
        );
        let (left_ret, l_ch) = base::predicate_push_down(ctx, left_child, left_cond, opt)?;
        let (right_ret, r_ch) = base::predicate_push_down(ctx, right_child, right_cond, opt)?;
        add_selection(self, ctx, l_ch, left_ret, 0, opt);
        add_selection(self, ctx, r_ch, right_ret, 1, opt);
        self.update_eq_cond(ctx);
        // ruleutil.BuildKeyInfoPortal(p): the join is detached, so its children are walked
        // here and its own BuildKeyInfo is called on `self`.
        for child in self.children().to_vec() {
            build_key_info(ctx, child)?;
        }
        LogicalJoin::build_key_info(self, &mut ctx.arena);
        match self.semi_join_rewrite(ctx, this) {
            Ok(newn_child) => Ok((ret, newn_child)),
            Err(err) if blocked_by(&err).is_some() => Err(err),
            Err(_) => Ok((ret, this)),
        }
    }

    /// PruneColumns implements the base.LogicalPlan.<2nd> interface.
    // go: LogicalJoin.PruneColumns L1 [M-PLAN]
    fn prune_columns(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        mut parent_used_cols: Vec<Arc<Column>>,
        opt: &LogicalOptimizeOp,
    ) -> Result<PlanId, Error> {
        let (left_cols, right_cols) = self.extract_used_cols(&ctx.arena, parent_used_cols.clone());

        let child0 = self.children()[0];
        self.children_mut()[0] = base::prune_columns(ctx, child0, left_cols, opt)?;

        let child1 = self.children()[1];
        self.children_mut()[1] = base::prune_columns(ctx, child1, right_cols, opt)?;

        self.merge_schema(&ctx.arena);
        if self.join_type == JoinType::LeftOuterSemiJoin
            || self.join_type == JoinType::AntiLeftOuterSemiJoin
        {
            let schema = self.schema(&ctx.arena);
            let join_col = Arc::clone(&schema.columns[schema.len() - 1]);
            parent_used_cols.push(join_col);
        }
        logical_schema_producer::inline_projection(self, ctx, &parent_used_cols, opt);
        Ok(this)
    }

    /// PushDownTopN implements the base.LogicalPlan.<5th> interface.
    // go: LogicalJoin.PushDownTopN L1 [M-SELF, M-PLAN]
    fn push_down_top_n(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        top_n: Option<PlanId>,
        opt: &LogicalOptimizeOp,
    ) -> Result<PlanId, Error> {
        let topn_eliminated;
        match self.join_type {
            JoinType::LeftOuterJoin
            | JoinType::LeftOuterSemiJoin
            | JoinType::AntiLeftOuterSemiJoin => {
                let (child, eliminated) = self.push_down_top_n_to_child(ctx, top_n, 0, opt)?;
                self.children_mut()[0] = child;
                topn_eliminated = eliminated;
                let child1 = self.children()[1];
                self.children_mut()[1] = base::push_down_top_n(ctx, child1, None, opt)?;
            }
            JoinType::RightOuterJoin => {
                let (child, eliminated) = self.push_down_top_n_to_child(ctx, top_n, 1, opt)?;
                self.children_mut()[1] = child;
                topn_eliminated = eliminated;
                let child0 = self.children()[0];
                self.children_mut()[0] = base::push_down_top_n(ctx, child0, None, opt)?;
            }
            _ => {
                return crate::logicalop::base_logical_plan::push_down_top_n(
                    self, ctx, this, top_n, opt,
                );
            }
        }

        // The LogicalJoin may be also a LogicalApply. So we must use self to set parents.
        if let Some(top_n) = top_n {
            if topn_eliminated {
                // Add a sort if the topN has order by items.
                let by_items = ctx
                    .arena
                    .downcast_ref::<LogicalTopN>(top_n)
                    .expect("LogicalTopN")
                    .by_items
                    .clone();
                if !by_items.is_empty() {
                    let mut sort = LogicalSort::init(by_items, ctx, self.query_block_offset());
                    sort.set_children(vec![this]);
                    return Ok(ctx.arena.alloc(Box::new(sort)));
                }
                // If the topN has no order by items, simply return the join itself.
                return Ok(this);
            }
            return Ok(LogicalTopN::attach_child_to(ctx, top_n, this, self, opt));
        }
        Ok(this)
    }

    /// ConstantPropagation implements the base.LogicalPlan.<8th> interface.
    /// about the logic of constant propagation in From List.
    /// Query: select * from t, (select a, b from s where s.a>1) tmp where tmp.a=t.a
    ///
    ///  1. 'PullUpConstantPredicates': Call this function until find selection and pull up the constant predicate layer by layer
    ///     LogicalSelection: find the s.a>1
    ///     LogicalProjection: get the s.a>1 and pull up it, changed to tmp.a>1
    ///  2. 'addCandidateSelection': Add selection above of LogicalJoin,
    ///     put all predicates pulled up from the lower layer into the current new selection.
    ///     LogicalSelection: tmp.a >1
    ///
    /// Return nil if the root of plan has not been changed
    /// Return new root if the root of plan is changed to selection
    // go: LogicalJoin.ConstantPropagation L1 [M-SELF, M-PLAN]
    fn constant_propagation(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        parent: Option<PlanId>,
        current_child_idx: usize,
        opt: &LogicalOptimizeOp,
    ) -> Result<Option<PlanId>, Error> {
        // step1: get constant predicate from left or right according to the JoinType
        let (get_constant_predicate_from_left, get_constant_predicate_from_right) =
            match self.join_type {
                JoinType::LeftOuterJoin => (true, false),
                JoinType::RightOuterJoin => (false, true),
                JoinType::InnerJoin => (true, true),
                _ => return Ok(None),
            };
        let mut candidate_constant_predicates = Vec::new();
        if get_constant_predicate_from_left {
            candidate_constant_predicates = ctx
                .arena
                .get(self.children()[0])
                .pull_up_constant_predicates(ctx);
        }
        if get_constant_predicate_from_right {
            candidate_constant_predicates.extend(
                ctx.arena
                    .get(self.children()[1])
                    .pull_up_constant_predicates(ctx),
            );
        }
        if candidate_constant_predicates.is_empty() {
            return Ok(None);
        }

        // step2: add selection above of LogicalJoin
        Ok(add_candidate_selection(
            self,
            this,
            ctx,
            current_child_idx,
            parent,
            candidate_constant_predicates,
            opt,
        ))
    }

    /// ExhaustPhysicalPlans implements the base.LogicalPlan.<14th> interface.
    // go: LogicalJoin.ExhaustPhysicalPlans L1 [M-CTX]
    fn exhaust_physical_plans(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        _this: PlanId,
        prop: &PhysicalProperty,
    ) -> Result<(Vec<PhysicalPlanRef>, bool), Error> {
        crate::core::exhaust_physical_plans::exhaust_physical_plans4_logical_join(self, ctx, prop)
    }

    /// DeriveStats implements the base.LogicalPlan.<11th> interface.
    /// If the type of join is SemiJoin, the selectivity of it will be same as selection's.
    /// If the type of join is LeftOuterSemiJoin, it will not add or remove any row. The last column is a boolean value, whose NDV should be two.
    /// If the type of join is inner/outer join, the output of join(s, t) should be N(s) * N(t) / (V(s.key) * V(t.key)) * Min(s.key, t.key).
    /// N(s) stands for the number of rows in relation s. V(s.key) means the NDV of join key in s.
    /// This is a quite simple strategy: We assume every bucket of relation which will participate join has the same number of rows, and apply cross join for
    /// every matched bucket.
    ///
    /// In the branch where the stats are already set, Go mutates the shared `*StatsInfo` in
    /// place while this installs a new `Arc`; no reader holds a join's stats `Arc` across a
    /// `DeriveStats` call (the join reorder nodes and the cost code read `stats_info()`
    /// afresh), so the difference is not visible.
    // go: LogicalJoin.DeriveStats L2 (Go writes GroupNDVs into the existing *StatsInfo; the Arc is replaced by an updated copy, and the schemas are read from the arena)
    fn derive_stats(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        _this: PlanId,
        child_stats: &[Arc<StatsInfo>],
        col_groups: &[Vec<Arc<Column>>],
    ) -> Result<Arc<StatsInfo>, Error> {
        if let Some(existing) = self.base.plan.stats_info() {
            // Reload GroupNDVs since colGroups may have changed.
            let mut stats = (**existing).clone();
            stats.group_ndvs = self.get_group_ndvs(col_groups, child_stats);
            let stats = Arc::new(stats);
            self.base.plan.set_stats(Some(Arc::clone(&stats)));
            return Ok(stats);
        }
        let (left_profile, right_profile) = (&child_stats[0], &child_stats[1]);
        let (left_join_keys, right_join_keys, _, _) = self.get_join_keys();
        let child0 = self.base.children[0];
        let child1 = self.base.children[1];
        self.equal_cond_out_cnt = crate::cardinality::estimate_full_join_row_count(
            ctx,
            self.equal_conditions.is_empty(),
            left_profile,
            right_profile,
            &left_join_keys,
            &right_join_keys,
            ctx.arena.get(child0).schema(&ctx.arena),
            ctx.arena.get(child1).schema(&ctx.arena),
            &[],
            &[],
        );
        if self.join_type == JoinType::SemiJoin || self.join_type == JoinType::AntiSemiJoin {
            let mut col_ndvs = HashMap::with_capacity(left_profile.col_ndvs.len());
            for (&id, &c) in &left_profile.col_ndvs {
                col_ndvs.insert(id, c * SelectionFactor);
            }
            let stats = Arc::new(StatsInfo {
                row_count: left_profile.row_count * SelectionFactor,
                col_ndvs,
                ..Default::default()
            });
            self.base.plan.set_stats(Some(Arc::clone(&stats)));
            return Ok(stats);
        }
        let self_schema = self.sp.schema(&self.base.children, &ctx.arena);
        if self.join_type == JoinType::LeftOuterSemiJoin
            || self.join_type == JoinType::AntiLeftOuterSemiJoin
        {
            let mut col_ndvs = HashMap::with_capacity(self_schema.len());
            for (&id, &c) in &left_profile.col_ndvs {
                col_ndvs.insert(id, c);
            }
            col_ndvs.insert(self_schema.columns[self_schema.len() - 1].unique_id, 2.0);
            let group_ndvs = self.get_group_ndvs(col_groups, child_stats);
            let stats = Arc::new(StatsInfo {
                row_count: left_profile.row_count,
                col_ndvs,
                group_ndvs,
                ..Default::default()
            });
            self.base.plan.set_stats(Some(Arc::clone(&stats)));
            return Ok(stats);
        }
        let mut count = self.equal_cond_out_cnt;
        if self.join_type == JoinType::LeftOuterJoin {
            count = tidb_base::gostd::math::max(count, left_profile.row_count);
        } else if self.join_type == JoinType::RightOuterJoin {
            count = tidb_base::gostd::math::max(count, right_profile.row_count);
        }
        let mut col_ndvs = HashMap::with_capacity(self_schema.len());
        for (&id, &c) in &left_profile.col_ndvs {
            col_ndvs.insert(id, tidb_base::gostd::math::min(c, count));
        }
        for (&id, &c) in &right_profile.col_ndvs {
            col_ndvs.insert(id, tidb_base::gostd::math::min(c, count));
        }
        let group_ndvs = self.get_group_ndvs(col_groups, child_stats);
        let stats = Arc::new(StatsInfo {
            row_count: count,
            col_ndvs,
            group_ndvs,
            ..Default::default()
        });
        self.base.plan.set_stats(Some(Arc::clone(&stats)));
        Ok(stats)
    }

    /// ExtractColGroups implements the base.LogicalPlan.<12th> interface.
    // go: LogicalJoin.ExtractColGroups L1 [M-PLAN]
    fn extract_col_groups(
        &self,
        arena: &PlanArena,
        col_groups: &[Vec<Arc<Column>>],
    ) -> Vec<Vec<Arc<Column>>> {
        let (left_join_keys, right_join_keys, _, _) = self.get_join_keys();
        let mut extracted = Vec::with_capacity(2 + col_groups.len());
        if left_join_keys.len() > 1
            && (self.join_type == JoinType::InnerJoin
                || self.join_type == JoinType::LeftOuterJoin
                || self.join_type == JoinType::RightOuterJoin)
        {
            extracted.push(sort_columns(&left_join_keys));
            extracted.push(sort_columns(&right_join_keys));
        }
        let mut outer_schema: Option<&Schema> = None;
        if self.join_type == JoinType::LeftOuterJoin
            || self.join_type == JoinType::LeftOuterSemiJoin
            || self.join_type == JoinType::AntiLeftOuterSemiJoin
        {
            outer_schema = Some(arena.get(self.children()[0]).schema(arena));
        } else if self.join_type == JoinType::RightOuterJoin {
            outer_schema = Some(arena.get(self.children()[1]).schema(arena));
        }
        let Some(outer_schema) = outer_schema else {
            return extracted;
        };
        if col_groups.is_empty() {
            return extracted;
        }
        let (_, offsets) = outer_schema.extract_col_groups(col_groups);
        let Some(offsets) = offsets else {
            return extracted;
        };
        if offsets.is_empty() {
            return extracted;
        }
        for offset in offsets {
            extracted.push(col_groups[offset].clone());
        }
        extracted
    }

    /// PreparePossibleProperties implements base.LogicalPlan.<13th> interface.
    // go: LogicalJoin.PreparePossibleProperties L1
    fn prepare_possible_properties(
        &mut self,
        _arena: &PlanArena,
        children_properties: Vec<Vec<Vec<Arc<Column>>>>,
    ) -> Vec<Vec<Arc<Column>>> {
        let mut left_properties = children_properties[0].clone();
        let mut right_properties = children_properties[1].clone();
        // TODO: We should consider properties propagation.
        self.left_properties = left_properties.clone();
        self.right_properties = right_properties.clone();
        if self.join_type == JoinType::LeftOuterJoin
            || self.join_type == JoinType::LeftOuterSemiJoin
        {
            right_properties = Vec::new();
        } else if self.join_type == JoinType::RightOuterJoin {
            left_properties = Vec::new();
        }
        let mut result_properties =
            Vec::with_capacity(left_properties.len() + right_properties.len());
        for cols in left_properties {
            result_properties.push(cols);
        }
        for cols in right_properties {
            result_properties.push(cols);
        }
        result_properties
    }

    /// ExtractCorrelatedCols implements the base.LogicalPlan.<15th> interface.
    // go: LogicalJoin.ExtractCorrelatedCols L1
    fn extract_correlated_cols(&self) -> Vec<Arc<CorrelatedColumn>> {
        let mut cor_cols = Vec::with_capacity(
            self.equal_conditions.len()
                + self.left_conditions.len()
                + self.right_conditions.len()
                + self.other_conditions.len(),
        );
        for fun in &self.equal_conditions {
            cor_cols.extend(extract_cor_columns(fun));
        }
        for fun in &self.left_conditions {
            cor_cols.extend(extract_cor_columns(fun));
        }
        for fun in &self.right_conditions {
            cor_cols.extend(extract_cor_columns(fun));
        }
        for fun in &self.other_conditions {
            cor_cols.extend(extract_cor_columns(fun));
        }
        cor_cols
    }

    /// ConvertOuterToInnerJoin implements base.LogicalPlan.<24th> interface. An `Err` is a
    /// `blocked` boundary of `IsNullRejected` (Go returns no error).
    // go: LogicalJoin.ConvertOuterToInnerJoin L1 [M-PLAN]
    fn convert_outer_to_inner_join(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        predicates: Vec<ExprRef>,
    ) -> Result<PlanId, Error> {
        let mut inner_table = self.children()[0];
        let mut outer_table = self.children()[1];
        let mut switch_child = false;

        if self.join_type == JoinType::LeftOuterJoin {
            std::mem::swap(&mut inner_table, &mut outer_table);
            switch_child = true;
        }

        // First, simplify this join
        if self.join_type == JoinType::LeftOuterJoin || self.join_type == JoinType::RightOuterJoin {
            let mut can_be_simplified = false;
            let inner_schema = ctx.arena.get(inner_table).schema(&ctx.arena);
            for expr in &predicates {
                let is_ok = is_null_rejected(ctx, inner_schema, expr, true)?;
                if is_ok {
                    can_be_simplified = true;
                    break;
                }
            }
            if can_be_simplified {
                self.join_type = JoinType::InnerJoin;
            }
        }

        // Next simplify join children

        let combined_cond = merge_on_clause_predicates(self, &predicates);
        if self.join_type == JoinType::LeftOuterJoin || self.join_type == JoinType::RightOuterJoin {
            inner_table = base::convert_outer_to_inner_join(ctx, inner_table, combined_cond)?;
            outer_table = base::convert_outer_to_inner_join(ctx, outer_table, predicates)?;
        } else if self.join_type == JoinType::InnerJoin || self.join_type == JoinType::SemiJoin {
            inner_table =
                base::convert_outer_to_inner_join(ctx, inner_table, combined_cond.clone())?;
            outer_table = base::convert_outer_to_inner_join(ctx, outer_table, combined_cond)?;
        } else if self.join_type == JoinType::AntiSemiJoin {
            inner_table = base::convert_outer_to_inner_join(ctx, inner_table, predicates)?;
            outer_table = base::convert_outer_to_inner_join(ctx, outer_table, combined_cond)?;
        } else {
            inner_table = base::convert_outer_to_inner_join(ctx, inner_table, predicates.clone())?;
            outer_table = base::convert_outer_to_inner_join(ctx, outer_table, predicates)?;
        }

        if switch_child {
            self.set_child(0, outer_table);
            self.set_child(1, inner_table);
        } else {
            self.set_child(0, inner_table);
            self.set_child(1, outer_table);
        }

        Ok(this)
    }
}

/// containDifferentJoinTypes checks whether `PreferJoinType` contains different
/// join types.
// go: containDifferentJoinTypes L1 [M-INT]
pub fn contain_different_join_types(mut prefer_join_type: u64) -> bool {
    prefer_join_type &= !PreferNoHashJoin;
    prefer_join_type &= !PreferNoMergeJoin;
    prefer_join_type &= !PreferNoIndexJoin;
    prefer_join_type &= !PreferNoIndexHashJoin;
    prefer_join_type &= !PreferNoIndexMergeJoin;

    let inl_mask = PreferRightAsINLJInner ^ PreferLeftAsINLJInner;
    let inlhj_mask = PreferRightAsINLHJInner ^ PreferLeftAsINLHJInner;
    let inlmj_mask = PreferRightAsINLMJInner ^ PreferLeftAsINLMJInner;
    let hj_right_build_mask = PreferRightAsHJBuild ^ PreferLeftAsHJProbe;
    let hj_left_build_mask = PreferLeftAsHJBuild ^ PreferRightAsHJProbe;

    let mpp_mask = PreferShuffleJoin ^ PreferBCJoin;
    let mask = inl_mask ^ inlhj_mask ^ inlmj_mask ^ hj_right_build_mask ^ hj_left_build_mask;
    let ones_count = (prefer_join_type & !mask & !mpp_mask).count_ones();
    if ones_count > 1 || ones_count == 1 && prefer_join_type & mask > 0 {
        return true;
    }

    let mut cnt = 0;
    if prefer_join_type & inl_mask > 0 {
        cnt += 1;
    }
    if prefer_join_type & inlhj_mask > 0 {
        cnt += 1;
    }
    if prefer_join_type & inlmj_mask > 0 {
        cnt += 1;
    }
    if prefer_join_type & hj_left_build_mask > 0 {
        cnt += 1;
    }
    if prefer_join_type & hj_right_build_mask > 0 {
        cnt += 1;
    }
    cnt > 1
}

// go: setPreferredJoinTypeFromOneSide L1 [M-INT]
fn set_preferred_join_type_from_one_side(mut prefer_join_type: u64, is_left: bool) -> u64 {
    let mut res_join_type = 0;
    if prefer_join_type == 0 {
        return res_join_type;
    }
    if prefer_join_type & PreferINLJ > 0 {
        prefer_join_type &= !PreferINLJ;
        if is_left {
            res_join_type |= PreferLeftAsINLJInner;
        } else {
            res_join_type |= PreferRightAsINLJInner;
        }
    }
    if prefer_join_type & PreferINLHJ > 0 {
        prefer_join_type &= !PreferINLHJ;
        if is_left {
            res_join_type |= PreferLeftAsINLHJInner;
        } else {
            res_join_type |= PreferRightAsINLHJInner;
        }
    }
    if prefer_join_type & PreferINLMJ > 0 {
        prefer_join_type &= !PreferINLMJ;
        if is_left {
            res_join_type |= PreferLeftAsINLMJInner;
        } else {
            res_join_type |= PreferRightAsINLMJInner;
        }
    }
    if prefer_join_type & PreferHJBuild > 0 {
        prefer_join_type &= !PreferHJBuild;
        if is_left {
            res_join_type |= PreferLeftAsHJBuild;
        } else {
            res_join_type |= PreferRightAsHJBuild;
        }
    }
    if prefer_join_type & PreferHJProbe > 0 {
        prefer_join_type &= !PreferHJProbe;
        if is_left {
            res_join_type |= PreferLeftAsHJProbe;
        } else {
            res_join_type |= PreferRightAsHJProbe;
        }
    }
    res_join_type |= prefer_join_type;
    res_join_type
}

/// simplifyOuterJoin transforms "LeftOuterJoin/RightOuterJoin" to "InnerJoin" if possible.
/// `Err` only for a `blocked` boundary of `IsNullRejected`.
// go: simplifyOuterJoin L2 (returns Result: a blocked error of IsNullRejected goes up; [M-PLAN])
fn simplify_outer_join(
    p: &mut LogicalJoin,
    ctx: &PlanCtx<'_>,
    predicates: &[ExprRef],
) -> Result<(), Error> {
    if p.join_type != JoinType::LeftOuterJoin
        && p.join_type != JoinType::RightOuterJoin
        && p.join_type != JoinType::InnerJoin
    {
        return Ok(());
    }

    let mut inner_table = p.children()[0];
    let mut outer_table = p.children()[1];
    if p.join_type == JoinType::LeftOuterJoin {
        std::mem::swap(&mut inner_table, &mut outer_table);
    }

    if p.join_type == JoinType::InnerJoin {
        return Ok(());
    }
    // then simplify embedding outer join.
    let mut can_be_simplified = false;
    let outer_schema = ctx.arena.get(outer_table).schema(&ctx.arena);
    let inner_schema = ctx.arena.get(inner_table).schema(&ctx.arena);
    for expr in predicates {
        // avoid the case where the expr only refers to the schema of outerTable
        if expr_from_schema(expr, outer_schema) {
            continue;
        }
        let is_ok = is_null_rejected(ctx, inner_schema, expr, true)?;
        if is_ok {
            can_be_simplified = true;
            break;
        }
    }
    if can_be_simplified {
        p.join_type = JoinType::InnerJoin;
    }
    Ok(())
}

/// Add a new selection between parent plan and current plan with candidate predicates
///
/// ```text
/// +-------------+                                    +-------------+
/// | parentPlan  |                                    | parentPlan  |
/// +-----^-------+                                    +-----^-------+
///       |           --addCandidateSelection--->            |
/// +-----+-------+                              +-----------+--------------+
/// | currentPlan |                              |        selection         |
/// +-------------+                              |   candidate predicate    |
///                                              +-----------^--------------+
///                                                          |
///                                                          |
///                                                     +----+--------+
///                                                     | currentPlan |
///                                                     +-------------+
/// ```
///
/// If the currentPlan at the top of query plan, return new root plan (selection)
/// Else return nil
///
/// `current_plan` is the detached node `current` (`M-SELF`); `parent_plan` is in the arena.
// go: addCandidateSelection L1 [M-SELF, M-PLAN]
fn add_candidate_selection(
    current_plan: &dyn LogicalPlan,
    current: PlanId,
    ctx: &mut PlanCtx<'_>,
    current_child_idx: usize,
    parent_plan: Option<PlanId>,
    candidate_predicates: Vec<ExprRef>,
    opt: &LogicalOptimizeOp,
) -> Option<PlanId> {
    // generate a new selection for candidatePredicates
    let mut selection =
        LogicalSelection::init(candidate_predicates, ctx, current_plan.query_block_offset());
    let sel_tid = trace_id(&selection);
    // add selection above of p
    selection.set_children(vec![current]);
    let selection = ctx.arena.alloc(Box::new(selection));
    let mut new_root = None;
    match parent_plan {
        None => new_root = Some(selection),
        Some(parent_plan) => ctx
            .arena
            .get_mut(parent_plan)
            .set_child(current_child_idx, selection),
    }
    let current_tid = trace_id(current_plan);
    match parent_plan {
        Some(parent_plan) => {
            let parent_tid = trace_id(ctx.arena.get(parent_plan));
            append_add_selection_trace_step(parent_tid, current_tid, sel_tid, opt);
        }
        None => {
            // Go passes the nil parent: its action reads `p.TP()`, which panics only when
            // the optimizer trace is on.
            opt.append_step_to_current(sel_tid.1 as isize, sel_tid.0, String::new, || {
                panic!("runtime error: invalid memory address or nil pointer dereference")
            });
        }
    }
    if parent_plan.is_none() {
        return new_root;
    }
    None
}

/// mergeOnClausePredicates: the join's conditions and `predicates` in one list.
// go: mergeOnClausePredicates L1
fn merge_on_clause_predicates(p: &LogicalJoin, predicates: &[ExprRef]) -> Vec<ExprRef> {
    let mut combined_cond = Vec::with_capacity(
        p.left_conditions.len()
            + p.right_conditions.len()
            + p.equal_conditions.len()
            + p.other_conditions.len()
            + predicates.len(),
    );
    combined_cond.extend(p.left_conditions.iter().cloned());
    combined_cond.extend(p.right_conditions.iter().cloned());
    combined_cond.extend(scalar_funcs_2_exprs(&p.equal_conditions));
    combined_cond.extend(p.other_conditions.iter().cloned());
    combined_cond.extend(predicates.iter().cloned());
    combined_cond
}

// go: appendTopNPushDownJoinTraceStep L1 [M-CTX]
fn append_top_n_push_down_join_trace_step(
    p: &LogicalJoin,
    ctx: &PlanCtx<'_>,
    top_n: &LogicalTopN,
    idx: usize,
    opt: &LogicalOptimizeOp,
) {
    let action = || {
        let mut buffer = format!(
            "{}_{} is added and pushed into {}_{}'s ",
            top_n.tp(),
            top_n.id(),
            p.tp(),
            p.id()
        );
        if idx == 0 {
            buffer.push_str("left ");
        } else {
            buffer.push_str("right ");
        }
        buffer.push_str("table");
        buffer
    };
    let reason = || {
        let ectx = ctx.eval_ctx();
        let mut buffer = format!(
            "{}_{}'s joinType is {}, and all ByItems[",
            p.tp(),
            p.id(),
            p.join_type.string()
        );
        for (i, item) in top_n.by_items.iter().enumerate() {
            if i > 0 {
                buffer.push(',');
            }
            buffer.push_str(&String::from_utf8_lossy(
                &item.string_with_ctx(&*ectx, RedactLogDisable),
            ));
        }
        buffer.push_str("] contained in ");
        if idx == 0 {
            buffer.push_str("left ");
        } else {
            buffer.push_str("right ");
        }
        buffer.push_str("table");
        buffer
    };
    opt.append_step_to_current(p.id() as isize, p.tp(), reason, action);
}

/// DeriveOtherConditions given a LogicalJoin, check the OtherConditions to see if we can derive more
/// conditions for left/right child pushdown. `Err` only for a `blocked` boundary of
/// `IsNullRejected`.
// go: DeriveOtherConditions L2 (returns Result: a blocked error of IsNullRejected goes up; [M-CTX])
pub fn derive_other_conditions(
    p: &LogicalJoin,
    ctx: &PlanCtx<'_>,
    left_schema: &Schema,
    right_schema: &Schema,
    derive_left: bool,
    derive_right: bool,
) -> Result<(Vec<ExprRef>, Vec<ExprRef>), Error> {
    let mut left_cond = Vec::new();
    let mut right_cond = Vec::new();
    let is_outer_semi = (p.join_type == JoinType::LeftOuterSemiJoin)
        || (p.join_type == JoinType::AntiLeftOuterSemiJoin);
    for expr in &p.other_conditions {
        if derive_left {
            if let Some(left_relaxed_cond) =
                derive_relaxed_filters_from_dnf(&*ctx.expr_ctx, expr, left_schema)
            {
                left_cond.push(left_relaxed_cond);
            }
            if let Some(not_null_expr) = derive_not_null_expr(ctx, expr, left_schema)? {
                left_cond.push(not_null_expr);
            }
        }
        if derive_right {
            if let Some(right_relaxed_cond) =
                derive_relaxed_filters_from_dnf(&*ctx.expr_ctx, expr, right_schema)
            {
                right_cond.push(right_relaxed_cond);
            }
            // For LeftOuterSemiJoin and AntiLeftOuterSemiJoin, we can actually generate
            // `col is not null` according to expressions in `OtherConditions` now, but we
            // are putting column equal condition converted from `in (subq)` into
            // `OtherConditions`(see upstream PR `9051`), then it would
            // cause wrong results, so we disable this optimization for outer semi joins now.
            // TODO enable this optimization for outer semi joins later by checking whether
            // condition in `OtherConditions` is converted from `in (subq)`.
            if is_outer_semi {
                continue;
            }
            if let Some(not_null_expr) = derive_not_null_expr(ctx, expr, right_schema)? {
                right_cond.push(not_null_expr);
            }
        }
    }
    Ok((left_cond, right_cond))
}

/// deriveNotNullExpr generates a new expression `not(isnull(col))` given `col1 op col2`,
/// in which `col` is in specified schema. Caller guarantees that only one of `col1` or
/// `col2` is in schema. `Err` only for a `blocked` boundary of `IsNullRejected`.
///
/// Go dereferences `childCol` without a nil check (`logical_join.go:2023`); this does the
/// same with an `expect`, which cannot fire. `childCol` is nil only when neither column is in
/// `schema`, and the dereference sits behind `IsNullRejected(schema, expr)` (`&&` in Go, the
/// `if` here). For `col1 op col2` with both columns outside `schema`, `IsNullRejected`
/// (`pkg/planner/util/null_misc.go:95-444`, `util/null_misc.rs`) is always false: nullifying
/// the inner-side columns replaces nothing, so `tryFoldNullifiedConstant` cannot fold two
/// columns into a constant, and in the symbolic proof every leaf is a column outside the
/// inner schema, which proves neither `nonTrue` nor `mustNull`; no builtin rule (AND / OR /
/// NOT / IN / the NULL tests / the NULL-preserving list) makes either bit true without a
/// child that does. So the panic needs no ruling.
// go: deriveNotNullExpr L2 (returns Result: a blocked error of IsNullRejected goes up; [M-CTX])
fn derive_not_null_expr(
    ctx: &PlanCtx<'_>,
    expr: &ExprRef,
    schema: &Schema,
) -> Result<Option<ExprRef>, Error> {
    let Some(binop) = expr.as_scalar_function() else {
        return Ok(None);
    };
    if binop.get_args().len() != 2 {
        return Ok(None);
    }
    let (Some(arg0), Some(arg1)) = (
        binop.get_args()[0].as_column(),
        binop.get_args()[1].as_column(),
    ) else {
        return Ok(None);
    };
    let child_col = schema
        .retrieve_column(arg0)
        .or_else(|| schema.retrieve_column(arg1));
    if is_null_rejected(ctx, schema, expr, true)? {
        let child_col =
            child_col.expect("runtime error: invalid memory address or nil pointer dereference");
        if !has_not_null_flag(child_col.ret_type.get_flag()) {
            return Ok(build_not_null_expr(
                &*ctx.expr_ctx,
                &Arc::new(Expr::Column((**child_col).clone())),
            ));
        }
    }
    Ok(None)
}

/// `LogicalProjection.AppendExpr` on a projection stored in the arena (`getProj`'s result);
/// returns the column as an expression.
// glue: N1 (LogicalProjection.AppendExpr on a child stored in the arena)
fn append_expr_to_proj(ctx: &mut PlanCtx<'_>, proj: PlanId, expr: ExprRef) -> ExprRef {
    let col = crate::with_detached(ctx, proj, |node, ctx| {
        node.as_any_mut()
            .downcast_mut::<LogicalProjection>()
            .expect("LogicalProjection")
            .append_expr(ctx, expr)
    });
    Arc::new(Expr::Column((*col).clone()))
}

/// BuildLogicalJoinSchema builds the schema for join operator. `join`'s children are read
/// from the arena; for a semi join with an auxiliary column `join`'s own schema must be set.
// go: BuildLogicalJoinSchema L1 [M-PLAN]
pub fn build_logical_join_schema(
    join_type: JoinType,
    join: &dyn LogicalPlan,
    arena: &PlanArena,
) -> Schema {
    let left_schema = arena.get(join.children()[0]).schema(arena);
    match join_type {
        JoinType::SemiJoin | JoinType::AntiSemiJoin => {
            return left_schema.clone_schema();
        }
        JoinType::LeftOuterSemiJoin | JoinType::AntiLeftOuterSemiJoin => {
            let mut new_schema = left_schema.clone_schema();
            let join_schema = join.schema(arena);
            new_schema.append([Arc::clone(&join_schema.columns[join_schema.len() - 1])]);
            return new_schema;
        }
        _ => {}
    }
    let mut new_schema = merge_schema(
        Some(left_schema),
        Some(arena.get(join.children()[1]).schema(arena)),
    )
    .expect("both schemas are given");
    if join_type == JoinType::LeftOuterJoin {
        let n = new_schema.len();
        reset_not_null_flag(&mut new_schema, left_schema.len(), n);
    } else if join_type == JoinType::RightOuterJoin {
        reset_not_null_flag(&mut new_schema, 0, left_schema.len());
    }
    new_schema
}

/// AppendAddSelectionTraceStep appends a trace step for adding a selection operator.
// go: AppendAddSelectionTraceStep L1 [M-CTX]
pub fn append_add_selection_trace_step(
    p: TraceId,
    child: TraceId,
    sel: TraceId,
    opt: &LogicalOptimizeOp,
) {
    let reason = String::new;
    let action = || {
        format!(
            "add {}_{} to connect {}_{} and {}_{}",
            sel.0, sel.1, p.0, p.1, child.0, child.1
        )
    };
    opt.append_step_to_current(sel.1 as isize, sel.0, reason, action);
}

/// Conds2TableDual builds a LogicalTableDual if cond is constant false or null. Go passes
/// the plan `p` for its context, query block offset and schema; the dual shares `p`'s
/// schema in Go, here it gets a copy (`schema`, M-FT audit in the VS1 plan: the shared
/// schema is never written while both are in the tree). The dual is stored in the arena.
// go: Conds2TableDual L1 [M-CTX, M-PLAN]
pub fn conds2_table_dual(
    ctx: &mut PlanCtx<'_>,
    schema: Schema,
    qb_offset: isize,
    conds: &[ExprRef],
) -> Option<PlanId> {
    if conds.len() != 1 {
        return None;
    }
    let Expr::Constant(con) = &*conds[0] else {
        return None;
    };
    if maybe_over_optimized4_plan_cache(&*ctx.expr_ctx, std::slice::from_ref(&conds[0])) {
        return None;
    }
    let tc = type_ctx_or_default(Some(ctx.vars.stmt_ctx()));
    let (is_true, err) = con.value.to_bool(&tc);
    if (err.is_ok() && is_true == 0) || con.value.is_null() {
        let mut dual = LogicalTableDual::init(ctx, qb_offset);
        dual.sp.set_schema(Some(schema));
        return Some(ctx.arena.alloc(Box::new(dual)));
    }
    None
}
