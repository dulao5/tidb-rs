//! go-file: pkg/planner/core/exhaust_physical_plans.go
//!
//! `exhaustPhysicalPlans` of the logical operators of the first vertical slice (Selection,
//! Projection, Limit, TopN, Sort), the aggregation and the join: the physical candidates of
//! an operator for a required property, each with the properties it requires from its
//! children. The join part (hash joins, merge joins; VS-Join work item VSJ-03,
//! `specs/D10.3-physical-join/spec.md`) stops at the index join planning
//! (`tryToGetIndexJoin`) unless the index join candidates are provably empty. The window,
//! apply, union, lock, CTE, sequence and max-one-row parts of the file are not ported yet.
//!
//! - Go's `exhaustPhysicalPlans4LogicalXxx(lp base.LogicalPlan, ...)` type-asserts `lp`;
//!   here the operator's `ExhaustPhysicalPlans` passes itself, detached from the arena
//!   (N1 §4), so the type assertion is gone (`M-IFACE`). Its children are read from the
//!   arena (`ctx.arena`).
//! - The candidates are new physical operators in `Arc`s, owned only by the returned
//!   `Vec` (`Attach2Task` changes them in place). Go's nil slice is an empty `Vec`.
//! - Go's candidates share the logical operator's expression slices and schema object
//!   (`Exprs: p.Exprs`, `proj.SetSchema(p.Schema())`); here the expression `Arc`s are
//!   shared and the schema is copied (spec §5, schema sharing).
//! - The push-down checks read the push-down context, which is a boundary until the
//!   planning context has a store client (D09.13): an `Err` is that boundary stub.
//! - `Offset + Count` wraps like Go's `uint64` addition.

use std::collections::HashSet;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_base::gostd::math;
use tidb_base::kv;
use tidb_base::mysql::{TypeEnum, TypeSet};
use tidb_expr_pushdown::infer_pushdown::can_exprs_push_down;
use tidb_expression::aggregation::{AggFuncDesc, AggFunctionMode, new_agg_func_desc};
use tidb_expression::ast_funcs as ast;
use tidb_expression::builtin_compare::get_cmp_function;
use tidb_expression::builtin_vec::extract_vector_helper;
use tidb_expression::util::{contain_virtual_column, projection_benefits_from_pushed_down};
use tidb_expression::{Column, Expr, ExprRef, Schema, new_schema};
use tidb_parser::types::ETString;

use crate::arena::{PlanArena, PlanId};
use crate::base::{LogicalKind, LogicalPlan, PhysicalPlan};
use crate::core::find_best_task::{
    get_prop_by_order_by_items, get_prop_by_order_by_items_contain_scalar_func,
};
use crate::core::logical_plan_builder::{has_mpp_join_hints, is_join_hint_supported_in_mpp_mode};
use crate::core::physical_plans::{
    AggMppRunMode, BasePhysicalAgg, BasePhysicalJoin, NominalSort, PhysicalHashAgg,
    PhysicalHashJoin, PhysicalLimit, PhysicalMergeJoin, PhysicalProjection, PhysicalSelection,
    PhysicalSort, PhysicalTopN, new_physical_hash_agg, new_physical_hash_join,
};
use crate::core::task::check_agg_can_push_cop;
use crate::hint::hint::{
    PreferBCJoin, PreferHashJoin, PreferLeftAsHJBuild, PreferLeftAsHJProbe, PreferLeftAsINLHJInner,
    PreferLeftAsINLJInner, PreferLeftAsINLMJInner, PreferMPP1PhaseAgg, PreferMPP2PhaseAgg,
    PreferMergeJoin, PreferNoHashJoin, PreferNoIndexHashJoin, PreferNoIndexJoin,
    PreferNoIndexMergeJoin, PreferNoMergeJoin, PreferRightAsHJBuild, PreferRightAsHJProbe,
    PreferRightAsINLHJInner, PreferRightAsINLJInner, PreferRightAsINLMJInner, PreferShuffleJoin,
    PreferStreamAgg, PreferTiFlash,
};
use crate::logicalop::logical_plans_misc::can_push_to_cop_impl;
use crate::logicalop::{
    DataSource, JoinType, LogicalAggregation, LogicalJoin, LogicalLimit, LogicalProjection,
    LogicalSelection, LogicalSort, LogicalTopN,
};
use crate::physicalop::PhysicalPlanRef;
use crate::planctx::PlanCtx;
use crate::property::{
    AnyType, BroadcastType, CopMultiReadTaskType, CopSingleReadTaskType, HashType,
    MPPPartitionColumn, MppTaskType, PartialOrderInfo, PhysicalProperty, RootTaskType, SortItem,
    StatsInfo, TaskType, new_physical_property, sort_items_from_cols,
};
use crate::util::ByItems;
use crate::util::misc::get_max_sort_prefix;

/// The logical operator's stats, which Go dereferences without a check (derived before the
/// physical optimization).
// glue: Go's nil pointer dereference
fn stats_of(p: &dyn LogicalPlan) -> &Arc<StatsInfo> {
    p.base()
        .plan
        .stats_info()
        .expect("runtime error: invalid memory address or nil pointer dereference")
}

/// `expression.Column` as an `Expression` argument (Go passes the `*Column` itself).
// glue: M-IFACE (a *expression.Column used as an expression.Expression)
fn col_expr(col: &Arc<Column>) -> ExprRef {
    Arc::new(Expr::Column(Column::clone(col)))
}

/// `a.EqualColumn(b)` of two `*expression.Column`.
// glue: M-IFACE (Column.EqualColumn takes an expression.Expression)
fn equal_column(a: &Column, b: &Column) -> bool {
    a.equal_column(&Expr::Column(b.clone()))
}

// go: findMaxPrefixLen L1
fn find_max_prefix_len(candidates: &[Vec<Arc<Column>>], keys: &[Arc<Column>]) -> usize {
    let mut max_len = 0;
    for candidate_keys in candidates {
        let mut matched_len = 0;
        for i in 0..keys.len() {
            if !(i < candidate_keys.len() && equal_column(&keys[i], &candidate_keys[i])) {
                break;
            }
            matched_len += 1;
        }
        if matched_len > max_len {
            max_len = matched_len;
        }
    }
    max_len
}

// go: moveEqualToOtherConditions L1
fn move_equal_to_other_conditions(p: &LogicalJoin, offsets: &[isize]) -> Vec<ExprRef> {
    // Construct used equal condition set based on the equal condition offsets.
    let mut used_eq_conds = HashSet::new();
    for &eq_cond_idx in offsets {
        used_eq_conds.insert(eq_cond_idx);
    }

    // Construct otherConds, which is composed of the original other conditions
    // and the remained unused equal conditions.
    let num_other_conds = p.other_conditions.len() + p.equal_conditions.len() - used_eq_conds.len();
    let mut other_conds = Vec::with_capacity(num_other_conds);
    other_conds.extend(p.other_conditions.iter().cloned());
    for (eq_cond_idx, eq_cond) in p.equal_conditions.iter().enumerate() {
        if !used_eq_conds.contains(&(eq_cond_idx as isize)) {
            other_conds.push(Arc::clone(eq_cond));
        }
    }

    other_conds
}

impl PhysicalMergeJoin {
    /// Only if the input required prop is the prefix fo join keys, we can pass through this
    /// property. Go's `(nil, false)` is `None`.
    // go: PhysicalMergeJoin.tryToGetChildReqProp L1
    fn try_to_get_child_req_prop(&self, prop: &PhysicalProperty) -> Option<Vec<PhysicalProperty>> {
        let (all, desc) = prop.all_same_order();
        let mut l_prop =
            new_physical_property(RootTaskType, &self.left_join_keys, desc, f64::MAX, false);
        let mut r_prop =
            new_physical_property(RootTaskType, &self.right_join_keys, desc, f64::MAX, false);
        l_prop.cte_producer_status = prop.cte_producer_status;
        r_prop.cte_producer_status = prop.cte_producer_status;
        if !prop.is_sort_item_empty() {
            // sort merge join fits the cases of massive ordered data, so desc scan is always expensive.
            if !all {
                return None;
            }
            if !prop.is_prefix(&l_prop) && !prop.is_prefix(&r_prop) {
                return None;
            }
            if prop.is_prefix(&r_prop) && self.join_type == JoinType::LeftOuterJoin {
                return None;
            }
            if prop.is_prefix(&l_prop) && self.join_type == JoinType::RightOuterJoin {
                return None;
            }
        }

        Some(vec![l_prop, r_prop])
    }
}

/// calcChildExpectedCnt computes the expected row count for a child of an
/// ordered join given the parent's ExpectedCnt. It accounts for
/// OptOrderingIdxSelRatio to model extra rows that may need to be scanned
/// before enough matching rows are produced.
// go: calcChildExpectedCnt L1 [M-CTX]
fn calc_child_expected_cnt(
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
    child_row_count: f64,
    estimated_row_count: f64,
) -> f64 {
    let has_order = !prop.is_sort_item_empty();
    let mut order_ratio = 0.0;
    if has_order {
        order_ratio = ctx.vars.opt_ordering_idx_sel_ratio;
    }
    if (prop.expected_cnt < estimated_row_count)
        || (has_order
            && order_ratio > 0.0
            && child_row_count > estimated_row_count
            && prop.expected_cnt < child_row_count
            && estimated_row_count > 0.0)
    {
        let mut rows_to_meet_first = 0.0;
        if has_order && order_ratio > 0.0 {
            rows_to_meet_first =
                math::max(0.0, (child_row_count - estimated_row_count) * order_ratio);
        }
        let exp_cnt_scale = prop.expected_cnt / estimated_row_count;
        return (child_row_count * exp_cnt_scale) + rows_to_meet_first;
    }
    f64::MAX
}

// go: checkJoinKeyCollation L1
fn check_join_key_collation(left_keys: &[Arc<Column>], right_keys: &[Arc<Column>]) -> bool {
    // if a left key and its corresponding right key have different collation, don't use MergeJoin since
    // the their children may sort their records in different ways
    for i in 0..left_keys.len() {
        let lt = &left_keys[i].ret_type;
        let rt = &right_keys[i].ret_type;
        if (lt.eval_type() == ETString && rt.eval_type() == ETString)
            && (left_keys[i].ret_type.get_charset() != right_keys[i].ret_type.get_charset()
                || left_keys[i].ret_type.get_collate() != right_keys[i].ret_type.get_collate())
        {
            return false;
        }
    }
    true
}

/// GetMergeJoin convert the logical join to physical merge join based on the physical property.
// go: GetMergeJoin L1 [M-CTX]
pub fn get_merge_join(
    p: &LogicalJoin,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
    schema: &Schema,
    stats_info: &Arc<StatsInfo>,
    left_stats_info: &Arc<StatsInfo>,
    right_stats_info: &Arc<StatsInfo>,
) -> Vec<PhysicalPlanRef> {
    let mut joins: Vec<PhysicalPlanRef> = Vec::with_capacity(p.left_properties.len() + 1);
    // The LeftProperties caches all the possible properties that are provided by its children.
    let (left_join_keys, right_join_keys, is_null_eq, has_null_eq) = p.get_join_keys();

    // EnumType/SetType Unsupported: merge join conflicts with index order.
    // ref: `pingcap/tidb#24473`, `pingcap/tidb#25669`
    for left_key in &left_join_keys {
        if left_key.ret_type.get_type() == TypeEnum || left_key.ret_type.get_type() == TypeSet {
            return Vec::new();
        }
    }
    for right_key in &right_join_keys {
        if right_key.ret_type.get_type() == TypeEnum || right_key.ret_type.get_type() == TypeSet {
            return Vec::new();
        }
    }

    // TODO: support null equal join keys for merge join
    if has_null_eq {
        return Vec::new();
    }
    for lhs_child_property in &p.left_properties {
        let mut offsets = get_max_sort_prefix(lhs_child_property, &left_join_keys);
        // If not all equal conditions hit properties. We ban merge join heuristically. Because in this case, merge join
        // may get a very low performance. In executor, executes join results before other conditions filter it.
        // And skip the cartesian join case, unless we force to use merge join.
        if offsets.len() < left_join_keys.len() || left_join_keys.is_empty() {
            continue;
        }

        let mut left_keys = lhs_child_property[..offsets.len()].to_vec();
        let mut right_keys = new_schema(right_join_keys.clone()).columns_by_indices(&offsets);
        let mut new_is_null_eq = Vec::with_capacity(offsets.len());
        for &offset in &offsets {
            new_is_null_eq.push(is_null_eq[offset as usize]);
        }

        let prefix_len = find_max_prefix_len(&p.right_properties, &right_keys);
        // right side should also be full match.
        if prefix_len < offsets.len() || prefix_len == 0 {
            continue;
        }

        left_keys.truncate(prefix_len);
        right_keys.truncate(prefix_len);
        new_is_null_eq.truncate(prefix_len);
        if !check_join_key_collation(&left_keys, &right_keys) {
            continue;
        }
        offsets.truncate(prefix_len);
        let base_join = BasePhysicalJoin {
            join_type: p.join_type,
            left_conditions: p.left_conditions.clone(),
            right_conditions: p.right_conditions.clone(),
            default_values: p.default_values.clone(),
            left_join_keys: left_keys,
            right_join_keys: right_keys,
            is_null_eq: new_is_null_eq,
            ..Default::default()
        };
        let mut merge_join = PhysicalMergeJoin {
            base_join,
            ..Default::default()
        }
        .init(
            ctx,
            Some(stats_info.scale_by_expect_cnt(prop.expected_cnt)),
            p.query_block_offset(),
        );
        merge_join.set_schema(schema.clone_schema());
        merge_join.other_conditions = move_equal_to_other_conditions(p, &offsets);
        merge_join.init_compare_funcs(ctx);
        if let Some(mut req_props) = merge_join.try_to_get_child_req_prop(prop) {
            // Adjust expected count for children nodes.
            if prop.expected_cnt < stats_info.row_count {
                req_props[0].expected_cnt = calc_child_expected_cnt(
                    ctx,
                    prop,
                    left_stats_info.row_count,
                    stats_info.row_count,
                );
                req_props[1].expected_cnt = calc_child_expected_cnt(
                    ctx,
                    prop,
                    right_stats_info.row_count,
                    stats_info.row_count,
                );
            }
            merge_join
                .base_physical_mut()
                .set_children_req_props(req_props.into_iter().map(|r| Some(Arc::new(r))).collect());
            let (_, desc) = prop.all_same_order();
            merge_join.desc = desc;
            joins.push(Arc::new(merge_join));
        }
    }

    if p.prefer_join_type & PreferNoMergeJoin > 0 {
        if p.prefer_join_type & PreferMergeJoin == 0 {
            return Vec::new();
        }
        ctx.vars.stmt_ctx().set_hint_warning(
            "Some MERGE_JOIN and NO_MERGE_JOIN hints conflict, NO_MERGE_JOIN is ignored",
        );
    }

    // If TiDB_SMJ hint is existed, it should consider enforce merge join,
    // because we can't trust lhsChildProperty completely.
    if (p.prefer_join_type & PreferMergeJoin) > 0 || should_skip_hash_join(p, ctx) {
        // if hash join is not allowed, generate as many other types of join as possible to avoid 'cant-find-plan' error.
        joins.extend(get_enforced_merge_join(p, ctx, prop, schema, stats_info));
    }

    joins
}

/// Change JoinKeys order, by offsets array
/// offsets array is generate by prop check
// go: getNewJoinKeysByOffsets L1
fn get_new_join_keys_by_offsets(
    old_join_keys: &[Arc<Column>],
    offsets: &[usize],
) -> Vec<Arc<Column>> {
    let mut new_keys = Vec::with_capacity(old_join_keys.len());
    for &offset in offsets {
        new_keys.push(Arc::clone(&old_join_keys[offset]));
    }
    for (pos, key) in old_join_keys.iter().enumerate() {
        let mut is_exist = false;
        for &p in offsets {
            if p == pos {
                is_exist = true;
                break;
            }
        }
        if !is_exist {
            new_keys.push(Arc::clone(key));
        }
    }
    new_keys
}

// go: getNewNullEQByOffsets L1
fn get_new_null_eq_by_offsets(old_null_eq: &[bool], offsets: &[usize]) -> Vec<bool> {
    let mut new_null_eq = Vec::with_capacity(old_null_eq.len());
    for &offset in offsets {
        new_null_eq.push(old_null_eq[offset]);
    }
    for (pos, &key) in old_null_eq.iter().enumerate() {
        let mut is_exist = false;
        for &p in offsets {
            if p == pos {
                is_exist = true;
                break;
            }
        }
        if !is_exist {
            new_null_eq.push(key);
        }
    }
    new_null_eq
}

// go: getEnforcedMergeJoin L1 [M-CTX]
fn get_enforced_merge_join(
    p: &LogicalJoin,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
    schema: &Schema,
    stats_info: &Arc<StatsInfo>,
) -> Vec<PhysicalPlanRef> {
    // Check whether SMJ can satisfy the required property
    let (left_join_keys, right_join_keys, is_null_eq, has_null_eq) = p.get_join_keys();
    // TODO: support null equal join keys for merge join
    if has_null_eq {
        return Vec::new();
    }
    let mut offsets: Vec<usize> = Vec::with_capacity(left_join_keys.len());
    let (all, desc) = prop.all_same_order();
    if !all {
        return Vec::new();
    }
    for item in &prop.sort_items {
        let (mut is_exist, mut has_left_col_in_prop, mut has_right_col_in_prop) =
            (false, false, false);
        for join_key_pos in 0..left_join_keys.len() {
            let mut key: Option<&Arc<Column>> = None;
            if item
                .col
                .equal(&Expr::Column(Column::clone(&left_join_keys[join_key_pos])))
            {
                key = Some(&left_join_keys[join_key_pos]);
                has_left_col_in_prop = true;
            }
            if item
                .col
                .equal(&Expr::Column(Column::clone(&right_join_keys[join_key_pos])))
            {
                key = Some(&right_join_keys[join_key_pos]);
                has_right_col_in_prop = true;
            }
            if key.is_none() {
                continue;
            }
            for &offset in &offsets {
                if offset == join_key_pos {
                    is_exist = true;
                    break;
                }
            }
            if !is_exist {
                offsets.push(join_key_pos);
            }
            is_exist = true;
            break;
        }
        if !is_exist {
            return Vec::new();
        }
        // If the output wants the order of the inner side. We should reject it since we might add null-extend rows of that side.
        if p.join_type == JoinType::LeftOuterJoin && has_right_col_in_prop {
            return Vec::new();
        }
        if p.join_type == JoinType::RightOuterJoin && has_left_col_in_prop {
            return Vec::new();
        }
    }
    // Generate the enforced sort merge join
    let mut left_keys = get_new_join_keys_by_offsets(&left_join_keys, &offsets);
    let mut right_keys = get_new_join_keys_by_offsets(&right_join_keys, &offsets);
    let mut new_null_eq = get_new_null_eq_by_offsets(&is_null_eq, &offsets);
    let mut other_conditions =
        Vec::with_capacity(p.other_conditions.len() + p.equal_conditions.len());
    other_conditions.extend(p.other_conditions.iter().cloned());
    if !check_join_key_collation(&left_keys, &right_keys) {
        // if the join keys' collation are conflicted, we use the empty join key
        // and move EqualConditions to OtherConditions.
        left_keys = Vec::new();
        right_keys = Vec::new();
        new_null_eq = Vec::new();
        // expression.ScalarFuncs2Exprs: the equal conditions are already expressions here.
        other_conditions.extend(p.equal_conditions.iter().cloned());
    }
    let l_prop = new_physical_property(RootTaskType, &left_keys, desc, f64::MAX, true);
    let r_prop = new_physical_property(RootTaskType, &right_keys, desc, f64::MAX, true);
    let base_join = BasePhysicalJoin {
        join_type: p.join_type,
        left_conditions: p.left_conditions.clone(),
        right_conditions: p.right_conditions.clone(),
        default_values: p.default_values.clone(),
        left_join_keys: left_keys,
        right_join_keys: right_keys,
        is_null_eq: new_null_eq,
        other_conditions,
        ..Default::default()
    };
    let mut enforced_physical_merge_join = PhysicalMergeJoin {
        base_join,
        desc,
        ..Default::default()
    }
    .init(
        ctx,
        Some(stats_info.scale_by_expect_cnt(prop.expected_cnt)),
        p.query_block_offset(),
    );
    enforced_physical_merge_join.set_schema(schema.clone_schema());
    enforced_physical_merge_join
        .base_physical_mut()
        .set_children_req_props(vec![Some(Arc::new(l_prop)), Some(Arc::new(r_prop))]);
    enforced_physical_merge_join.init_compare_funcs(ctx);
    vec![Arc::new(enforced_physical_merge_join)]
}

impl PhysicalMergeJoin {
    // go: PhysicalMergeJoin.initCompareFuncs L1 [M-CTX]
    fn init_compare_funcs(&mut self, ctx: &PlanCtx<'_>) {
        self.compare_funcs = Vec::with_capacity(self.left_join_keys.len());
        for i in 0..self.left_join_keys.len() {
            let f = get_cmp_function(
                &*ctx.expr_ctx,
                &col_expr(&self.left_join_keys[i]),
                &col_expr(&self.right_join_keys[i]),
            );
            self.compare_funcs.push(f);
        }
    }
}

// go: shouldSkipHashJoin L1 [M-CTX]
fn should_skip_hash_join(p: &LogicalJoin, ctx: &PlanCtx<'_>) -> bool {
    (p.prefer_join_type & PreferNoHashJoin) > 0 || ctx.vars.disable_hash_join
}

/// `getHashJoins`: the hash join candidates and whether a hint forces them. Go's nil `joins`
/// is an empty `Vec`.
// go: getHashJoins L1 [M-CTX]
fn get_hash_joins(
    p: &LogicalJoin,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> (Vec<PhysicalPlanRef>, bool) {
    if !prop.is_sort_item_empty() {
        // hash join doesn't promise any orders
        return (Vec::new(), false);
    }

    let mut force_left_to_build = ((p.prefer_join_type & PreferLeftAsHJBuild) > 0)
        || ((p.prefer_join_type & PreferRightAsHJProbe) > 0);
    let mut force_right_to_build = ((p.prefer_join_type & PreferRightAsHJBuild) > 0)
        || ((p.prefer_join_type & PreferLeftAsHJProbe) > 0);
    if force_left_to_build && force_right_to_build {
        ctx.vars.stmt_ctx().set_hint_warning(
            "Some HASH_JOIN_BUILD and HASH_JOIN_PROBE hints are conflicts, please check the hints",
        );
        force_left_to_build = false;
        force_right_to_build = false;
    }

    let mut joins: Vec<PhysicalPlanRef> = Vec::with_capacity(2);
    match p.join_type {
        JoinType::SemiJoin
        | JoinType::AntiSemiJoin
        | JoinType::LeftOuterSemiJoin
        | JoinType::AntiLeftOuterSemiJoin => {
            joins.push(Arc::new(get_hash_join(p, ctx, prop, 1, false)));
            if force_left_to_build || force_right_to_build {
                // Do not support specifying the build and probe side for semi join.
                ctx.vars.stmt_ctx().set_hint_warning(&format!(
                    "We can't use the HASH_JOIN_BUILD or HASH_JOIN_PROBE hint for {}, please check the hint",
                    p.join_type.string()
                ));
                force_left_to_build = false;
                force_right_to_build = false;
            }
        }
        JoinType::LeftOuterJoin => {
            if !force_left_to_build {
                joins.push(Arc::new(get_hash_join(p, ctx, prop, 1, false)));
            }
            if !force_right_to_build {
                joins.push(Arc::new(get_hash_join(p, ctx, prop, 1, true)));
            }
        }
        JoinType::RightOuterJoin => {
            if !force_left_to_build {
                joins.push(Arc::new(get_hash_join(p, ctx, prop, 0, true)));
            }
            if !force_right_to_build {
                joins.push(Arc::new(get_hash_join(p, ctx, prop, 0, false)));
            }
        }
        JoinType::InnerJoin => {
            if force_left_to_build {
                joins.push(Arc::new(get_hash_join(p, ctx, prop, 0, false)));
            } else if force_right_to_build {
                joins.push(Arc::new(get_hash_join(p, ctx, prop, 1, false)));
            } else {
                joins.push(Arc::new(get_hash_join(p, ctx, prop, 1, false)));
                joins.push(Arc::new(get_hash_join(p, ctx, prop, 0, false)));
            }
        }
    }

    let forced =
        (p.prefer_join_type & PreferHashJoin > 0) || force_left_to_build || force_right_to_build;
    let should_skip_hash_join = should_skip_hash_join(p, ctx);
    if !forced && should_skip_hash_join {
        return (Vec::new(), false);
    } else if forced && should_skip_hash_join {
        ctx.vars.stmt_ctx().set_hint_warning(
            "A conflict between the HASH_JOIN hint and the NO_HASH_JOIN hint, or the tidb_opt_enable_hash_join system variable, the HASH_JOIN hint will take precedence.",
        );
    }
    (joins, forced)
}

// go: getHashJoin L1 [M-CTX]
fn get_hash_join(
    p: &LogicalJoin,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
    inner_idx: usize,
    use_outer_to_build: bool,
) -> PhysicalHashJoin {
    let child_prop = || PhysicalProperty {
        expected_cnt: f64::MAX,
        cte_producer_status: prop.cte_producer_status,
        ..Default::default()
    };
    let mut ch_req_props = vec![child_prop(), child_prop()];
    let stats = stats_of(p);
    if prop.expected_cnt < stats.row_count {
        let exp_cnt_scale = prop.expected_cnt / stats.row_count;
        let outer = ctx.arena.get(p.children()[1 - inner_idx]);
        ch_req_props[1 - inner_idx].expected_cnt = stats_of(outer).row_count * exp_cnt_scale;
    }
    let mut hash_join = new_physical_hash_join(
        ctx,
        p,
        inner_idx as isize,
        use_outer_to_build,
        Some(stats.scale_by_expect_cnt(prop.expected_cnt)),
        ch_req_props
            .into_iter()
            .map(|r| Some(Arc::new(r)))
            .collect(),
    );
    hash_join.set_schema(p.schema(&ctx.arena).clone_schema());
    hash_join
}

// go: hasForceIndexJoinFamilyHint L1
fn has_force_index_join_family_hint(p: &LogicalJoin) -> bool {
    p.prefer_any(&[
        PreferRightAsINLJInner,
        PreferRightAsINLHJInner,
        PreferRightAsINLMJInner,
        PreferLeftAsINLJInner,
        PreferLeftAsINLHJInner,
        PreferLeftAsINLMJInner,
    ])
}

/// `tryToGetIndexJoin` returns all available index join plans, and the second returned value
/// indicates whether this plan is enforced by hints. Index join planning (the index join,
/// index hash join and index merge join candidates, `index_join_path.go`) is not ported
/// yet: where the candidates can be proved empty without it
/// ([`index_join_candidates_provably_empty`]) Go's answer is `(nil, false)` and is returned;
/// anywhere else this is the boundary.
// glue: stub of tryToGetIndexJoin, blocked-by:D10.3 (index join planning: the index join, index hash join and index merge join candidates, when they cannot be proved empty)
fn try_to_get_index_join(
    p: &LogicalJoin,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
    enable_ratio_prune: bool,
) -> Result<(Vec<PhysicalPlanRef>, bool), Error> {
    // Pruning by the scan ratio only removes candidates (getIndexJoinByOuterIdx).
    let _ = enable_ratio_prune;
    if index_join_candidates_provably_empty(p, ctx, prop) {
        return Ok((Vec::new(), false));
    }
    Err(blocked(
        "D10.3",
        "tryToGetIndexJoin (index join planning: the inner side may use an index or the handle)",
    ))
}

/// Whether Go's `tryToGetIndexJoin(p, prop, ...)` provably returns `(nil, false)` without a
/// warning, read off its code (VSJ-03 spec §4.4):
///
/// 1. No index join hint (`INL_JOIN` / `INL_HASH_JOIN` / `INL_MERGE_JOIN` and their `NO_`
///    forms): those warn even without a candidate (`tryToGetIndexJoin`,
///    `handleForceIndexJoinHints`).
/// 2. For each side the join type lets be the outer side (the switch of
///    `tryToGetIndexJoin`), `getIndexJoinByOuterIdx` returns nil, because
///    - the required order is not all from the outer child or not all one direction, or
///    - `extractIndexJoinInnerChildPattern` finds no DataSource (the inner child is not a
///      chain of Projection / Selection / Aggregation over a DataSource; those three need
///      `tidb_enable_inl_join_inner_multi_pattern`), or the DataSource prefers TiFlash, or
///    - neither inner builder can find a path: the int handle is not an inner join key
///      (`buildIndexJoinInner2TableScan`: `pkMatched`), and no common handle path or index
///      path has a column among the inner join keys (`indexJoinPathBuild`: `matchedKeyCnt
///      <= 0` with join keys; a path without columns gives nothing). Without join keys any
///      common handle or index path with columns may give a candidate (`notKeyEqAndIn`
///      from the pushed conditions), so it is not proved empty.
///
/// Anything else (the pruning by the scan ratio, the range checks of a matching path) is
/// left to the real port: the answer is then "not proved" and the caller stops at the
/// boundary.
// glue: the index join cases this work item proves empty before tryToGetIndexJoin is ported (VSJ-03 spec §4.4)
fn index_join_candidates_provably_empty(
    p: &LogicalJoin,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> bool {
    if p.prefer_any(&[
        PreferLeftAsINLJInner,
        PreferRightAsINLJInner,
        PreferLeftAsINLHJInner,
        PreferRightAsINLHJInner,
        PreferLeftAsINLMJInner,
        PreferRightAsINLMJInner,
        PreferNoIndexJoin,
        PreferNoIndexHashJoin,
        PreferNoIndexMergeJoin,
    ]) {
        return false;
    }
    let (support_left_outer, support_right_outer) = match p.join_type {
        JoinType::SemiJoin
        | JoinType::AntiSemiJoin
        | JoinType::LeftOuterSemiJoin
        | JoinType::AntiLeftOuterSemiJoin
        | JoinType::LeftOuterJoin => (true, false),
        JoinType::RightOuterJoin => (false, true),
        JoinType::InnerJoin => (true, true),
    };
    (!support_left_outer || index_join_side_provably_empty(p, ctx, prop, 0))
        && (!support_right_outer || index_join_side_provably_empty(p, ctx, prop, 1))
}

/// One outer side of [`index_join_candidates_provably_empty`]: Go's
/// `getIndexJoinByOuterIdx(p, prop, outerIdx, ...)` returns nil.
// glue: the index join cases this work item proves empty before tryToGetIndexJoin is ported (VSJ-03 spec §4.4)
fn index_join_side_provably_empty(
    p: &LogicalJoin,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
    outer_idx: usize,
) -> bool {
    let outer_child = ctx.arena.get(p.children()[outer_idx]);
    let (all, _) = prop.all_same_order();
    if !prop.all_cols_from_schema(outer_child.schema(&ctx.arena)) || !all {
        return true;
    }
    // extractIndexJoinInnerChildPattern
    let mut cur = Some(p.children()[1 - outer_idx]);
    let mut ds: Option<&DataSource> = None;
    while let Some(id) = cur {
        let child = ctx.arena.get(id);
        match child.kind() {
            LogicalKind::DataSource => {
                ds = ctx.arena.downcast_ref::<DataSource>(id);
                break;
            }
            LogicalKind::Projection | LogicalKind::Selection | LogicalKind::Aggregation => {
                if !ctx.vars.enable_inl_join_inner_multi_pattern {
                    return true;
                }
            }
            // Go's `default: return nil`. Listed one by one so that a new kind (e.g.
            // `LogicalUnionScan`, which Go's pattern walks through) fails to compile here
            // instead of being taken as "no index join".
            LogicalKind::Limit
            | LogicalKind::Sort
            | LogicalKind::TopN
            | LogicalKind::TableDual
            | LogicalKind::Window
            | LogicalKind::Join => return true,
        }
        cur = if child.children().len() == 1 {
            Some(child.children()[0])
        } else {
            None
        };
    }
    let Some(ds) = ds else {
        return true;
    };
    if ds.prefer_store_type & PreferTiFlash != 0 {
        return true;
    }
    let (left_keys, right_keys, _, _) = p.get_join_keys();
    let inner_join_keys = if outer_idx == 0 {
        right_keys
    } else {
        left_keys
    };
    let is_inner_key = |col: &Column| inner_join_keys.iter().any(|k| k.unique_id == col.unique_id);
    // buildIndexJoinInner2TableScan over an int handle.
    if !ds.table_info.is_common_handle
        && let Some(pk_col) = ds.get_pk_is_handle_col(ctx)
        && is_inner_key(&pk_col)
    {
        return false;
    }
    // getBestIndexJoinPathResult over the common handle path (buildIndexJoinInner2TableScan)
    // and the index paths (buildIndexJoinInner2IndexScan).
    for path in &ds.possible_access_paths {
        if path.is_table_path() && !path.is_common_handle_path {
            continue;
        }
        if path.idx_cols.is_empty() {
            continue;
        }
        if inner_join_keys.is_empty() || path.idx_cols.iter().any(|c| is_inner_key(c)) {
            return false;
        }
    }
    true
}

/// `exhaustPhysicalPlans4LogicalJoin`: the physical join candidates of a logical join for a
/// required property (the hash joins of both build sides, the merge joins and, through
/// [`try_to_get_index_join`], the index joins), with the hint and session variable filters.
/// The `MockOnlyEnableIndexHashJoin` failpoint (Go tests only) is not carried.
// go: exhaustPhysicalPlans4LogicalJoin L1 [M-IFACE, M-CTX]
pub fn exhaust_physical_plans4_logical_join(
    p: &mut LogicalJoin,
    ctx: &mut PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Result<(Vec<PhysicalPlanRef>, bool), Error> {
    if !is_join_hint_supported_in_mpp_mode(p.prefer_join_type) {
        if has_mpp_join_hints(p.prefer_join_type) {
            // If there are MPP hints but has some conflicts join method hints, all the join hints are invalid.
            ctx.vars.stmt_ctx().set_hint_warning("The MPP join hints are in conflict, and you can only specify join method hints that are currently supported by MPP mode now");
            p.prefer_join_type = 0;
        } else {
            // If there are no MPP hints but has some conflicts join method hints, the MPP mode will be blocked.
            ctx.vars.raise_warning_when_mpp_enforced("MPP mode may be blocked because you have used hint to specify a join algorithm which is not supported by mpp now.");
            if prop.is_flash_prop() {
                return Ok((Vec::new(), false));
            }
        }
    }
    if prop.mpp_partition_tp == BroadcastType {
        return Ok((Vec::new(), false));
    }
    let mut joins: Vec<PhysicalPlanRef> = Vec::with_capacity(8);
    let can_push_to_ti_flash = p.can_push_to_cop(ctx, kv::TiFlash);
    if ctx.vars.is_mpp_allowed() && can_push_to_ti_flash {
        // The shuffle / broadcast hints and preferMppBCJ choose among tryToGetMppHashJoin's
        // candidates (MPP joins, `DEF.MPP`).
        // glue: blocked-by:DEF.MPP (tryToGetMppHashJoin: the MPP hash joins of a join TiFlash can run)
        return Err(blocked(
            "DEF.MPP",
            "tryToGetMppHashJoin (the MPP hash join candidates)",
        ));
    } else {
        let mut has_mpp_hints = false;
        let mut err_msg = "";
        if (p.prefer_join_type & PreferShuffleJoin) > 0 {
            err_msg =
                "The join can not push down to the MPP side, the shuffle_join() hint is invalid";
            has_mpp_hints = true;
        }
        if (p.prefer_join_type & PreferBCJoin) > 0 {
            err_msg =
                "The join can not push down to the MPP side, the broadcast_join() hint is invalid";
            has_mpp_hints = true;
        }
        if has_mpp_hints {
            ctx.vars.stmt_ctx().set_hint_warning(err_msg);
        }
    }
    if prop.is_flash_prop() {
        return Ok((joins, true));
    }

    let (hash_joins, forced) = get_hash_joins(p, ctx, prop);
    if forced && !hash_joins.is_empty() {
        return Ok((hash_joins, true));
    }

    if !p.is_naaj() {
        // naaj refuse merge join and index join.
        let stats = Arc::clone(stats_of(p));
        let left_stats = Arc::clone(stats_of(ctx.arena.get(p.children()[0])));
        let right_stats = Arc::clone(stats_of(ctx.arena.get(p.children()[1])));
        let schema = p.schema(&ctx.arena).clone_schema();
        let merge_joins = get_merge_join(p, ctx, prop, &schema, &stats, &left_stats, &right_stats);
        if (p.prefer_join_type & PreferMergeJoin) > 0 && !merge_joins.is_empty() {
            return Ok((merge_joins, true));
        }
        joins.extend(merge_joins);

        let enable_ratio_prune = !hash_joins.is_empty() && !has_force_index_join_family_hint(p);
        let (index_joins, forced) = try_to_get_index_join(p, ctx, prop, enable_ratio_prune)?;
        if forced {
            return Ok((index_joins, true));
        }
        joins.extend(index_joins);
    }

    joins.extend(hash_joins);

    if p.prefer_join_type > 0 {
        // If we reach here, it means we have a hint that doesn't work.
        // It might be affected by the required property, so we enforce
        // this property and try the hint again.
        return Ok((joins, false));
    }
    Ok((joins, true))
}

/// `exhaustPhysicalPlans4LogicalProjection`.
// go: exhaustPhysicalPlans4LogicalProjection L1 [M-IFACE, M-CTX]
pub fn exhaust_physical_plans4_logical_projection(
    p: &mut LogicalProjection,
    ctx: &mut PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Result<(Vec<PhysicalPlanRef>, bool), Error> {
    let ctx = &*ctx;
    let Some(new_prop) = p.try_to_get_child_prop(ctx, prop) else {
        return Ok((Vec::new(), true));
    };
    let new_prop_task_tp = new_prop.task_tp;
    let mut new_props = vec![new_prop];
    // generate a mpp task candidate if mpp mode is allowed
    // (Go builds the push-down context here; it is built where it is first read, see the
    // module doc.)
    if new_prop_task_tp != MppTaskType
        && ctx.vars.is_mpp_allowed()
        && p.can_push_to_cop(ctx, kv::TiFlash)
        && can_exprs_push_down(&ctx.push_down_ctx()?, &p.exprs, kv::TiFlash)
    {
        let mut mpp_prop = new_props[0].clone_essential_fields();
        mpp_prop.task_tp = MppTaskType;
        new_props.push(mpp_prop);
    }
    if new_prop_task_tp != CopSingleReadTaskType
        && ctx.vars.allow_projection_push_down
        && p.can_push_to_cop(ctx, kv::TiKV)
        && can_exprs_push_down(&ctx.push_down_ctx()?, &p.exprs, kv::TiKV)
        && !contain_virtual_column(&p.exprs)
        && projection_benefits_from_pushed_down(
            &p.exprs,
            ctx.arena.get(p.children()[0]).schema(&ctx.arena).len(),
        )
    {
        let mut cop_prop = new_props[0].clone_essential_fields();
        cop_prop.task_tp = CopSingleReadTaskType;
        new_props.push(cop_prop);
    }

    let mut ret: Vec<PhysicalPlanRef> = Vec::with_capacity(new_props.len());
    for new_prop in new_props {
        let mut proj = PhysicalProjection {
            exprs: p.exprs.clone(),
            calculate_no_delay: p.calculate_no_delay,
            ..Default::default()
        }
        .init(
            ctx,
            Some(stats_of(p).scale_by_expect_cnt(prop.expected_cnt)),
            p.query_block_offset(),
            vec![Some(Arc::new(new_prop))],
        );
        proj.set_schema(p.schema(&ctx.arena).clone_schema());
        ret.push(Arc::new(proj));
    }
    Ok((ret, true))
}

/// `pushLimitOrTopNForcibly`: whether the Limit / TopN must be pushed to TiKV (the
/// `LIMIT_TO_COP` hint, or a small enough limit). An inapplicable hint is reset with a
/// warning.
// go: pushLimitOrTopNForcibly L1 [M-IFACE, M-CTX]
fn push_limit_or_top_n_forcibly(
    p: &mut dyn LogicalPlan,
    ctx: &PlanCtx<'_>,
    is_physical_limit: bool,
) -> bool {
    let meet_threshold;
    let prefer_push_down;
    match p.kind() {
        LogicalKind::TopN => {
            let lp = p
                .as_any()
                .downcast_ref::<LogicalTopN>()
                .expect("LogicalTopN");
            prefer_push_down = lp.prefer_limit_to_cop;
            if is_physical_limit {
                // For query using orderby + limit, the physicalop can be PhysicalLimit
                // when its corresponding logicalop is LogicalTopn.
                // And for PhysicalLimit, it's always better to let it pushdown to tikv.
                meet_threshold = true;
            } else {
                meet_threshold =
                    lp.count.wrapping_add(lp.offset) <= ctx.vars.limit_push_down_threshold as u64;
            }
        }
        LogicalKind::Limit => {
            let lp = p
                .as_any()
                .downcast_ref::<LogicalLimit>()
                .expect("LogicalLimit");
            prefer_push_down = lp.prefer_limit_to_cop;
            // Always push Limit down in this case since it has no side effect
            meet_threshold = true;
        }
        _ => return false,
    }

    if prefer_push_down || meet_threshold {
        if p.can_push_to_cop(ctx, kv::TiKV) {
            return true;
        }
        if prefer_push_down {
            ctx.vars
                .stmt_ctx()
                .set_hint_warning("Optimizer Hint LIMIT_TO_COP is inapplicable");
            // *preferPushDown = false
            match p.kind() {
                LogicalKind::TopN => {
                    p.as_any_mut()
                        .downcast_mut::<LogicalTopN>()
                        .expect("LogicalTopN")
                        .prefer_limit_to_cop = false;
                }
                _ => {
                    p.as_any_mut()
                        .downcast_mut::<LogicalLimit>()
                        .expect("LogicalLimit")
                        .prefer_limit_to_cop = false;
                }
            }
        }
    }

    false
}

/// The `PhysicalTopN` candidate of `lt` for the required child property `result_prop`.
// glue: the struct literal and Init repeated by getPhysTopN / getPhysTopNWithPartialOrderProperty
fn new_phys_top_n(
    lt: &LogicalTopN,
    ctx: &PlanCtx<'_>,
    result_prop: PhysicalProperty,
) -> PhysicalPlanRef {
    Arc::new(
        PhysicalTopN {
            by_items: lt.by_items.clone(),
            partition_by: lt.partition_by.clone(),
            count: lt.count,
            offset: lt.offset,
            ..Default::default()
        }
        .init(
            ctx,
            Some(Arc::clone(stats_of(lt))),
            lt.query_block_offset(),
            vec![Some(Arc::new(result_prop))],
        ),
    )
}

/// `getPhysTopN`.
// go: getPhysTopN L1 [M-IFACE, M-CTX]
fn get_phys_top_n(
    lt: &mut LogicalTopN,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Vec<PhysicalPlanRef> {
    let mut all_task_types: Vec<TaskType> = vec![CopSingleReadTaskType, CopMultiReadTaskType];
    if !push_limit_or_top_n_forcibly(lt, ctx, false) {
        all_task_types.push(RootTaskType);
    }
    let mpp_allowed = ctx.vars.is_mpp_allowed();
    if mpp_allowed {
        all_task_types.push(MppTaskType);
    }
    let mut ret: Vec<PhysicalPlanRef> = Vec::with_capacity(all_task_types.len() + 1);

    // The AdvisorySortItems optimization may not fully succeed (e.g. the global filter blocks the LIMIT pushdown),
    // in this case, it may generate a plan with unnecessary `keep order: true`. So we add this plan as an extra
    // candidate instead of replacing the original plan.
    let mut advisory_sort_items: Vec<SortItem> = Vec::new();
    let child_is_data_source = ctx.arena.get(lt.children()[0]).kind() == LogicalKind::DataSource;
    if child_is_data_source && !lt.by_items.is_empty() {
        advisory_sort_items = Vec::with_capacity(lt.by_items.len());
        for by_item in &lt.by_items {
            let Expr::Column(col) = &*by_item.expr else {
                advisory_sort_items = Vec::new();
                break;
            };
            advisory_sort_items.push(SortItem {
                col: Arc::new(col.clone()),
                desc: by_item.desc,
            });
        }
    }

    if can_use_partial_order4_top_n(lt, ctx) {
        ret.extend(get_phys_top_n_with_partial_order_property(lt, ctx, prop));
    }
    for tp in all_task_types {
        let result_prop = PhysicalProperty {
            task_tp: tp,
            expected_cnt: f64::MAX,
            cte_producer_status: prop.cte_producer_status,
            ..Default::default()
        };
        let advisory_prop = (tp == CopMultiReadTaskType && !advisory_sort_items.is_empty())
            .then(|| result_prop.clone_essential_fields());
        ret.push(new_phys_top_n(lt, ctx, result_prop));

        // The AdvisorySortItems optimization may not fully succeed, for
        // example when the global filter blocks LIMIT pushdown. In that case,
        // it may generate a plan with unnecessary keep order, so add this plan
        // as an extra candidate instead of replacing the original plan.
        if let Some(mut result_prop) = advisory_prop {
            result_prop.advisory_sort_items = advisory_sort_items.clone();
            ret.push(new_phys_top_n(lt, ctx, result_prop));
        }
    }
    // If we can generate MPP task and there's vector distance function in the order by column.
    // We will try to generate a property for possible vector indexes.
    if mpp_allowed {
        if lt.by_items.len() != 1 {
            return ret;
        }
        let Some(vs) = extract_vector_helper(&lt.by_items[0].expr) else {
            return ret;
        };
        // Currently vector index only accept ascending order.
        if lt.by_items[0].desc {
            return ret;
        }
        // Currently, we only deal with the case the TopN is directly above a DataSource.
        let child = ctx.arena.get(lt.children()[0]);
        let Some(ds) = child.as_any().downcast_ref::<DataSource>() else {
            return ret;
        };
        // Reject any filters.
        if !ds.pushed_down_conds.is_empty() {
            return ret;
        }
        let mut result_prop = PhysicalProperty {
            task_tp: MppTaskType,
            expected_cnt: f64::MAX,
            cte_producer_status: prop.cte_producer_status,
            ..Default::default()
        };
        result_prop.vector_prop.vector_helper = Some(Arc::new(vs));
        result_prop.vector_prop.top_k = lt.count.wrapping_add(lt.offset) as u32;
        ret.push(new_phys_top_n(lt, ctx, result_prop));
    }
    ret
}

/// canUsePartialOrder4TopN checks if the TopN's child tree satisfies the supported partial-order pattern.
// go: canUsePartialOrder4TopN L1 [M-CTX]
fn can_use_partial_order4_top_n(lt: &LogicalTopN, ctx: &PlanCtx<'_>) -> bool {
    if !ctx.vars.is_partial_ordered_index_for_top_n_enabled() {
        return false;
    }
    if lt.by_items.is_empty() {
        return false;
    }
    check_partial_order_pattern(&ctx.arena, lt.children()[0])
}

/// `checkPartialOrderPattern`: DataSource, under only Selections and Projections.
// go: checkPartialOrderPattern L1 [M-IFACE, M-PLAN]
fn check_partial_order_pattern(arena: &PlanArena, plan: PlanId) -> bool {
    let p = arena.get(plan);
    match p.kind() {
        LogicalKind::DataSource => true,
        LogicalKind::Selection | LogicalKind::Projection => {
            p.children().len() == 1 && check_partial_order_pattern(arena, p.children()[0])
        }
        _ => false,
    }
}

/// `getPhysTopNWithPartialOrderProperty`.
// go: getPhysTopNWithPartialOrderProperty L1 [M-CTX]
fn get_phys_top_n_with_partial_order_property(
    lt: &LogicalTopN,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Vec<PhysicalPlanRef> {
    let mut sort_items = Vec::with_capacity(lt.by_items.len());
    for by_item in &lt.by_items {
        let Expr::Column(col) = &*by_item.expr else {
            return Vec::new();
        };
        sort_items.push(SortItem {
            col: Arc::new(col.clone()),
            desc: by_item.desc,
        });
    }
    let partial_order_prop = PhysicalProperty {
        task_tp: CopMultiReadTaskType,
        expected_cnt: f64::MAX,
        partial_order_info: Some(Arc::new(PartialOrderInfo { sort_items })),
        cte_producer_status: prop.cte_producer_status,
        ..Default::default()
    };
    vec![new_phys_top_n(lt, ctx, partial_order_prop)]
}

/// `getPhysLimits`: the Limit candidates of a TopN whose order the child provides.
// go: getPhysLimits L1 [M-CTX]
fn get_phys_limits(
    lt: &mut LogicalTopN,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Vec<PhysicalPlanRef> {
    let Some(p) = get_prop_by_order_by_items(&lt.by_items) else {
        return Vec::new();
    };

    let mut all_task_types: Vec<TaskType> = vec![CopSingleReadTaskType, CopMultiReadTaskType];
    if !push_limit_or_top_n_forcibly(lt, ctx, true) {
        all_task_types.push(RootTaskType);
    }
    let mut ret: Vec<PhysicalPlanRef> = Vec::with_capacity(all_task_types.len());
    for tp in all_task_types {
        let result_prop = PhysicalProperty {
            task_tp: tp,
            expected_cnt: lt.count.wrapping_add(lt.offset) as f64,
            sort_items: p.sort_items.clone(),
            cte_producer_status: prop.cte_producer_status,
            ..Default::default()
        };
        let mut limit = PhysicalLimit {
            count: lt.count,
            offset: lt.offset,
            partition_by: lt.get_partition_by().to_vec(),
            ..Default::default()
        }
        .init(
            ctx,
            Some(Arc::clone(stats_of(lt))),
            lt.query_block_offset(),
            vec![Some(Arc::new(result_prop))],
        );
        limit.set_schema(lt.schema(&ctx.arena).clone_schema());
        ret.push(Arc::new(limit));
    }
    ret
}

/// MatchItems checks if this prop's columns can match by items totally.
// go: MatchItems L1
pub fn match_items(p: &PhysicalProperty, items: &[ByItems]) -> bool {
    if items.len() < p.sort_items.len() {
        return false;
    }
    for (i, col) in p.sort_items.iter().enumerate() {
        let sort_item = &items[i];
        if sort_item.desc != col.desc || !col.col.equal_column(&sort_item.expr) {
            return false;
        }
    }
    true
}

/// `exhaustPhysicalPlans4LogicalSelection`.
// go: exhaustPhysicalPlans4LogicalSelection L1 [M-IFACE, M-CTX]
pub fn exhaust_physical_plans4_logical_selection(
    p: &mut LogicalSelection,
    ctx: &mut PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Result<(Vec<PhysicalPlanRef>, bool), Error> {
    let ctx = &*ctx;
    let mut new_props = Vec::with_capacity(2);
    let child_prop = prop.clone_essential_fields();
    new_props.push(child_prop);

    if prop.task_tp != MppTaskType
        && ctx.vars.is_mpp_allowed()
        && p.can_push_down(ctx, kv::TiFlash)?
    {
        let mut child_prop_mpp = prop.clone_essential_fields();
        child_prop_mpp.task_tp = MppTaskType;
        new_props.push(child_prop_mpp);
    }

    let mut ret: Vec<PhysicalPlanRef> = Vec::with_capacity(new_props.len());
    for new_prop in new_props {
        let sel = PhysicalSelection {
            conditions: p.conditions.clone(),
            ..Default::default()
        }
        .init(
            ctx,
            Some(stats_of(p).scale_by_expect_cnt(prop.expected_cnt)),
            p.query_block_offset(),
            vec![Some(Arc::new(new_prop))],
        );
        ret.push(Arc::new(sel));
    }
    Ok((ret, true))
}

/// `exhaustPhysicalPlans4LogicalLimit`.
// go: exhaustPhysicalPlans4LogicalLimit L1 [M-IFACE]
pub fn exhaust_physical_plans4_logical_limit(
    p: &mut LogicalLimit,
    ctx: &mut PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Result<(Vec<PhysicalPlanRef>, bool), Error> {
    get_limit_physical_plans(p, ctx, prop)
}

/// `getLimitPhysicalPlans`.
// go: getLimitPhysicalPlans L1 [M-CTX]
fn get_limit_physical_plans(
    p: &mut LogicalLimit,
    ctx: &mut PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Result<(Vec<PhysicalPlanRef>, bool), Error> {
    let ctx = &*ctx;
    if !prop.is_sort_item_empty() {
        return Ok((Vec::new(), true));
    }

    let mut all_task_types: Vec<TaskType> = vec![CopSingleReadTaskType, CopMultiReadTaskType];
    if !push_limit_or_top_n_forcibly(p, ctx, true) {
        all_task_types.push(RootTaskType);
    }
    if p.can_push_to_cop(ctx, kv::TiFlash) && ctx.vars.is_mpp_allowed() {
        all_task_types.push(MppTaskType);
    }
    let mut ret: Vec<PhysicalPlanRef> = Vec::with_capacity(all_task_types.len());
    for tp in all_task_types {
        let result_prop = PhysicalProperty {
            task_tp: tp,
            expected_cnt: p.count.wrapping_add(p.offset) as f64,
            cte_producer_status: prop.cte_producer_status,
            ..Default::default()
        };
        let mut limit = PhysicalLimit {
            offset: p.offset,
            count: p.count,
            partition_by: p.get_partition_by().to_vec(),
            ..Default::default()
        }
        .init(
            ctx,
            Some(Arc::clone(stats_of(p))),
            p.query_block_offset(),
            vec![Some(Arc::new(result_prop))],
        );
        limit.set_schema(p.schema(&ctx.arena).clone_schema());
        ret.push(Arc::new(limit));
    }
    Ok((ret, true))
}

/// `exhaustPhysicalPlans4LogicalTopN`.
// go: exhaustPhysicalPlans4LogicalTopN L1 [M-IFACE]
pub fn exhaust_physical_plans4_logical_top_n(
    lt: &mut LogicalTopN,
    ctx: &mut PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Result<(Vec<PhysicalPlanRef>, bool), Error> {
    let ctx = &*ctx;
    if match_items(prop, &lt.by_items) {
        let mut ret = get_phys_top_n(lt, ctx, prop);
        ret.extend(get_phys_limits(lt, ctx, prop));
        return Ok((ret, true));
    }
    Ok((Vec::new(), true))
}

/// `exhaustPhysicalPlans4LogicalSort`.
///
/// Go checks `CanPushToCopImpl(&ls.BaseLogicalPlan, ...)`; the embedded base is not an
/// operator of its own here, the sort is passed (the function reads only its children and
/// whether it is a TopN / Limit, which neither is).
// go: exhaustPhysicalPlans4LogicalSort L1 [M-IFACE, M-SELF]
pub fn exhaust_physical_plans4_logical_sort(
    ls: &mut LogicalSort,
    ctx: &mut PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Result<(Vec<PhysicalPlanRef>, bool), Error> {
    let ctx = &*ctx;
    if prop.task_tp == RootTaskType {
        if match_items(prop, &ls.by_items) {
            let mut ret: Vec<PhysicalPlanRef> = Vec::with_capacity(2);
            ret.push(get_physical_sort(ls, ctx, prop));
            if let Some(ns) = get_nominal_sort(ls, ctx, prop) {
                ret.push(ns);
            }
            return Ok((ret, true));
        }
    } else if prop.task_tp == MppTaskType
        && prop.reject_sort
        && can_push_to_cop_impl(ls, ctx, kv::TiFlash, true)
    {
        let ps = get_nominal_sort_simple(ls, ctx, prop);
        return Ok((vec![ps], true));
    }
    Ok((Vec::new(), true))
}

/// `getPhysicalSort`.
// go: getPhysicalSort L1 [M-CTX]
fn get_physical_sort(
    ls: &LogicalSort,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> PhysicalPlanRef {
    let ps = PhysicalSort {
        by_items: ls.by_items.clone(),
        ..Default::default()
    }
    .init(
        ctx,
        Some(stats_of(ls).scale_by_expect_cnt(prop.expected_cnt)),
        ls.query_block_offset(),
        vec![Some(Arc::new(PhysicalProperty {
            task_tp: prop.task_tp,
            expected_cnt: f64::MAX,
            reject_sort: true,
            cte_producer_status: prop.cte_producer_status,
            ..Default::default()
        }))],
    );
    Arc::new(ps)
}

/// `getNominalSort`. Go's nil is `None`.
// go: getNominalSort L1 [M-CTX]
fn get_nominal_sort(
    ls: &LogicalSort,
    ctx: &PlanCtx<'_>,
    req_prop: &PhysicalProperty,
) -> Option<PhysicalPlanRef> {
    let (mut prop, only_column) = get_prop_by_order_by_items_contain_scalar_func(&ls.by_items)?;
    prop.reject_sort = true;
    prop.expected_cnt = req_prop.expected_cnt;
    let expected_cnt = prop.expected_cnt;
    let ps = NominalSort {
        only_column,
        by_items: ls.by_items.clone(),
        ..Default::default()
    }
    .init(
        ctx,
        Some(stats_of(ls).scale_by_expect_cnt(expected_cnt)),
        ls.query_block_offset(),
        vec![Some(Arc::new(prop))],
    );
    Some(Arc::new(ps))
}

/// `getNominalSortSimple`.
// go: getNominalSortSimple L1 [M-CTX]
fn get_nominal_sort_simple(
    ls: &LogicalSort,
    ctx: &PlanCtx<'_>,
    req_prop: &PhysicalProperty,
) -> PhysicalPlanRef {
    let mut new_prop = req_prop.clone_essential_fields();
    new_prop.reject_sort = true;
    let ps = NominalSort {
        only_column: true,
        by_items: ls.by_items.clone(),
        ..Default::default()
    }
    .init(
        ctx,
        Some(stats_of(ls).scale_by_expect_cnt(req_prop.expected_cnt)),
        ls.query_block_offset(),
        vec![Some(Arc::new(new_prop))],
    );
    Arc::new(ps)
}

// go: disableAggPushDownToCop L1 [M-PLAN]
pub fn disable_agg_push_down_to_cop(arena: &mut PlanArena, p: PlanId) {
    let children: Vec<PlanId> = arena.get(p).children().to_vec();
    for child in children {
        disable_agg_push_down_to_cop(arena, child);
    }
    if let Some(agg) = arena
        .get_mut(p)
        .as_any_mut()
        .downcast_mut::<LogicalAggregation>()
    {
        agg.no_cop_push_down = true;
    }
}

// go: getEnforcedStreamAggs L1 [M-CTX]
fn get_enforced_stream_aggs(
    la: &LogicalAggregation,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Vec<PhysicalPlanRef> {
    if prop.is_flash_prop() {
        return Vec::new();
    }
    let (_, desc) = prop.all_same_order();
    let all_task_types = prop.get_all_possible_child_task_types();
    let mut enforced_aggs = Vec::with_capacity(all_task_types.len());
    let child_prop = PhysicalProperty {
        expected_cnt: math::max(
            prop.expected_cnt * la.input_count / stats_of(la).row_count,
            prop.expected_cnt,
        ),
        can_add_enforcer: true,
        sort_items: sort_items_from_cols(&la.get_group_by_cols(), desc),
        ..Default::default()
    };
    if !prop.is_prefix(&child_prop) {
        return enforced_aggs;
    }
    let mut task_types = vec![CopSingleReadTaskType, CopMultiReadTaskType];
    if la.has_distinct() {
        if !la.can_push_to_cop(ctx, kv::TiKV) || !ctx.vars.allow_distinct_agg_push_down {
            task_types = vec![RootTaskType];
        }
    } else if !la.prefer_agg_to_cop {
        task_types.push(RootTaskType);
    }
    for task_tp in task_types {
        let mut copied_child_property = child_prop.clone();
        copied_child_property.task_tp = task_tp;

        let new_gby_items = la.group_by_items.clone();
        let new_agg_funcs = la.agg_funcs.clone();

        let mut agg = BasePhysicalAgg {
            group_by_items: new_gby_items,
            agg_funcs: new_agg_funcs,
            ..Default::default()
        }
        .init_for_stream(
            ctx,
            Some(stats_of(la).scale_by_expect_cnt(prop.expected_cnt)),
            la.query_block_offset(),
            vec![Some(Arc::new(copied_child_property))],
        );
        agg.set_schema(la.schema(&ctx.arena).clone_schema());
        enforced_aggs.push(Arc::new(agg));
    }
    enforced_aggs
}

// go: getStreamAggs L1 [M-IFACE, M-CTX]
fn get_stream_aggs(
    la: &LogicalAggregation,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Option<Vec<PhysicalPlanRef>> {
    // TODO: support CopTiFlash task type in stream agg
    if prop.is_flash_prop() {
        return None;
    }
    let (all, desc) = prop.all_same_order();
    if !all {
        return None;
    }

    for agg_func in &la.agg_funcs {
        if agg_func.mode == AggFunctionMode::FinalMode {
            return None;
        }
    }
    // group by a + b is not interested in any order.
    let group_by_cols = la.get_group_by_cols();
    if group_by_cols.len() != la.group_by_items.len() {
        return None;
    }

    let all_task_types = prop.get_all_possible_child_task_types();
    let mut stream_aggs: Vec<PhysicalPlanRef> = Vec::with_capacity(
        la.possible_properties.len() * all_task_types.len().saturating_sub(1)
            + all_task_types.len(),
    );
    let mut child_prop = PhysicalProperty {
        expected_cnt: math::max(
            prop.expected_cnt * la.input_count / stats_of(la).row_count,
            prop.expected_cnt,
        ),
        ..Default::default()
    };

    for possible_child_property in &la.possible_properties {
        child_prop.sort_items =
            sort_items_from_cols(&possible_child_property[..group_by_cols.len()], desc);
        if !prop.is_prefix(&child_prop) {
            continue;
        }
        // The table read of "CopDoubleReadTaskType" can't promises the sort
        // property that the stream aggregation required, no need to consider.
        let mut task_types = vec![CopSingleReadTaskType];
        if la.has_distinct() {
            if !ctx.vars.allow_distinct_agg_push_down || !la.can_push_to_cop(ctx, kv::TiKV) {
                // if variable doesn't allow DistinctAggPushDown, just produce root task type.
                // if variable does allow DistinctAggPushDown, but OP itself can't be pushed down to tikv, just produce root task type.
                task_types = vec![RootTaskType];
            } else if !la.distinct_args_meets_property(ctx) {
                continue;
            }
        } else if !la.prefer_agg_to_cop {
            task_types.push(RootTaskType);
        }
        if !la.can_push_to_cop(ctx, kv::TiKV) && !la.can_push_to_cop(ctx, kv::TiFlash) {
            task_types = vec![RootTaskType];
        }
        for task_tp in task_types {
            let mut copied_child_property = child_prop.clone();
            copied_child_property.task_tp = task_tp;

            let new_gby_items = la.group_by_items.clone();
            let new_agg_funcs = la.agg_funcs.clone();

            let mut agg = BasePhysicalAgg {
                group_by_items: new_gby_items,
                agg_funcs: new_agg_funcs,
                ..Default::default()
            }
            .init_for_stream(
                ctx,
                Some(stats_of(la).scale_by_expect_cnt(prop.expected_cnt)),
                la.query_block_offset(),
                vec![Some(Arc::new(copied_child_property))],
            );
            agg.set_schema(la.schema(&ctx.arena).clone_schema());
            stream_aggs.push(Arc::new(agg));
        }
    }
    // If STREAM_AGG hint is existed, it should consider enforce stream aggregation,
    // because we can't trust possibleChildProperty completely.
    if (la.prefer_agg_type & PreferStreamAgg) > 0 {
        stream_aggs.extend(get_enforced_stream_aggs(la, ctx, prop));
    }
    Some(stream_aggs)
}

// go: checkCanPushDownToMPP L1 [M-CTX]
fn check_can_push_down_to_mpp(la: &LogicalAggregation, ctx: &PlanCtx<'_>) -> Result<bool, Error> {
    let mut has_unsupported_distinct = false;
    for agg in &la.agg_funcs {
        // MPP does not support distinct except count distinct now
        if agg.has_distinct && agg.name != ast::AggFuncCount && agg.name != ast::AggFuncGroupConcat
        {
            has_unsupported_distinct = true;
        }
        // MPP does not support AggFuncApproxCountDistinct now
        if agg.name == ast::AggFuncApproxCountDistinct {
            has_unsupported_distinct = true;
        }
    }
    if has_unsupported_distinct {
        let warn_err = Error::plain(
            "Aggregation can not be pushed to storage layer in mpp mode because it contains agg function with distinct",
        );
        let sc = ctx.vars.stmt_ctx();
        if sc.in_explain_stmt {
            sc.append_warning(warn_err);
        } else {
            sc.append_extra_warning(warn_err);
        }
        return Ok(false);
    }
    check_agg_can_push_cop(ctx, &la.agg_funcs, &la.group_by_items, kv::TiFlash)
}

// go: choosePartitionKeys L1
fn choose_partition_keys(
    keys: &[Arc<MPPPartitionColumn>],
    matches: &[isize],
) -> Vec<Arc<MPPPartitionColumn>> {
    let mut new_keys = Vec::with_capacity(matches.len());
    for &id in matches {
        new_keys.push(Arc::clone(&keys[id as usize]));
    }
    new_keys
}

// go: tryToGetMppHashAggs L2 (M-CTX, M-ERR; propagates new_agg_func_desc error instead of panicking on nil)
fn try_to_get_mpp_hash_aggs(
    la: &LogicalAggregation,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Result<Vec<PhysicalPlanRef>, Error> {
    if !prop.is_sort_item_empty() {
        return Ok(Vec::new());
    }
    if prop.task_tp != RootTaskType && prop.task_tp != MppTaskType {
        return Ok(Vec::new());
    }
    if prop.mpp_partition_tp == BroadcastType {
        return Ok(Vec::new());
    }

    let mut hash_aggs: Vec<PhysicalPlanRef> = Vec::new();

    // Is this aggregate a final stage aggregate?
    // Final agg can't be split into multi-stage aggregate
    let has_final_agg =
        !la.agg_funcs.is_empty() && la.agg_funcs[0].mode == AggFunctionMode::FinalMode;
    let final_agg_adjust = |agg_funcs: &mut [AggFuncDesc]| -> Result<(), Error> {
        for agg in agg_funcs.iter_mut() {
            if agg.mode == AggFunctionMode::FinalMode && agg.name == ast::AggFuncCount {
                let old_ft = Arc::clone(&agg.ret_tp);
                let mut new_agg =
                    new_agg_func_desc(&*ctx.expr_ctx, ast::AggFuncSum, agg.args.clone(), false)?;
                new_agg.type_infer4_final_count(&old_ft);
                *agg = new_agg;
            }
        }
        Ok(())
    };
    let valid_mpp_agg = |mpp_agg: &PhysicalHashAgg| -> bool {
        let is_final_agg = matches!(
            mpp_agg.agg_funcs[0].mode,
            AggFunctionMode::FinalMode | AggFunctionMode::CompleteMode
        );
        for one in &mpp_agg.agg_funcs[1..] {
            let other_is_final_agg = matches!(
                one.mode,
                AggFunctionMode::FinalMode | AggFunctionMode::CompleteMode
            );
            if is_final_agg != other_is_final_agg {
                return false;
            }
        }
        true
    };

    if !la.group_by_items.is_empty() {
        let mut partition_cols = la.get_potential_partition_keys();
        // trying to match the required partitions.
        if prop.mpp_partition_tp == HashType {
            let Some(matches) = prop.is_subset_of(&partition_cols) else {
                return Ok(Vec::new());
            };
            if matches.is_empty() {
                return Ok(Vec::new());
            }
            partition_cols = choose_partition_keys(&partition_cols, &matches);
        } else if prop.mpp_partition_tp != AnyType {
            return Ok(Vec::new());
        }
        if !partition_cols.is_empty() && !ctx.vars.enable_skew_distinct_agg {
            let child_prop = PhysicalProperty {
                task_tp: MppTaskType,
                expected_cnt: f64::MAX,
                mpp_partition_tp: HashType,
                mpp_partition_cols: partition_cols.clone(),
                can_add_enforcer: true,
                reject_sort: true,
                cte_producer_status: prop.cte_producer_status,
                ..Default::default()
            };
            let mut agg = new_physical_hash_agg(
                ctx,
                la,
                Some(stats_of(la).scale_by_expect_cnt(prop.expected_cnt)),
                Some(Arc::new(child_prop)),
            );
            agg.set_schema(la.schema(&ctx.arena).clone_schema());
            agg.mpp_run_mode = AggMppRunMode::Mpp1Phase;
            final_agg_adjust(&mut agg.agg_funcs)?;
            if valid_mpp_agg(&agg) {
                hash_aggs.push(Arc::new(agg));
            }
        }

        // Final agg can't be split into multi-stage aggregate, so exit early
        if has_final_agg {
            return Ok(hash_aggs);
        }

        // 2-phase agg
        let child_prop = PhysicalProperty {
            task_tp: MppTaskType,
            expected_cnt: f64::MAX,
            mpp_partition_tp: AnyType,
            reject_sort: true,
            cte_producer_status: prop.cte_producer_status,
            ..Default::default()
        };
        let mut agg = new_physical_hash_agg(
            ctx,
            la,
            Some(stats_of(la).scale_by_expect_cnt(prop.expected_cnt)),
            Some(Arc::new(child_prop)),
        );
        agg.set_schema(la.schema(&ctx.arena).clone_schema());
        agg.mpp_run_mode = AggMppRunMode::Mpp2Phase;
        agg.mpp_partition_cols = partition_cols;
        if valid_mpp_agg(&agg) {
            hash_aggs.push(Arc::new(agg));
        }

        // agg runs on TiDB with a partial agg on TiFlash if possible
        if prop.task_tp == RootTaskType {
            let child_prop = PhysicalProperty {
                task_tp: MppTaskType,
                expected_cnt: f64::MAX,
                reject_sort: true,
                cte_producer_status: prop.cte_producer_status,
                ..Default::default()
            };
            let mut agg = new_physical_hash_agg(
                ctx,
                la,
                Some(stats_of(la).scale_by_expect_cnt(prop.expected_cnt)),
                Some(Arc::new(child_prop)),
            );
            agg.set_schema(la.schema(&ctx.arena).clone_schema());
            agg.mpp_run_mode = AggMppRunMode::MppTiDB;
            hash_aggs.push(Arc::new(agg));
        }
    } else if !has_final_agg {
        let child_prop = PhysicalProperty {
            task_tp: MppTaskType,
            expected_cnt: f64::MAX,
            reject_sort: true,
            cte_producer_status: prop.cte_producer_status,
            ..Default::default()
        };
        let mut agg = new_physical_hash_agg(
            ctx,
            la,
            Some(stats_of(la).scale_by_expect_cnt(prop.expected_cnt)),
            Some(Arc::new(child_prop)),
        );
        agg.set_schema(la.schema(&ctx.arena).clone_schema());
        if la.has_distinct() || la.has_order_by() {
            agg.mpp_run_mode = AggMppRunMode::MppScalar;
        } else {
            agg.mpp_run_mode = AggMppRunMode::MppTiDB;
        }
        hash_aggs.push(Arc::new(agg));
    }

    // handle MPP Agg hints
    let prefer_mode = if (la.prefer_agg_type & PreferMPP1PhaseAgg) > 0 {
        Some(AggMppRunMode::Mpp1Phase)
    } else if (la.prefer_agg_type & PreferMPP2PhaseAgg) > 0 {
        Some(AggMppRunMode::Mpp2Phase)
    } else {
        None
    };
    if let Some(prefer_mode) = prefer_mode {
        hash_aggs.retain(|agg| {
            agg.as_any()
                .downcast_ref::<PhysicalHashAgg>()
                .is_some_and(|hg| hg.mpp_run_mode == prefer_mode)
        });
    }
    Ok(hash_aggs)
}

// go: getHashAggs L1 [M-IFACE, M-CTX]
fn get_hash_aggs(
    la: &LogicalAggregation,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Result<Option<Vec<PhysicalPlanRef>>, Error> {
    if !prop.is_sort_item_empty() {
        return Ok(None);
    }
    if prop.task_tp == MppTaskType && !check_can_push_down_to_mpp(la, ctx)? {
        return Ok(None);
    }
    let mut hash_aggs: Vec<PhysicalPlanRef> =
        Vec::with_capacity(prop.get_all_possible_child_task_types().len());
    let mut task_types = vec![CopSingleReadTaskType, CopMultiReadTaskType];
    let can_push_down_to_ti_flash = la.can_push_to_cop(ctx, kv::TiFlash);
    let can_push_down_to_mpp = can_push_down_to_ti_flash
        && ctx.vars.is_mpp_allowed()
        && check_can_push_down_to_mpp(la, ctx)?;
    if la.has_distinct() {
        if !ctx.vars.allow_distinct_agg_push_down || !la.can_push_to_cop(ctx, kv::TiKV) {
            // if variable doesn't allow DistinctAggPushDown, just produce root task type.
            // if variable does allow DistinctAggPushDown, but OP itself can't be pushed down to tikv, just produce root task type.
            task_types = vec![RootTaskType];
        }
    } else if !la.prefer_agg_to_cop {
        task_types.push(RootTaskType);
    }
    if !la.can_push_to_cop(ctx, kv::TiKV) && !can_push_down_to_ti_flash {
        task_types = vec![RootTaskType];
    }
    if can_push_down_to_mpp {
        task_types.push(MppTaskType);
    } else {
        let mut has_mpp_hints = false;
        let mut err_msg = "";
        if (la.prefer_agg_type & PreferMPP1PhaseAgg) > 0 {
            err_msg =
                "The agg can not push down to the MPP side, the MPP_1PHASE_AGG() hint is invalid";
            has_mpp_hints = true;
        }
        if (la.prefer_agg_type & PreferMPP2PhaseAgg) > 0 {
            err_msg =
                "The agg can not push down to the MPP side, the MPP_2PHASE_AGG() hint is invalid";
            has_mpp_hints = true;
        }
        if has_mpp_hints {
            ctx.vars.stmt_ctx().set_hint_warning(err_msg);
        }
    }
    if prop.is_flash_prop() {
        task_types = vec![prop.task_tp];
    }

    for task_tp in task_types {
        if task_tp == MppTaskType {
            let mpp_aggs = try_to_get_mpp_hash_aggs(la, ctx, prop)?;
            if !mpp_aggs.is_empty() {
                hash_aggs.extend(mpp_aggs);
            }
        } else {
            let mut agg = new_physical_hash_agg(
                ctx,
                la,
                Some(stats_of(la).scale_by_expect_cnt(prop.expected_cnt)),
                Some(Arc::new(PhysicalProperty {
                    expected_cnt: f64::MAX,
                    task_tp,
                    cte_producer_status: prop.cte_producer_status,
                    ..Default::default()
                })),
            );
            agg.set_schema(la.schema(&ctx.arena).clone_schema());
            hash_aggs.push(Arc::new(agg));
        }
    }
    Ok(Some(hash_aggs))
}

// go: exhaustPhysicalPlans4LogicalAggregation L1 [M-IFACE, M-CTX]
pub fn exhaust_physical_plans4_logical_aggregation(
    la: &mut LogicalAggregation,
    ctx: &mut PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Result<(Vec<PhysicalPlanRef>, bool), Error> {
    if la.prefer_agg_to_cop && !la.can_push_to_cop(ctx, kv::TiKV) {
        ctx.vars
            .stmt_ctx()
            .set_hint_warning("Optimizer Hint AGG_TO_COP is inapplicable");
        la.prefer_agg_to_cop = false;
    }
    let (prefer_hash, prefer_stream) = la.reset_hint_if_conflicted(ctx);
    let hash_aggs = get_hash_aggs(la, ctx, prop)?;
    if prefer_hash && let Some(hash_aggs) = hash_aggs {
        return Ok((hash_aggs, true));
    }
    let stream_aggs = get_stream_aggs(la, ctx, prop);
    if prefer_stream && let Some(stream_aggs) = stream_aggs {
        return Ok((stream_aggs, true));
    }
    let stream_is_nil = stream_aggs.is_none();
    let mut aggs = hash_aggs.unwrap_or_default();
    if let Some(sa) = stream_aggs {
        aggs.extend(sa);
    }

    if stream_is_nil && prefer_stream && !prop.is_sort_item_empty() {
        ctx.vars
            .stmt_ctx()
            .set_hint_warning("Optimizer Hint STREAM_AGG is inapplicable");
    }
    Ok((aggs, !(prefer_stream || prefer_hash)))
}
