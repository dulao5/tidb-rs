//! go-file: pkg/planner/core/exhaust_physical_plans.go
//!
//! `exhaustPhysicalPlans` of the logical operators of the first vertical slice (Selection,
//! Projection, Limit, TopN, Sort), the aggregation and the join: the physical candidates of
//! an operator for a required property, each with the properties it requires from its
//! children. The join part covers the hash joins and merge joins (VS-Join work item VSJ-03,
//! the physical join planning) and the index joins (VS-Join work item VSJ-05a: the index
//! join, index hash join and index merge join candidates and their inner side tasks,
//! `specs/D10.3-physical-join/spec.md` §11). The window, apply, union, lock, CTE, sequence
//! and max-one-row parts of the file are not ported yet.
//! - The inner side of an index join is read from the arena by id
//!   (`indexJoinInnerChildWrapper`); the functions that may write a logical operator of
//!   it (`LogicalAggregation.ResetHintIfConflicted`) take `&mut PlanCtx`.
//! - The union scan operator is not ported, so the dirty-write arms of the index join
//!   inner pattern cannot be reached.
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
//! - The push-down checks read the push-down context, which returns `blocked-by:X` when a
//!   test planning context has no store client wired.
//! - `Offset + Count` wraps like Go's `uint64` addition.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_base::errors::RedactLogDisable;
use tidb_base::gostd::math;
use tidb_base::kv;
use tidb_base::mysql::{TypeEnum, TypeSet, has_unsigned_flag};
use tidb_expr_pushdown::aggregation::window_func::can_push_down_to_tiflash;
use tidb_expr_pushdown::expr_to_pb::expressions_to_pb_list;
use tidb_expr_pushdown::infer_pushdown::{can_exprs_push_down, is_push_down_enabled};
use tidb_expression::aggregation::{AggFuncDesc, AggFunctionMode, new_agg_func_desc};
use tidb_expression::ast_funcs as ast;
use tidb_expression::builtin_compare::get_cmp_function;
use tidb_expression::builtin_vec::extract_vector_helper;
use tidb_expression::util::{contain_virtual_column, projection_benefits_from_pushed_down};
use tidb_expression::{Column, Expr, ExprRef, Schema, new_schema};
use tidb_parser::types::{ETString, UnspecifiedLength};
use tidb_sessionctx::ranger::Range;
use tidb_sessionctx::ranger::types::full_int_range;
use tidb_statistics::HistColl;

use crate::arena::{PlanArena, PlanId, with_detached};
use crate::base::{LogicalKind, LogicalPlan, PhysicalKind, PhysicalPlan};
use crate::core::cost::SelectionFactor;
use crate::core::find_best_task::{
    add_pushed_down_selection, get_prop_by_order_by_items,
    get_prop_by_order_by_items_contain_scalar_func, split_index_filter_conditions,
};
use crate::core::index_join_path::{
    ColWithCmpFuncManager, IndexJoinPathResult, IndexJoinRanges, get_best_index_join_path_result,
    index_join_path_range_info,
};
use crate::core::logical_plan_builder::{has_mpp_join_hints, is_join_hint_supported_in_mpp_mode};
use crate::core::physical_plans::{
    AggMppRunMode, BasePhysicalAgg, BasePhysicalJoin, NominalSort, PhysPlanPartInfo,
    PhysicalExpand, PhysicalHashAgg, PhysicalHashJoin, PhysicalIndexHashJoin, PhysicalIndexJoin,
    PhysicalIndexMergeJoin, PhysicalIndexScan, PhysicalLimit, PhysicalMergeJoin,
    PhysicalProjection, PhysicalSelection, PhysicalSort, PhysicalTableScan, PhysicalTopN,
    PhysicalUnionScan, PhysicalWindow, new_physical_hash_agg, new_physical_hash_join,
};
use crate::core::task::{attach2_task, check_agg_can_push_cop};
use crate::core::task_base::{CopTask, Task};
use crate::hint::hint::{
    HintINLHJ, HintINLJ, HintINLMJ, TiDBIndexNestedLoopJoin, restore2_join_hint,
};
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
    DataSource, JoinType, LogicalAggregation, LogicalExpand, LogicalJoin, LogicalLimit,
    LogicalProjection, LogicalSelection, LogicalSort, LogicalTopN, LogicalUnionScan,
};
use crate::physicalop::{PhysicalPlanRef, make_mut_plan};
use crate::planctx::PlanCtx;
use crate::property::{
    AnyType, BroadcastType, CopMultiReadTaskType, CopSingleReadTaskType, HashType,
    MPPPartitionColumn, MppTaskType, PartialOrderInfo, PhysicalProperty, RootTaskType, SortItem,
    StatsInfo, TaskType, new_physical_property, sort_items_from_cols,
};
use crate::util::ByItems;
use crate::util::fixcontrol;
use crate::util::misc::get_max_sort_prefix;
use crate::util::path::AccessPath;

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

/// Go's nil `base.Task`: the inner side tasks of an index join are `Option<Task>`, `None`
/// being Go's nil (a method call on it is a nil pointer dereference).
// glue: Go's nil interface value
fn nil_task<T>(t: Option<T>) -> T {
    t.expect("runtime error: invalid memory address or nil pointer dereference")
}

/// `constructIndexJoin`. Go returns `[]base.PhysicalPlan` holding `*PhysicalIndexJoin`
/// values that its callers type-assert back; here the concrete joins are returned
/// (`M-IFACE`). A nil `innerTask` is dereferenced (Go's `innerTask.Invalid()`).
// go: constructIndexJoin L1 [M-CTX, M-IFACE]
#[allow(clippy::too_many_arguments)]
fn construct_index_join(
    p: &LogicalJoin,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
    outer_idx: usize,
    inner_task: Option<&Task>,
    ranges: Option<IndexJoinRanges>,
    key_off2_idx_off: &[isize],
    path: Option<&AccessPath>,
    compare_filters: Option<Arc<ColWithCmpFuncManager>>,
    extract_other_eq: bool,
) -> Vec<PhysicalIndexJoin> {
    let inner_task = nil_task(inner_task);
    if inner_task.invalid() {
        return Vec::new();
    }
    let ranges = ranges.unwrap_or_default(); // empty range

    let join_type = p.join_type;
    let (inner_join_keys, outer_join_keys, is_null_eq, has_null_eq);
    if outer_idx == 0 {
        (outer_join_keys, inner_join_keys, is_null_eq, has_null_eq) = p.get_join_keys();
    } else {
        (inner_join_keys, outer_join_keys, is_null_eq, has_null_eq) = p.get_join_keys();
    }
    // TODO: support null equal join keys for index join
    if has_null_eq {
        return Vec::new();
    }
    let mut ch_req_props: Vec<Option<Arc<PhysicalProperty>>> = vec![None, None];
    let mut outer_prop = PhysicalProperty {
        task_tp: RootTaskType,
        expected_cnt: f64::MAX,
        sort_items: prop.sort_items.clone(),
        cte_producer_status: prop.cte_producer_status,
        ..Default::default()
    };
    let order_ratio = ctx.vars.opt_ordering_idx_sel_ratio;
    // Record the variable usage for explain explore.
    let outer_row_count = stats_of(ctx.arena.get(p.children()[outer_idx])).row_count;
    let estimated_row_count = stats_of(p).row_count;
    if (prop.expected_cnt < estimated_row_count)
        || (order_ratio > 0.0
            && outer_row_count > estimated_row_count
            && prop.expected_cnt < outer_row_count
            && estimated_row_count > 0.0)
    {
        // Apply the orderRatio to recognize that a large outer table scan may
        // read additional rows before the inner table reaches the limit values
        let rows_to_meet_first =
            math::max(0.0, (outer_row_count - estimated_row_count) * order_ratio);
        let exp_cnt_scale = prop.expected_cnt / estimated_row_count;
        let expected_cnt = (outer_row_count * exp_cnt_scale) + rows_to_meet_first;
        outer_prop.expected_cnt = expected_cnt;
    }
    ch_req_props[outer_idx] = Some(Arc::new(outer_prop));
    let mut new_inner_keys: Vec<Arc<Column>> = Vec::with_capacity(inner_join_keys.len());
    let mut new_outer_keys: Vec<Arc<Column>> = Vec::with_capacity(outer_join_keys.len());
    let mut new_is_null_eq: Vec<bool> = Vec::with_capacity(is_null_eq.len());
    let mut new_key_off: Vec<isize> = Vec::with_capacity(key_off2_idx_off.len());
    let mut new_other_conds: Vec<ExprRef> =
        Vec::with_capacity(p.other_conditions.len() + p.equal_conditions.len());
    new_other_conds.extend(p.other_conditions.iter().map(Arc::clone));
    for (key_off, &idx_off) in key_off2_idx_off.iter().enumerate() {
        if key_off2_idx_off[key_off] < 0 {
            new_other_conds.push(Arc::clone(&p.equal_conditions[key_off]));
            continue;
        }
        new_inner_keys.push(Arc::clone(&inner_join_keys[key_off]));
        new_outer_keys.push(Arc::clone(&outer_join_keys[key_off]));
        new_is_null_eq.push(is_null_eq[key_off]);
        new_key_off.push(idx_off);
    }

    let mut outer_hash_keys = new_outer_keys.clone();
    let mut inner_hash_keys = new_inner_keys.clone();
    // we can use the `col <eq> col` in `OtherCondition` to build the hashtable to avoid the unnecessary calculating.
    let mut i = new_other_conds.len() as isize - 1;
    while extract_other_eq && i >= 0 {
        let iu = i as usize;
        if let Expr::ScalarFunction(c) = &*new_other_conds[iu]
            && c.func_name.l == ast::EQ
            && let (Expr::Column(lhs), Expr::Column(rhs)) = (&*c.get_args()[0], &*c.get_args()[1])
        {
            if lhs.in_operand || rhs.in_operand {
                // if this other-cond is from a `[not] in` sub-query, do not convert it into eq-cond since
                // IndexJoin cannot deal with NULL correctly in this case (upstream issue `25799`).
                i -= 1;
                continue;
            }
            let outer_schema = ctx.arena.get(p.children()[outer_idx]).schema(&ctx.arena);
            let inner_schema = ctx
                .arena
                .get(p.children()[1 - outer_idx])
                .schema(&ctx.arena);
            if outer_schema.contains(lhs) && inner_schema.contains(rhs) {
                outer_hash_keys.push(Arc::new(lhs.clone())); // nozero
                inner_hash_keys.push(Arc::new(rhs.clone())); // nozero
            } else if inner_schema.contains(lhs) && outer_schema.contains(rhs) {
                outer_hash_keys.push(Arc::new(rhs.clone())); // nozero
                inner_hash_keys.push(Arc::new(lhs.clone())); // nozero
            }
            new_other_conds.remove(iu);
        }
        i -= 1;
    }

    let base_join = BasePhysicalJoin {
        inner_child_idx: (1 - outer_idx) as isize,
        left_conditions: p.left_conditions.clone(),
        right_conditions: p.right_conditions.clone(),
        other_conditions: new_other_conds,
        join_type,
        outer_join_keys: new_outer_keys,
        inner_join_keys: new_inner_keys,
        is_null_eq: new_is_null_eq,
        default_values: p.default_values.clone(),
        ..Default::default()
    };

    let mut join = PhysicalIndexJoin {
        base_join,
        inner_plan: inner_task.plan().cloned(),
        key_off2_idx_off: new_key_off,
        ranges,
        compare_filters,
        outer_hash_keys,
        inner_hash_keys,
        // Only count candidates that keep the original Apply outer/inner order.
        from_decorrelated_apply: p.from_decorrelated_apply && outer_idx == 0,
        ..Default::default()
    }
    .init(
        ctx,
        Some(stats_of(p).scale_by_expect_cnt(prop.expected_cnt)),
        p.query_block_offset(),
        ch_req_props,
    );
    if let Some(path) = path {
        join.idx_col_lens = path.idx_col_lens.clone();
    }
    join.set_schema(p.schema(&ctx.arena).clone_schema());
    vec![join]
}

// go: constructIndexMergeJoin L1 [M-CTX]
#[allow(clippy::too_many_arguments)]
fn construct_index_merge_join(
    p: &LogicalJoin,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
    outer_idx: usize,
    inner_task: Option<&Task>,
    ranges: Option<IndexJoinRanges>,
    key_off2_idx_off: &[isize],
    path: Option<&AccessPath>,
    compare_filters: Option<Arc<ColWithCmpFuncManager>>,
) -> Vec<PhysicalPlanRef> {
    let mut hint_exists = false;
    if (outer_idx == 1 && (p.prefer_join_type & PreferLeftAsINLMJInner) > 0)
        || (outer_idx == 0 && (p.prefer_join_type & PreferRightAsINLMJInner) > 0)
    {
        hint_exists = true;
    }
    let index_joins = construct_index_join(
        p,
        ctx,
        prop,
        outer_idx,
        inner_task,
        ranges,
        key_off2_idx_off,
        path,
        compare_filters,
        !hint_exists,
    );
    let mut index_merge_joins: Vec<PhysicalPlanRef> = Vec::with_capacity(index_joins.len());
    for join in index_joins {
        // Index merge join can't handle hash keys. So we ban it heuristically.
        if join.inner_hash_keys.len() > join.inner_join_keys.len() {
            return Vec::new();
        }

        // EnumType/SetType Unsupported: merge join conflicts with index order
        // (upstream issues `24473`, `25669`).
        for inner_key in &join.inner_join_keys {
            if inner_key.ret_type.get_type() == TypeEnum || inner_key.ret_type.get_type() == TypeSet
            {
                return Vec::new();
            }
        }
        for outer_key in &join.outer_join_keys {
            if outer_key.ret_type.get_type() == TypeEnum || outer_key.ret_type.get_type() == TypeSet
            {
                return Vec::new();
            }
        }

        let mut has_prefix_col = false;
        for &l in &join.idx_col_lens {
            if l != UnspecifiedLength {
                has_prefix_col = true;
                break;
            }
        }
        // If index column has prefix length, the merge join can not guarantee the relevance
        // between index and join keys. So we should skip this case.
        // For more details, please check the following code and comments.
        if has_prefix_col {
            continue;
        }

        // keyOff2KeyOffOrderByIdx is map the join keys offsets to [0, len(joinKeys)) ordered by the
        // join key position in inner index.
        let mut key_off2_key_off_order_by_idx = vec![0isize; join.outer_join_keys.len()];
        let mut key_off_map_list = join.key_off2_idx_off.clone();
        let mut key_off_map: HashMap<isize, usize> = HashMap::with_capacity(key_off_map_list.len());
        for (i, &idx_off) in key_off_map_list.iter().enumerate() {
            key_off_map.insert(idx_off, i);
        }
        key_off_map_list.sort();
        let mut key_is_index_prefix = true;
        for (key_off, &idx_off) in key_off_map_list.iter().enumerate() {
            if key_off as isize != idx_off {
                key_is_index_prefix = false;
                break;
            }
            key_off2_key_off_order_by_idx[key_off_map[&idx_off]] = key_off as isize;
        }
        if !key_is_index_prefix {
            continue;
        }
        // isOuterKeysPrefix means whether the outer join keys are the prefix of the prop items.
        let mut is_outer_keys_prefix = join.outer_join_keys.len() <= prop.sort_items.len();
        let mut compare_funcs = Vec::with_capacity(join.outer_join_keys.len());
        let mut outer_compare_funcs = Vec::with_capacity(join.outer_join_keys.len());

        #[allow(clippy::needless_range_loop)] // Go's `for i := range join.KeyOff2IdxOff`
        for i in 0..join.key_off2_idx_off.len() {
            if is_outer_keys_prefix
                && !prop.sort_items[i]
                    .col
                    .equal_column(&Expr::Column(Column::clone(
                        &join.outer_join_keys[key_off2_key_off_order_by_idx[i] as usize],
                    )))
            {
                is_outer_keys_prefix = false;
            }
            compare_funcs.push(get_cmp_function(
                &*ctx.expr_ctx,
                &col_expr(&join.outer_join_keys[i]),
                &col_expr(&join.inner_join_keys[i]),
            ));
            outer_compare_funcs.push(get_cmp_function(
                &*ctx.expr_ctx,
                &col_expr(&join.outer_join_keys[i]),
                &col_expr(&join.outer_join_keys[i]),
            ));
        }
        // canKeepOuterOrder means whether the prop items are the prefix of the outer join keys.
        let mut can_keep_outer_order = prop.sort_items.len() <= join.outer_join_keys.len();
        let mut i = 0;
        while can_keep_outer_order && i < prop.sort_items.len() {
            if !prop.sort_items[i]
                .col
                .equal_column(&Expr::Column(Column::clone(
                    &join.outer_join_keys[key_off2_key_off_order_by_idx[i] as usize],
                )))
            {
                can_keep_outer_order = false;
            }
            i += 1;
        }
        // Since index merge join requires prop items the prefix of outer join keys
        // or outer join keys the prefix of the prop items. So we need `canKeepOuterOrder` or
        // `isOuterKeysPrefix` to be true.
        if can_keep_outer_order || is_outer_keys_prefix {
            let index_merge_join = PhysicalIndexMergeJoin {
                index_join: join,
                key_off2_key_off_order_by_idx,
                need_outer_sort: !is_outer_keys_prefix,
                compare_funcs,
                outer_compare_funcs,
                desc: !prop.is_sort_item_empty() && prop.sort_items[0].desc,
            }
            .init(ctx);
            index_merge_joins.push(Arc::new(index_merge_join));
        }
    }
    index_merge_joins
}

// go: constructIndexHashJoin L1 [M-CTX]
#[allow(clippy::too_many_arguments)]
fn construct_index_hash_join(
    p: &LogicalJoin,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
    outer_idx: usize,
    inner_task: Option<&Task>,
    ranges: Option<IndexJoinRanges>,
    key_off2_idx_off: &[isize],
    path: Option<&AccessPath>,
    compare_filters: Option<Arc<ColWithCmpFuncManager>>,
) -> Vec<PhysicalPlanRef> {
    let index_joins = construct_index_join(
        p,
        ctx,
        prop,
        outer_idx,
        inner_task,
        ranges,
        key_off2_idx_off,
        path,
        compare_filters,
        true,
    );
    let mut index_hash_joins: Vec<PhysicalPlanRef> = Vec::with_capacity(index_joins.len());
    for join in index_joins {
        let index_hash_join = PhysicalIndexHashJoin {
            index_join: join,
            // Prop is empty means that the parent operator does not need the
            // join operator to provide any promise of the output order.
            keep_outer_order: !prop.is_sort_item_empty(),
        }
        .init(ctx);
        index_hash_joins.push(Arc::new(index_hash_join));
    }
    index_hash_joins
}

/// getIndexJoinByOuterIdx will generate index join by outerIndex. OuterIdx points out the outer child.
/// First of all, we'll check whether the inner child is DataSource.
/// Then, we will extract the join keys of p's equal conditions. Then check whether all of them are just the primary key
/// or match some part of on index. If so we will choose the best one and construct a index join.
// go: getIndexJoinByOuterIdx L1 [M-CTX]
fn get_index_join_by_outer_idx(
    p: &LogicalJoin,
    ctx: &mut PlanCtx<'_>,
    prop: &PhysicalProperty,
    outer_idx: usize,
    enable_ratio_prune: bool,
) -> Result<Vec<PhysicalPlanRef>, Error> {
    let (outer_child, inner_child) = (p.children()[outer_idx], p.children()[1 - outer_idx]);
    let (all, _) = prop.all_same_order();
    // If the order by columns are not all from outer child, index join cannot promise the order.
    if !prop.all_cols_from_schema(ctx.arena.get(outer_child).schema(&ctx.arena)) || !all {
        return Ok(Vec::new());
    }
    let (inner_join_keys, outer_join_keys);
    if outer_idx == 0 {
        (outer_join_keys, inner_join_keys, _, _) = p.get_join_keys();
    } else {
        (inner_join_keys, outer_join_keys, _, _) = p.get_join_keys();
    }
    let Some(inner_child_wrapper) = extract_index_join_inner_child_pattern(ctx, inner_child) else {
        return Ok(Vec::new());
    };

    let outer_stats = ctx.arena.get(outer_child).base().plan.stats_info().cloned();
    let mut avg_inner_row_cnt = 0.0;
    let mut build_rows = 0.0;
    if let Some(outer_stats) = &outer_stats {
        build_rows = outer_stats.row_count;
    }
    if build_rows > 0.0 {
        avg_inner_row_cnt = p.equal_cond_out_cnt / build_rows;
    }
    if enable_ratio_prune
        && should_prune_index_join_by_scan_ratio(
            ctx.vars.index_join_max_scan_rows_ratio,
            build_rows,
            avg_inner_row_cnt,
            ctx.arena.get(p.children()[outer_idx]),
            ctx.arena.get(p.children()[1 - outer_idx]),
        )
    {
        return Ok(Vec::new());
    }

    let joins = build_index_join_inner2_table_scan(
        p,
        ctx,
        prop,
        &inner_child_wrapper,
        &inner_join_keys,
        &outer_join_keys,
        outer_idx,
        avg_inner_row_cnt,
    )?;
    if let Some(joins) = joins {
        return Ok(joins);
    }
    Ok(build_index_join_inner2_index_scan(
        p,
        ctx,
        prop,
        &inner_child_wrapper,
        &inner_join_keys,
        &outer_join_keys,
        outer_idx,
        avg_inner_row_cnt,
    )?
    .unwrap_or_default())
}

// go: getProbeFullScanRowsForIndexJoinPrune L1
fn get_probe_full_scan_rows_for_index_join_prune(p: &dyn LogicalPlan) -> f64 {
    let stats = p.base().plan.stats_info();
    if let Some(stats) = stats
        && let Some(hist_coll) = &stats.hist_coll
        && hist_coll.realtime_count > 0
    {
        return hist_coll.realtime_count as f64;
    }
    0.0
}

// go: hasPseudoStatsForIndexJoinPrune L1
fn has_pseudo_stats_for_index_join_prune(p: &dyn LogicalPlan) -> bool {
    let stats = p.base().plan.stats_info();
    match stats {
        None => true,
        Some(stats) => match &stats.hist_coll {
            None => true,
            Some(hist_coll) => hist_coll.pseudo,
        },
    }
}

/// `indexJoinPruneMinBuildRows`.
const INDEX_JOIN_PRUNE_MIN_BUILD_ROWS: f64 = 100.0;
/// `indexJoinPruneMinProbeRows`.
const INDEX_JOIN_PRUNE_MIN_PROBE_ROWS: f64 = 100000.0;

/// shouldPruneIndexJoinByScanRatio decides whether to drop index-join candidates by
/// comparing estimated scan rows:
///
/// ```text
/// index-join scans ~= buildRows + buildRows*probeRowsOne
/// hash-join scans  ~= buildRows + innerFullScanRows
/// ```
///
/// We only apply this pruning when:
/// 1) session threshold > 0,
/// 2) build/probe stats are non-pseudo,
/// 3) build/probe rows pass minimal gates to avoid over-pruning on tiny inputs.
///
/// If indexJoinScanRows/hashJoinScanRows >= threshold, index join is considered too
/// expensive in scan volume and gets pruned.
// go: shouldPruneIndexJoinByScanRatio L1
fn should_prune_index_join_by_scan_ratio(
    threshold: f64,
    build_rows: f64,
    probe_rows_one: f64,
    build: &dyn LogicalPlan,
    probe: &dyn LogicalPlan,
) -> bool {
    if threshold <= 0.0 || build_rows < INDEX_JOIN_PRUNE_MIN_BUILD_ROWS {
        return false;
    }
    if has_pseudo_stats_for_index_join_prune(build) || has_pseudo_stats_for_index_join_prune(probe)
    {
        return false;
    }
    let inner_full_scan_rows = get_probe_full_scan_rows_for_index_join_prune(probe);
    if inner_full_scan_rows <= 0.0 {
        return false;
    }
    let index_join_probe_rows = build_rows * probe_rows_one;
    if index_join_probe_rows < INDEX_JOIN_PRUNE_MIN_PROBE_ROWS {
        return false;
    }
    let index_join_scan_rows = build_rows + index_join_probe_rows;
    let hash_join_scan_rows = build_rows + inner_full_scan_rows;
    if hash_join_scan_rows <= 0.0 {
        return false;
    }
    index_join_scan_rows / hash_join_scan_rows >= threshold
}

/// indexJoinInnerChildWrapper is a wrapper for the inner child of an index join.
/// It contains the lowest DataSource operator and other inner child operator
/// which is flattened into a list structure from tree structure .
/// For example, the inner child of an index join is a tree structure like:
///
/// ```text
/// Projection
///        Aggregation
///             Selection
///                 DataSource
/// ```
///
/// The inner child wrapper will be:
/// DataSource: the lowest DataSource operator.
/// hasDitryWrite: whether the inner child contains dirty data.
/// zippedChildren: [Projection, Aggregation, Selection]
///
/// The operators are arena ids (N1).
struct IndexJoinInnerChildWrapper {
    ds: PlanId,
    has_ditry_write: bool,
    zipped_children: Vec<PlanId>,
}

/// `exhaustPhysicalPlans4LogicalUnionScan` (`exhaust_physical_plans.go:53`).
// go: exhaustPhysicalPlans4LogicalUnionScan L1 [M-CTX, M-PLAN]
pub fn exhaust_physical_plans4_logical_union_scan(
    p: &LogicalUnionScan,
    ctx: &mut PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Result<(Vec<PhysicalPlanRef>, bool), Error> {
    if prop.is_flash_prop() {
        ctx.vars.raise_warning_when_mpp_enforced(
            "MPP mode may be blocked because operator `UnionScan` is not supported now.",
        );
        return Ok((Vec::new(), true));
    }
    let child_prop = prop.clone_essential_fields();
    let us = PhysicalUnionScan {
        conditions: p.conditions.clone(),
        handle_cols: p.handle_cols.clone(),
        ..Default::default()
    }
    .init(
        ctx,
        p.base().plan.stats_info().cloned(),
        p.query_block_offset(),
        vec![Some(Arc::new(child_prop))],
    );
    Ok((vec![Arc::new(us)], true))
}

/// Go's `extractIndexJoinInnerChildPattern` (`exhaust_physical_plans.go:861`).
// go: extractIndexJoinInnerChildPattern L1 [M-PLAN]
fn extract_index_join_inner_child_pattern(
    ctx: &PlanCtx<'_>,
    inner_child: PlanId,
) -> Option<IndexJoinInnerChildWrapper> {
    let mut wrapper = IndexJoinInnerChildWrapper {
        ds: inner_child,
        has_ditry_write: false,
        zipped_children: Vec::new(),
    };
    let mut ds: Option<PlanId> = None;
    let next_child = |pp: &dyn LogicalPlan| -> Option<PlanId> {
        if pp.children().len() != 1 {
            return None;
        }
        Some(pp.children()[0])
    };
    let mut cur_child = Some(inner_child);
    while let Some(id) = cur_child {
        let child = ctx.arena.get(id);
        match child.kind() {
            LogicalKind::DataSource => {
                ds = Some(id);
                break;
            }
            LogicalKind::Projection | LogicalKind::Selection | LogicalKind::Aggregation => {
                if !ctx.vars.enable_inl_join_inner_multi_pattern {
                    return None;
                }
                wrapper.zipped_children.push(id);
            }
            LogicalKind::UnionScan => {
                wrapper.has_ditry_write = true;
                wrapper.zipped_children.push(id);
            }
            LogicalKind::Limit
            | LogicalKind::Sort
            | LogicalKind::TopN
            | LogicalKind::TableDual
            | LogicalKind::Window
            | LogicalKind::Join
            | LogicalKind::Apply
            | LogicalKind::MaxOneRow
            | LogicalKind::Lock
            | LogicalKind::MemTable
            | LogicalKind::Show
            | LogicalKind::ShowDDLJobs
            | LogicalKind::UnionAll
            | LogicalKind::CTE
            | LogicalKind::CTETable
            | LogicalKind::Expand => return None,
        }
        cur_child = next_child(child);
    }
    let ds_id = ds?;
    let ds = ctx
        .arena
        .downcast_ref::<DataSource>(ds_id)
        .expect("a DataSource node");
    if ds.prefer_store_type & PreferTiFlash != 0 {
        return None;
    }
    wrapper.ds = ds_id;
    Some(wrapper)
}

/// buildIndexJoinInner2TableScan builds a TableScan as the inner child for an
/// IndexJoin if possible.
/// If the inner side of a index join is a TableScan, only one tuple will be
/// fetched from the inner side for every tuple from the outer side. This will be
/// promised to be no worse than building IndexScan as the inner child.
///
/// Go's nil `joins` is `None`. Over an int handle Go declares a new `ranges` (the full int
/// range) that shadows the outer one, so the index joins get the outer, empty `ranges`; so
/// does this. The `MockOnlyEnableIndexHashJoin` failpoint (Go tests only) is not carried.
// go: buildIndexJoinInner2TableScan L1 [M-CTX]
#[allow(clippy::too_many_arguments)]
fn build_index_join_inner2_table_scan(
    p: &LogicalJoin,
    ctx: &mut PlanCtx<'_>,
    prop: &PhysicalProperty,
    wrapper: &IndexJoinInnerChildWrapper,
    inner_join_keys: &[Arc<Column>],
    outer_join_keys: &[Arc<Column>],
    outer_idx: usize,
    avg_inner_row_cnt: f64,
) -> Result<Option<Vec<PhysicalPlanRef>>, Error> {
    let mut outer_join_keys: Vec<Arc<Column>> = outer_join_keys.to_vec();
    let ds = ctx
        .arena
        .downcast_ref::<DataSource>(wrapper.ds)
        .expect("a DataSource node");
    let mut tbl_path: Option<&AccessPath> = None;
    for path in &ds.possible_access_paths {
        if path.is_table_path() && path.store_type == kv::TiKV {
            tbl_path = Some(path);
            break;
        }
    }
    if tbl_path.is_none() {
        return Ok(None);
    }
    let mut key_off2_idx_off = vec![0isize; inner_join_keys.len()];
    let mut new_outer_join_keys: Vec<Arc<Column>> = Vec::new();
    let mut ranges = IndexJoinRanges::Ranges(Vec::new());
    let inner_task: Option<Task>;
    let mut inner_task2: Option<Task> = None;
    let mut index_join_result: Option<IndexJoinPathResult> = None;
    if ds.table_info.is_common_handle {
        let Some((result, key_offs)) = get_best_index_join_path_result(
            p,
            ctx,
            ds,
            inner_join_keys,
            &outer_join_keys,
            &|path: &AccessPath| path.is_common_handle_path,
        )?
        else {
            return Ok(None);
        };
        key_off2_idx_off = key_offs;
        let range_info = index_join_path_range_info(ctx, &outer_join_keys, &result);
        let chosen_ranges = result.chosen_ranges.range().to_vec();
        inner_task = construct_inner_table_scan_task(
            p,
            ctx,
            prop,
            wrapper,
            &chosen_ranges,
            &outer_join_keys,
            range_info.clone(),
            false,
            false,
            avg_inner_row_cnt,
        )?;
        // The index merge join's inner plan is different from index join, so we
        // should construct another inner plan for it.
        // Because we can't keep order for union scan, if there is a union scan in inner task,
        // we can't construct index merge join.
        if !wrapper.has_ditry_write {
            inner_task2 = construct_inner_table_scan_task(
                p,
                ctx,
                prop,
                wrapper,
                &chosen_ranges,
                &outer_join_keys,
                range_info,
                true,
                !prop.is_sort_item_empty() && prop.sort_items[0].desc,
                avg_inner_row_cnt,
            )?;
        }
        ranges = result.chosen_ranges.clone();
        index_join_result = Some(result);
    } else {
        let mut pk_matched = false;
        let Some(pk_col) = ds.get_pk_is_handle_col(ctx) else {
            return Ok(None);
        };
        for (i, key) in inner_join_keys.iter().enumerate() {
            if !key.equal_column(&Expr::Column(Column::clone(&pk_col))) {
                key_off2_idx_off[i] = -1;
                continue;
            }
            pk_matched = true;
            key_off2_idx_off[i] = 0;
            // Add to newOuterJoinKeys only if conditions contain inner primary key (upstream issue `14822`).
            new_outer_join_keys.push(Arc::clone(&outer_join_keys[i]));
        }
        outer_join_keys = new_outer_join_keys;
        if !pk_matched {
            return Ok(None);
        }
        let ranges = full_int_range(has_unsigned_flag(pk_col.ret_type.get_flag()));
        let mut buffer = String::new();
        buffer.push('[');
        let ectx = ctx.eval_ctx();
        for (i, key) in outer_join_keys.iter().enumerate() {
            if i != 0 {
                buffer.push(' ');
            }
            buffer.push_str(&String::from_utf8_lossy(
                &key.string_with_ctx(&*ectx, RedactLogDisable),
            ));
        }
        buffer.push(']');
        drop(ectx);
        let range_info = buffer;
        inner_task = construct_inner_table_scan_task(
            p,
            ctx,
            prop,
            wrapper,
            &ranges,
            &outer_join_keys,
            range_info.clone(),
            false,
            false,
            avg_inner_row_cnt,
        )?;
        // The index merge join's inner plan is different from index join, so we
        // should construct another inner plan for it.
        // Because we can't keep order for union scan, if there is a union scan in inner task,
        // we can't construct index merge join.
        if !wrapper.has_ditry_write {
            inner_task2 = construct_inner_table_scan_task(
                p,
                ctx,
                prop,
                wrapper,
                &ranges,
                &outer_join_keys,
                range_info,
                true,
                !prop.is_sort_item_empty() && prop.sort_items[0].desc,
                avg_inner_row_cnt,
            )?;
        }
    }
    let (mut path, mut last_col_mng) = (None, None);
    if let Some(result) = &index_join_result {
        path = Some(Arc::clone(&result.chosen_path));
        last_col_mng = result.last_col_manager.clone();
    }
    let mut joins: Vec<PhysicalPlanRef> = Vec::with_capacity(3);
    joins.extend(
        construct_index_join(
            p,
            ctx,
            prop,
            outer_idx,
            inner_task.as_ref(),
            Some(ranges.clone()),
            &key_off2_idx_off,
            path.as_deref(),
            last_col_mng.clone(),
            true,
        )
        .into_iter()
        .map(|j| Arc::new(j) as PhysicalPlanRef),
    );
    // We can reuse the `innerTask` here since index nested loop hash join
    // do not need the inner child to promise the order.
    joins.extend(construct_index_hash_join(
        p,
        ctx,
        prop,
        outer_idx,
        inner_task.as_ref(),
        Some(ranges.clone()),
        &key_off2_idx_off,
        path.as_deref(),
        last_col_mng.clone(),
    ));
    if inner_task2.is_some() {
        joins.extend(construct_index_merge_join(
            p,
            ctx,
            prop,
            outer_idx,
            inner_task2.as_ref(),
            Some(ranges),
            &key_off2_idx_off,
            path.as_deref(),
            last_col_mng,
        ));
    }
    Ok(Some(joins))
}

/// Go's nil `joins` is `None`. The `MockOnlyEnableIndexHashJoin` failpoint (Go tests only)
/// is not carried.
// go: buildIndexJoinInner2IndexScan L1 [M-CTX]
#[allow(clippy::too_many_arguments)]
fn build_index_join_inner2_index_scan(
    p: &LogicalJoin,
    ctx: &mut PlanCtx<'_>,
    prop: &PhysicalProperty,
    wrapper: &IndexJoinInnerChildWrapper,
    inner_join_keys: &[Arc<Column>],
    outer_join_keys: &[Arc<Column>],
    outer_idx: usize,
    avg_inner_row_cnt: f64,
) -> Result<Option<Vec<PhysicalPlanRef>>, Error> {
    let index_valid = |path: &AccessPath| -> bool {
        if path.is_table_path() {
            return false;
        }
        // if path is index path. index path currently include two kind of, one is normal, and the other is mv index.
        // for mv index like mvi(a, json, b), if driving condition is a=1, and we build a prefix scan with range [1,1]
        // on mvi, it will return many index rows which breaks handle-unique attribute here.
        //
        // the basic rule is that: mv index can be and can only be accessed by indexMerge operator. (embedded handle duplication)
        if !path.is_index_join_unapplicable() {
            return true; // not a MVIndex path, it can successfully be index join probe side.
        }
        false
    };
    let ds = ctx
        .arena
        .downcast_ref::<DataSource>(wrapper.ds)
        .expect("a DataSource node");
    let Some((index_join_result, key_off2_idx_off)) = get_best_index_join_path_result(
        p,
        ctx,
        ds,
        inner_join_keys,
        outer_join_keys,
        &index_valid,
    )?
    else {
        return Ok(None);
    };
    let mut joins: Vec<PhysicalPlanRef> = Vec::with_capacity(3);
    let range_info = index_join_path_range_info(ctx, outer_join_keys, &index_join_result);
    let mut max_one_row = false;
    let chosen_index = index_join_result
        .chosen_path
        .index
        .as_ref()
        .expect("runtime error: invalid memory address or nil pointer dereference");
    if chosen_index.unique
        && index_join_result.used_cols_len == index_join_result.chosen_path.full_idx_cols.len()
    {
        let l = index_join_result.chosen_access.len();
        if l == 0 {
            max_one_row = true;
        } else {
            max_one_row = matches!(&*index_join_result.chosen_access[l - 1],
                Expr::ScalarFunction(sf) if sf.func_name.l == ast::EQ);
        }
    }
    let chosen_ranges = index_join_result.chosen_ranges.range().to_vec();
    let inner_task = construct_inner_index_scan_task(
        p,
        ctx,
        prop,
        wrapper,
        &index_join_result.chosen_path,
        &chosen_ranges,
        &index_join_result.chosen_remained,
        inner_join_keys,
        &index_join_result.idx_off2_key_off,
        range_info.clone(),
        false,
        false,
        avg_inner_row_cnt,
        max_one_row,
    )?;
    if inner_task.is_some() {
        joins.extend(
            construct_index_join(
                p,
                ctx,
                prop,
                outer_idx,
                inner_task.as_ref(),
                Some(index_join_result.chosen_ranges.clone()),
                &key_off2_idx_off,
                Some(&index_join_result.chosen_path),
                index_join_result.last_col_manager.clone(),
                true,
            )
            .into_iter()
            .map(|j| Arc::new(j) as PhysicalPlanRef),
        );
        // We can reuse the `innerTask` here since index nested loop hash join
        // do not need the inner child to promise the order.
        joins.extend(construct_index_hash_join(
            p,
            ctx,
            prop,
            outer_idx,
            inner_task.as_ref(),
            Some(index_join_result.chosen_ranges.clone()),
            &key_off2_idx_off,
            Some(&index_join_result.chosen_path),
            index_join_result.last_col_manager.clone(),
        ));
    }
    // The index merge join's inner plan is different from index join, so we
    // should construct another inner plan for it.
    // Because we can't keep order for union scan, if there is a union scan in inner task,
    // we can't construct index merge join.
    if !wrapper.has_ditry_write {
        let inner_task2 = construct_inner_index_scan_task(
            p,
            ctx,
            prop,
            wrapper,
            &index_join_result.chosen_path,
            &chosen_ranges,
            &index_join_result.chosen_remained,
            inner_join_keys,
            &index_join_result.idx_off2_key_off,
            range_info,
            true,
            !prop.is_sort_item_empty() && prop.sort_items[0].desc,
            avg_inner_row_cnt,
            max_one_row,
        )?;
        if inner_task2.is_some() {
            joins.extend(construct_index_merge_join(
                p,
                ctx,
                prop,
                outer_idx,
                inner_task2.as_ref(),
                Some(index_join_result.chosen_ranges.clone()),
                &key_off2_idx_off,
                Some(&index_join_result.chosen_path),
                index_join_result.last_col_manager.clone(),
            ));
        }
    }
    Ok(Some(joins))
}

/// `cardinality.Selectivity` of an index join's inner side: Go's error or a non-positive
/// selectivity logs and falls back to `cost.SelectionFactor`; a boundary error of an
/// unported estimator is returned.
// go-part: constructInnerTableScanTask, constructInnerIndexScanTask (the selectivity fallback)
fn inner_side_selectivity(
    ctx: &PlanCtx<'_>,
    ds: &DataSource,
    conds: &[ExprRef],
    table: &str,
) -> Result<f64, Error> {
    let coll = ds
        .table_stats
        .as_ref()
        .and_then(|s| s.hist_coll.as_ref())
        .expect("runtime error: invalid memory address or nil pointer dereference");
    let (mut selectivity, err) = match crate::cardinality::selectivity::selectivity(
        ctx,
        coll,
        conds,
        &ds.possible_access_paths,
    ) {
        Ok((s, _)) => (s, false),
        Err(e) if tidb_base::blocked::blocked_by(&e).is_some() => return Err(e),
        Err(_) => (0.0, true),
    };
    if err || selectivity <= 0.0 {
        tidb_base::log_debug!(
            "unexpected selectivity, use selection factor",
            "selectivity" => selectivity,
            "table" => table,
        );
        selectivity = SelectionFactor;
    }
    Ok(selectivity)
}

/// constructInnerTableScanTask is specially used to construct the inner plan for PhysicalIndexJoin.
///
/// Go's nil task is `Ok(None)`; `Err` is a boundary of an unported estimator.
// go: constructInnerTableScanTask L1 [M-CTX]
#[allow(clippy::too_many_arguments)]
fn construct_inner_table_scan_task(
    p: &LogicalJoin,
    ctx: &mut PlanCtx<'_>,
    prop: &PhysicalProperty,
    wrapper: &IndexJoinInnerChildWrapper,
    ranges: &[Range],
    _outer_join_keys: &[Arc<Column>],
    range_info: String,
    keep_order: bool,
    desc: bool,
    row_count: f64,
) -> Result<Option<Task>, Error> {
    let mut row_count = row_count;
    let cop_task = {
        let ctx: &PlanCtx<'_> = ctx;
        let ds = ctx
            .arena
            .downcast_ref::<DataSource>(wrapper.ds)
            .expect("a DataSource node");
        // If `ds.TableInfo.GetPartitionInfo() != nil`,
        // it means the data source is a partition table reader.
        // If the inner task need to keep order, the partition table reader can't satisfy it.
        if keep_order && ds.table_info.get_partition_info().is_some() {
            return Ok(None);
        }
        let mut ts = PhysicalTableScan {
            table: Arc::clone(&ds.table_info),
            columns: ds.columns.clone(),
            table_as_name: ds.table_as_name.clone(),
            db_name: ds.db_name.clone(),
            filter_condition: ds.pushed_down_conds.clone().into(),
            ranges: ranges.to_vec(),
            range_info,
            keep_order,
            desc,
            physical_table_id: ds.physical_table_id,
            is_partition: ds.partition_def_idx.is_some(),
            tbl_cols: ds.tbl_cols.clone(),
            tbl_col_hists: ds.tbl_col_hists.clone(),
            ..Default::default()
        }
        .init(ctx, ds.query_block_offset());
        ts.set_schema(ds.schema(&ctx.arena).clone_schema());
        if row_count <= 0.0 {
            row_count = 1.0;
        }
        let mut selectivity = 1.0;
        let mut count_after_access = row_count;
        if !ts.filter_condition.is_empty() {
            selectivity = inner_side_selectivity(
                ctx,
                ds,
                &ts.filter_condition,
                as_name_l(&ts.table_as_name),
            )?;
            // rowCount is computed from result row count of join, which has already accounted the filters on DataSource,
            // i.e, rowCount equals to `countAfterAccess * selectivity`.
            count_after_access = row_count / selectivity;
        }
        ts.set_stats(Some(Arc::new(StatsInfo {
            // TableScan as inner child of IndexJoin can return at most 1 tuple for each outer row.
            row_count: math::min(1.0, count_after_access),
            stats_version: stats_of(ds).stats_version,
            // NDV would not be used in cost computation of IndexJoin, set leave it as default nil.
            ..Default::default()
        })));
        if let Some(used_stats) = ctx.vars.stmt_ctx().get_used_stats_info(false)
            && let Some(used_info) = used_stats.get_used_info(ts.physical_table_id)
        {
            ts.used_stats_info = Some(used_info);
        }
        let mut cop_task = CopTask {
            index_plan_finished: true,
            tbl_col_hists: ds.tbl_col_hists.clone(),
            keep_order: ts.keep_order,
            ..Default::default()
        };
        let part_info = Arc::new(PhysPlanPartInfo {
            pruning_conds: ds.all_conds.clone(),
            partition_names: ds.partition_names.clone(),
            columns: ds.tbl_cols.clone(),
            column_names: ds.part_column_names(&ctx.arena),
        });
        cop_task.phys_plan_part_info = Some(Arc::clone(&part_info));
        ts.plan_part_info = Some(part_info);
        let sel_stats = Arc::new(stats_of_phys(&ts).scale(selectivity));
        add_pushed_down_selection(ts, ctx, &mut cop_task, sel_stats)?;
        cop_task
    };
    construct_index_join_inner_side_task_with_agg_check(p, ctx, prop, cop_task, None, wrapper)
}

/// `TableAsName.L`, which Go dereferences without a check (the builder always sets it).
// glue: Go's nil pointer dereference
fn as_name_l(name: &Option<tidb_parser::model::CIStr>) -> &str {
    &name
        .as_ref()
        .expect("runtime error: invalid memory address or nil pointer dereference")
        .l
}

/// `p.StatsInfo()` of a physical plan, which Go dereferences without a check.
// glue: Go's nil pointer dereference
fn stats_of_phys(p: &dyn PhysicalPlan) -> &Arc<StatsInfo> {
    p.stats_info()
        .expect("runtime error: invalid memory address or nil pointer dereference")
}

/// Go's nil task is `Ok(None)`.
// go: constructIndexJoinInnerSideTask L1 [M-CTX]
fn construct_index_join_inner_side_task(
    ctx: &PlanCtx<'_>,
    cur_task: Task,
    prop: &PhysicalProperty,
    zipped_children: &[PlanId],
    skip_agg: bool,
) -> Result<Option<Task>, Error> {
    let mut cur_task = cur_task;
    for i in (0..zipped_children.len()).rev() {
        let child = ctx.arena.get(zipped_children[i]);
        let cur_plan = cur_task.plan().cloned();
        match child.kind() {
            LogicalKind::UnionScan => {
                let x = child
                    .as_any()
                    .downcast_ref::<LogicalUnionScan>()
                    .expect("a LogicalUnionScan node");
                cur_task = attach2_task(
                    ctx,
                    construct_inner_union_scan(ctx, prop, Some(x), cur_plan),
                    &[cur_task],
                )?;
            }
            LogicalKind::Projection => {
                let x = child
                    .as_any()
                    .downcast_ref::<LogicalProjection>()
                    .expect("a LogicalProjection node");
                cur_task = attach2_task(
                    ctx,
                    construct_inner_proj(ctx, prop, Some(x), cur_plan),
                    &[cur_task],
                )?;
            }
            LogicalKind::Selection => {
                let x = child
                    .as_any()
                    .downcast_ref::<LogicalSelection>()
                    .expect("a LogicalSelection node");
                cur_task = attach2_task(
                    ctx,
                    construct_inner_sel(ctx, prop, Some(x), cur_plan),
                    &[cur_task],
                )?;
            }
            LogicalKind::Aggregation => {
                if skip_agg {
                    continue;
                }
                let x = child
                    .as_any()
                    .downcast_ref::<LogicalAggregation>()
                    .expect("a LogicalAggregation node");
                cur_task = attach2_task(
                    ctx,
                    construct_inner_agg(ctx, prop, Some(x), cur_plan),
                    &[cur_task],
                )?;
            }
            // Go's switch has no default arm (the wrapper only holds the kinds above).
            _ => {}
        }
        if cur_task.invalid() {
            return Ok(None);
        }
    }
    Ok(Some(cur_task))
}

/// Go returns the child plan for a nil aggregation, which no caller passes; a nil child plan
/// is a nil pointer dereference.
// go: constructInnerAgg L1 [M-CTX]
fn construct_inner_agg(
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
    logical_agg: Option<&LogicalAggregation>,
    child: Option<PhysicalPlanRef>,
) -> PhysicalPlanRef {
    let Some(logical_agg) = logical_agg else {
        return nil_task(child);
    };
    let mut physical_hash_agg = new_physical_hash_agg(
        ctx,
        logical_agg,
        logical_agg.base().plan.stats_info().cloned(),
        Some(Arc::new(prop.clone())),
    );
    physical_hash_agg.set_schema(logical_agg.schema(&ctx.arena).clone_schema());
    Arc::new(physical_hash_agg)
}

// go: constructInnerSel L1 [M-CTX]
fn construct_inner_sel(
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
    sel: Option<&LogicalSelection>,
    child: Option<PhysicalPlanRef>,
) -> PhysicalPlanRef {
    let Some(sel) = sel else {
        return nil_task(child);
    };
    let physical_sel = PhysicalSelection {
        conditions: sel.conditions.clone().into(),
        ..Default::default()
    }
    .init(
        ctx,
        sel.base().plan.stats_info().cloned(),
        sel.query_block_offset(),
        vec![Some(Arc::new(prop.clone()))],
    );
    Arc::new(physical_sel)
}

// go: constructInnerProj L1 [M-CTX]
fn construct_inner_proj(
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
    proj: Option<&LogicalProjection>,
    child: Option<PhysicalPlanRef>,
) -> PhysicalPlanRef {
    let Some(proj) = proj else {
        return nil_task(child);
    };
    let mut physical_proj = PhysicalProjection {
        exprs: proj.exprs.clone().into(),
        calculate_no_delay: proj.calculate_no_delay,
        ..Default::default()
    }
    .init(
        ctx,
        proj.base().plan.stats_info().cloned(),
        proj.query_block_offset(),
        vec![Some(Arc::new(prop.clone()))],
    );
    physical_proj.set_schema(proj.schema(&ctx.arena).clone_schema());
    Arc::new(physical_proj)
}

/// constructInnerUnionScan builds the `PhysicalUnionScan` over an index join's inner reader
/// (`exhaust_physical_plans.go:1190`).
// go: constructInnerUnionScan L1 [M-CTX]
fn construct_inner_union_scan(
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
    us: Option<&LogicalUnionScan>,
    child_plan: Option<PhysicalPlanRef>,
) -> PhysicalPlanRef {
    let Some(us) = us else {
        return nil_task(child_plan);
    };
    let stats = child_plan.as_deref().and_then(|c| c.stats_info().cloned());
    // Use `reader.StatsInfo()` instead of `us.StatsInfo()` because it should be more accurate.
    let physical_union_scan = PhysicalUnionScan {
        conditions: us.conditions.clone(),
        handle_cols: us.handle_cols.clone(),
        ..Default::default()
    }
    .init(
        ctx,
        stats,
        us.query_block_offset(),
        vec![Some(Arc::new(prop.clone()))],
    );
    Arc::new(physical_union_scan)
}

/// getColsNDVLowerBoundFromHistColl tries to get a lower bound of the NDV of columns (whose uniqueIDs are colUIDs).
///
/// Go ranges over the `Idx2ColUniqueIDs` map (a random order); the map here is ordered by
/// index id, so the first matching index in id order wins (the index join spec's known
/// differences).
// go: getColsNDVLowerBoundFromHistColl L1
fn get_cols_ndv_lower_bound_from_hist_coll(
    col_uids: &mut [i64],
    hist_coll: Option<&HistColl>,
) -> i64 {
    let Some(hist_coll) = hist_coll else {
        return -1;
    };
    if col_uids.is_empty() {
        return -1;
    }

    // 1. Try to get NDV from column stats if it's a single column.
    if col_uids.len() == 1 && hist_coll.col_num() > 0 {
        let uid = col_uids[0];
        if let Some(col_stats) = hist_coll.get_col(uid)
            && col_stats.is_stats_initialized()
        {
            return col_stats.histogram.ndv;
        }
    }

    col_uids.sort();

    // 2. Try to get NDV from index stats.
    // Note that we don't need to specially handle prefix index here, because the NDV of a prefix index is
    // equal or less than the corresponding normal index, and that's safe here since we want a lower bound.
    for (&idx_id, idx_cols) in &hist_coll.idx2_col_unique_ids {
        if idx_cols.len() != col_uids.len() {
            continue;
        }
        let mut ordered_idx_cols = idx_cols.clone();
        ordered_idx_cols.sort();
        if ordered_idx_cols != *col_uids {
            continue;
        }
        if let Some(idx_stats) = hist_coll.get_idx(idx_id)
            && idx_stats.is_stats_initialized()
        {
            return idx_stats.histogram.ndv;
        }
    }

    // TODO: if there's an index that contains the expected columns, we can also make use of its NDV.
    // For example, NDV(a,b,c) / NDV(c) is a safe lower bound of NDV(a,b).

    // 3. If we still haven't got an NDV, we use the maximum NDV in the column stats as a lower bound.
    let mut max_ndv: i64 = -1;
    for &uid in col_uids.iter() {
        let Some(col_stats) = hist_coll.get_col(uid) else {
            continue;
        };
        if !col_stats.is_stats_initialized() {
            continue;
        }
        max_ndv = max_ndv.max(col_stats.histogram.ndv);
    }
    max_ndv
}

/// constructInnerIndexScanTask is specially used to construct the inner plan for PhysicalIndexJoin.
///
/// Go's nil task is `Ok(None)`; `Err` is a boundary of an unported estimator. Go logs an
/// error of `addPushedDownSelection` and returns nil; a boundary error is returned instead.
// go: constructInnerIndexScanTask L1 [M-CTX]
#[allow(clippy::too_many_arguments)]
fn construct_inner_index_scan_task(
    p: &LogicalJoin,
    ctx: &mut PlanCtx<'_>,
    prop: &PhysicalProperty,
    wrapper: &IndexJoinInnerChildWrapper,
    path: &Arc<AccessPath>,
    ranges: &[Range],
    filter_conds: &[ExprRef],
    _inner_join_keys: &[Arc<Column>],
    idx_offset2join_key_offset: &[isize],
    range_info: String,
    keep_order: bool,
    desc: bool,
    row_count: f64,
    max_one_row: bool,
) -> Result<Option<Task>, Error> {
    let mut row_count = row_count;
    let cop = {
        let ctx: &PlanCtx<'_> = ctx;
        let ds = ctx
            .arena
            .downcast_ref::<DataSource>(wrapper.ds)
            .expect("a DataSource node");
        // If `ds.TableInfo.GetPartitionInfo() != nil`,
        // it means the data source is a partition table reader.
        // If the inner task need to keep order, the partition table reader can't satisfy it.
        if keep_order && ds.table_info.get_partition_info().is_some() {
            return Ok(None);
        }
        let mut is = PhysicalIndexScan {
            table: Arc::clone(&ds.table_info),
            table_as_name: ds.table_as_name.clone(),
            db_name: ds.db_name.clone(),
            columns: ds.columns.clone(),
            index: Arc::clone(
                path.index
                    .as_ref()
                    .expect("runtime error: invalid memory address or nil pointer dereference"),
            ),
            idx_cols: path.idx_cols.clone().into(),
            idx_col_lens: path.idx_col_lens.clone().into(),
            data_source_schema: Some(ds.schema(&ctx.arena).clone_schema()),
            keep_order,
            ranges: ranges.to_vec(),
            range_info,
            desc,
            is_partition: ds.partition_def_idx.is_some(),
            physical_table_id: ds.physical_table_id,
            tbl_col_hists: ds.tbl_col_hists.clone(),
            pk_is_handle_col: ds.get_pk_is_handle_col(ctx),
            not_always_valid: path.part_idx_cond_not_always_valid,
            ..Default::default()
        }
        .init(ctx, ds.query_block_offset());
        let mut cop = CopTask {
            tbl_col_hists: ds.tbl_col_hists.clone(),
            tbl_cols: ds.tbl_cols.clone(),
            keep_order: is.keep_order,
            ..Default::default()
        };
        cop.phys_plan_part_info = Some(Arc::new(PhysPlanPartInfo {
            pruning_conds: ds.all_conds.clone(),
            partition_names: ds.partition_names.clone(),
            columns: ds.tbl_cols.clone(),
            column_names: ds.part_column_names(&ctx.arena),
        }));
        if !path.is_single_scan {
            // On this way, it's double read case.
            let mut ts = PhysicalTableScan {
                columns: ds.columns.clone(),
                table: Arc::clone(&is.table),
                table_as_name: ds.table_as_name.clone(),
                db_name: ds.db_name.clone(),
                is_partition: ds.partition_def_idx.is_some(),
                physical_table_id: ds.physical_table_id,
                tbl_cols: ds.tbl_cols.clone(),
                tbl_col_hists: ds.tbl_col_hists.clone(),
                ..Default::default()
            }
            .init(ctx, ds.query_block_offset());
            ts.set_schema(
                is.data_source_schema
                    .as_ref()
                    .expect("dataSourceSchema is set above")
                    .clone_schema(),
            );
            if ds.table_info.is_common_handle {
                let Some(crate::util::HandleCols::Common(common_handle)) = &ds.handle_cols else {
                    panic!("interface conversion: util.HandleCols is not *util.CommonHandleCols");
                };
                for col in common_handle.get_columns() {
                    if ts.schema().column_index(col) == -1 {
                        ts.sp.schema_mut().append([Arc::clone(col)]);
                        ts.columns.push(Arc::new(col.to_info()));
                        cop.need_extra_proj = true;
                    }
                }
            }
            // We set `StatsVersion` here and fill other fields in `(*copTask).finishIndexPlan`. Since `copTask.indexPlan` may
            // change before calling `(*copTask).finishIndexPlan`, we don't know the stats information of `ts` currently and on
            // the other hand, it may be hard to identify `StatsVersion` of `ts` in `(*copTask).finishIndexPlan`.
            ts.set_stats(Some(Arc::new(StatsInfo {
                stats_version: ds
                    .table_stats
                    .as_ref()
                    .expect("runtime error: invalid memory address or nil pointer dereference")
                    .stats_version,
                ..Default::default()
            })));
            if let Some(used_stats) = ctx.vars.stmt_ctx().get_used_stats_info(false)
                && let Some(used_info) = used_stats.get_used_info(ts.physical_table_id)
            {
                ts.used_stats_info = Some(used_info);
            }
            // If inner cop task need keep order, the extraHandleCol should be set.
            if cop.keep_order && !ds.table_info.is_common_handle {
                let (col, need_extra_proj) = ts.append_extra_handle_col(ds, ctx);
                cop.extra_handle_col = Some(col);
                cop.need_extra_proj = cop.need_extra_proj || need_extra_proj;
            }
            if cop.need_extra_proj {
                cop.origin_schema = Some(Arc::new(ds.schema(&ctx.arena).clone_schema()));
            }
            cop.table_plan = Some(Arc::new(ts));
        }
        if cop.table_plan.is_some() && ds.table_info.is_common_handle {
            cop.common_handle_cols = ds.common_handle_cols.clone();
        }
        let mut idx_expr_cols = path.full_idx_cols.clone();
        idx_expr_cols.extend(ds.common_handle_cols.iter().map(|c| Some(Arc::clone(c))));
        is.init_schema(ctx, &idx_expr_cols, cop.table_plan.is_some());
        let (index_conds, tbl_conds) = split_index_filter_conditions(
            ds,
            ctx,
            filter_conds,
            &path.full_idx_cols,
            &path.full_idx_col_lens,
        );

        // Note: due to a regression in JOB workload, we use the optimizer fix control to enable this for now.
        //
        // Because we are estimating an average row count of the inner side corresponding to each row from the outer side,
        // the estimated row count of the IndexScan should be no larger than (total row count / NDV of join key columns).
        // We can calculate the lower bound of the NDV therefore we can get an upper bound of the row count here.
        let mut row_count_upper_bound = -1.0;
        let fix_control_ok = fixcontrol::get_bool_with_default(
            ctx.vars.get_optimizer_fix_control_map(),
            fixcontrol::Fix44855,
            false,
        );
        if fix_control_ok && let Some(table_stats) = &ds.table_stats {
            let mut used_col_ids: Vec<i64> = Vec::new();
            // We only consider columns in this index that (1) are used to probe as join key,
            // and (2) are not prefix column in the index (for which we can't easily get a lower bound)
            for (idx_offset, &join_key_offset) in idx_offset2join_key_offset.iter().enumerate() {
                if join_key_offset < 0
                    || path.full_idx_col_lens[idx_offset] != UnspecifiedLength
                    || path.full_idx_cols[idx_offset].is_none()
                {
                    continue;
                }
                used_col_ids.push(
                    path.full_idx_cols[idx_offset]
                        .as_ref()
                        .expect("checked above")
                        .unique_id,
                );
            }
            let join_key_ndv = get_cols_ndv_lower_bound_from_hist_coll(
                &mut used_col_ids,
                table_stats.hist_coll.as_deref(),
            );
            if join_key_ndv > 0 {
                row_count_upper_bound = table_stats.row_count / join_key_ndv as f64;
            }
        }

        if row_count_upper_bound > 0.0 {
            row_count = math::min(row_count, row_count_upper_bound);
        }
        if max_one_row {
            // Theoretically, this line is unnecessary because row count estimation of join should guarantee rowCount is not larger
            // than 1.0; however, there may be rowCount larger than 1.0 in reality, e.g, pseudo statistics cases, which does not reflect
            // unique constraint in NDV.
            row_count = math::min(row_count, 1.0);
        }
        let mut tmp_path = AccessPath {
            index_filters: index_conds.clone(),
            table_filters: tbl_conds.clone(),
            count_after_index: row_count,
            count_after_access: row_count,
            ..Default::default()
        };
        // Assume equal conditions used by index join and other conditions are independent.
        if !tbl_conds.is_empty() {
            let selectivity =
                inner_side_selectivity(ctx, ds, &tbl_conds, as_name_l(&ds.table_as_name))?;
            // rowCount is computed from result row count of join, which has already accounted the filters on DataSource,
            // i.e, rowCount equals to `countAfterIndex * selectivity`.
            let mut cnt = row_count / selectivity;
            if row_count_upper_bound > 0.0 {
                cnt = math::min(cnt, row_count_upper_bound);
            }
            if max_one_row {
                cnt = math::min(cnt, 1.0);
            }
            tmp_path.count_after_index = cnt;
            tmp_path.count_after_access = cnt;
        }
        if !index_conds.is_empty() {
            let selectivity =
                inner_side_selectivity(ctx, ds, &index_conds, as_name_l(&ds.table_as_name))?;
            let mut cnt = tmp_path.count_after_index / selectivity;
            if row_count_upper_bound > 0.0 {
                cnt = math::min(cnt, row_count_upper_bound);
            }
            if max_one_row {
                cnt = math::min(cnt, 1.0);
            }
            tmp_path.count_after_access = cnt;
        }
        let table_stats = ds
            .table_stats
            .as_ref()
            .expect("runtime error: invalid memory address or nil pointer dereference");
        is.set_stats(Some(
            table_stats.scale_by_expect_cnt(tmp_path.count_after_access),
        ));
        if let Some(used_stats) = ctx.vars.stmt_ctx().get_used_stats_info(false)
            && let Some(used_info) = used_stats.get_used_info(is.physical_table_id)
        {
            is.used_stats_info = Some(used_info);
        }
        let final_stats = table_stats.scale_by_expect_cnt(row_count);
        if let Err(err) = is.add_pushed_down_selection(ctx, &mut cop, ds, &tmp_path, final_stats) {
            if tidb_base::blocked::blocked_by(&err).is_some() {
                return Err(err);
            }
            tidb_base::log_warn!(
                "unexpected error happened during addPushedDownSelection function",
                "error" => &err,
            );
            return Ok(None);
        }
        cop
    };
    construct_index_join_inner_side_task_with_agg_check(p, ctx, prop, cop, Some(path), wrapper)
}

// construct the inner join task by inner child plan tree
// The Logical include two parts: logicalplan->physicalplan, physicalplan->task
// Step1: whether agg can be pushed down to coprocessor
//
//	Step1.1: If the agg can be pushded down to coprocessor, we will build a copTask and attach the agg to the copTask
//	There are two kinds of agg: stream agg and hash agg. Stream agg depends on some conditions, such as the group by cols
//
// Step2: build other inner plan node to task
//
/// Go's nil task is `Ok(None)`. The stream aggregation writes the index scan (and the table
/// scan of a double read) inside the cop task through the plan `Arc`s (`make_mut_plan`).
// go: constructIndexJoinInnerSideTaskWithAggCheck L1 [M-CTX, M-PLAN]
fn construct_index_join_inner_side_task_with_agg_check(
    _p: &LogicalJoin,
    ctx: &mut PlanCtx<'_>,
    prop: &PhysicalProperty,
    mut ds_cop_task: CopTask,
    path: Option<&Arc<AccessPath>>,
    wrapper: &IndexJoinInnerChildWrapper,
) -> Result<Option<Task>, Error> {
    let mut la: Option<PlanId> = None;
    let mut can_push_agg_to_cop = false;
    if let Some(&last) = wrapper.zipped_children.last()
        && ctx.arena.get(last).kind() == LogicalKind::Aggregation
    {
        la = Some(last);
        can_push_agg_to_cop = true;
        let agg = ctx
            .arena
            .downcast_ref::<LogicalAggregation>(last)
            .expect("a LogicalAggregation node");
        if agg.has_distinct() {
            // TODO: remove AllowDistinctAggPushDown after the cost estimation of distinct pushdown is implemented.
            // If AllowDistinctAggPushDown is set to true, we should not consider RootTask.
            if !ctx.vars.allow_distinct_agg_push_down {
                can_push_agg_to_cop = false;
            }
        }
    }

    // If the bottom plan is not aggregation or the aggregation can't be pushed to coprocessor, we will construct a root task directly.
    if !can_push_agg_to_cop {
        let result = ds_cop_task.convert_to_root_task(ctx)?;
        return construct_index_join_inner_side_task(
            ctx,
            result,
            prop,
            &wrapper.zipped_children,
            false,
        );
    }
    let la_id = la.expect("set with canPushAggToCop");

    let mut num_agg = 0;
    for &child in &wrapper.zipped_children {
        if ctx.arena.get(child).kind() == LogicalKind::Aggregation {
            num_agg += 1;
        }
    }
    if num_agg > 1 {
        // can't support this case now (upstream issue `61669`).
        return Ok(Some(Task::invalid_task()));
    }

    // Try stream aggregation first.
    // We will choose the stream aggregation if the following conditions are met:
    // 1. Force hint stream agg by /*+ stream_agg() */
    // 2. Other conditions copy from getStreamAggs() in exhaust_physical_plans.go
    let (_, mut prefer_stream) = with_detached(ctx, la_id, |n, ctx| {
        n.as_any_mut()
            .downcast_mut::<LogicalAggregation>()
            .expect("a LogicalAggregation node")
            .reset_hint_if_conflicted(ctx)
    });
    let ctx: &PlanCtx<'_> = ctx;
    let la = ctx
        .arena
        .downcast_ref::<LogicalAggregation>(la_id)
        .expect("a LogicalAggregation node");
    let ds = ctx
        .arena
        .downcast_ref::<DataSource>(wrapper.ds)
        .expect("a DataSource node");
    for agg_func in &la.agg_funcs {
        if agg_func.mode == AggFunctionMode::FinalMode {
            prefer_stream = false;
            break;
        }
    }
    // group by a + b is not interested in any order.
    let group_by_cols = la.get_group_by_cols();
    if group_by_cols.len() != la.group_by_items.len() {
        prefer_stream = false;
    }
    if la.has_distinct() && !la.distinct_args_meets_property(ctx) {
        prefer_stream = false;
    }
    // sort items must be the super set of group by items
    if let Some(path) = path
        && let Some(index) = &path.index
        && !index.mv_index
        && ds.table_info.get_partition_info().is_none()
    {
        if path.idx_cols.len() < group_by_cols.len() {
            prefer_stream = false;
        } else {
            let ectx = ctx.eval_ctx();
            for (i, groupby_col) in group_by_cols.iter().enumerate() {
                if path.idx_col_lens[i] != UnspecifiedLength
                    || !groupby_col.equal_by_expr_and_id(&*ectx, &path.idx_cols[i])
                {
                    prefer_stream = false;
                }
            }
        }
    } else {
        prefer_stream = false;
    }

    // build physical agg and attach to task
    let mut agg_task: Option<Task> = None;
    // build stream agg and change ds keep order to true
    let mut stats = Arc::clone(stats_of(la));
    if let Some(index_plan) = &ds_cop_task.index_plan {
        stats = stats.scale_by_expect_cnt(stats_of_phys(index_plan.as_ref()).row_count);
    } else if let Some(table_plan) = &ds_cop_task.table_plan {
        stats = stats.scale_by_expect_cnt(stats_of_phys(table_plan.as_ref()).row_count);
    }
    'build_hash_agg: {
        if !prefer_stream {
            break 'build_hash_agg;
        }
        let new_gby_items = la.group_by_items.clone();
        let new_agg_funcs = la.agg_funcs.clone();
        let mut stream_agg = BasePhysicalAgg {
            group_by_items: new_gby_items,
            agg_funcs: new_agg_funcs,
            ..Default::default()
        }
        .init_for_stream(
            ctx,
            Some(Arc::clone(stats_of(la))),
            la.query_block_offset(),
            vec![Some(Arc::new(prop.clone()))],
        );
        stream_agg.set_schema(la.schema(&ctx.arena).clone_schema());
        // change to keep order for index scan and dsCopTask
        if ds_cop_task.index_plan.is_none() {
            break 'build_hash_agg;
        }
        // get the index scan from dsCopTask.indexPlan
        let index_plan = ds_cop_task.index_plan.as_ref().expect("checked above");
        let has_index_scan = index_plan.as_any().is::<PhysicalIndexScan>()
            || (index_plan.children().len() == 1
                && index_plan.children()[0].as_any().is::<PhysicalIndexScan>());
        // The double read case should change the table plan together if we want to build stream agg,
        // so it need to find out the table scan
        // Try to get the physical table scan from dsCopTask.tablePlan
        // now, we only support the pattern tablescan and tablescan+selection
        let mut has_table_scan = false;
        if let Some(table_plan) = &ds_cop_task.table_plan {
            has_table_scan = table_plan.as_any().is::<PhysicalTableScan>()
                || (table_plan.children().len() == 1
                    && table_plan.children()[0].as_any().is::<PhysicalTableScan>());
            // We may not be able to build stream agg, break here and directly build hash agg
            if !has_table_scan {
                break 'build_hash_agg;
            }
        }
        if has_index_scan {
            write_scan_in_place::<PhysicalIndexScan>(
                ds_cop_task.index_plan.as_mut().expect("checked above"),
                |is| is.keep_order = true,
            );
            ds_cop_task.keep_order = true;
            // Fix upstream issue `60297`, if index lookup(double read) as build side and table key is not common handle(row_id),
            // we need to reset extraHandleCol and needExtraProj.
            // The reason why the reset cop task needs to be specially modified here is that:
            // The cop task has been constructed in the previous logic,
            // but it was not possible to determine whether the stream agg was needed (that is, whether keep order was true).
            // Therefore, when updating the keep order, the relevant properties in the cop task need to be modified at the same time.
            // The following code is copied from the logic when keep order is true in function constructDS2IndexScanTask.
            if let Some(table_plan) = ds_cop_task
                .table_plan
                .as_mut()
                .filter(|_| has_table_scan && !ds.table_info.is_common_handle)
            {
                let mut appended = None;
                write_scan_in_place::<PhysicalTableScan>(table_plan, |ts| {
                    appended = Some(ts.append_extra_handle_col(ds, ctx))
                });
                let (col, need_extra_proj) = appended.expect("the table scan was written");
                ds_cop_task.extra_handle_col = Some(col);
                ds_cop_task.need_extra_proj = ds_cop_task.need_extra_proj || need_extra_proj;
            }
            if ds_cop_task.need_extra_proj {
                ds_cop_task.origin_schema = Some(Arc::new(ds.schema(&ctx.arena).clone_schema()));
            }
            stream_agg.set_stats(Some(Arc::clone(&stats)));
            agg_task = Some(attach2_task(
                ctx,
                Arc::new(stream_agg),
                &[Task::Cop(ds_cop_task.clone())],
            )?);
        }
    }

    // build hash agg, when the stream agg is illegal such as the order by prop is not matched
    let agg_task = match agg_task {
        Some(t) => t,
        None => {
            let mut physical_hash_agg =
                new_physical_hash_agg(ctx, la, Some(stats), Some(Arc::new(prop.clone())));
            physical_hash_agg.set_schema(la.schema(&ctx.arena).clone_schema());
            attach2_task(ctx, Arc::new(physical_hash_agg), &[Task::Cop(ds_cop_task)])?
        }
    };

    // build other inner plan node to task
    let Task::Root(result) = agg_task else {
        return Ok(None);
    };
    construct_index_join_inner_side_task(
        ctx,
        Task::Root(result),
        prop,
        &wrapper.zipped_children,
        true,
    )
}

/// Writes the scan `T` that is `plan` itself or its only child, in place (Go writes the
/// scan through the pointer it type-asserted out of the cop task's plan).
// glue: M-PLAN (Go writes the scan through the pointer it type-asserted)
fn write_scan_in_place<T: PhysicalPlan + 'static>(
    plan: &mut PhysicalPlanRef,
    f: impl FnOnce(&mut T),
) {
    if plan.as_any().is::<T>() {
        f(make_mut_plan(plan)
            .as_any_mut()
            .downcast_mut::<T>()
            .expect("checked above"));
        return;
    }
    let mut f = Some(f);
    crate::physicalop::map_children(plan, |mut child| {
        if child.as_any().is::<T>()
            && let Some(f) = f.take()
        {
            f(make_mut_plan(&mut child)
                .as_any_mut()
                .downcast_mut::<T>()
                .expect("checked above"));
        }
        child
    });
}

// go: filterIndexJoinBySessionVars L1 [M-CTX]
fn filter_index_join_by_session_vars(
    sc: &PlanCtx<'_>,
    mut index_joins: Vec<PhysicalPlanRef>,
) -> Vec<PhysicalPlanRef> {
    if sc.vars.enable_index_merge_join {
        return index_joins;
    }
    for i in (0..index_joins.len()).rev() {
        if index_joins[i].kind() == PhysicalKind::IndexMergeJoin {
            index_joins.remove(i);
        }
    }
    index_joins
}

/// `joinLeft`.
const JOIN_LEFT: isize = 0;
/// `joinRight`.
const JOIN_RIGHT: isize = 1;
/// `indexJoinMethod`.
const INDEX_JOIN_METHOD: isize = 0;
/// `indexHashJoinMethod`.
const INDEX_HASH_JOIN_METHOD: isize = 1;
/// `indexMergeJoinMethod`.
const INDEX_MERGE_JOIN_METHOD: isize = 2;

/// Returns Go's `(innerSide, joinMethod, ok)`.
// go: getIndexJoinSideAndMethod L1 [M-IFACE]
fn get_index_join_side_and_method(join: &dyn PhysicalPlan) -> (isize, isize, bool) {
    let (inner_idx, join_method) = match join.kind() {
        PhysicalKind::IndexJoin => {
            let ij = join
                .as_any()
                .downcast_ref::<PhysicalIndexJoin>()
                .expect("a PhysicalIndexJoin");
            (ij.get_inner_child_idx(), INDEX_JOIN_METHOD)
        }
        PhysicalKind::IndexHashJoin => {
            let ij = join
                .as_any()
                .downcast_ref::<PhysicalIndexHashJoin>()
                .expect("a PhysicalIndexHashJoin");
            (ij.get_inner_child_idx(), INDEX_HASH_JOIN_METHOD)
        }
        PhysicalKind::IndexMergeJoin => {
            let ij = join
                .as_any()
                .downcast_ref::<PhysicalIndexMergeJoin>()
                .expect("a PhysicalIndexMergeJoin");
            (ij.get_inner_child_idx(), INDEX_MERGE_JOIN_METHOD)
        }
        _ => return (0, 0, false),
    };
    let mut inner_side = JOIN_LEFT;
    if inner_idx == 1 {
        inner_side = JOIN_RIGHT;
    }
    (inner_side, join_method, true)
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

/// tryToGetIndexJoin returns all available index join plans, and the second returned value indicates whether this plan is enforced by hints.
///
/// `Err` is a boundary of an unported dependency (an estimator, the hint restore of the
/// warning of an inapplicable index join hint).
// go: tryToGetIndexJoin L1 [M-CTX]
fn try_to_get_index_join(
    p: &LogicalJoin,
    ctx: &mut PlanCtx<'_>,
    prop: &PhysicalProperty,
    enable_ratio_prune: bool,
) -> Result<(Vec<PhysicalPlanRef>, bool), Error> {
    // supportLeftOuter and supportRightOuter indicates whether this type of join
    // supports the left side or right side to be the outer side.
    let (mut support_left_outer, mut support_right_outer) = (false, false);
    match p.join_type {
        JoinType::SemiJoin
        | JoinType::AntiSemiJoin
        | JoinType::LeftOuterSemiJoin
        | JoinType::AntiLeftOuterSemiJoin
        | JoinType::LeftOuterJoin => support_left_outer = true,
        JoinType::RightOuterJoin => support_right_outer = true,
        JoinType::InnerJoin => (support_left_outer, support_right_outer) = (true, true),
    }
    let mut candidates: Vec<PhysicalPlanRef> = Vec::with_capacity(2);
    if support_left_outer {
        candidates.extend(get_index_join_by_outer_idx(
            p,
            ctx,
            prop,
            0,
            enable_ratio_prune,
        )?);
    }
    if support_right_outer {
        candidates.extend(get_index_join_by_outer_idx(
            p,
            ctx,
            prop,
            1,
            enable_ratio_prune,
        )?);
    }

    // Handle hints and variables about index join.
    // The priority is: force hints like TIDB_INLJ > filter hints like NO_INDEX_JOIN > variables.
    // Handle hints conflict first.
    let stmt_ctx = ctx.vars.stmt_ctx();
    if p.prefer_any(&[PreferLeftAsINLJInner, PreferRightAsINLJInner])
        && p.prefer_any(&[PreferNoIndexJoin])
    {
        stmt_ctx.set_hint_warning(
            "Some INL_JOIN and NO_INDEX_JOIN hints conflict, NO_INDEX_JOIN may be ignored",
        );
    }
    if p.prefer_any(&[PreferLeftAsINLHJInner, PreferRightAsINLHJInner])
        && p.prefer_any(&[PreferNoIndexHashJoin])
    {
        stmt_ctx.set_hint_warning(
            "Some INL_HASH_JOIN and NO_INDEX_HASH_JOIN hints conflict, NO_INDEX_HASH_JOIN may be ignored",
        );
    }
    if p.prefer_any(&[PreferLeftAsINLMJInner, PreferRightAsINLMJInner])
        && p.prefer_any(&[PreferNoIndexMergeJoin])
    {
        stmt_ctx.set_hint_warning(
            "Some INL_MERGE_JOIN and NO_INDEX_MERGE_JOIN hints conflict, NO_INDEX_MERGE_JOIN may be ignored",
        );
    }

    let can_forced;
    (candidates, can_forced) = handle_force_index_join_hints(p, ctx, prop, candidates)?;
    if can_forced {
        return Ok((candidates, can_forced));
    }
    candidates = handle_filter_index_join_hints(p, candidates);
    Ok((filter_index_join_by_session_vars(ctx, candidates), false))
}

// go: handleFilterIndexJoinHints L1
fn handle_filter_index_join_hints(
    p: &LogicalJoin,
    candidates: Vec<PhysicalPlanRef>,
) -> Vec<PhysicalPlanRef> {
    if !p.prefer_any(&[
        PreferNoIndexJoin,
        PreferNoIndexHashJoin,
        PreferNoIndexMergeJoin,
    ]) {
        return candidates; // no filter index join hints
    }
    let mut filtered: Vec<PhysicalPlanRef> = Vec::with_capacity(candidates.len());
    for candidate in candidates {
        let (_, join_method, ok) = get_index_join_side_and_method(candidate.as_ref());
        if !ok {
            continue;
        }
        if (p.prefer_any(&[PreferNoIndexJoin]) && join_method == INDEX_JOIN_METHOD)
            || (p.prefer_any(&[PreferNoIndexHashJoin]) && join_method == INDEX_HASH_JOIN_METHOD)
            || (p.prefer_any(&[PreferNoIndexMergeJoin]) && join_method == INDEX_MERGE_JOIN_METHOD)
        {
            continue;
        }
        filtered.push(candidate);
    }
    filtered
}

/// handleForceIndexJoinHints handles the force index join hints and returns all plans that can satisfy the hints.
// go: handleForceIndexJoinHints L1 [M-CTX]
fn handle_force_index_join_hints(
    p: &LogicalJoin,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
    candidates: Vec<PhysicalPlanRef>,
) -> Result<(Vec<PhysicalPlanRef>, bool), Error> {
    if !p.prefer_any(&[
        PreferRightAsINLJInner,
        PreferRightAsINLHJInner,
        PreferRightAsINLMJInner,
        PreferLeftAsINLJInner,
        PreferLeftAsINLHJInner,
        PreferLeftAsINLMJInner,
    ]) {
        return Ok((candidates, false)); // no force index join hints
    }
    let mut forced: Vec<PhysicalPlanRef> = Vec::with_capacity(candidates.len());
    for candidate in &candidates {
        let (inner_side, join_method, ok) = get_index_join_side_and_method(candidate.as_ref());
        if !ok {
            continue;
        }
        if (p.prefer_any(&[PreferLeftAsINLJInner])
            && inner_side == JOIN_LEFT
            && join_method == INDEX_JOIN_METHOD)
            || (p.prefer_any(&[PreferRightAsINLJInner])
                && inner_side == JOIN_RIGHT
                && join_method == INDEX_JOIN_METHOD)
            || (p.prefer_any(&[PreferLeftAsINLHJInner])
                && inner_side == JOIN_LEFT
                && join_method == INDEX_HASH_JOIN_METHOD)
            || (p.prefer_any(&[PreferRightAsINLHJInner])
                && inner_side == JOIN_RIGHT
                && join_method == INDEX_HASH_JOIN_METHOD)
            || (p.prefer_any(&[PreferLeftAsINLMJInner])
                && inner_side == JOIN_LEFT
                && join_method == INDEX_MERGE_JOIN_METHOD)
            || (p.prefer_any(&[PreferRightAsINLMJInner])
                && inner_side == JOIN_RIGHT
                && join_method == INDEX_MERGE_JOIN_METHOD)
        {
            forced.push(Arc::clone(candidate));
        }
    }

    if !forced.is_empty() {
        return Ok((forced, true));
    }
    // Cannot find any valid index join plan with these force hints.
    // Print warning message if any hints cannot work.
    // If the required property is not empty, we will enforce it and try the hint again.
    // So we only need to generate warning message when the property is empty.
    if prop.is_sort_item_empty() {
        let (mut index_join_tables, mut index_hash_join_tables, mut index_merge_join_tables) =
            (&[][..], &[][..], &[][..]);
        if let Some(hint_info) = &p.hint_info {
            let t = &hint_info.index_join;
            (
                index_join_tables,
                index_hash_join_tables,
                index_merge_join_tables,
            ) = (&t.inlj_tables[..], &t.inlhj_tables[..], &t.inlmj_tables[..]);
        }
        let mut err_msg = String::new();
        if p.prefer_any(&[PreferLeftAsINLJInner, PreferRightAsINLJInner]) {
            // prefer index join
            err_msg = format!(
                "Optimizer Hint {} or {} is inapplicable",
                restore2_join_hint(HintINLJ, index_join_tables),
                restore2_join_hint(TiDBIndexNestedLoopJoin, index_join_tables)
            );
        } else if p.prefer_any(&[PreferLeftAsINLHJInner, PreferRightAsINLHJInner]) {
            // prefer index hash join
            err_msg = format!(
                "Optimizer Hint {} is inapplicable",
                restore2_join_hint(HintINLHJ, index_hash_join_tables)
            );
        } else if p.prefer_any(&[PreferLeftAsINLMJInner, PreferRightAsINLMJInner]) {
            // prefer index merge join
            err_msg = format!(
                "Optimizer Hint {} is inapplicable",
                restore2_join_hint(HintINLMJ, index_merge_join_tables)
            );
        }
        // Append inapplicable reason.
        if p.equal_conditions.is_empty() {
            err_msg.push_str(" without column equal ON condition");
        }
        // Generate warning message to client.
        ctx.vars.stmt_ctx().set_hint_warning(&err_msg);
    }
    Ok((candidates, false))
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
    if ctx.vars.is_mpp_allowed()
        && can_push_to_ti_flash
        && (subtree_has_tiflash_data_source(ctx, p.children())
            || has_mpp_join_hints(p.prefer_join_type))
    {
        // The shuffle / broadcast hints and preferMppBCJ choose among tryToGetMppHashJoin's
        // candidates (MPP joins, `DEF.MPP`). Pure TableDual subtrees (e.g. `UNION ALL` of
        // constants under `INTERSECT`/`EXCEPT`) never produce an MPP task in Go because
        // `LogicalTableDual::FindBestTask` always yields a `RootTask`; explicit MPP join
        // hints (`SHUFFLE_JOIN` / `BROADCAST_JOIN`) still enter `DEF.MPP` so they never
        // silently plan a root HashJoin where Go errors with 1815.
        // glue: blocked-by:DEF.MPP (tryToGetMppHashJoin: the MPP hash joins of a join TiFlash can run)
        return Err(blocked(
            "DEF.MPP",
            "tryToGetMppHashJoin (the MPP hash join candidates)",
        ));
    } else if !ctx.vars.is_mpp_allowed() || !can_push_to_ti_flash {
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

// go: exhaustPhysicalPlans4LogicalExpand L1 [M-CTX, M-IFACE]
pub fn exhaust_physical_plans4_logical_expand(
    p: &mut LogicalExpand,
    ctx: &mut PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Result<(Vec<PhysicalPlanRef>, bool), Error> {
    let ctx = &*ctx;
    // under the mpp task type, if the sort item is not empty, refuse it, cause expanded data doesn't support any sort items.
    if !prop.is_sort_item_empty() {
        // false, meaning we can add a sort enforcer.
        return Ok((Vec::new(), false));
    }
    // when TiDB Expand execution is introduced: we can deal with two kind of physical plans.
    // RootTaskType means expand should be run at TiDB node.
    //	(RootTaskType is the default option, we can also generate a mpp candidate for it)
    // MPPTaskType means expand should be run at TiFlash node.
    if prop.task_tp != RootTaskType && prop.task_tp != MppTaskType {
        return Ok((Vec::new(), true));
    }
    // now Expand mode can only be executed on TiFlash node.
    // Upper layer shouldn't expect any mpp partition from an Expand operator.
    // todo: data output from Expand operator should keep the origin data mpp partition.
    if prop.task_tp == MppTaskType && prop.mpp_partition_tp != AnyType {
        return Ok((Vec::new(), true));
    }
    let new_expand = |task_tp: TaskType| -> PhysicalPlanRef {
        let mut child_prop = prop.clone_essential_fields();
        child_prop.task_tp = task_tp;
        let mut expand = PhysicalExpand {
            grouping_sets: p.rollup_grouping_sets.clone(),
            level_exprs: p.level_exprs.clone().unwrap_or_default(),
            extra_grouping_col_names: p.extra_grouping_col_names.clone(),
            ..Default::default()
        }
        .init(
            ctx,
            Some(stats_of(p).scale_by_expect_cnt(prop.expected_cnt)),
            p.query_block_offset(),
            vec![Some(Arc::new(child_prop))],
        );
        expand.set_schema(p.schema(&ctx.arena).clone_schema());
        Arc::new(expand)
    };
    let mut physical_expands: Vec<PhysicalPlanRef> = Vec::new();
    // for property.RootTaskType and property.MppTaskType with no partition option, we can give an MPP Expand.
    let can_push_to_tiflash = p.can_push_to_cop(ctx, kv::TiFlash);
    if ctx.vars.is_mpp_allowed() && can_push_to_tiflash {
        physical_expands.push(new_expand(MppTaskType));
        // when the MppTaskType is required, we can return the physical plan directly.
        if prop.task_tp == MppTaskType {
            return Ok((physical_expands, true));
        }
    }
    // for property.RootTaskType, we can give a TiDB Expand.
    {
        let task_types = [
            CopSingleReadTaskType,
            CopMultiReadTaskType,
            MppTaskType,
            RootTaskType,
        ];
        for task_type in task_types {
            // require cop task type for children.F
            physical_expands.push(new_expand(task_type));
        }
    }
    Ok((physical_expands, true))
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
            exprs: p.exprs.clone().into(),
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
            conditions: p.conditions.clone().into(),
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
        let warn_err = tidb_base::errors::new_no_stack_error(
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

/// `GetHashJoin` constructs the inner hash-join skeleton embedded in `PhysicalApply`
/// (`pkg/planner/core/exhaust_physical_plans.go:2530-2532`).
// go: GetHashJoin L1 [M-CTX]
pub(crate) fn get_hash_join_for_apply(
    la: &crate::logicalop::LogicalApply,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> PhysicalHashJoin {
    get_hash_join(&la.join, ctx, prop, 1, false)
}

/// exhaustPhysicalPlans4LogicalApply generates the physical plan for a logical apply.
// go: exhaustPhysicalPlans4LogicalApply L1 [M-CTX, M-PLAN]
pub fn exhaust_physical_plans4_logical_apply(
    la: &mut crate::logicalop::LogicalApply,
    ctx: &mut PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Result<(Vec<PhysicalPlanRef>, bool), Error> {
    let child0 = la.children()[0];
    if !prop.all_cols_from_schema(ctx.arena.get(child0).schema(&ctx.arena)) || prop.is_flash_prop()
    {
        ctx.vars.raise_warning_when_mpp_enforced(
            "MPP mode may be blocked because operator `Apply` is not supported now.",
        );
        return Ok((Vec::new(), true));
    }
    if !prop.is_sort_item_empty() && ctx.vars.enable_parallel_apply {
        ctx.vars
            .stmt_ctx()
            .append_warning(tidb_base::errors::new_no_stack_error(
                "Parallel Apply rejects the possible order properties of its outer child currently",
            ));
        return Ok((Vec::new(), true));
    }
    disable_agg_push_down_to_cop(&mut ctx.arena, child0);
    let join = get_hash_join_for_apply(la, ctx, prop);
    let columns: Vec<Arc<Column>> = la
        .cor_cols
        .iter()
        .map(|c| Arc::new(c.column.clone()))
        .collect();
    let stats_info = la.base().plan.stats_info().cloned();
    let mut cache_hit_ratio = 0.0;
    if let Some(stats) = &stats_info
        && stats.row_count != 0.0
    {
        let (ndv, _) = crate::cardinality::ndv::estimate_cols_ndv_with_matched_len(
            &columns,
            la.schema(&ctx.arena),
            stats,
        );
        cache_hit_ratio = 1.0 - (ndv / stats.row_count);
    }
    let can_use_cache = cache_hit_ratio > 0.1 && ctx.vars.mem_quota_apply_cache > 0;
    let scaled_stats = stats_info.map(|s| s.scale_by_expect_cnt(prop.expected_cnt));
    let mut apply = crate::core::physical_plans::PhysicalApply {
        hash_join: join,
        outer_schema: la.cor_cols.clone(),
        can_use_cache,
        concurrency: 0,
    }
    .init(
        ctx,
        scaled_stats,
        la.query_block_offset(),
        vec![
            Some(Arc::new(PhysicalProperty {
                expected_cnt: f64::MAX,
                sort_items: prop.sort_items.clone(),
                cte_producer_status: prop.cte_producer_status,
                ..Default::default()
            })),
            Some(Arc::new(PhysicalProperty {
                expected_cnt: f64::MAX,
                cte_producer_status: prop.cte_producer_status,
                ..Default::default()
            })),
        ],
    );
    apply.set_schema(la.schema(&ctx.arena).clone_schema());
    Ok((vec![Arc::new(apply)], true))
}

/// exhaustPhysicalPlans4LogicalMaxOneRow generates the physical plan for a logical maxOneRow.
// go: exhaustPhysicalPlans4LogicalMaxOneRow L1 [M-CTX]
pub fn exhaust_physical_plans4_logical_max_one_row(
    p: &crate::logicalop::LogicalMaxOneRow,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Result<(Vec<PhysicalPlanRef>, bool), Error> {
    if !prop.is_sort_item_empty() || prop.is_flash_prop() {
        ctx.vars.raise_warning_when_mpp_enforced(
            "MPP mode may be blocked because operator `MaxOneRow` is not supported now.",
        );
        return Ok((Vec::new(), true));
    }
    let mor = crate::core::physical_plans::PhysicalMaxOneRow::default().init(
        ctx,
        p.base().plan.stats_info().cloned(),
        p.query_block_offset(),
        vec![Some(Arc::new(PhysicalProperty {
            expected_cnt: 2.0,
            cte_producer_status: prop.cte_producer_status,
            ..Default::default()
        }))],
    );
    Ok((vec![Arc::new(mor)], true))
}

// glue: check whether a logical subtree contains any DataSource with a TiFlash access path
pub(crate) fn subtree_has_tiflash_data_source(ctx: &PlanCtx<'_>, roots: &[PlanId]) -> bool {
    let mut stack = roots.to_vec();
    let mut visited_cte = std::collections::HashSet::new();
    while let Some(id) = stack.pop() {
        let node = ctx.arena.get(id);
        match node.kind() {
            LogicalKind::DataSource => {
                if let Some(ds) = node.as_any().downcast_ref::<DataSource>()
                    && ds
                        .possible_access_paths
                        .iter()
                        .any(|path| path.store_type == kv::TiFlash)
                {
                    return true;
                }
            }
            LogicalKind::CTE => {
                if let Some(cte) = node.as_any().downcast_ref::<crate::logicalop::LogicalCTE>() {
                    let cls = cte.cte.lock();
                    if visited_cte.insert(cls.id_for_storage) {
                        stack.push(cls.seed_part_logical_plan);
                        if let Some(rec) = cls.recursive_part_logical_plan {
                            stack.push(rec);
                        }
                    }
                }
            }
            _ => {}
        }
        stack.extend_from_slice(node.children());
    }
    false
}

/// exhaustPhysicalPlans4LogicalUnionAll generates the physical plan for a logical union all.
// go: exhaustPhysicalPlans4LogicalUnionAll L1 [M-CTX]
pub fn exhaust_physical_plans4_logical_union_all(
    p: &crate::logicalop::LogicalUnionAll,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Result<(Vec<PhysicalPlanRef>, bool), Error> {
    // UnionAll cannot pass any order; reject TiFlash non-MPP or non-empty sort items.
    if !prop.is_sort_item_empty() || (prop.is_flash_prop() && prop.task_tp != MppTaskType) {
        return Ok((Vec::new(), true));
    }
    // UnionAll can pass partition info, but for briefness, prevent it from pushing down.
    if prop.task_tp == MppTaskType && prop.mpp_partition_tp != crate::property::AnyType {
        return Ok((Vec::new(), true));
    }
    let can_use_mpp = ctx.vars.is_mpp_allowed() && can_push_to_cop_impl(p, ctx, kv::TiFlash, true);
    let make_child_props = |task_tp| -> Vec<Option<Arc<PhysicalProperty>>> {
        p.children()
            .iter()
            .map(|_| {
                Some(Arc::new(PhysicalProperty {
                    expected_cnt: prop.expected_cnt,
                    task_tp,
                    reject_sort: true,
                    cte_producer_status: prop.cte_producer_status,
                    ..Default::default()
                }))
            })
            .collect()
    };
    let ua_mpp = can_use_mpp && prop.task_tp == MppTaskType;
    let ch_req_props = make_child_props(if ua_mpp { MppTaskType } else { RootTaskType });
    let stats = p
        .base()
        .plan
        .stats_info()
        .map(|s| s.scale_by_expect_cnt(prop.expected_cnt));
    let mut ua = crate::core::physical_plans::PhysicalUnionAll {
        mpp: ua_mpp,
        ..Default::default()
    }
    .init(ctx, stats.clone(), p.query_block_offset(), ch_req_props);
    ua.set_schema(p.schema(&ctx.arena).clone_schema());
    if can_use_mpp && prop.task_tp == RootTaskType {
        let mpp_props = make_child_props(MppTaskType);
        let mut mpp_ua = crate::core::physical_plans::PhysicalUnionAll {
            mpp: true,
            ..Default::default()
        }
        .init(ctx, stats, p.query_block_offset(), mpp_props);
        mpp_ua.set_schema(p.schema(&ctx.arena).clone_schema());
        return Ok((vec![Arc::new(ua), Arc::new(mpp_ua)], true));
    }
    Ok((vec![Arc::new(ua)], true))
}

// go: tryToGetMppWindows L1 [M-CTX]
fn try_to_get_mpp_windows(
    lw: &crate::logicalop::LogicalWindow,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Result<Vec<PhysicalPlanRef>, Error> {
    if !prop.is_sort_item_all_for_partition() {
        return Ok(Vec::new());
    }
    if prop.task_tp != RootTaskType && prop.task_tp != MppTaskType {
        return Ok(Vec::new());
    }
    if prop.mpp_partition_tp == BroadcastType {
        return Ok(Vec::new());
    }

    {
        let mut all_supported = true;
        let pd_ctx = ctx.push_down_ctx()?;
        for window_func in &lw.window_func_descs {
            if !can_push_down_to_tiflash(window_func, &pd_ctx) {
                ctx.vars.raise_warning_when_mpp_enforced(&format!(
                    "MPP mode may be blocked because window function `{}` or its arguments are not supported now.",
                    window_func.name
                ));
                all_supported = false;
            } else if !is_push_down_enabled(&window_func.name, kv::TiFlash) {
                ctx.vars.raise_warning_when_mpp_enforced(&format!(
                    "MPP mode may be blocked because window function `{}` is blocked by blacklist, check `table mysql.expr_pushdown_blacklist;` for more information.",
                    window_func.name
                ));
                return Ok(Vec::new());
            }
        }
        if !all_supported {
            return Ok(Vec::new());
        }

        if let Some(frame) = &lw.frame
            && frame.tp == tidb_parser::ast::FrameType::Ranges
        {
            let eval_ctx = ctx.eval_ctx();
            let eval_state = tidb_expression::EvalState::default();
            let client = ctx.client.as_deref();
            if let Some(start) = &frame.start {
                if let Some(c) = client
                    && let Err(err) =
                        expressions_to_pb_list(&*eval_ctx, &eval_state, &start.calc_funcs, c)
                {
                    ctx.vars.raise_warning_when_mpp_enforced(&format!(
                        "MPP mode may be blocked because window function frame can't be pushed down, because {}",
                        String::from_utf8_lossy(&err.error())
                    ));
                    return Ok(Vec::new());
                }
                if !can_exprs_push_down(&pd_ctx, &start.calc_funcs, kv::TiFlash) {
                    ctx.vars.raise_warning_when_mpp_enforced(
                        "MPP mode may be blocked because window function frame can't be pushed down",
                    );
                    return Ok(Vec::new());
                }
            }
            if let Some(end) = &frame.end {
                if let Some(c) = client
                    && let Err(err) =
                        expressions_to_pb_list(&*eval_ctx, &eval_state, &end.calc_funcs, c)
                {
                    ctx.vars.raise_warning_when_mpp_enforced(&format!(
                        "MPP mode may be blocked because window function frame can't be pushed down, because {}",
                        String::from_utf8_lossy(&err.error())
                    ));
                    return Ok(Vec::new());
                }
                if !can_exprs_push_down(&pd_ctx, &end.calc_funcs, kv::TiFlash) {
                    ctx.vars.raise_warning_when_mpp_enforced(
                        "MPP mode may be blocked because window function frame can't be pushed down",
                    );
                    return Ok(Vec::new());
                }
            }

            let start_ok = frame
                .start
                .as_ref()
                .is_none_or(|s| lw.check_comparison_for_tiflash(ctx, s));
            let end_ok = frame
                .end
                .as_ref()
                .is_none_or(|e| lw.check_comparison_for_tiflash(ctx, e));
            if !start_ok || !end_ok {
                ctx.vars.raise_warning_when_mpp_enforced(
                    "MPP mode may be blocked because window function frame can't be pushed down, because Duration vs Datetime is invalid comparison as TiFlash can't handle it so far.",
                );
                return Ok(Vec::new());
            }
        }
    }

    let mut by_items = Vec::with_capacity(lw.partition_by.len() + lw.order_by.len());
    by_items.extend(lw.partition_by.iter().cloned());
    by_items.extend(lw.order_by.iter().cloned());
    let mut child_property = PhysicalProperty {
        expected_cnt: f64::MAX,
        can_add_enforcer: true,
        sort_items: by_items.clone(),
        task_tp: MppTaskType,
        sort_items_for_partition: by_items,
        cte_producer_status: prop.cte_producer_status,
        ..Default::default()
    };
    if !prop.is_prefix(&child_property) {
        return Ok(Vec::new());
    }

    if !lw.partition_by.is_empty() {
        let mut partition_cols = lw.get_partition_keys();
        // trying to match the required partitions.
        if prop.mpp_partition_tp == HashType {
            let Some(matches) = prop.is_subset_of(&partition_cols) else {
                // do not satisfy the property of its parent, so return empty
                return Ok(Vec::new());
            };
            if matches.is_empty() {
                return Ok(Vec::new());
            }
            partition_cols = choose_partition_keys(&partition_cols, &matches);
        }
        child_property.mpp_partition_tp = HashType;
        child_property.mpp_partition_cols = partition_cols;
    } else {
        child_property.mpp_partition_tp = crate::property::SinglePartitionType;
    }

    if prop.mpp_partition_tp == crate::property::SinglePartitionType
        && child_property.mpp_partition_tp != crate::property::SinglePartitionType
    {
        return Ok(Vec::new());
    }

    let mut window = PhysicalWindow {
        window_func_descs: lw.window_func_descs.clone(),
        partition_by: lw.partition_by.clone(),
        order_by: lw.order_by.clone(),
        frame: lw.frame.clone(),
        store_tp: kv::TiFlash,
        ..Default::default()
    }
    .init(
        ctx,
        Some(stats_of(lw).scale_by_expect_cnt(prop.expected_cnt)),
        lw.query_block_offset(),
        vec![Some(Arc::new(child_property))],
    );
    window.set_schema(lw.schema(&ctx.arena).clone_schema());

    Ok(vec![Arc::new(window)])
}

// go: exhaustPhysicalPlans4LogicalWindow L1 [M-CTX]
pub fn exhaust_physical_plans4_logical_window(
    lw: &crate::logicalop::LogicalWindow,
    ctx: &PlanCtx<'_>,
    prop: &PhysicalProperty,
) -> Result<(Vec<PhysicalPlanRef>, bool), Error> {
    let mut windows: Vec<PhysicalPlanRef> = Vec::with_capacity(2);

    let can_push_to_tiflash = lw.can_push_to_cop(ctx, kv::TiFlash);
    if ctx.vars.is_mpp_allowed() && can_push_to_tiflash {
        let mpp_windows = try_to_get_mpp_windows(lw, ctx, prop)?;
        windows.extend(mpp_windows);
    }

    // if there needs a mpp task, we don't generate tidb window function.
    if prop.task_tp == MppTaskType {
        return Ok((windows, true));
    }
    let mut by_items = Vec::with_capacity(lw.partition_by.len() + lw.order_by.len());
    by_items.extend(lw.partition_by.iter().cloned());
    by_items.extend(lw.order_by.iter().cloned());
    let child_property = PhysicalProperty {
        expected_cnt: f64::MAX,
        sort_items: by_items,
        can_add_enforcer: true,
        cte_producer_status: prop.cte_producer_status,
        ..Default::default()
    };
    if !prop.is_prefix(&child_property) {
        return Ok((Vec::new(), true));
    }
    let mut window = PhysicalWindow {
        window_func_descs: lw.window_func_descs.clone(),
        partition_by: lw.partition_by.clone(),
        order_by: lw.order_by.clone(),
        frame: lw.frame.clone(),
        ..Default::default()
    }
    .init(
        ctx,
        Some(stats_of(lw).scale_by_expect_cnt(prop.expected_cnt)),
        lw.query_block_offset(),
        vec![Some(Arc::new(child_property))],
    );
    window.set_schema(lw.schema(&ctx.arena).clone_schema());

    windows.push(Arc::new(window));
    Ok((windows, true))
}
