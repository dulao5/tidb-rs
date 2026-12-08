//! go-file: pkg/planner/core/joinorder/join_order.go
//!
//! The join group extraction and the greedy / DP enumerators of the join reorder (block
//! D09.10, join reorder; spec `specs/D09.10-join-reorder/spec.md` §1 items 1-6).
//!
//! - Go keys `vertexMap`, `vertexHints` and `selConds` by plan id (`p.ID()`); so does this.
//! - `LogicalCTE` is not in `LogicalKind` yet (D09.5): Go's CTE check at the top of
//!   `optimizeRecursive` comes with that operator (spec §2).
//! - The give-up branch logs Go's Warn with the same message and fields (rule 12) and returns
//!   the original root (the production branch; `intest.InTest` is a test-build switch, spec
//!   §4.6).

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::gostd::cmp::compare;
use tidb_base::intset::FastIntSet;
use tidb_expression::util::is_mutable_effects_expr;
use tidb_expression::{ExprRef, column2_exprs};
use tidb_parser::ast::funcs as ast_funcs;

use super::conflict_detector::{
    CheckConnectionResult, ConflictDetector, Node, NodeId, new_cartesian_join,
    new_conflict_detector, validate_cum_cost,
};
use super::util::{
    JoinMethodHint, build_leading_tree_from_list, check_and_generate_leading_hint,
    find_and_remove_plan_by_ast_hint, is_derived_table_in_leading_hint,
};
use crate::arena::PlanId;
use crate::base::{LogicalKind, LogicalPlan};
use crate::hint::hint::{HintTable, PlanHints};
use crate::logicalop::{JoinType, LogicalJoin, LogicalProjection, LogicalSelection};
use crate::planctx::PlanCtx;

/// A joinGroup is a subtree of the original plan tree. It's the unit for join order.
/// root is the root of the subtree, if root is not a join, then the joinGroup only contains one vertex.
/// vertexes are the leaf nodes of the subtree, it may have its children, but they are considered as a vertex in this subtree.
#[derive(Clone, Debug)]
pub(crate) struct JoinGroup {
    pub(crate) root: PlanId,
    /// All vertexes in this join group.
    pub(crate) vertexes: Vec<PlanId>,

    /// All leading hints for this join group.
    pub(crate) leading_hints: Vec<Arc<PlanHints>>,
    /// Join method hints for each vertex in this join group.
    /// Key is the planID of the vertex.
    pub(crate) vertex_hints: HashMap<i32, JoinMethodHint>,

    /// There is no need to check ConflictRules if all joins in this group are inner join.
    pub(crate) all_inner_join: bool,

    /// selConds holds filter conditions collected from Selection operators
    /// that were looked through during extractJoinGroup.
    pub(crate) sel_conds: HashMap<i32, Vec<ExprRef>>,
}

impl JoinGroup {
    // go: joinGroup.merge L1
    fn merge(&mut self, other: JoinGroup) {
        self.vertexes.extend(other.vertexes);
        self.leading_hints.extend(other.leading_hints);
        self.vertex_hints.extend(other.vertex_hints);
        self.all_inner_join = self.all_inner_join && other.all_inner_join;
        self.sel_conds.extend(other.sel_conds);
    }
}

// go: extractJoinGroup L2 (the defer becomes a wrapper; Result for the blocked derived-table check, spec §4.5)
fn extract_join_group(ctx: &PlanCtx<'_>, p: PlanId) -> Result<JoinGroup, Error> {
    let node = ctx.arena.get(p);
    if node.kind() == LogicalKind::Selection {
        let sel = node
            .as_any()
            .downcast_ref::<LogicalSelection>()
            .expect("a LogicalSelection");
        if ctx.vars.tidb_opt_join_reorder_through_sel
            && !sel.conditions.iter().any(|c| is_mutable_effects_expr(c))
        {
            let mut child_group = extract_join_group(ctx, sel.children()[0])?;
            // This check is necessary: the child JoinGroup must contain at least one join operator.
            // If a table outside the Selection subtree needs to be reordered with tables inside it,
            // the connectivity must be verified through CR. Since the CR of Selection-derived edge will not be generated,
            // so we need rely on CRs of joins in Selection's subtree.
            if child_group.vertexes.len() > 1 {
                child_group
                    .sel_conds
                    .insert(sel.id(), sel.conditions.clone());
                child_group.root = p;
                return Ok(child_group);
            }
        }
        return Ok(make_single_group(p));
    }

    let Some(join) = node.as_any().downcast_ref::<LogicalJoin>() else {
        return Ok(make_single_group(p));
    };

    let mut cur_leading_hint: Option<Arc<PlanHints>> = None;
    if join.prefer_join_order {
        cur_leading_hint = join.hint_info.clone();
    }
    // Go's deferred append of curLeadingHint to the result group.
    let mut res_join_group = extract_join_group_of_join(ctx, p, join, cur_leading_hint.as_deref())?;
    if let Some(cur_leading_hint) = cur_leading_hint {
        res_join_group.leading_hints.push(cur_leading_hint);
    }
    Ok(res_join_group)
}

/// The body of `extractJoinGroup` after the join's leading hint is taken (Go's `defer`
/// appends that hint to whatever this returns).
// go-part: extractJoinGroup (the join branch before the deferred append) L1
fn extract_join_group_of_join(
    ctx: &PlanCtx<'_>,
    p: PlanId,
    join: &LogicalJoin,
    cur_leading_hint: Option<&PlanHints>,
) -> Result<JoinGroup, Error> {
    if join.straight_join {
        return Ok(make_single_group(p));
    }

    // For now, we only handle inner join and left/right outer join.
    if join.join_type != JoinType::InnerJoin
        && join.join_type != JoinType::LeftOuterJoin
        && join.join_type != JoinType::RightOuterJoin
    {
        return Ok(make_single_group(p));
    }

    if !ctx.vars.enable_outer_join_reorder
        && (join.join_type == JoinType::LeftOuterJoin || join.join_type == JoinType::RightOuterJoin)
    {
        return Ok(make_single_group(p));
    }

    if join.prefer_join_type > 0 && !ctx.vars.enable_advanced_join_hint {
        return Ok(make_single_group(p));
    }

    if join.equal_conditions.iter().any(|expr| {
        expr.as_scalar_function()
            .expect("an equal condition is a scalar function")
            .func_name
            .l
            == ast_funcs::NullEQ
    }) {
        return Ok(make_single_group(p));
    }

    // Due to the limited search space of the greedy algorithm and our currently rudimentary
    // cost model, suboptimal join orders may occasionally be generated, so reordering of a
    // non INNER JOIN without eqCond is temporarily disabled (see Go's comment).
    if join.join_type != JoinType::InnerJoin && join.equal_conditions.is_empty() {
        return Ok(make_single_group(p));
    }

    let mut left_has_hint = false;
    let mut right_has_hint = false;
    let mut vertex_hints = HashMap::new();
    if ctx.vars.enable_advanced_join_hint && join.prefer_join_type > 0 {
        if join.left_prefer_join_type > 0 {
            vertex_hints.insert(
                ctx.arena.get(join.children()[0]).id(),
                JoinMethodHint {
                    prefer_join_method: join.left_prefer_join_type,
                    hint_info: join.hint_info.clone(),
                },
            );
            left_has_hint = true;
        }
        if join.right_prefer_join_type > 0 {
            vertex_hints.insert(
                ctx.arena.get(join.children()[1]).id(),
                JoinMethodHint {
                    prefer_join_method: join.right_prefer_join_type,
                    hint_info: join.hint_info.clone(),
                },
            );
            right_has_hint = true;
        }
    }

    let mut res_join_group = JoinGroup {
        root: p,
        vertexes: Vec::new(),
        leading_hints: Vec::new(),
        vertex_hints,
        all_inner_join: join.join_type == JoinType::InnerJoin,
        sel_conds: HashMap::new(),
    };

    let left_should_preserve = cur_leading_hint.is_some()
        && is_derived_table_in_leading_hint(ctx, join.children()[0], cur_leading_hint)?;
    let left_join_group = if !left_has_hint && !left_should_preserve {
        extract_join_group(ctx, join.children()[0])?
    } else {
        make_single_group(join.children()[0])
    };
    res_join_group.merge(left_join_group);

    let right_should_preserve = cur_leading_hint.is_some()
        && is_derived_table_in_leading_hint(ctx, join.children()[1], cur_leading_hint)?;
    let right_join_group = if !right_has_hint && !right_should_preserve {
        extract_join_group(ctx, join.children()[1])?
    } else {
        make_single_group(join.children()[1])
    };
    res_join_group.merge(right_join_group);
    Ok(res_join_group)
}

// go: makeSingleGroup L1
fn make_single_group(p: PlanId) -> JoinGroup {
    JoinGroup {
        root: p,
        vertexes: vec![p],
        leading_hints: Vec::new(),
        vertex_hints: HashMap::new(),
        all_inner_join: true,
        sel_conds: HashMap::new(),
    }
}

/// Optimize performs join order optimization on the given plan.
// go: Optimize L1 [M-PLAN]
pub fn optimize(ctx: &mut PlanCtx<'_>, p: PlanId) -> Result<PlanId, Error> {
    optimize_recursive(ctx, p)
}

// go: optimizeRecursive L2 (the group is never empty, so the error that prints p is unreachable, spec §8 item 4)
fn optimize_recursive(ctx: &mut PlanCtx<'_>, mut p: PlanId) -> Result<PlanId, Error> {
    if ctx.arena.get(p).kind() == LogicalKind::CTE {
        return Ok(p);
    }
    let mut join_group = extract_join_group(ctx, p)?;

    // Only one vertex, no need to reorder. Only need to optimize its children.
    if join_group.vertexes.len() == 1 {
        let children = ctx.arena.get(p).children().to_vec();
        let mut new_children = Vec::with_capacity(children.len());
        for child in children {
            new_children.push(optimize_recursive(ctx, child)?);
        }
        ctx.arena.get_mut(p).set_children(new_children);

        if !join_group.leading_hints.is_empty() {
            ctx.vars.stmt_ctx().set_hint_warning(
                "leading hint is inapplicable, check the join type or the join algorithm hint",
            );
        }
        return Ok(p);
    }

    // Multiple vertexes, starts to reorder.
    let mut vertex_map: HashMap<i32, PlanId> = HashMap::with_capacity(join_group.vertexes.len());
    for i in 0..join_group.vertexes.len() {
        // Make sure the vertexes are all optimized.
        let v = join_group.vertexes[i];
        let old_id = ctx.arena.get(v).id();
        join_group.vertexes[i] = optimize_recursive(ctx, v)?;
        vertex_map.insert(old_id, join_group.vertexes[i]);
    }
    if !vertex_map.is_empty() {
        join_group.root = replace_join_group_vertexes(ctx, join_group.root, &vertex_map);
    }
    p = optimize_for_join_group(ctx, &join_group)?;
    Ok(p)
}

/// replaceJoinGroupVertexes walks the join-group subtree rooted at `root` and
/// swaps every leaf vertex with its optimized replacement from vertexMap.
// go: replaceJoinGroupVertexes L1 [M-PLAN]
fn replace_join_group_vertexes(
    ctx: &mut PlanCtx<'_>,
    root: PlanId,
    vertex_map: &HashMap<i32, PlanId>,
) -> PlanId {
    if let Some(&replacement) = vertex_map.get(&ctx.arena.get(root).id()) {
        return replacement;
    }
    let children = ctx.arena.get(root).children().to_vec();
    if children.is_empty() {
        return root;
    }
    let mut new_children = Vec::with_capacity(children.len());
    for child in children {
        new_children.push(replace_join_group_vertexes(ctx, child, vertex_map));
    }
    ctx.arena.get_mut(root).set_children(new_children);
    root
}

// go: optimizeForJoinGroup L1 [M-PLAN]
fn optimize_for_join_group(ctx: &mut PlanCtx<'_>, group: &JoinGroup) -> Result<PlanId, Error> {
    let original_schema = ctx.arena.get(group.root).schema(&ctx.arena).clone();

    // Use DP for any join group under the configured threshold. ConflictDetector
    // is responsible for validating both inner and non-inner join transitions.
    let use_greedy = group.vertexes.len() as i64 > ctx.vars.tidb_opt_join_reorder_threshold;
    let p = if use_greedy {
        let mut join_order_greedy = new_join_order_greedy(group);
        join_order_greedy.optimize(ctx)?
    } else {
        let mut join_order_dp = new_join_order_dp(group);
        join_order_dp.optimize(ctx)?
    };

    // Ensure the schema is not changed after join reorder.
    if !ctx.arena.get(p).schema(&ctx.arena).equal(&original_schema) {
        let offset = ctx.arena.get(p).query_block_offset();
        let mut proj =
            LogicalProjection::init(column2_exprs(&original_schema.columns), ctx, offset);
        proj.sp.set_schema(Some(original_schema.clone_schema()));
        proj.set_children(vec![p]);
        return Ok(ctx.arena.alloc(Box::new(proj)));
    }
    Ok(p)
}

/// JoinOrder is the base struct for join order optimization (Go also keeps the
/// `PlanContext`, which the methods take as a parameter).
struct JoinOrder<'g> {
    group: &'g JoinGroup,
}

struct JoinOrderDP<'g> {
    base: JoinOrder<'g>,
}

// go: newJoinOrderDP L2 (the PlanContext is passed to optimize)
fn new_join_order_dp(group: &JoinGroup) -> JoinOrderDP<'_> {
    JoinOrderDP {
        base: JoinOrder { group },
    }
}

impl JoinOrderDP<'_> {
    // go: joinOrderDP.optimize L1
    fn optimize(&mut self, ctx: &mut PlanCtx<'_>) -> Result<PlanId, Error> {
        if !self.base.group.leading_hints.is_empty() {
            // TODO: Old join reorder doesn't support leading hint either,
            // we can consider supporting leading hint in DP join reorder in the future, but for now we just return a warning.
            ctx.vars
                .stmt_ctx()
                .set_hint_warning("leading hint is inapplicable for the DP join reorder algorithm");
        }

        let mut detector = new_conflict_detector();
        let nodes = detector.build(ctx, self.base.group)?;

        let (plan, ok) = self.optimize_with_detector(ctx, &mut detector, &nodes)?;
        if !ok {
            ctx.vars.stmt_ctx().set_hint_warning(
                "no valid join order found, the original join order will be used",
            );
            return Ok(self.base.group.root);
        }
        Ok(plan.expect("a plan when ok"))
    }

    // go: joinOrderDP.optimizeWithDetector L1
    fn optimize_with_detector(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        detector: &mut ConflictDetector,
        nodes: &[NodeId],
    ) -> Result<(Option<PlanId>, bool), Error> {
        if nodes.is_empty() {
            return Err(tidb_base::errors::new(
                "internal error: join group has no nodes",
            ));
        }
        if nodes.len() == 1 {
            return Ok((Some(detector.nodes[nodes[0]].p), true));
        }

        let node_count = nodes.len();
        if node_count >= 63 {
            // Sanity check: TiDBOptJoinReorderThreshold should prevent this from happening, but we check it here just in case.
            return Err(tidb_base::errors::errorf(
                "DP join reorder supports at most 62 nodes, got %d",
                &[tidb_base::gofmt::Arg::Int(node_count as i64, "int")],
            ));
        }

        let mut best_plan: Vec<Option<NodeId>> = vec![None; 1usize << node_count];
        for &node in nodes {
            // NOTE: Because hints are currently not effective in DP, the node here must be a single leaf vertex.
            let mask = detector.nodes[node].bit_set.get_small_uint64()?;
            best_plan[mask as usize] = Some(node);
        }

        // In master branch, there is a sysvar called tidb_opt_cartesian_join_order_threshold.
        // We don't have it in other branch, so just set it to 0.0
        let cartesian_factor = 0.0;
        let full_mask: u64 = (1u64 << node_count) - 1;
        for subset in 1..=full_mask {
            if subset.count_ones() == 1 {
                continue;
            }
            let mut left = (subset - 1) & subset;
            while left > 0 {
                let right = subset ^ left;
                if left > right {
                    // We only need to consider one direction of the partition (left, right).
                    left = (left - 1) & subset;
                    continue;
                }
                let (Some(left_plan), Some(right_plan)) =
                    (best_plan[left as usize], best_plan[right as usize])
                else {
                    // leftPlan or rightPlan will be nil if there is no valid join order for the corresponding subset.
                    left = (left - 1) & subset;
                    continue;
                };

                let (check_result, new_node) = check_connection_and_make_join(
                    ctx,
                    detector,
                    left_plan,
                    right_plan,
                    &self.base.group.vertex_hints,
                    true,
                )?;
                let Some(new_node) = new_node else {
                    left = (left - 1) & subset;
                    continue;
                };
                if check_result.expect("a check result").no_eq_edge() {
                    detector.nodes[new_node].cum_cost = apply_cartesian_factor(
                        detector.nodes[new_node].cum_cost,
                        cartesian_factor,
                    )?;
                }
                if best_plan[subset as usize].is_none_or(|best| {
                    detector.nodes[new_node].cum_cost < detector.nodes[best].cum_cost
                }) {
                    best_plan[subset as usize] = Some(new_node);
                }
                left = (left - 1) & subset;
            }
        }

        let final_plan = best_plan[full_mask as usize];
        // Only finite full plans are returned here; +Inf full plans go through
        // buildBushyTreeFromDP() so cartesian joins are pushed to the final stitch.
        if let Some(fp) = final_plan {
            let n = &detector.nodes[fp];
            if n.cum_cost != f64::INFINITY && !detector.has_remaining_edges(&n.used_edges) {
                return Ok((Some(n.p), true));
            }
        }

        let bushy_plan = build_bushy_tree_from_dp(
            ctx,
            detector,
            nodes,
            &best_plan,
            &self.base.group.vertex_hints,
        )?;
        if let Some(bp) = bushy_plan
            && !detector.has_remaining_edges(&detector.nodes[bp].used_edges)
        {
            return Ok((Some(detector.nodes[bp].p), true));
        }

        if let Some(fp) = final_plan {
            let n = &detector.nodes[fp];
            if n.cum_cost == f64::INFINITY && !detector.has_remaining_edges(&n.used_edges) {
                return Ok((Some(n.p), true));
            }
        }
        Ok((None, false))
    }
}

struct JoinOrderGreedy<'g> {
    base: JoinOrder<'g>,
}

// go: newJoinOrderGreedy L2 (the PlanContext is passed to optimize)
fn new_join_order_greedy(group: &JoinGroup) -> JoinOrderGreedy<'_> {
    JoinOrderGreedy {
        base: JoinOrder { group },
    }
}

/// The state the LEADING tree callbacks share (Go's closures capture the context and the
/// detector).
// glue: captured variables of buildJoinByHint's closures
struct LeadingState<'a, 's> {
    ctx: &'a mut PlanCtx<'s>,
    detector: &'a mut ConflictDetector,
    vertex_hints: &'a HashMap<i32, JoinMethodHint>,
}

impl JoinOrderGreedy<'_> {
    /// buildJoinByHint builds a join tree according to the leading hints.
    // go: joinOrderGreedy.buildJoinByHint L2 (the closures take the shared state; the unexpected-element warn is unreachable, spec §4.4)
    fn build_join_by_hint(
        &self,
        ctx: &mut PlanCtx<'_>,
        detector: &mut ConflictDetector,
        nodes: Vec<NodeId>,
    ) -> Result<(Option<NodeId>, Vec<NodeId>), Error> {
        if self.base.group.leading_hints.is_empty() {
            return Ok((None, nodes));
        }

        let (leading_hint, has_different) =
            check_and_generate_leading_hint(&self.base.group.leading_hints);
        if has_different {
            ctx.vars.stmt_ctx().set_hint_warning(
                "We can only use one leading hint at most, when multiple leading hints are used, all leading hints will be invalid",
            );
        }

        let Some(leading_hint) = leading_hint else {
            return Ok((None, nodes));
        };
        let Some(leading_list) = leading_hint.leading_list.as_deref() else {
            return Ok((None, nodes));
        };

        let find_and_remove_by_hint =
            |s: &mut LeadingState<'_, '_>,
             available: Vec<NodeId>,
             hint: &HintTable|
             -> Result<(Option<NodeId>, Vec<NodeId>, bool), Error> {
                let detector = &*s.detector;
                find_and_remove_plan_by_ast_hint(&*s.ctx, available, hint, &|node: &NodeId| {
                    detector.nodes[*node].p
                })
            };
        let joiner = |s: &mut LeadingState<'_, '_>,
                      left: NodeId,
                      right: NodeId|
         -> Result<(Option<NodeId>, bool), Error> {
            let (_, new_node) = check_connection_and_make_join(
                s.ctx,
                s.detector,
                left,
                right,
                s.vertex_hints,
                true,
            )?;
            let Some(new_node) = new_node else {
                return Ok((None, false));
            };
            Ok((Some(new_node), true))
        };

        // BuildLeadingTreeFromList may modify nodes slice, so we need to clone it first.
        // And only return the modified nodes(nodesAfterHint) when the leading hint is applicable,
        // and original nodes slice will be returned when the leading hint is inapplicable.
        let mut state = LeadingState {
            ctx,
            detector,
            vertex_hints: &self.base.group.vertex_hints,
        };
        let (node_with_hint, nodes_after_hint, ok) = build_leading_tree_from_list(
            &mut state,
            Some(leading_list),
            nodes.clone(),
            &find_and_remove_by_hint,
            &joiner,
        )?;
        if !ok {
            state.ctx.vars.stmt_ctx().set_hint_warning(
                "leading hint is inapplicable, check if the leading hint table is valid",
            );
            return Ok((None, nodes));
        }
        Ok((node_with_hint, nodes_after_hint))
    }

    // go: joinOrderGreedy.optimize L1 [M-PLAN]
    fn optimize(&mut self, ctx: &mut PlanCtx<'_>) -> Result<PlanId, Error> {
        let group = self.base.group;
        let mut detector = new_conflict_detector();
        let nodes = detector.build(ctx, group)?;
        let (node_with_hint, mut nodes) = self.build_join_by_hint(ctx, &mut detector, nodes)?;
        if nodes.is_empty() {
            return Ok(detector.nodes[node_with_hint.expect("the leading tree")].p);
        }

        nodes.sort_by(|&a, &b| {
            match compare(detector.nodes[a].cum_cost, detector.nodes[b].cum_cost) {
                -1 => Ordering::Less,
                1 => Ordering::Greater,
                _ => Ordering::Equal,
            }
        });

        if let Some(node_with_hint) = node_with_hint {
            let mut new_nodes = Vec::with_capacity(nodes.len() + 1);
            new_nodes.push(node_with_hint);
            new_nodes.extend(nodes);
            nodes = new_nodes;
        }

        // In master branch, there is a sysvar called tidb_opt_cartesian_join_order_threshold.
        // We don't have it in other branch, so just set it to 0.0
        let mut cartesian_factor = 0.0;
        let disable_cartesian = cartesian_factor <= 0.0;
        let allow_no_eq = !disable_cartesian && group.all_inner_join;
        nodes = greedy_connect_join_nodes(
            ctx,
            &mut detector,
            nodes,
            &group.vertex_hints,
            cartesian_factor,
            allow_no_eq,
        )?;

        let mut used_edges = collect_used_edges(&detector, &nodes);
        if !allow_no_eq && detector.has_remaining_edges(&used_edges) {
            // After the first round of greedy connection, there are still some remaining edges,
            // for example: R1 INNER JOIN R2 ON R1.c1 < R2.c2
            // the above join can only be connected when non-eq edges are allowed,
            // and the first round of greedy enumeration is not allowed to use non-eq edges.
            // So we got here and we need to the second round of enumeration with `allowNoEQ` as true.
            let bef_len = nodes.len();
            // Clamp to 1 to avoid cumCost*0=0 making non-EQ joins appear free.
            if cartesian_factor <= 0.0 {
                cartesian_factor = 1.0;
            }
            nodes = greedy_connect_join_nodes(
                ctx,
                &mut detector,
                nodes,
                &group.vertex_hints,
                cartesian_factor,
                true,
            )?;
            if nodes.len() != bef_len {
                // Only collect usedEdges when new joins are made in the second round.
                used_edges = collect_used_edges(&detector, &nodes);
            }
        }
        if detector.has_remaining_edges(&used_edges) {
            let (total_edges, used_edge_count, missing_edges, missing_detail, node_sets) =
                summarize_edges(&detector, &used_edges, &nodes, 4);
            let root_id = ctx.arena.get(group.root).id() as isize;
            tidb_base::log_warn!(
                "join reorder skipped because not all edges are used",
                "rootID" => root_id,
                "nodes" => nodes.len() as isize,
                "totalEdges" => total_edges,
                "usedEdges" => used_edge_count,
                "missingEdges" => missing_edges,
                "missingDetail" => &missing_detail,
                "nodeSets" => &node_sets,
                "allInnerJoin" => group.all_inner_join,
            );
            return Ok(group.root);
        }
        if nodes.is_empty() {
            return Err(tidb_base::errors::new(
                "internal error: bushy join tree nodes is empty",
            ));
        }
        // makeBushyTree connects the remaining nodes into a bushy tree using cartesian joins,
        // It handles situations where there is no edges between different subgraphs,
        let root = make_bushy_tree(ctx, &mut detector, nodes, &group.vertex_hints, true)?;
        Ok(detector.nodes[root].p)
    }
}

// go: checkConnectionAndMakeJoin L1
fn check_connection_and_make_join(
    ctx: &mut PlanCtx<'_>,
    detector: &mut ConflictDetector,
    left_plan: NodeId,
    right_plan: NodeId,
    vertex_hints: &HashMap<i32, JoinMethodHint>,
    allow_no_eq: bool,
) -> Result<(Option<CheckConnectionResult>, Option<NodeId>), Error> {
    let mut check_result = detector.check_connection(left_plan, right_plan)?;
    if !check_result.connected() {
        if !allow_no_eq {
            return Ok((None, None));
        }
        match detector.try_create_cartesian_check_result(&ctx.arena, left_plan, right_plan) {
            Some(r) => check_result = r,
            None => return Ok((None, None)),
        }
    }
    let new_node = detector.make_join(ctx, &check_result, vertex_hints)?;
    Ok((Some(check_result), Some(new_node)))
}

// go: greedyConnectJoinNodes L1
fn greedy_connect_join_nodes(
    ctx: &mut PlanCtx<'_>,
    detector: &mut ConflictDetector,
    mut nodes: Vec<NodeId>,
    vertex_hints: &HashMap<i32, JoinMethodHint>,
    cartesian_factor: f64,
    allow_no_eq: bool,
) -> Result<Vec<NodeId>, Error> {
    // Outer loop: keep trying while we have multiple nodes and made progress in the last iteration.
    // This handles cases where conflict rules block some joins until other joins are completed.
    while nodes.len() > 1 {
        let mut made_progress = false;
        let mut cur_join_idx = 0;
        while cur_join_idx < nodes.len() - 1 {
            let mut best_node: Option<NodeId> = None;
            let mut best_idx = 0;
            let cur_join_tree = nodes[cur_join_idx];
            for (iter_idx, &iter_node) in nodes.iter().enumerate().skip(cur_join_idx + 1) {
                let (check_result, new_node) = check_connection_and_make_join(
                    ctx,
                    detector,
                    cur_join_tree,
                    iter_node,
                    vertex_hints,
                    allow_no_eq,
                )?;
                let Some(new_node) = new_node else {
                    continue;
                };
                if check_result.expect("a check result").no_eq_edge() {
                    // The original plan tree may have cartesian edges, to avoid cartesian join happens first,
                    // we need the check here.
                    if !allow_no_eq {
                        continue;
                    }
                    // For INNER JOIN, if cartesianFactor > 0, we apply a penalty to the cost of the newNode,
                    // and we might generate a tree with cartesian edge.
                    detector.nodes[new_node].cum_cost = apply_cartesian_factor(
                        detector.nodes[new_node].cum_cost,
                        cartesian_factor,
                    )?;
                }
                if best_node.is_none_or(|best| {
                    detector.nodes[new_node].cum_cost < detector.nodes[best].cum_cost
                }) {
                    best_node = Some(new_node);
                    best_idx = iter_idx;
                }
            }
            match best_node {
                None => cur_join_idx += 1,
                Some(best_node) => {
                    nodes[cur_join_idx] = best_node;
                    nodes.remove(best_idx);
                    made_progress = true;
                }
            }
        }
        // If no progress was made in this iteration, we cannot connect any more nodes.
        if !made_progress {
            break;
        }
    }
    Ok(nodes)
}

// go: collectUsedEdges L1
fn collect_used_edges(detector: &ConflictDetector, nodes: &[NodeId]) -> HashSet<u64> {
    let mut used_edges = HashSet::new();
    for &node in nodes {
        used_edges.extend(detector.nodes[node].used_edges.iter().copied());
    }
    used_edges
}

// go: summarizeEdges L1
fn summarize_edges(
    detector: &ConflictDetector,
    used_edges: &HashSet<u64>,
    nodes: &[NodeId],
    limit: isize,
) -> (isize, isize, isize, String, String) {
    let (mut total, mut used, mut missing) = (0isize, 0isize, 0isize);
    let mut missing_list: Vec<String> = Vec::new();
    for e in detector.inner_edges().chain(detector.non_inner_edges()) {
        if e.eq_conds.is_empty() && e.non_eq_conds.is_empty() {
            continue;
        }
        total += 1;
        if used_edges.contains(&e.idx) {
            used += 1;
            continue;
        }
        missing += 1;
        if (missing_list.len() as isize) < limit {
            missing_list.push(format!(
                "{{idx:{} type:{} eq:{} nonEq:{} tes:{} left:{} right:{}}}",
                e.idx,
                e.join_type.string(),
                e.eq_conds.len(),
                e.non_eq_conds.len(),
                e.tes.string(),
                e.left_vertexes.string(),
                e.right_vertexes.string(),
            ));
        }
    }
    if missing > limit {
        missing_list.push(format!("...(+{} more)", missing - limit));
    }
    let detail = missing_list.join(", ");

    let mut node_sets = String::new();
    if !nodes.is_empty() {
        let node_bits: Vec<String> = nodes
            .iter()
            .map(|&n| detector.nodes[n].bit_set.string())
            .collect();
        node_sets = node_bits.join(",");
    }
    (total, used, missing, detail, node_sets)
}

// go: applyCartesianFactor L1 [M-ERR]
fn apply_cartesian_factor(cost: f64, cartesian_factor: f64) -> Result<f64, Error> {
    validate_cum_cost(cost)?;
    if cartesian_factor <= 0.0 {
        return Ok(f64::INFINITY);
    }
    if cartesian_factor.is_nan() || cartesian_factor.is_infinite() {
        return Err(tidb_base::errors::errorf(
            "invalid cartesian factor: %v",
            &[tidb_base::gofmt::Arg::Float(cartesian_factor, 64)],
        ));
    }
    let adjusted_cost = cost * cartesian_factor;
    validate_cum_cost(adjusted_cost)?;
    Ok(adjusted_cost)
}

#[derive(Clone, Copy)]
struct DpSubsetCandidate {
    mask: u64,
    node: NodeId,
}

/// buildBushyTreeFromDP reconstructs a valid forest from the DP table and then
/// stitches that forest into the final bushy tree.
///
/// The reconstruction therefore does three things:
///  1. Keep only finite, subset-complete candidates (no remaining real edges
///     whose TES is fully inside the subset).
///  2. Greedily pick a disjoint set of the largest/cheapest candidates to form
///     forest roots.
///  3. Add any uncovered leaf back into the forest so every base relation is
///     represented before the final bushy-tree stitch.
// go: buildBushyTreeFromDP L1
fn build_bushy_tree_from_dp(
    ctx: &mut PlanCtx<'_>,
    detector: &mut ConflictDetector,
    leaves: &[NodeId],
    best_plan: &[Option<NodeId>],
    vertex_hints: &HashMap<i32, JoinMethodHint>,
) -> Result<Option<NodeId>, Error> {
    let mut candidates = Vec::with_capacity(best_plan.len());
    for (mask, node) in best_plan.iter().enumerate() {
        let Some(node) = *node else {
            continue;
        };
        let n = &detector.nodes[node];
        if n.cum_cost == f64::INFINITY {
            continue;
        }
        if detector.has_remaining_edges_in_subset(&n.bit_set, &n.used_edges) {
            continue;
        }
        candidates.push(DpSubsetCandidate {
            mask: mask as u64,
            node,
        });
    }
    let ordering = |v: isize| match v {
        -1 => Ordering::Less,
        1 => Ordering::Greater,
        _ => Ordering::Equal,
    };
    candidates.sort_by(|a, b| {
        let cmp_val = compare(b.mask.count_ones(), a.mask.count_ones());
        if cmp_val != 0 {
            return ordering(cmp_val);
        }
        let cmp_val = compare(
            detector.nodes[a.node].cum_cost,
            detector.nodes[b.node].cum_cost,
        );
        if cmp_val != 0 {
            return ordering(cmp_val);
        }
        ordering(compare(a.mask, b.mask))
    });

    let mut forest = Vec::with_capacity(candidates.len());
    let mut covered = FastIntSet::default();
    for candidate in &candidates {
        let bit_set = &detector.nodes[candidate.node].bit_set;
        if bit_set.intersects(&covered) {
            continue;
        }
        forest.push(candidate.node);
        covered.union_with(bit_set);
    }
    for &leaf in leaves {
        let bit_set = &detector.nodes[leaf].bit_set;
        if bit_set.intersects(&covered) {
            continue;
        }
        forest.push(leaf);
        covered.union_with(bit_set);
    }
    if forest.is_empty() {
        return Ok(None);
    }
    if forest.len() == 1 {
        return Ok(Some(forest[0]));
    }
    make_bushy_tree(ctx, detector, forest, vertex_hints, false).map(Some)
}

/// makeJoinWithDetector is for the final bushy-tree stitching stage: it prefers real edges
/// and otherwise creates an explicit cartesian edge through ConflictDetector.
// go: makeJoinWithDetector L1
fn make_join_with_detector(
    ctx: &mut PlanCtx<'_>,
    detector: &mut ConflictDetector,
    left: NodeId,
    right: NodeId,
    vertex_hints: &HashMap<i32, JoinMethodHint>,
) -> Result<NodeId, Error> {
    let mut check_result = detector.check_connection(left, right)?;
    if !check_result.connected() {
        match detector.try_create_cartesian_check_result(&ctx.arena, left, right) {
            Some(r) => check_result = r,
            None => {
                return Err(tidb_base::errors::new(
                    "failed to construct bushy tree: no valid join edge found",
                ));
            }
        }
    }

    detector.make_join(ctx, &check_result, vertex_hints)
}

/// makeBushyTree connects the remaining nodes into a bushy tree.
///
/// `fastPath` controls how each pairwise merge is performed:
///   - true: build a pure cartesian join directly with newCartesianJoin(),
///     without consulting the ConflictDetector. In this mode, only Node.p is
///     valid; the other fields are not initialized.
///   - false: use makeJoinWithDetector(), which returns a fully initialized Node.
// go: makeBushyTree L1
fn make_bushy_tree(
    ctx: &mut PlanCtx<'_>,
    detector: &mut ConflictDetector,
    mut cartesian_nodes: Vec<NodeId>,
    vertex_hints: &HashMap<i32, JoinMethodHint>,
    fast_path: bool,
) -> Result<NodeId, Error> {
    while cartesian_nodes.len() > 1 {
        let mut iter_nodes = Vec::with_capacity(cartesian_nodes.len().div_ceil(2));
        let mut i = 0;
        while i < cartesian_nodes.len() {
            if i + 1 >= cartesian_nodes.len() {
                iter_nodes.push(cartesian_nodes[i]);
                break;
            }
            let new_join = if fast_path {
                let (l, r) = (
                    detector.nodes[cartesian_nodes[i]].p,
                    detector.nodes[cartesian_nodes[i + 1]].p,
                );
                let join = new_cartesian_join(ctx, JoinType::InnerJoin, l, r, vertex_hints);
                let p = ctx.arena.alloc(Box::new(join));
                detector.nodes.push(Node {
                    bit_set: FastIntSet::default(),
                    p,
                    cum_cost: 0.0,
                    used_edges: HashSet::new(),
                });
                detector.nodes.len() - 1
            } else {
                make_join_with_detector(
                    ctx,
                    detector,
                    cartesian_nodes[i],
                    cartesian_nodes[i + 1],
                    vertex_hints,
                )?
            };
            iter_nodes.push(new_join);
            i += 2;
        }
        cartesian_nodes = iter_nodes;
    }
    Ok(cartesian_nodes[0])
}

#[cfg(test)]
#[path = "join_order_tests.rs"]
mod tests;
