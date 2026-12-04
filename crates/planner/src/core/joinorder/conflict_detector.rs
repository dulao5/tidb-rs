//! go-file: pkg/planner/core/joinorder/conflict_detector.go
//!
//! The CD-C conflict detector of the join reorder (block D09.10, join reorder; spec
//! `specs/D09.10-join-reorder/spec.md` §1 item 4, §4.2).
//!
//! This file implements the CD-C (Conflict Detection C) algorithm from the paper "On the
//! Correct and Complete Enumeration of the Core Search Space" (Moerkotte, Fender, Eich,
//! 2013): for each join predicate (edge) the TES (Total Eligibility Set) records which base
//! relations must be present for the predicate to be applicable, and conflict rules
//! `{from → to}` derived from the assoc / left-asscom / right-asscom tables forbid invalid
//! reorderings of outer joins.
//!
//! Mapping (spec §4.2): Go's `*Node` and `*edge` pointers are indices into the detector's
//! node table and edge table. Two writes depend on that sharing and keep it: `alignEQConds`
//! replaces the plan of a node every holder of the node sees, and
//! `TryCreateCartesianCheckResult` appends an edge to the detector that later
//! `CheckConnection` calls iterate over. Go keeps the `PlanContext` in the detector; the
//! methods that build plans take it as a parameter.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::gofmt::Arg;
use tidb_base::intset::{FastIntSet, new_fast_int_set};
use tidb_base::mysql::{NotNullFlag, has_not_null_flag};
use tidb_expression::{
    Column, CorrelatedColumn, Expr, ExprRef, Schema, expr_from_schema, expr_reference_schema,
    merge_schema,
};

use super::join_order::JoinGroup;
use super::util::{JoinMethodHint, set_new_join_with_hint};
use crate::arena::{PlanArena, PlanId};
use crate::base::{LogicalKind, LogicalPlan};
use crate::core::rule_util::new_function_internal_or_blocked;
use crate::logicalop::base_logical_plan::recursive_derive_stats;
use crate::logicalop::logical_projection::inject_expr;
use crate::logicalop::{JoinType, LogicalJoin, LogicalSelection};
use crate::planctx::PlanCtx;

/// Index of a [`Node`] in the detector's node table (Go's `*Node`).
pub type NodeId = usize;
/// Index of an [`Edge`] in the detector's edge table (Go's `*edge`).
pub type EdgeId = usize;

/// ConflictDetector builds a join graph from the original plan tree and attaches
/// conflict rules to each edge. It is then used by the join enumerator (greedy or
/// DP) to validate candidate join pairs at enumeration time.
///
/// Phase 1 — Build (called once per join group) walks the plan tree bottom-up and creates
/// one edge per conjunct of an inner join and a single edge for a non-inner join.
/// Phase 2 — CheckConnection (called repeatedly by the join enumerator) tests whether each
/// edge can validly connect two nodes; MakeJoin then builds the join.
#[derive(Debug, Default)]
pub struct ConflictDetector {
    group_root: Option<PlanId>,
    group_vertexes: Vec<NodeId>,
    inner_edges: Vec<EdgeId>,
    non_inner_edges: Vec<EdgeId>,
    all_inner_join: bool,
    /// The node table: every `*Node` Go allocates (leaves, joins, bushy-tree nodes).
    pub(crate) nodes: Vec<Node>,
    /// The edge table: every `*edge` Go allocates, in allocation order.
    edges: Vec<Edge>,
}

/// edge represents a single join predicate (or a group of predicates for non-inner
/// joins) in the join graph. Each edge knows its join type, conditions, the base
/// relations it originally connects (leftVertexes, rightVertexes), its TES, and
/// any conflict rules that constrain how it may be applied.
#[derive(Debug)]
pub(crate) struct Edge {
    pub(crate) idx: u64,
    pub(crate) join_type: JoinType,
    pub(crate) eq_conds: Vec<ExprRef>,
    /// nonEQConds are used in two situations:
    /// 1. store all non-eq conds for LogicalJoin, like otherCond, leftCond, or rightCond.
    /// 2. store selection conditions for LogicalSelection-derived edge, which are looked through during buildRecursive.
    pub(crate) non_eq_conds: Vec<ExprRef>,

    /// TES is the Total Eligibility Set: the set of base relations that must be
    /// present in the candidate subgraph for this edge to be applicable.
    pub(crate) tes: FastIntSet,
    /// rules are conflict rules {from → to} derived during Build.
    rules: Vec<Rule>,
    /// skipRules is true when the entire join group is inner-join-only, in which
    /// case conflict rules are unnecessary.
    skip_rules: bool,

    /// leftEdges/rightEdges are the child edges from the left/right subtrees at
    /// build time. They are used to derive conflict rules for this edge.
    #[allow(dead_code)]
    left_edges: Vec<EdgeId>,
    #[allow(dead_code)]
    right_edges: Vec<EdgeId>,
    pub(crate) left_vertexes: FastIntSet,
    pub(crate) right_vertexes: FastIntSet,
}

/// rule is a conflict rule {from → to}: if any relation in `from` appears in the
/// candidate set S, then every relation in `to` must also appear in S. Violating
/// this would produce a semantically invalid join reordering.
#[derive(Clone, Debug, Default)]
struct Rule {
    from: FastIntSet,
    to: FastIntSet,
}

/// Node represents either a leaf vertex (a single base relation) or an
/// intermediate result (a join of two nodes). During enumeration, the greedy
/// algorithm repeatedly merges two Nodes into one via MakeJoin().
#[derive(Clone, Debug)]
pub struct Node {
    /// bitSet tracks which base relations (by index) are contained in this node.
    pub(crate) bit_set: FastIntSet,
    pub(crate) p: PlanId,
    /// cumCost is the cumulative cost (sum of row counts) of this node and all
    /// its descendants. It is used by the enumerator for join ordering.
    pub(crate) cum_cost: f64,
    /// usedEdges records which edges have already been consumed by joins that
    /// produced this node. An edge must not be applied twice.
    pub(crate) used_edges: HashSet<u64>,
}

/// CheckConnectionResult contains the result of checking connection between two nodes.
#[derive(Clone, Debug, Default)]
pub struct CheckConnectionResult {
    node1: NodeId,
    node2: NodeId,
    applied_inner_edges: Vec<EdgeId>,
    applied_non_inner_edge: Option<EdgeId>,
    has_eq_cond: bool,
}

// go: validateCumCost L1 [M-ERR]
pub(crate) fn validate_cum_cost(cost: f64) -> Result<(), Error> {
    if cost.is_nan() {
        Err(tidb_base::errors::new("invalid cumulative cost: NaN"))
    } else if cost == f64::NEG_INFINITY {
        Err(tidb_base::errors::new("invalid cumulative cost: -Inf"))
    } else if cost < 0.0 {
        Err(tidb_base::errors::errorf(
            "invalid cumulative cost: negative value %v",
            &[Arg::Float(cost, 64)],
        ))
    } else {
        Ok(())
    }
}

/// `p.StatsInfo().RowCount` (Go dereferences the stats, which `RecursiveDeriveStats` set).
// glue: p.StatsInfo().RowCount
fn row_count(arena: &PlanArena, p: PlanId) -> f64 {
    arena
        .get(p)
        .base()
        .plan
        .stats_info()
        .expect("statistics derived before the cost is computed")
        .row_count
}

// go: calcCumCost L1
fn calc_cum_cost(arena: &PlanArena, p: PlanId, node1: Option<&Node>, node2: Option<&Node>) -> f64 {
    let mut cost1 = 0.0;
    let mut cost2 = 0.0;
    if let Some(node1) = node1 {
        cost1 = node1.cum_cost;
    }
    if let Some(node2) = node2 {
        cost2 = node2.cum_cost;
    }
    row_count(arena, p) + cost1 + cost2
}

// go: calcCumCostByChildren L1 [M-PLAN]
fn calc_cum_cost_by_children(arena: &PlanArena, p: PlanId) -> f64 {
    let mut cost = row_count(arena, p);
    for &child in arena.get(p).children() {
        cost += calc_cum_cost_by_children(arena, child);
    }
    cost
}

impl Node {
    // go: Node.checkUsedEdges L1
    fn check_used_edges(&self, edge_idx: u64) -> bool {
        self.used_edges.contains(&edge_idx)
    }
}

impl CheckConnectionResult {
    /// Connected checks if two nodes are connected.
    // go: CheckConnectionResult.Connected L1
    pub fn connected(&self) -> bool {
        !self.applied_inner_edges.is_empty() || self.applied_non_inner_edge.is_some()
    }

    /// NoEQEdge checks if there is no EQ edge between two nodes.
    // go: CheckConnectionResult.NoEQEdge L1
    pub fn no_eq_edge(&self) -> bool {
        !self.has_eq_cond
    }
}

// go: newConflictDetector L2 (the PlanContext is passed to the methods that build plans)
pub(crate) fn new_conflict_detector() -> ConflictDetector {
    ConflictDetector::default()
}

impl ConflictDetector {
    /// TryCreateCartesianCheckResult creates a CheckConnectionResult representing a
    /// cartesian product between left and right nodes.
    ///
    /// The cartesian edge is appended to the detector (Go's `makeEdge`), so later
    /// `CheckConnection` calls see it (spec §4.2 item 2).
    // go: ConflictDetector.TryCreateCartesianCheckResult L1 [M-PLAN]
    pub fn try_create_cartesian_check_result(
        &mut self,
        arena: &PlanArena,
        left: NodeId,
        right: NodeId,
    ) -> Option<CheckConnectionResult> {
        if !self.all_inner_join {
            return None;
        }
        let (lbs, rbs) = (
            self.nodes[left].bit_set.clone(),
            self.nodes[right].bit_set.clone(),
        );
        let cartesian_edge = self.make_edge(
            arena,
            JoinType::InnerJoin,
            &[],
            lbs,
            rbs,
            Vec::new(),
            Vec::new(),
        );
        Some(CheckConnectionResult {
            node1: left,
            node2: right,
            applied_inner_edges: vec![cartesian_edge],
            applied_non_inner_edge: None,
            has_eq_cond: false,
        })
    }

    // go: ConflictDetector.iterateEdges L2 (an iterator over the edge table instead of a callback)
    fn iterate_edges(&self) -> impl Iterator<Item = &Edge> {
        self.inner_edges
            .iter()
            .chain(self.non_inner_edges.iter())
            .map(|&e| &self.edges[e])
    }

    /// Build constructs the join graph (edges + conflict rules) from a joinGroup.
    /// It returns the list of leaf Nodes (vertexes) of current join group, which will be merged to new join by the enumerator.
    // go: ConflictDetector.Build L1 [M-PLAN]
    pub(crate) fn build(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        group: &JoinGroup,
    ) -> Result<Vec<NodeId>, Error> {
        self.group_root = Some(group.root);
        self.all_inner_join = group.all_inner_join;

        let mut vertex_map: HashMap<i32, NodeId> = HashMap::with_capacity(group.vertexes.len());
        for (i, &v) in group.vertexes.iter().enumerate() {
            recursive_derive_stats(ctx, v, &[])?;
            let node = Node {
                bit_set: new_fast_int_set(&[i as isize]),
                p: v,
                cum_cost: calc_cum_cost_by_children(&ctx.arena, v),
                used_edges: HashSet::new(),
            };
            let cum_cost = node.cum_cost;
            self.nodes.push(node);
            vertex_map.insert(ctx.arena.get(v).id(), self.nodes.len() - 1);
            validate_cum_cost(cum_cost)?;
        }

        self.build_recursive(&ctx.arena, group, group.root, &vertex_map)?;
        Ok(self.group_vertexes.clone())
    }

    /// buildRecursive walks the plan tree bottom-up. For each join node, it:
    ///  1. Recurses into left and right children to collect their edges and vertex sets.
    ///  2. Creates new edge(s) for the current join operator.
    ///  3. Returns the accumulated edges and the union of all vertex sets seen so far.
    ///
    /// The returned edges list is used by parent calls to generate conflict rules.
    // go: ConflictDetector.buildRecursive L1 [M-PLAN]
    fn build_recursive(
        &mut self,
        arena: &PlanArena,
        group: &JoinGroup,
        p: PlanId,
        vertex_map: &HashMap<i32, NodeId>,
    ) -> Result<(Vec<EdgeId>, FastIntSet), Error> {
        let node = arena.get(p);
        if let Some(&vertex_node) = vertex_map.get(&node.id()) {
            self.group_vertexes.push(vertex_node);
            return Ok((Vec::new(), self.nodes[vertex_node].bit_set.clone()));
        }

        // Look through Selection nodes that were kept in the original tree
        // (e.g., Selection between two joins in a nested case).
        if node.kind() == LogicalKind::Selection {
            let (mut child_edges, child_vertexes) =
                self.build_recursive(arena, group, node.children()[0], vertex_map)?;
            let sel_id = node.id();
            let Some(conds) = group.sel_conds.get(&sel_id) else {
                return Err(tidb_base::errors::errorf(
                    "unexpected Selection node (ID: %d) found in buildRecursive",
                    &[Arg::Int(sel_id as i64, "int")],
                ));
            };
            // Create a Selection edge for filter conditions collected from Selection
            // operators that were looked through during extractJoinGroup.
            // Selection-derived edge doesn't have child-edges and child-vertexes,
            // because no need to generate ConflictRule for this edge.
            // But its TES is its all children vertexes for correctness.
            let sel_edge = self.make_edge_internal(
                JoinType::InnerJoin,
                FastIntSet::default(),
                FastIntSet::default(),
                Vec::new(),
                Vec::new(),
                &child_vertexes,
            );
            self.edges[sel_edge].non_eq_conds = conds.clone();
            child_edges.push(sel_edge);
            return Ok((child_edges, child_vertexes));
        }

        // All internal nodes in the join group should be join operators.
        let Some(joinop) = node.as_any().downcast_ref::<LogicalJoin>() else {
            return Err(tidb_base::errors::new(
                "unexpected plan type in conflict detector",
            ));
        };

        let (mut left_edges, left_vertexes) =
            self.build_recursive(arena, group, joinop.children()[0], vertex_map)?;
        let (right_edges, right_vertexes) =
            self.build_recursive(arena, group, joinop.children()[1], vertex_map)?;

        let cur_edges = if joinop.join_type == JoinType::InnerJoin {
            self.make_inner_edge(
                arena,
                joinop,
                &left_vertexes,
                &right_vertexes,
                &left_edges,
                &right_edges,
            )?
        } else {
            let cur_edge = self.make_non_inner_edge(
                arena,
                joinop,
                &left_vertexes,
                &right_vertexes,
                &left_edges,
                &right_edges,
            )?;
            vec![cur_edge]
        };
        if left_vertexes.intersects(&right_vertexes) {
            return Err(tidb_base::errors::new("conflicting join edges detected"));
        }
        let cur_vertexes = left_vertexes.union(&right_vertexes);

        left_edges.extend(right_edges);
        left_edges.extend(cur_edges);
        Ok((left_edges, cur_vertexes))
    }

    /// makeInnerEdge splits an inner join into one edge per conjunct (eq-cond or
    /// non-eq-cond). We can enlarges the search space by allowing each predicate
    /// to be applied independently.
    // go: ConflictDetector.makeInnerEdge L1
    fn make_inner_edge(
        &mut self,
        arena: &PlanArena,
        joinop: &LogicalJoin,
        left_vertexes: &FastIntSet,
        right_vertexes: &FastIntSet,
        left_edges: &[EdgeId],
        right_edges: &[EdgeId],
    ) -> Result<Vec<EdgeId>, Error> {
        if !joinop.na_eq_conditions.is_empty() {
            return Err(tidb_base::errors::new(
                "NAEQConditions not supported in conflict detector yet",
            ));
        }

        let conds = &joinop.equal_conditions;
        let mut non_eq_conds = Vec::with_capacity(
            joinop.left_conditions.len()
                + joinop.right_conditions.len()
                + joinop.other_conditions.len(),
        );
        non_eq_conds.extend(joinop.other_conditions.iter().cloned());
        non_eq_conds.extend(joinop.left_conditions.iter().cloned());
        non_eq_conds.extend(joinop.right_conditions.iter().cloned());

        let mut res = Vec::new();
        if conds.is_empty() && non_eq_conds.is_empty() {
            let tmp = self.make_edge(
                arena,
                JoinType::InnerJoin,
                &[],
                left_vertexes.clone(),
                right_vertexes.clone(),
                left_edges.to_vec(),
                right_edges.to_vec(),
            );
            res.push(tmp);
        }

        for cond in conds {
            let tmp = self.make_edge(
                arena,
                JoinType::InnerJoin,
                std::slice::from_ref(cond),
                left_vertexes.clone(),
                right_vertexes.clone(),
                left_edges.to_vec(),
                right_edges.to_vec(),
            );
            self.edges[tmp].eq_conds.push(Arc::clone(cond));
            res.push(tmp);
        }

        for cond in &non_eq_conds {
            let tmp = self.make_edge(
                arena,
                JoinType::InnerJoin,
                std::slice::from_ref(cond),
                left_vertexes.clone(),
                right_vertexes.clone(),
                left_edges.to_vec(),
                right_edges.to_vec(),
            );
            self.edges[tmp].non_eq_conds.push(Arc::clone(cond));
            res.push(tmp);
        }
        Ok(res)
    }

    /// makeNonInnerEdge creates a single edge for a non-inner join. Unlike inner
    /// joins, all predicates are kept together because outer/semi/anti joins are
    /// atomic — their predicates cannot be applied independently.
    // go: ConflictDetector.makeNonInnerEdge L1
    fn make_non_inner_edge(
        &mut self,
        arena: &PlanArena,
        joinop: &LogicalJoin,
        left_vertexes: &FastIntSet,
        right_vertexes: &FastIntSet,
        left_edges: &[EdgeId],
        right_edges: &[EdgeId],
    ) -> Result<EdgeId, Error> {
        if !joinop.na_eq_conditions.is_empty() {
            return Err(tidb_base::errors::new(
                "NAEQConditions not supported in conflict detector yet",
            ));
        }

        let mut non_eq_conds = Vec::with_capacity(
            joinop.left_conditions.len()
                + joinop.right_conditions.len()
                + joinop.other_conditions.len(),
        );
        non_eq_conds.extend(joinop.left_conditions.iter().cloned());
        non_eq_conds.extend(joinop.right_conditions.iter().cloned());
        non_eq_conds.extend(joinop.other_conditions.iter().cloned());

        let mut conds = joinop.equal_conditions.clone();
        if conds.is_empty() && non_eq_conds.is_empty() {
            return Ok(self.make_edge(
                arena,
                joinop.join_type,
                &[],
                left_vertexes.clone(),
                right_vertexes.clone(),
                left_edges.to_vec(),
                right_edges.to_vec(),
            ));
        }

        conds.extend(non_eq_conds.iter().cloned());

        let e = self.make_edge(
            arena,
            joinop.join_type,
            &conds,
            left_vertexes.clone(),
            right_vertexes.clone(),
            left_edges.to_vec(),
            right_edges.to_vec(),
        );
        self.edges[e].eq_conds = joinop.equal_conditions.clone();
        self.edges[e].non_eq_conds = non_eq_conds;

        Ok(e)
    }

    /// makeEdge basically implements the pseudocode for CD-C in paper(Figure-11).
    // go: ConflictDetector.makeEdge L1
    #[allow(clippy::too_many_arguments)]
    fn make_edge(
        &mut self,
        arena: &PlanArena,
        join_type: JoinType,
        conds: &[ExprRef],
        left_vertexes: FastIntSet,
        right_vertexes: FastIntSet,
        left_edges: Vec<EdgeId>,
        right_edges: Vec<EdgeId>,
    ) -> EdgeId {
        // The following implements the first part of the pseudocode for CD-C in the paper(Figure-11):
        // calc the SES(Syntactic Eligibility Set) and init TES(Total Eligibility Set) as SES.
        let tes = self.calc_ses(arena, conds);
        self.make_edge_internal(
            join_type,
            left_vertexes,
            right_vertexes,
            left_edges,
            right_edges,
            &tes,
        )
    }

    // go: ConflictDetector.makeEdgeInternal L1
    fn make_edge_internal(
        &mut self,
        join_type: JoinType,
        left_vertexes: FastIntSet,
        right_vertexes: FastIntSet,
        left_edges: Vec<EdgeId>,
        right_edges: Vec<EdgeId>,
        tes: &FastIntSet,
    ) -> EdgeId {
        let mut e = Edge {
            // Each new edge is appended to either d.innerEdges or d.nonInnerEdges
            // (see below), so their combined length before the append is the next
            // available unique index.
            idx: (self.inner_edges.len() + self.non_inner_edges.len()) as u64,
            join_type,
            eq_conds: Vec::new(),
            non_eq_conds: Vec::new(),
            left_vertexes,
            right_vertexes,
            left_edges,
            right_edges,
            skip_rules: self.all_inner_join,
            tes: tes.copy(),
            rules: Vec::new(),
        };

        // The following corresponds to the secion 6.2 in the paper(Cross Products and Degenerate Predicates).
        // For degenerate predicates (only one side referenced), force TES to include
        // both sides so the edge can't connect unrelated subsets.
        if !e.tes.intersects(&e.left_vertexes) {
            e.tes = e.tes.union(&e.left_vertexes);
        }
        if !e.tes.intersects(&e.right_vertexes) {
            e.tes = e.tes.union(&e.right_vertexes);
        }

        let id = self.edges.len();
        if join_type == JoinType::InnerJoin {
            self.inner_edges.push(id);
        } else {
            self.non_inner_edges.push(id);
        }

        // The following implements the conflict rule part of the pseudocode for CD-C in the paper(Figure-11).
        // Conflict rules are generated by checking assoc / l-asscom / r-asscom for every
        // (child, parent) edge pair. Skipped when all joins are inner joins, because
        // inner joins are freely reorderable.
        if !self.all_inner_join {
            for &child in &e.left_edges {
                let child = &self.edges[child];
                if !assoc(child, &e) {
                    e.rules.push(right_to_left_rule(child));
                }
                if !left_asscom(child, &e) {
                    e.rules.push(left_to_right_rule(child));
                }
            }
            for &child in &e.right_edges {
                let child = &self.edges[child];
                if !assoc(&e, child) {
                    e.rules.push(left_to_right_rule(child));
                }
                if !right_asscom(&e, child) {
                    e.rules.push(right_to_left_rule(child));
                }
            }
        }

        self.edges.push(e);
        id
    }

    // go: ConflictDetector.calcSES L1 [M-PLAN]
    fn calc_ses(&self, arena: &PlanArena, conds: &[ExprRef]) -> FastIntSet {
        let mut res = FastIntSet::default();
        for cond in conds {
            for &node in &self.group_vertexes {
                let node = &self.nodes[node];
                if expr_reference_schema(cond, arena.get(node.p).schema(arena)) {
                    res = res.union(&node.bit_set);
                }
            }
        }
        res
    }

    /// CheckConnection tests whether any edge can validly connect node1 and node2.
    /// It's corresponding to the pseudocode for APPLICABLE(b/c) in the paper(Figure-9).
    /// The basic idea is: It collects all applicable inner edges (there can be many) and at most one
    /// non-inner edge. The result is later passed to MakeJoin() to build the plan.
    ///
    /// Go's nil-node check is unreachable: node ids always index the node table.
    // go: ConflictDetector.CheckConnection L2 (node ids cannot be nil, spec §8 item 4)
    pub fn check_connection(
        &self,
        node1: NodeId,
        node2: NodeId,
    ) -> Result<CheckConnectionResult, Error> {
        let (n1, n2) = (&self.nodes[node1], &self.nodes[node2]);
        let mut result = CheckConnectionResult::default();
        for &e in &self.inner_edges {
            let edge = &self.edges[e];
            if n1.check_used_edges(edge.idx) || n2.check_used_edges(edge.idx) {
                continue;
            }
            if edge.check_inner_edge_applicable(n1, n2) {
                result.applied_inner_edges.push(e);
                result.has_eq_cond = result.has_eq_cond || !edge.eq_conds.is_empty();
            }
        }
        let mut swap_node = false;
        for &e in &self.non_inner_edges {
            let edge = &self.edges[e];
            if n1.check_used_edges(edge.idx) || n2.check_used_edges(edge.idx) {
                continue;
            }
            let ok1 = edge.check_non_inner_edge_applicable(n1, n2);
            let ok2 = edge.check_non_inner_edge_applicable(n2, n1);
            if ok1 && ok2 {
                return Err(tidb_base::errors::new(
                    "node1 and node2 cannot be connected by non-inner edges of different direction",
                ));
            }
            if ok1 || ok2 {
                if result.applied_non_inner_edge.is_some() {
                    return Err(tidb_base::errors::new(
                        "multiple non-inner edges applied between two nodes",
                    ));
                }
                result.applied_non_inner_edge = Some(e);
                result.has_eq_cond = result.has_eq_cond || !edge.eq_conds.is_empty();
                // No need to worry about `swapNode` changing from true to false in the next loop,
                // because an error will be returned if there are multiple different non-inner edges.
                swap_node = ok2;
            }
        }
        if swap_node {
            result.node1 = node2;
            result.node2 = node1;
        } else {
            result.node1 = node1;
            result.node2 = node2;
        }
        Ok(result)
    }

    /// MakeJoin construct a join plan from the check result.
    // go: ConflictDetector.MakeJoin L1 [M-PLAN]
    pub fn make_join(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        check_result: &CheckConnectionResult,
        vertex_hints: &HashMap<i32, JoinMethodHint>,
    ) -> Result<NodeId, Error> {
        let num_inner_edges = check_result.applied_inner_edges.len();
        let num_non_inner_edges = usize::from(check_result.applied_non_inner_edge.is_some());

        let mut new_join: Option<PlanId> = None;
        // Note that non-inner edges should be processed first then inner edges,
        // because inner joins can be appended to existing non-inner join as selections.
        if num_non_inner_edges > 0 {
            new_join = Some(self.make_non_inner_join(ctx, check_result, vertex_hints)?);
        }
        let p = if num_inner_edges > 0 {
            self.make_inner_join(ctx, check_result, new_join, vertex_hints)?
        } else {
            new_join.ok_or_else(|| tidb_base::errors::new("failed to make join plan"))?
        };
        recursive_derive_stats(ctx, p, &[])?;

        let node1 = &self.nodes[check_result.node1];
        let node2 = &self.nodes[check_result.node2];
        let mut used_edges = HashSet::with_capacity(
            num_inner_edges + num_non_inner_edges + node1.used_edges.len() + node2.used_edges.len(),
        );
        for &e in &check_result.applied_inner_edges {
            used_edges.insert(self.edges[e].idx);
        }
        if let Some(e) = check_result.applied_non_inner_edge {
            used_edges.insert(self.edges[e].idx);
        }
        used_edges.extend(node1.used_edges.iter().copied());
        used_edges.extend(node2.used_edges.iter().copied());
        let cum_cost = calc_cum_cost(&ctx.arena, p, Some(node1), Some(node2));
        validate_cum_cost(cum_cost)?;
        let node = Node {
            bit_set: node1.bit_set.union(&node2.bit_set),
            p,
            cum_cost,
            used_edges,
        };
        self.nodes.push(node);
        Ok(self.nodes.len() - 1)
    }

    // go: makeNonInnerJoin L1 [M-PLAN]
    fn make_non_inner_join(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        check_result: &CheckConnectionResult,
        vertex_hints: &HashMap<i32, JoinMethodHint>,
    ) -> Result<PlanId, Error> {
        let e = check_result
            .applied_non_inner_edge
            .expect("a non-inner edge");
        let (join_type, eq_conds, non_eq_conds) = {
            let e = &self.edges[e];
            (e.join_type, e.eq_conds.clone(), e.non_eq_conds.clone())
        };

        let (n1, n2) = (check_result.node1, check_result.node2);
        let (left, right, mut aligned_eq_conds) =
            align_eq_conds(ctx, self.nodes[n1].p, self.nodes[n2].p, &eq_conds)?;
        self.nodes[n1].p = left;
        self.nodes[n2].p = right;

        let mut join = new_cartesian_join(ctx, join_type, left, right, vertex_hints);
        // After join reorder, the NOT_NULL flag of the null-producing side should be removed.
        // We've done this for new join's output schema in LogicalJoin.MergeSchema().
        // Here we do the same thing for expressions in join conditions.
        // For example:
        //   Before reorder: t1 left (t2 left t3 on t2.c2 = t3.c2) on t1.c1 = t2.c1
        //   After reorder, (t1 left t2 on t1.c1 = t2.c1) left t3 on t2.c2 = t3.c2;
        //   We should make sure there is no NOT_NULL flag in `t2.c1`.
        let join_schema = join.schema(&ctx.arena).clone();
        for cond in aligned_eq_conds.iter_mut() {
            let (new_cond, _) = align_not_null_with_schema(cond, Some(&join_schema));
            assert!(
                new_cond.as_scalar_function().is_some(),
                "an aligned eq condition is a scalar function"
            );
            *cond = new_cond;
        }
        let mut aligned_non_eq_conds = Vec::with_capacity(non_eq_conds.len());
        for cond in &non_eq_conds {
            aligned_non_eq_conds.push(align_not_null_with_schema(cond, Some(&join_schema)).0);
        }
        join.equal_conditions = aligned_eq_conds;
        let left_schema = ctx.arena.get(left).schema(&ctx.arena);
        let right_schema = ctx.arena.get(right).schema(&ctx.arena);
        for cond in aligned_non_eq_conds {
            let from_left = expr_from_schema(&cond, left_schema);
            let from_right = expr_from_schema(&cond, right_schema);
            if from_left && !from_right {
                join.left_conditions.push(cond);
            } else if !from_left && from_right {
                join.right_conditions.push(cond);
            } else {
                join.other_conditions.push(cond);
            }
        }
        Ok(ctx.arena.alloc(Box::new(join)))
    }

    // go: makeInnerJoin L1 [M-PLAN]
    fn make_inner_join(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        check_result: &CheckConnectionResult,
        existing_join: Option<PlanId>,
        vertex_hints: &HashMap<i32, JoinMethodHint>,
    ) -> Result<PlanId, Error> {
        if let Some(existing_join) = existing_join {
            // Append selections to existing join.
            // For example: (R1 LEFT JOIN R2 ON R1.c1 = R2.c1) INNER JOIN R3 ON R2.c2 = R3.c2 and (R1.c3 = R2.c3 and R1.c4 IS NULL)
            // there will be two edges for R1 and R2, one is R1.c1 = R2.c1, the other is R1.c3 = R2.c3 and R1.c4 IS NULL,
            // the second edge is a INNER JOIN edge, and we will append it as selection to the first LEFT JOIN edge.
            let mut cond_cap = 0;
            for &e in &check_result.applied_inner_edges {
                cond_cap += self.edges[e].eq_conds.len() + self.edges[e].non_eq_conds.len();
            }
            let mut conditions = Vec::with_capacity(cond_cap);
            for &e in &check_result.applied_inner_edges {
                conditions.extend(self.edges[e].eq_conds.iter().cloned());
                conditions.extend(self.edges[e].non_eq_conds.iter().cloned());
            }
            let offset = ctx.arena.get(existing_join).query_block_offset();
            let mut res_selection = LogicalSelection::init(conditions, ctx, offset);
            res_selection.set_children(vec![existing_join]);
            return Ok(ctx.arena.alloc(Box::new(res_selection)));
        }

        let (n1, n2) = (check_result.node1, check_result.node2);
        let mut new_eq_conds = Vec::with_capacity(8);
        let mut new_other_conds = Vec::with_capacity(8);
        for &e in &check_result.applied_inner_edges {
            let eq_conds = self.edges[e].eq_conds.clone();
            let (left, right, aligned_eq_conds) =
                align_eq_conds(ctx, self.nodes[n1].p, self.nodes[n2].p, &eq_conds)?;
            self.nodes[n1].p = left;
            self.nodes[n2].p = right;
            new_eq_conds.extend(aligned_eq_conds);
            new_other_conds.extend(self.edges[e].non_eq_conds.iter().cloned());
        }
        let join_type = self.edges[check_result.applied_inner_edges[0]].join_type;
        let mut join = new_cartesian_join(
            ctx,
            join_type,
            self.nodes[n1].p,
            self.nodes[n2].p,
            vertex_hints,
        );
        join.equal_conditions.extend(new_eq_conds);
        join.other_conditions.extend(new_other_conds);

        Ok(ctx.arena.alloc(Box::new(join)))
    }

    /// HasRemainingEdges checks if there are remaining edges not in usedEdges.
    // go: ConflictDetector.HasRemainingEdges L1
    pub fn has_remaining_edges(&self, used_edges: &HashSet<u64>) -> bool {
        for e in self.iterate_edges() {
            if (!e.eq_conds.is_empty() || !e.non_eq_conds.is_empty())
                && !used_edges.contains(&e.idx)
            {
                return true;
            }
        }
        false
    }

    /// HasRemainingEdgesInSubset checks whether a subset still misses any real edge
    /// whose referenced relations are fully contained in the subset.
    // go: ConflictDetector.HasRemainingEdgesInSubset L1
    pub fn has_remaining_edges_in_subset(
        &self,
        subset: &FastIntSet,
        used_edges: &HashSet<u64>,
    ) -> bool {
        for e in self.iterate_edges() {
            if e.eq_conds.is_empty() && e.non_eq_conds.is_empty() {
                continue;
            }
            if used_edges.contains(&e.idx) {
                continue;
            }
            if !e.tes.subset_of(subset) {
                continue;
            }
            if !e.left_vertexes.union(&e.right_vertexes).subset_of(subset) {
                continue;
            }
            return true;
        }
        false
    }

    /// The inner edges in allocation order (`d.innerEdges`).
    // glue: field access d.innerEdges
    pub(crate) fn inner_edges(&self) -> impl Iterator<Item = &Edge> {
        self.inner_edges.iter().map(|&e| &self.edges[e])
    }

    /// The non-inner edges in allocation order (`d.nonInnerEdges`).
    // glue: field access d.nonInnerEdges
    pub(crate) fn non_inner_edges(&self) -> impl Iterator<Item = &Edge> {
        self.non_inner_edges.iter().map(|&e| &self.edges[e])
    }
}

impl Edge {
    /// checkInnerEdgeApplicable validates that this inner edge can connect node1 and node2.
    /// For inner joins the two sides are symmetric, so we only require:
    ///   - All conflict rules are satisfied.
    ///   - TES ⊆ (S1 ∪ S2): all required relations are present.
    ///   - TES ∩ S1 ≠ ∅ and TES ∩ S2 ≠ ∅: the edge truly connects both sides.
    // go: edge.checkInnerEdgeApplicable L1
    fn check_inner_edge_applicable(&self, node1: &Node, node2: &Node) -> bool {
        if !self.skip_rules && !self.check_rules(node1, node2) {
            return false;
        }
        self.tes.subset_of(&node1.bit_set.union(&node2.bit_set))
            && self.tes.intersects(&node1.bit_set)
            && self.tes.intersects(&node2.bit_set)
    }

    /// checkNonInnerEdgeApplicable validates that this non-inner edge can connect node1 (left)
    /// and node2 (right). Beyond the inner-edge checks, it enforces side semantics:
    /// the original left vertexes (∩ TES) must land entirely in node1, and the
    /// original right vertexes (∩ TES) must land entirely in node2.
    // go: edge.checkNonInnerEdgeApplicable L1
    fn check_non_inner_edge_applicable(&self, node1: &Node, node2: &Node) -> bool {
        if !self.skip_rules && !self.check_rules(node1, node2) {
            return false;
        }
        self.left_vertexes
            .intersection(&self.tes)
            .subset_of(&node1.bit_set)
            && self
                .right_vertexes
                .intersection(&self.tes)
                .subset_of(&node2.bit_set)
            && self.tes.intersects(&node1.bit_set)
            && self.tes.intersects(&node2.bit_set)
    }

    /// checkRules verifies that all conflict rules are satisfied for the candidate
    /// set S = S1 ∪ S2. A rule {from → to} fails if from ∩ S ≠ ∅ but to ⊄ S.
    // go: edge.checkRules L1
    fn check_rules(&self, node1: &Node, node2: &Node) -> bool {
        let s = node1.bit_set.union(&node2.bit_set);
        for r in &self.rules {
            if r.from.intersects(&s) && !r.to.subset_of(&s) {
                return false;
            }
        }
        true
    }
}

/// rightToLeftRule creates a conflict rule: if child's right vertexes appear in S,
/// then child's left vertexes (or the subset intersecting TES) must also be in S.
// go: rightToLeftRule L1
fn right_to_left_rule(child: &Edge) -> Rule {
    let mut rule = Rule {
        from: child.right_vertexes.clone(),
        to: FastIntSet::default(),
    };
    if child.left_vertexes.intersects(&child.tes) {
        rule.to = child.left_vertexes.intersection(&child.tes);
    } else {
        rule.to = child.left_vertexes.clone();
    }
    rule
}

/// leftToRightRule creates a conflict rule: if child's left vertexes appear in S,
/// then child's right vertexes (or the subset intersecting TES) must also be in S.
// go: leftToRightRule L1
fn left_to_right_rule(child: &Edge) -> Rule {
    let mut rule = Rule {
        from: child.left_vertexes.clone(),
        to: FastIntSet::default(),
    };
    if child.right_vertexes.intersects(&child.tes) {
        rule.to = child.right_vertexes.intersection(&child.tes);
    } else {
        rule.to = child.right_vertexes.clone();
    }
    rule
}

/// joinTypeConvertTable maps logicalop.JoinType to indices used in rule tables.
const JOIN_TYPE_CONVERT_TABLE: [usize; 7] = [
    0, // INNER
    1, // LEFT OUTER
    2, // RIGHT OUTER
    3, // LEFT SEMI
    4, // LEFT ANTI
    3, // LEFT OUTER SEMI
    4, // ANTI LEFT OUTER SEMI
];

// go: assoc L1
fn assoc(e1: &Edge, e2: &Edge) -> bool {
    let j1 = JOIN_TYPE_CONVERT_TABLE[e1.join_type as usize];
    let j2 = JOIN_TYPE_CONVERT_TABLE[e2.join_type as usize];
    ASSOC_RULE_TABLE[j1][j2] == 1
}

// go: leftAsscom L1
fn left_asscom(e1: &Edge, e2: &Edge) -> bool {
    let j1 = JOIN_TYPE_CONVERT_TABLE[e1.join_type as usize];
    let j2 = JOIN_TYPE_CONVERT_TABLE[e2.join_type as usize];
    LEFT_ASSCOM_RULE_TABLE[j1][j2] == 1
}

// go: rightAsscom L1
fn right_asscom(e1: &Edge, e2: &Edge) -> bool {
    let j1 = JOIN_TYPE_CONVERT_TABLE[e1.join_type as usize];
    let j2 = JOIN_TYPE_CONVERT_TABLE[e2.join_type as usize];
    RIGHT_ASSCOM_RULE_TABLE[j1][j2] == 1
}

// go: alignEQConds L2 (NewFunctionInternal's blocked error is returned, D09.9 spec §4.4)
fn align_eq_conds(
    ctx: &mut PlanCtx<'_>,
    mut left: PlanId,
    mut right: PlanId,
    eq_conds: &[ExprRef],
) -> Result<(PlanId, PlanId, Vec<ExprRef>), Error> {
    if eq_conds.is_empty() {
        return Ok((left, right, Vec::new()));
    }
    let mut res = Vec::with_capacity(eq_conds.len());
    for cond in eq_conds {
        let sf = cond
            .as_scalar_function()
            .expect("an eq condition is a scalar function");
        let args = sf.get_args();
        if args.len() != 2 {
            return Err(tidb_base::errors::errorf(
                "unexpected eq condition args: %d",
                &[Arg::Int(args.len() as i64, "int")],
            ));
        }
        let (left_schema, right_schema) = (
            ctx.arena.get(left).schema(&ctx.arena),
            ctx.arena.get(right).schema(&ctx.arena),
        );
        if expr_from_schema(&args[0], left_schema) && expr_from_schema(&args[1], right_schema) {
            res.push(Arc::clone(cond));
            continue;
        }
        if expr_from_schema(&args[1], left_schema) && expr_from_schema(&args[0], right_schema) {
            let swapped = new_function_internal_or_blocked(
                &*ctx.expr_ctx,
                &sf.func_name.l,
                sf.get_static_type().clone(),
                vec![Arc::clone(&args[1]), Arc::clone(&args[0])],
            )?;
            let Some(mut swapped) = swapped.filter(|s| s.as_scalar_function().is_some()) else {
                return Err(tidb_base::errors::new(
                    "failed to build swapped eq condition",
                ));
            };
            let s_args = swapped
                .as_scalar_function()
                .expect("scalar function")
                .get_args()
                .to_vec();
            let is_col0 = s_args[0].as_column().is_some();
            let is_col1 = s_args[1].as_column().is_some();
            if !is_col0 || !is_col1 {
                let mut l_col = Arc::clone(&s_args[0]);
                let mut r_col = Arc::clone(&s_args[1]);
                if !is_col0 {
                    let (new_left, col) = inject_expr(ctx, left, Arc::clone(&s_args[0]));
                    left = new_left;
                    l_col = Arc::new(Expr::Column((*col).clone()));
                }
                if !is_col1 {
                    let (new_right, col) = inject_expr(ctx, right, Arc::clone(&s_args[1]));
                    right = new_right;
                    r_col = Arc::new(Expr::Column((*col).clone()));
                }
                swapped = new_function_internal_or_blocked(
                    &*ctx.expr_ctx,
                    &sf.func_name.l,
                    sf.get_static_type().clone(),
                    vec![l_col, r_col],
                )?
                .filter(|s| s.as_scalar_function().is_some())
                .expect("Go asserts the rebuilt eq condition is a *ScalarFunction");
            }
            res.push(swapped);
            continue;
        }
        return Err(tidb_base::errors::new(
            "eq condition does not match join sides",
        ));
    }
    Ok((left, right, res))
}

/// alignNotNullWithSchema update the columns in expression with the one from schema,
/// whose NOT_NULL flag has already been updated by LogicalJoin.MergeSchema().
// go: alignNotNullWithSchema L1 [M-FT]
fn align_not_null_with_schema(expr: &ExprRef, schema: Option<&Schema>) -> (ExprRef, bool) {
    let Some(schema) = schema else {
        return (Arc::clone(expr), false);
    };
    let try_update_not_null_flag = |dst_col: &Column, src_col: &Column| -> Option<Column> {
        let src_not_null_flag = has_not_null_flag(src_col.ret_type.get_flag());
        let dst_not_null_flag = has_not_null_flag(dst_col.ret_type.get_flag());
        if src_not_null_flag != dst_not_null_flag {
            let mut new_tp = dst_col.ret_type.deep_copy();
            // Make sure NOT_NULL flag of dstCol be same with srcCol.
            if src_not_null_flag {
                new_tp.add_flag(NotNullFlag);
            } else {
                new_tp.del_flag(NotNullFlag);
            }
            let mut new_col = dst_col.clone();
            new_col.ret_type = Arc::new(new_tp);
            return Some(new_col);
        }
        None
    };
    match &**expr {
        Expr::Column(e) => {
            if let Some(schema_col) = schema.retrieve_column(e)
                && let Some(new_col) = try_update_not_null_flag(e, schema_col)
            {
                return (Arc::new(Expr::Column(new_col)), true);
            }
            (Arc::clone(expr), false)
        }
        Expr::CorrelatedColumn(e) => {
            if let Some(schema_col) = schema.retrieve_column(&e.column)
                && let Some(new_col) = try_update_not_null_flag(&e.column, schema_col)
            {
                let mut clone: CorrelatedColumn = e.clone();
                clone.column = new_col;
                return (Arc::new(Expr::CorrelatedColumn(clone)), true);
            }
            (Arc::clone(expr), false)
        }
        Expr::ScalarFunction(e) => {
            let mut need_clone = false;
            let mut new_args = e.get_args().to_vec();
            for arg in new_args.iter_mut() {
                let (new_arg, updated) = align_not_null_with_schema(arg, Some(schema));
                if updated {
                    *arg = new_arg;
                    need_clone = true;
                }
            }
            if need_clone {
                let mut clone = e.clone();
                for (i, arg) in new_args.into_iter().enumerate() {
                    clone.function.args[i] = arg;
                }
                return (Arc::new(Expr::ScalarFunction(clone)), true);
            }
            (Arc::clone(expr), false)
        }
        _ => (Arc::clone(expr), false),
    }
}

/// `newCartesianJoin`: the join is returned before it is put in the arena (its plan id is
/// allocated by `Init`, as in Go).
// go: newCartesianJoin L1 [M-PLAN]
pub(crate) fn new_cartesian_join(
    ctx: &mut PlanCtx<'_>,
    join_type: JoinType,
    left: PlanId,
    right: PlanId,
    vertex_hints: &HashMap<i32, JoinMethodHint>,
) -> LogicalJoin {
    let mut offset = ctx.arena.get(left).query_block_offset();
    if offset != ctx.arena.get(right).query_block_offset() {
        offset = -1;
    }

    let mut join = LogicalJoin::init(ctx, offset);
    join.join_type = join_type;
    join.reordered = true;
    join.sp.set_schema(merge_schema(
        Some(ctx.arena.get(left).schema(&ctx.arena)),
        Some(ctx.arena.get(right).schema(&ctx.arena)),
    ));
    join.set_children(vec![left, right]);
    join.merge_schema(&ctx.arena);
    set_new_join_with_hint(ctx, &mut join, vertex_hints);
    join
}

/// assocRuleTable[e1][e2] indicates whether the associativity transformation
///
/// ```text
/// (R1 ⋈_e1 R2) ⋈_e2 R3  ⟺  R1 ⋈_e1 (R2 ⋈_e2 R3)
/// ```
///
/// is valid for the given pair of join types (0 — property does NOT hold; 1 — holds
/// unconditionally; 2 — holds only under null rejection, unused).
const ASSOC_RULE_TABLE: [[u8; 5]; 5] = [
    //  INNER  LEFT   RIGHT  SEMI   ANTI
    /* INNER  */ [1, 1, 0, 1, 1],
    /* LEFT   */ [0, 1, 0, 0, 0], // assoc(LEFT,LEFT)=1
    /* RIGHT  */ [1, 1, 1, 1, 1], // assoc(RIGHT,RIGHT)=1
    /* SEMI   */ [0, 0, 0, 0, 0],
    /* ANTI   */ [0, 0, 0, 0, 0],
];

/// leftAsscomRuleTable[e1][e2]: `(R1 ⋈_e1 R2) ⋈_e2 R3  ⟺  (R1 ⋈_e2 R3) ⋈_e1 R2`.
const LEFT_ASSCOM_RULE_TABLE: [[u8; 5]; 5] = [
    //  INNER  LEFT   RIGHT  SEMI   ANTI
    /* INNER  */ [1, 1, 0, 1, 1],
    /* LEFT   */ [1, 1, 1, 1, 1],
    /* RIGHT  */ [0, 1, 0, 0, 0],
    /* SEMI   */ [1, 1, 0, 1, 1],
    /* ANTI   */ [1, 1, 0, 1, 1],
];

/// rightAsscomRuleTable[e1][e2]: `R1 ⋈_e1 (R2 ⋈_e2 R3)  ⟺  R2 ⋈_e2 (R1 ⋈_e1 R3)`.
const RIGHT_ASSCOM_RULE_TABLE: [[u8; 5]; 5] = [
    //  INNER  LEFT   RIGHT  SEMI   ANTI
    /* INNER  */ [1, 0, 1, 0, 0],
    /* LEFT   */ [0, 0, 1, 0, 0],
    /* RIGHT  */ [1, 1, 1, 0, 0],
    /* SEMI   */ [0, 0, 0, 0, 0],
    /* ANTI   */ [0, 0, 0, 0, 0],
];
