//! go-file: pkg/planner/core/flat_plan.go
//!
//! `FlatPhysicalPlan` and `FlattenPhysicalPlan` (block D10.9): flattens a physical plan tree
//! in depth-first traversal order with indentation and parent-child index links for EXPLAIN.

use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;

use tidb_base::kv::{self, StoreType};
use tidb_base::texttree::indent4_child;

use crate::PhysicalPlanRef;
use crate::base::PhysicalKind;
use crate::core::common_plans::Explain;
use crate::core::physical_plans::{
    CTEDefinition, Cop, PhysicalApply, PhysicalCTE, PhysicalHashJoin, PhysicalIndexHashJoin,
    PhysicalIndexJoin, PhysicalIndexLookUpReader, PhysicalIndexMergeJoin, PhysicalIndexMergeReader,
    PhysicalIndexReader, PhysicalMergeJoin, PhysicalTableReader, ReadReqType,
};
use crate::logicalop::JoinType;

/// FlatPhysicalPlan provides an easier structure to traverse a plan and collect needed information.
#[derive(Debug, Default)]
pub struct FlatPhysicalPlan {
    pub main: FlatPlanTree,
    pub ctes: Vec<FlatPlanTree>,
    pub scalar_sub_queries: Vec<FlatPlanTree>,
    /// InExecute means if the original plan tree contains Execute operator.
    pub in_execute: bool,
    /// InExplain means if the original plan tree contains Explain operator.
    pub in_explain: bool,
    /// The fields below are only used when building the FlatPhysicalPlan.
    build_side_first: bool,
    ctes_to_flatten: Vec<PhysicalCTE>,
}

/// FlatPlanTree is a simplified plan tree.
/// It arranges all operators in the tree as a slice, ordered by the order of traversing the tree,
/// which means a depth-first traversal plus some special rule for some operators.
#[derive(Debug, Default)]
pub struct FlatPlanTree(pub Vec<FlatOperator>);

impl FlatPlanTree {
    /// GetSelectPlan skips Insert, Delete, and Update at the beginning of the FlatPlanTree
    /// and the foreign key check/cascade plan at the end of the FlatPlanTree.
    // go: FlatPlanTree.GetSelectPlan L2 (DML Insert/Delete/Update and FKCheck/FKCascade are write-path X, not in tidb-rs)
    pub fn get_select_plan(&self) -> (&[FlatOperator], usize) {
        if self.0.is_empty() {
            return (&[], 0);
        }
        // DML (Insert/Delete/Update) and FKCheck/FKCascade are write-path (X) and do not exist
        // in tidb-rs; every operator in Main belongs to the select plan starting at index 0.
        (&self.0[..], 0)
    }
}

/// FlatOperator is a simplified operator.
/// It contains a reference to the original operator and some usually needed information.
#[derive(Clone)]
pub struct FlatOperator {
    /// A reference to the original operator.
    pub origin: PhysicalPlanRef,
    /// ChildrenIdx is the indexes of the children of this operator in the FlatPlanTree.
    /// It's ordered from small to large.
    pub children_idx: Vec<usize>,
    /// ChildrenEndIdx is the index of the last operator of children subtrees of this operator in the FlatPlanTree.
    pub children_end_idx: usize,
    /// NeedReverseDriverSide means if we need to reverse the order of children to keep build side before probe side.
    pub need_reverse_driver_side: bool,
    pub depth: u32,
    pub label: OperatorLabel,
    pub is_root: bool,
    pub store_type: StoreType,
    /// ReqType is only meaningful when IsRoot is false.
    pub req_type: ReadReqType,
    /// The below two fields are mainly for text tree formatting. See texttree.PrettyIdentifier().
    pub text_tree_indent: String,
    pub is_last_child: bool,
    pub is_physical_plan: bool,
}

impl fmt::Debug for FlatOperator {
    // glue: Debug formatting for FlatOperator
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlatOperator")
            .field("tp", &self.origin.tp())
            .field("id", &self.origin.id())
            .field("depth", &self.depth)
            .field("label", &self.label)
            .field("is_root", &self.is_root)
            .field("store_type", &self.store_type)
            .field("req_type", &self.req_type)
            .field("children_idx", &self.children_idx)
            .field("children_end_idx", &self.children_end_idx)
            .finish()
    }
}

/// OperatorLabel acts as some additional information to the name, usually it means its relationship with its parent.
/// It's useful for index join, apply, index lookup, cte and so on.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum OperatorLabel {
    /// Empty means OperatorLabel is meaningless for this operator.
    #[default]
    Empty = 0,
    /// BuildSide means this operator is at the build side of its parent.
    BuildSide = 1,
    /// ProbeSide means this operator is at the probe side of its parent.
    ProbeSide = 2,
    /// SeedPart means this operator is the seed part of its parent (a cte).
    SeedPart = 3,
    /// RecursivePart means this operator is the recursive part of its parent (a cte).
    RecursivePart = 4,
}

impl OperatorLabel {
    // go: OperatorLabel.String L1
    pub fn as_str(self) -> &'static str {
        match self {
            OperatorLabel::Empty => "",
            OperatorLabel::BuildSide => "(Build)",
            OperatorLabel::ProbeSide => "(Probe)",
            OperatorLabel::SeedPart => "(Seed Part)",
            OperatorLabel::RecursivePart => "(Recursive Part)",
        }
    }
}

impl fmt::Display for OperatorLabel {
    // glue: Display forwarding to OperatorLabel.String
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone)]
struct OperatorCtx {
    depth: u32,
    label: OperatorLabel,
    is_root: bool,
    store_type: StoreType,
    req_type: ReadReqType,
    indent: String,
    is_last_child: bool,
}

/// FlattenPhysicalPlan generates a FlatPhysicalPlan from a PhysicalPlan (or Explain).
// go: FlattenPhysicalPlan L1 [M-CTX]
pub fn flatten_physical_plan(
    p: Option<&PhysicalPlanRef>,
    build_side_first: bool,
) -> Option<FlatPhysicalPlan> {
    flatten_physical_plan_with_vars(p, build_side_first, None)
}

/// FlattenPhysicalPlan with session variables so `MapScalarSubQ` scalar subqueries registered
/// during `EXPLAIN` (`ExplainNonEvaledSubQuery`) are flattened into `scalar_sub_queries`.
// glue: FlattenPhysicalPlan with SessionVars (M-CTX: plan nodes do not hold SCtx)
pub fn flatten_physical_plan_with_vars(
    p: Option<&PhysicalPlanRef>,
    build_side_first: bool,
    vars: Option<&tidb_sessionctx::variable::session::SessionVars>,
) -> Option<FlatPhysicalPlan> {
    let p = p?;
    let mut res = FlatPhysicalPlan {
        build_side_first,
        ..Default::default()
    };
    let init_info = OperatorCtx {
        depth: 0,
        label: OperatorLabel::Empty,
        is_root: true,
        store_type: kv::TiDB,
        req_type: Cop,
        indent: String::new(),
        is_last_child: true,
    };
    let mut target = FlatPlanTree::default();
    res.flatten_recursively(p, &init_info, &mut target);
    res.main = target;
    res.flatten_queued_ctes(&init_info);
    if let Some(vars) = vars {
        for scalar_sub_q in &vars.state.map_scalar_sub_q {
            if let Ok(casted) = Arc::clone(scalar_sub_q)
                .downcast::<crate::core::scalar_subq_expression::ScalarSubqueryEvalCtx>(
            ) {
                let mut sub_q_tree = FlatPlanTree::default();
                res.flatten_scalar_sub_q_recursively(&casted, &init_info, &mut sub_q_tree);
                res.scalar_sub_queries.push(sub_q_tree);
            }
        }
    }
    Some(res)
}

/// FlattenPhysicalPlan of an `Execute` plan (the EXECUTE of a prepared statement), which is
/// not a physical plan here. Go's `flattenRecursively` skips the Execute operator itself
/// (`flattenSingle`: it has no explain ID) and flattens its inner plan as a root child, at
/// depth 1 with the parent's context (`case *Execute`, flat_plan.go:419).
// glue: the Execute arm of Go's FlattenPhysicalPlan / flattenRecursively (Execute is not a PhysicalPlan here)
pub fn flatten_execute_plan(
    inner: Option<&PhysicalPlanRef>,
    build_side_first: bool,
) -> FlatPhysicalPlan {
    let mut res = FlatPhysicalPlan {
        build_side_first,
        in_execute: true,
        ..Default::default()
    };
    let mut target = FlatPlanTree::default();
    if let Some(inner) = inner {
        let child_ctx = OperatorCtx {
            depth: 1,
            label: OperatorLabel::Empty,
            is_root: true,
            store_type: kv::TiDB,
            req_type: Cop,
            indent: String::new(),
            is_last_child: true,
        };
        res.flatten_recursively(inner, &child_ctx, &mut target);
    }
    res.main = target;
    let init_info = OperatorCtx {
        depth: 0,
        label: OperatorLabel::Empty,
        is_root: true,
        store_type: kv::TiDB,
        req_type: Cop,
        indent: String::new(),
        is_last_child: true,
    };
    res.flatten_queued_ctes(&init_info);
    res
}

impl FlatPhysicalPlan {
    // glue: CTE flattening loop shared by flatten_physical_plan / flatten_execute_plan
    fn flatten_queued_ctes(&mut self, init_info: &OperatorCtx) {
        let mut flattened_cte_plan: HashSet<isize> =
            HashSet::with_capacity(self.ctes_to_flatten.len());
        // Note that ctes_to_flatten may grow during the loop as nested CTEs are discovered.
        let mut i = 0;
        while i < self.ctes_to_flatten.len() {
            let cte_def = self.ctes_to_flatten[i].to_cte_definition();
            i += 1;
            let id_for_storage = cte_def.cte.lock().id_for_storage;
            if !flattened_cte_plan.insert(id_for_storage) {
                continue;
            }
            let cte_explained = self.flatten_cte_recursively(cte_def, init_info);
            self.ctes.push(cte_explained);
        }
    }

    // go: FlatPhysicalPlan.flattenCTERecursively L1
    fn flatten_cte_recursively(
        &mut self,
        cte_def: CTEDefinition,
        info: &OperatorCtx,
    ) -> FlatPlanTree {
        let seed_plan = cte_def.seed_plan.clone();
        let recur_plan = cte_def.recur_plan.clone();
        let cte_ref: PhysicalPlanRef = Arc::new(cte_def);
        let mut target = FlatPlanTree::default();
        let flat_idx = self.flatten_single(&cte_ref, info).map(|flat| {
            target.0.push(flat);
            target.0.len() - 1
        });
        let mut child_idxs = Vec::new();
        let mut child_info = OperatorCtx {
            depth: info.depth + 1,
            label: OperatorLabel::SeedPart,
            is_root: true,
            store_type: kv::TiDB,
            req_type: Cop,
            indent: indent4_child(&info.indent, info.is_last_child),
            is_last_child: recur_plan.is_none(),
        };
        if let Some(seed) = &seed_plan
            && let Some(cidx) = self.flatten_recursively(seed, &child_info, &mut target)
        {
            child_idxs.push(cidx);
        }
        if let Some(recur) = &recur_plan {
            child_info.label = OperatorLabel::RecursivePart;
            child_info.is_last_child = true;
            if let Some(cidx) = self.flatten_recursively(recur, &child_info, &mut target) {
                child_idxs.push(cidx);
            }
        }
        if let Some(idx) = flat_idx {
            target.0[idx].children_idx = child_idxs;
            target.0[idx].children_end_idx = target.0.len() - 1;
        }
        target
    }

    // go: FlatPhysicalPlan.flattenSingle L1
    fn flatten_single(&self, p: &PhysicalPlanRef, info: &OperatorCtx) -> Option<FlatOperator> {
        // Some operators are not initialized and given an ExplainID. So their explain IDs are "_0"
        // (when in EXPLAIN FORMAT = 'brief' it will be ""), we skip such operators.
        // Examples: Explain, Execute
        if p.tp().is_empty() && p.id() == 0 {
            return None;
        }
        let is_physical_plan = !matches!(
            p.kind(),
            PhysicalKind::Explain
                | PhysicalKind::Simple
                | PhysicalKind::Set
                | PhysicalKind::Prepare
                | PhysicalKind::Deallocate
                | PhysicalKind::DDL
                | PhysicalKind::ShowNextRowID
                | PhysicalKind::Trace
                | PhysicalKind::ShowDDL
                | PhysicalKind::ShowDDLJobQueries
                | PhysicalKind::ShowDDLJobQueriesWithRange
                | PhysicalKind::AdminShowBDRRole
                | PhysicalKind::ShowSlow
                | PhysicalKind::ReloadExprPushdownBlacklist
                | PhysicalKind::ReloadOptRuleBlacklist
                | PhysicalKind::SQLBindPlan
                | PhysicalKind::CTEDefinition
                | PhysicalKind::ScalarSubQuery
        );
        Some(FlatOperator {
            origin: Arc::clone(p),
            children_idx: Vec::new(),
            children_end_idx: 0,
            need_reverse_driver_side: false,
            depth: info.depth,
            label: info.label,
            is_root: info.is_root,
            store_type: info.store_type,
            req_type: info.req_type,
            text_tree_indent: info.indent.clone(),
            is_last_child: info.is_last_child,
            is_physical_plan,
        })
    }

    /// Note that info should not be modified in this method.
    // go: FlatPhysicalPlan.flattenRecursively L2 (only ported operators exist; Apply/IndexMerge/CTE/DML arms come with their slices)
    fn flatten_recursively(
        &mut self,
        p: &PhysicalPlanRef,
        info: &OperatorCtx,
        target: &mut FlatPlanTree,
    ) -> Option<usize> {
        let mut idx = None;
        if let Some(flat) = self.flatten_single(p, info) {
            target.0.push(flat);
            idx = Some(target.0.len() - 1);
        }
        let mut child_idxs = Vec::new();
        let mut child_ctx = OperatorCtx {
            depth: info.depth + 1,
            label: OperatorLabel::Empty,
            is_root: info.is_root,
            store_type: info.store_type,
            req_type: info.req_type,
            indent: indent4_child(&info.indent, info.is_last_child),
            is_last_child: false,
        };

        // For physical operators, we enumerate their children and collect their information.
        if !matches!(
            p.kind(),
            PhysicalKind::Explain
                | PhysicalKind::Simple
                | PhysicalKind::Set
                | PhysicalKind::Prepare
                | PhysicalKind::Deallocate
                | PhysicalKind::DDL
                | PhysicalKind::ShowNextRowID
                | PhysicalKind::Trace
                | PhysicalKind::ShowDDL
                | PhysicalKind::ShowDDLJobQueries
                | PhysicalKind::ShowDDLJobQueriesWithRange
                | PhysicalKind::AdminShowBDRRole
                | PhysicalKind::ShowSlow
                | PhysicalKind::ReloadExprPushdownBlacklist
                | PhysicalKind::ReloadOptRuleBlacklist
                | PhysicalKind::SQLBindPlan
        ) {
            let orig_children = p.children();
            let mut label = vec![OperatorLabel::Empty; orig_children.len()];
            // The inner child of an index join is the probe side (Go's `label[plan.InnerChildIdx]`).
            let index_join_labels = |label: &mut [OperatorLabel], j: &PhysicalIndexJoin| {
                let inner = j.base_join.inner_child_idx as usize;
                label[inner] = OperatorLabel::ProbeSide;
                label[1 - inner] = OperatorLabel::BuildSide;
            };
            let any = p.as_any();
            match p.kind() {
                PhysicalKind::Apply => {
                    if let Some(plan) = any.downcast_ref::<PhysicalApply>() {
                        let inner = plan.hash_join.base_join.inner_child_idx as usize;
                        label[inner] = OperatorLabel::ProbeSide;
                        label[1 - inner] = OperatorLabel::BuildSide;
                    }
                }
                PhysicalKind::HashJoin => {
                    if let Some(plan) = any.downcast_ref::<PhysicalHashJoin>() {
                        let inner = plan.base_join.inner_child_idx as usize;
                        if plan.use_outer_to_build {
                            label[inner] = OperatorLabel::ProbeSide;
                            label[1 - inner] = OperatorLabel::BuildSide;
                        } else {
                            label[inner] = OperatorLabel::BuildSide;
                            label[1 - inner] = OperatorLabel::ProbeSide;
                        }
                    }
                }
                PhysicalKind::MergeJoin => {
                    if let Some(plan) = any.downcast_ref::<PhysicalMergeJoin>() {
                        if plan.base_join.join_type == JoinType::RightOuterJoin {
                            label[0] = OperatorLabel::BuildSide;
                            label[1] = OperatorLabel::ProbeSide;
                        } else {
                            label[0] = OperatorLabel::ProbeSide;
                            label[1] = OperatorLabel::BuildSide;
                        }
                    }
                }
                PhysicalKind::IndexJoin => {
                    if let Some(plan) = any.downcast_ref::<PhysicalIndexJoin>() {
                        index_join_labels(&mut label, plan);
                    }
                }
                PhysicalKind::IndexMergeJoin => {
                    if let Some(plan) = any.downcast_ref::<PhysicalIndexMergeJoin>() {
                        index_join_labels(&mut label, &plan.index_join);
                    }
                }
                PhysicalKind::IndexHashJoin => {
                    if let Some(plan) = any.downcast_ref::<PhysicalIndexHashJoin>() {
                        index_join_labels(&mut label, &plan.index_join);
                    }
                }
                PhysicalKind::LocalIndexLookUp if label.len() >= 2 => {
                    label[0] = OperatorLabel::BuildSide;
                    label[1] = OperatorLabel::ProbeSide;
                }
                _ => {}
            }
            let mut children: Vec<PhysicalPlanRef> = orig_children.iter().map(Arc::clone).collect();
            if label.len() == 2
                && label[0] == OperatorLabel::ProbeSide
                && label[1] == OperatorLabel::BuildSide
            {
                if self.build_side_first {
                    label.swap(0, 1);
                    children.swap(0, 1);
                } else if let Some(flat_idx) = idx {
                    target.0[flat_idx].need_reverse_driver_side = true;
                }
            }
            let n = children.len();
            for (i, child) in children.iter().enumerate() {
                child_ctx.label = label[i];
                child_ctx.is_last_child = i + 1 == n;
                if let Some(cidx) = self.flatten_recursively(child, &child_ctx, target) {
                    child_idxs.push(cidx);
                }
            }
        }

        // Special operators whose sub-plans live in dedicated fields rather than Children().
        match p.kind() {
            PhysicalKind::TableReader => {
                if let Some(plan) = p.as_any().downcast_ref::<PhysicalTableReader>()
                    && let Some(table_plan) = &plan.table_plan
                {
                    child_ctx.is_root = false;
                    child_ctx.store_type = plan.store_type;
                    child_ctx.req_type = plan.read_req_type;
                    child_ctx.label = OperatorLabel::Empty;
                    child_ctx.is_last_child = true;
                    if let Some(cidx) = self.flatten_recursively(table_plan, &child_ctx, target) {
                        child_idxs.push(cidx);
                    }
                }
            }
            PhysicalKind::IndexReader => {
                if let Some(plan) = p.as_any().downcast_ref::<PhysicalIndexReader>()
                    && let Some(index_plan) = &plan.index_plan
                {
                    child_ctx.is_root = false;
                    child_ctx.req_type = Cop;
                    child_ctx.store_type = kv::TiKV;
                    child_ctx.label = OperatorLabel::Empty;
                    child_ctx.is_last_child = true;
                    if let Some(cidx) = self.flatten_recursively(index_plan, &child_ctx, target) {
                        child_idxs.push(cidx);
                    }
                }
            }
            PhysicalKind::IndexLookUpReader => {
                if let Some(plan) = p.as_any().downcast_ref::<PhysicalIndexLookUpReader>() {
                    child_ctx.is_root = false;
                    child_ctx.req_type = Cop;
                    child_ctx.store_type = kv::TiKV;
                    if let Some(index_plan) = &plan.index_plan {
                        child_ctx.label = OperatorLabel::BuildSide;
                        child_ctx.is_last_child = false;
                        if let Some(cidx) = self.flatten_recursively(index_plan, &child_ctx, target)
                        {
                            child_idxs.push(cidx);
                        }
                    }
                    if let Some(table_plan) = &plan.table_plan {
                        child_ctx.label = OperatorLabel::ProbeSide;
                        child_ctx.is_last_child = true;
                        if let Some(cidx) = self.flatten_recursively(table_plan, &child_ctx, target)
                        {
                            child_idxs.push(cidx);
                        }
                    }
                }
            }
            PhysicalKind::IndexMergeReader => {
                if let Some(plan) = p.as_any().downcast_ref::<PhysicalIndexMergeReader>() {
                    child_ctx.is_root = false;
                    child_ctx.req_type = Cop;
                    child_ctx.store_type = kv::TiKV;
                    for pchild in &plan.partial_plans {
                        child_ctx.label = OperatorLabel::BuildSide;
                        child_ctx.is_last_child = false;
                        if let Some(cidx) = self.flatten_recursively(pchild, &child_ctx, target) {
                            child_idxs.push(cidx);
                        }
                    }
                    if let Some(table_plan) = &plan.table_plan {
                        child_ctx.label = OperatorLabel::ProbeSide;
                        child_ctx.is_last_child = true;
                        if let Some(cidx) = self.flatten_recursively(table_plan, &child_ctx, target)
                        {
                            child_idxs.push(cidx);
                        }
                    }
                }
            }
            PhysicalKind::CTE => {
                if let Some(plan) = p.as_any().downcast_ref::<PhysicalCTE>() {
                    let mut copied = plan.clone();
                    copied.sp.base.set_probe_parents(Vec::new());
                    if info.is_root {
                        self.ctes_to_flatten.push(copied);
                    }
                }
            }
            PhysicalKind::ShuffleReceiverStub => {
                if let Some(plan) =
                    p.as_any()
                        .downcast_ref::<crate::core::physical_plans::PhysicalShuffleReceiverStub>()
                    && let Some(ds) = &plan.data_source
                {
                    child_ctx.is_root = true;
                    child_ctx.label = OperatorLabel::Empty;
                    child_ctx.is_last_child = true;
                    if let Some(cidx) = self.flatten_recursively(ds, &child_ctx, target) {
                        child_idxs.push(cidx);
                    }
                }
            }
            PhysicalKind::Explain => {
                self.in_explain = true;
                if let Some(plan) = p.as_any().downcast_ref::<Explain>()
                    && let Some(target_plan) = &plan.target_plan
                {
                    // The `*Execute` case below Go's `*Explain` case.
                    self.in_execute |= plan.execute_params.is_some();
                    let init_info = OperatorCtx {
                        depth: 0,
                        label: OperatorLabel::Empty,
                        is_root: true,
                        store_type: kv::TiDB,
                        req_type: Cop,
                        indent: String::new(),
                        is_last_child: true,
                    };
                    if let Some(cidx) = self.flatten_recursively(target_plan, &init_info, target) {
                        child_idxs.push(cidx);
                    }
                }
            }
            _ => {}
        }

        if let Some(flat_idx) = idx {
            target.0[flat_idx].children_idx = child_idxs;
            target.0[flat_idx].children_end_idx = target.0.len() - 1;
        }
        idx
    }

    // go: FlatPhysicalPlan.flattenScalarSubQRecursively L1
    fn flatten_scalar_sub_q_recursively(
        &mut self,
        scalar_sub_q: &Arc<crate::core::scalar_subq_expression::ScalarSubqueryEvalCtx>,
        info: &OperatorCtx,
        target: &mut FlatPlanTree,
    ) {
        let plan_ref: PhysicalPlanRef = Arc::clone(scalar_sub_q) as PhysicalPlanRef;
        let flat = self.flatten_single(&plan_ref, info);
        let flat_idx = flat.map(|f| {
            let i = target.0.len();
            target.0.push(f);
            i
        });
        let child_info = OperatorCtx {
            depth: info.depth + 1,
            label: OperatorLabel::Empty,
            is_root: true,
            store_type: kv::TiDB,
            req_type: Cop,
            indent: indent4_child(&info.indent, info.is_last_child),
            is_last_child: true,
        };
        let mut child_idxs = Vec::new();
        if let Some(child_idx) =
            self.flatten_recursively(&scalar_sub_q.scalar_sub_query, &child_info, target)
        {
            child_idxs.push(child_idx);
        }
        if let Some(idx) = flat_idx {
            target.0[idx].children_idx = child_idxs;
            target.0[idx].children_end_idx = target.0.len() - 1;
        }
    }
}
