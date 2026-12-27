//! go-file: pkg/planner/core/encode.go
//!
//! The plan digest: the normalized plan (`NormalizeFlatPlan`, `NormalizePlan`) and its
//! SHA-256 (specs/D14.2-stmtsummary/spec.md §1); the encoded plan of the slow log and the
//! statements summary (`EncodeFlatPlan`, spec §5) and the legacy tree form (`EncodePlan`).
//!
//! The pooled `planDigester` / `planEncoder` are not kept (M-POOL): their buffers, hasher
//! and the set of encoded plans are locals of each call. `ExplainNormalizedInfo`,
//! `ExplainInfo` and the runtime info take the planning context (M-CTX).

use std::collections::HashSet;

use sha2::{Digest as _, Sha256};
use tidb_base::kv::{self, StoreType};
use tidb_observe::plancodec::codec::{
    compress, encode_plan_node, encode_task_type, encode_task_type_for_normalize,
    normalize_plan_node,
};
use tidb_parser::{Digest, new_digest};

use crate::PhysicalPlanRef;
use crate::base::{PhysicalKind, PhysicalPlan};
use crate::core::common_plans::{Explain, get_runtime_info_str};
use crate::core::flat_plan::{FlatOperator, FlatPhysicalPlan};
use crate::core::physical_plans::{
    PhysicalCTE, PhysicalIndexLookUpReader, PhysicalIndexMergeReader, PhysicalIndexReader,
    PhysicalTableReader,
};
use crate::planctx::PlanCtx;

/// EncodeFlatPlan encodes a FlatPhysicalPlan with compression.
///
/// Go dereferences `flat` first: a nil flat plan (no plan in the statement context) panics,
/// and the caller (`ExecStmt.GetEncodedPlan`) recovers it. The failpoint `mockPlanRowCount`
/// is a test hook of Go.
// go: EncodeFlatPlan L1 [M-POOL, M-CTX]
pub fn encode_flat_plan(ctx: &PlanCtx<'_>, flat: Option<&FlatPhysicalPlan>) -> String {
    let flat = flat.expect("runtime error: invalid memory address or nil pointer dereference");
    if flat.main.0.is_empty() {
        return String::new();
    }
    // We won't collect the plan when we're in "EXPLAIN FOR" statement and the plan is from EXECUTE statement (please
    // read comments of InExecute for details about the meaning of InExecute) because we are unable to get some
    // necessary information when the execution of the plan is finished and some states in the session such as
    // PreparedParams are cleaned.
    // The behavior in BinaryPlanStrFromFlatPlan() is also the same.
    if flat.in_execute {
        return String::new();
    }
    let mut op_count = flat.main.0.len();
    for cte in &flat.ctes {
        op_count += cte.0.len();
    }
    // assume an operator costs around 80 bytes, preallocate space for them
    let mut buf = String::with_capacity(80 * op_count);
    encode_flat_plan_tree(ctx, &flat.main.0, 0, &mut buf);
    for cte in &flat.ctes {
        let Some(fop) = cte.0.first() else {
            continue;
        };
        let Some(cte_def) = fop
            .origin
            .as_any()
            .downcast_ref::<crate::core::physical_plans::CTEDefinition>()
        else {
            continue;
        };
        let id = cte_def.cte.lock().id_for_storage;
        let tp = crate::logicalop::TYPE_CTE_DEFINITION;
        let task_type_info = encode_task_type(fop.is_root, fop.store_type);
        let p = &fop.origin;
        let (act_rows, analyze_info, memory_info, disk_info) =
            get_runtime_info_str(ctx.vars.stmt_ctx(), i64::from(p.id()), None);
        let mut est_rows = 0.0;
        if fop.is_physical_plan {
            est_rows = p.get_est_row_count_for_display();
        } else if let Some(stats_info) = p.stats_info() {
            est_rows = stats_info.row_count;
        }
        encode_plan_node(
            fop.depth as isize,
            &format!("{}{}", id, fop.label.as_str()),
            tp,
            est_rows,
            &task_type_info,
            &p.explain_info(ctx),
            &act_rows,
            &analyze_info,
            &memory_info,
            &disk_info,
            &mut buf,
        );
        if cte.0.len() > 1 {
            encode_flat_plan_tree(ctx, &cte.0[1..], 1, &mut buf);
        }
    }
    compress(buf.as_bytes())
}

// go: encodeFlatPlanTree L1 [M-CTX]
fn encode_flat_plan_tree(
    ctx: &PlanCtx<'_>,
    flat_tree: &[FlatOperator],
    offset: usize,
    buf: &mut String,
) {
    let mut i = 0;
    while i < flat_tree.len() {
        let fop = &flat_tree[i];
        let task_type_info = encode_task_type(fop.is_root, fop.store_type);
        let p = &fop.origin;
        let (act_rows, analyze_info, memory_info, disk_info) =
            get_runtime_info_str(ctx.vars.stmt_ctx(), i64::from(p.id()), None);
        let mut est_rows = 0.0;
        if fop.is_physical_plan {
            est_rows = p.get_est_row_count_for_display();
        } else if let Some(stats_info) = p.stats_info() {
            est_rows = stats_info.row_count;
        }
        encode_plan_node(
            fop.depth as isize,
            &format!("{}{}", p.id(), fop.label.as_str()),
            p.tp(),
            est_rows,
            &task_type_info,
            &p.explain_info(ctx),
            &act_rows,
            &analyze_info,
            &memory_info,
            &disk_info,
            buf,
        );

        if fop.need_reverse_driver_side {
            // If NeedReverseDriverSide is true, we don't rely on the order of flatTree.
            // Instead, we manually slice the build and probe side children from flatTree and recursively call
            // encodeFlatPlanTree to keep build side before probe side.
            let build_side =
                &flat_tree[fop.children_idx[1] - offset..fop.children_end_idx + 1 - offset];
            let probe_side = &flat_tree[fop.children_idx[0] - offset..fop.children_idx[1] - offset];
            encode_flat_plan_tree(ctx, build_side, fop.children_idx[1], buf);
            encode_flat_plan_tree(ctx, probe_side, fop.children_idx[0], buf);
            // Skip the children plan tree of the current operator.
            i = fop.children_end_idx + 1 - offset;
        } else {
            // Normally, we just go to the next element in the slice.
            i += 1;
        }
    }
}

/// The state of one `EncodePlan` call (Go's pooled `planEncoder`).
#[derive(Default)]
struct PlanEncoder {
    buf: String,
    encoded_plans: HashSet<i32>,
    ctes: Vec<PhysicalCTE>,
}

/// EncodePlan is used to encodePlan the plan to the plan tree with compressing.
/// Deprecated: FlattenPhysicalPlan() + EncodeFlatPlan() is preferred.
// go: EncodePlan L1 [M-POOL, M-CTX]
pub fn encode_plan(ctx: &PlanCtx<'_>, p: Option<&PhysicalPlanRef>) -> String {
    let p = match p {
        Some(plan) if plan.kind() == PhysicalKind::Explain => plan
            .as_any()
            .downcast_ref::<Explain>()
            .and_then(|e| e.target_plan.as_ref()),
        other => other,
    };
    let Some(p) = p else {
        return String::new();
    };
    let mut pn = PlanEncoder::default();
    pn.encode_plan_tree(ctx, p)
}

impl PlanEncoder {
    // go: planEncoder.encodePlanTree L1 [M-CTX]
    fn encode_plan_tree(&mut self, ctx: &PlanCtx<'_>, p: &PhysicalPlanRef) -> String {
        self.encoded_plans = HashSet::new();
        self.buf.clear();
        self.ctes.clear();
        self.encode_plan(ctx, p, true, kv::TiKV, 0);
        self.encode_cte_plan(ctx);
        compress(self.buf.as_bytes())
    }

    // go: planEncoder.encodeCTEPlan L1 [M-CTX]
    fn encode_cte_plan(&mut self, ctx: &PlanCtx<'_>) {
        if self.ctes.is_empty() {
            return;
        }
        let mut explained_cte_plan = HashSet::new();
        let mut i = 0;
        while i < self.ctes.len() {
            let cte = self.ctes[i].clone();
            i += 1;
            let x = cte.to_cte_definition();
            let id_for_storage = x.cte.lock().id_for_storage;
            // skip if the CTE has been explained, the same CTE has same IDForStorage
            if explained_cte_plan.contains(&id_for_storage) {
                continue;
            }
            let task_type_info = encode_task_type(true, kv::TiKV);
            let (act_rows, analyze_info, memory_info, disk_info) =
                get_runtime_info_str(ctx.vars.stmt_ctx(), i64::from(x.id()), None);
            let row_count = x.stats_info().map_or(0.0, |s| s.row_count);
            encode_plan_node(
                0,
                &id_for_storage.to_string(),
                crate::logicalop::TYPE_CTE_DEFINITION,
                row_count,
                &task_type_info,
                &x.explain_info(ctx),
                &act_rows,
                &analyze_info,
                &memory_info,
                &disk_info,
                &mut self.buf,
            );
            if let Some(seed) = &x.seed_plan {
                self.encode_plan(ctx, seed, true, kv::TiKV, 1);
            }
            if let Some(recur) = &x.recur_plan {
                self.encode_plan(ctx, recur, true, kv::TiKV, 1);
            }
            explained_cte_plan.insert(id_for_storage);
        }
    }

    // go: planEncoder.encodePlan L1 [M-CTX, M-INT]
    fn encode_plan(
        &mut self,
        ctx: &PlanCtx<'_>,
        p: &PhysicalPlanRef,
        is_root: bool,
        store: StoreType,
        mut depth: isize,
    ) {
        let task_type_info = encode_task_type(is_root, store);
        let (act_rows, analyze_info, memory_info, disk_info) =
            get_runtime_info_str(ctx.vars.stmt_ctx(), i64::from(p.id()), None);
        // `is_physical_plan` matches Go's `p.(base.PhysicalPlan)` type assertion (so wrappers like
        // `Simple`/`Explain` fall through to `stats_info()`); below, `get_select_plan` unwraps to
        // recurse into children.
        let row_count = if crate::core::common_plans::is_physical_plan(p.as_ref()) {
            p.get_est_row_count_for_display()
        } else if let Some(stats_info) = p.stats_info() {
            stats_info.row_count
        } else {
            0.0
        };
        encode_plan_node(
            depth,
            &p.id().to_string(),
            p.tp(),
            row_count,
            &task_type_info,
            &p.explain_info(ctx),
            &act_rows,
            &analyze_info,
            &memory_info,
            &disk_info,
            &mut self.buf,
        );
        self.encoded_plans.insert(p.id());
        depth += 1;

        let Some(select_plan) = get_select_plan(p) else {
            return;
        };
        if !self.encoded_plans.contains(&select_plan.id()) {
            self.encode_plan(ctx, &select_plan, is_root, store, depth);
            return;
        }
        for child in select_plan.children() {
            if self.encoded_plans.contains(&child.id()) {
                continue;
            }
            self.encode_plan(ctx, child, is_root, store, depth);
        }
        let any = select_plan.as_any();
        match select_plan.kind() {
            PhysicalKind::TableReader => {
                if let Some(cop_plan) = any.downcast_ref::<PhysicalTableReader>()
                    && let Some(table_plan) = &cop_plan.table_plan
                {
                    self.encode_plan(ctx, table_plan, false, cop_plan.store_type, depth);
                }
            }
            PhysicalKind::IndexReader => {
                if let Some(cop_plan) = any.downcast_ref::<PhysicalIndexReader>()
                    && let Some(index_plan) = &cop_plan.index_plan
                {
                    self.encode_plan(ctx, index_plan, false, store, depth);
                }
            }
            PhysicalKind::IndexLookUpReader => {
                if let Some(cop_plan) = any.downcast_ref::<PhysicalIndexLookUpReader>() {
                    if let Some(index_plan) = &cop_plan.index_plan {
                        self.encode_plan(ctx, index_plan, false, store, depth);
                    }
                    if let Some(table_plan) = &cop_plan.table_plan {
                        self.encode_plan(ctx, table_plan, false, store, depth);
                    }
                }
            }
            PhysicalKind::IndexMergeReader => {
                if let Some(cop_plan) = any.downcast_ref::<PhysicalIndexMergeReader>() {
                    for partial in &cop_plan.partial_plans {
                        self.encode_plan(ctx, partial, false, store, depth);
                    }
                    if let Some(table_plan) = &cop_plan.table_plan {
                        self.encode_plan(ctx, table_plan, false, store, depth);
                    }
                }
            }
            PhysicalKind::CTE => {
                if let Some(cop_plan) = any.downcast_ref::<PhysicalCTE>() {
                    self.ctes.push(cop_plan.clone());
                }
            }
            _ => {}
        }
    }
}

/// NormalizeFlatPlan normalizes a FlatPhysicalPlan and generates plan digest.
// go: NormalizeFlatPlan L1 [M-POOL, M-CTX, M-INT]
pub fn normalize_flat_plan(ctx: &PlanCtx<'_>, flat: Option<&FlatPhysicalPlan>) -> (String, Digest) {
    let Some(flat) = flat else {
        return (String::new(), new_digest(Vec::new()));
    };
    let (select_plan, select_plan_offset) = flat.main.get_select_plan();
    if select_plan.is_empty() || !select_plan[0].is_physical_plan {
        return (String::new(), new_digest(Vec::new()));
    }
    // assume an operator costs around 30 bytes, preallocate space for them
    let mut buf = String::with_capacity(30 * select_plan.len());
    for fop in select_plan {
        let task_type_info = encode_task_type_for_normalize(fop.is_root, fop.store_type);
        let p = &fop.origin;
        normalize_plan_node(
            fop.depth.wrapping_sub(select_plan_offset as u32) as isize,
            p.tp(),
            &task_type_info,
            &p.explain_normalized_info(ctx),
            &mut buf,
        );
    }
    if buf.is_empty() {
        return (String::new(), new_digest(Vec::new()));
    }
    let digest = new_digest(Sha256::digest(buf.as_bytes()).to_vec());
    (buf, digest)
}

/// NormalizePlan is used to normalize the plan and generate plan digest.
/// Deprecated: FlattenPhysicalPlan() + NormalizeFlatPlan() is preferred.
// go: NormalizePlan L1 [M-POOL, M-CTX]
pub fn normalize_plan(ctx: &PlanCtx<'_>, p: &PhysicalPlanRef) -> (String, Digest) {
    let Some(select_plan) = get_select_plan(p) else {
        return (String::new(), new_digest(Vec::new()));
    };
    let mut d = PlanDigester::default();
    d.normalize_plan_tree(ctx, &select_plan);
    let digest = new_digest(Sha256::digest(d.buf.as_bytes()).to_vec());
    (d.buf, digest)
}

/// The state of one `NormalizePlan` call (Go's pooled `planDigester` without the hasher).
#[derive(Default)]
struct PlanDigester {
    buf: String,
    encoded_plans: HashSet<i32>,
}

impl PlanDigester {
    // go: planDigester.normalizePlanTree L1 [M-CTX]
    fn normalize_plan_tree(&mut self, ctx: &PlanCtx<'_>, p: &PhysicalPlanRef) {
        self.encoded_plans = HashSet::new();
        self.buf.clear();
        self.normalize_plan(ctx, p, true, kv::TiKV, 0);
    }

    // go: planDigester.normalizePlan L1 [M-CTX, M-INT]
    fn normalize_plan(
        &mut self,
        ctx: &PlanCtx<'_>,
        p: &PhysicalPlanRef,
        is_root: bool,
        store: StoreType,
        mut depth: isize,
    ) {
        let task_type_info = encode_task_type_for_normalize(is_root, store);
        normalize_plan_node(
            depth,
            p.tp(),
            &task_type_info,
            &p.explain_normalized_info(ctx),
            &mut self.buf,
        );
        self.encoded_plans.insert(p.id());

        depth += 1;
        for child in p.children() {
            if self.encoded_plans.contains(&child.id()) {
                continue;
            }
            self.normalize_plan(ctx, child, is_root, store, depth);
        }
        let any = p.as_any();
        match p.kind() {
            PhysicalKind::TableReader => {
                if let Some(x) = any.downcast_ref::<PhysicalTableReader>()
                    && let Some(table_plan) = &x.table_plan
                {
                    self.normalize_plan(ctx, table_plan, false, x.store_type, depth);
                }
            }
            PhysicalKind::IndexReader => {
                if let Some(x) = any.downcast_ref::<PhysicalIndexReader>()
                    && let Some(index_plan) = &x.index_plan
                {
                    self.normalize_plan(ctx, index_plan, false, store, depth);
                }
            }
            PhysicalKind::IndexLookUpReader => {
                if let Some(x) = any.downcast_ref::<PhysicalIndexLookUpReader>() {
                    if let Some(index_plan) = &x.index_plan {
                        self.normalize_plan(ctx, index_plan, false, store, depth);
                    }
                    if let Some(table_plan) = &x.table_plan {
                        self.normalize_plan(ctx, table_plan, false, store, depth);
                    }
                }
            }
            PhysicalKind::IndexMergeReader => {
                if let Some(x) = any.downcast_ref::<PhysicalIndexMergeReader>() {
                    for partial in &x.partial_plans {
                        self.normalize_plan(ctx, partial, false, store, depth);
                    }
                    if let Some(table_plan) = &x.table_plan {
                        self.normalize_plan(ctx, table_plan, false, store, depth);
                    }
                }
            }
            _ => {}
        }
    }
}

/// getSelectPlan: the plan itself when it is a physical plan, the target of an Explain.
/// Insert / Update / Delete (their `SelectPlan`) are not planned (the node is read-only);
/// `Simple` is not a physical plan in Go and has no select plan.
// go: getSelectPlan L2 (Explain and Simple are kinds of the physical plan type here; no DML plans)
fn get_select_plan(p: &PhysicalPlanRef) -> Option<PhysicalPlanRef> {
    match p.kind() {
        PhysicalKind::Explain => p
            .as_any()
            .downcast_ref::<Explain>()
            .and_then(|x| x.target_plan.as_ref())
            .and_then(get_select_plan),
        PhysicalKind::Simple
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
        | PhysicalKind::SQLBindPlan => None,
        _ => Some(PhysicalPlanRef::clone(p)),
    }
}
