//! go-file: pkg/planner/core/encode.go
//!
//! The plan digest: the normalized plan (`NormalizeFlatPlan`, `NormalizePlan`) and its
//! SHA-256 (specs/D14.2-stmtsummary/spec.md §1). The plan encoding of the slow log
//! (`EncodeFlatPlan`, `EncodePlan`) comes with the slow log part of D14.2 (tidb-rs issue 855).
//!
//! The pooled `planDigester` is not kept (M-POOL): its buffer, hasher and the set of encoded
//! plans are locals of each call. `ExplainNormalizedInfo` takes the planning context (M-CTX).

use std::collections::HashSet;

use sha2::{Digest as _, Sha256};
use tidb_base::kv::{self, StoreType};
use tidb_observe::plancodec::codec::{encode_task_type_for_normalize, normalize_plan_node};
use tidb_parser::{Digest, new_digest};

use crate::PhysicalPlanRef;
use crate::base::PhysicalKind;
use crate::core::common_plans::Explain;
use crate::core::flat_plan::FlatPhysicalPlan;
use crate::core::physical_plans::{
    PhysicalIndexLookUpReader, PhysicalIndexReader, PhysicalTableReader,
};
use crate::planctx::PlanCtx;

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

    /// Go's `switch x := p.(type)` has an arm for `*PhysicalIndexMergeReader`, an operator
    /// the new stack does not build (no `PhysicalKind` for it).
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
            _ => {}
        }
    }
}

/// getSelectPlan: the plan itself when it is a physical plan, the target of an Explain.
/// Insert / Update / Delete (their `SelectPlan`) do not reach the new stack (read only);
/// `Simple` is not a physical plan in Go and has no select plan.
// go: getSelectPlan L2 (Explain and Simple are kinds of the physical plan type here; no DML plans)
fn get_select_plan(p: &PhysicalPlanRef) -> Option<PhysicalPlanRef> {
    match p.kind() {
        PhysicalKind::Explain => p
            .as_any()
            .downcast_ref::<Explain>()
            .and_then(|x| x.target_plan.as_ref())
            .and_then(get_select_plan),
        PhysicalKind::Simple => None,
        _ => Some(PhysicalPlanRef::clone(p)),
    }
}
