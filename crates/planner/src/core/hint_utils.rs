//! go-file: pkg/planner/core/hint_utils.go
//!
//! Generating optimizer hints from a physical plan (`GenHintsFromFlatPlan`,
//! `GenHintsFromPhysicalPlan`, and their helpers; block D13.3, spec D14.2 §6).

use std::collections::HashSet;

use tidb_base::kv::{self, StoreType};
use tidb_parser::ast::{HintData, HintTable, TableOptimizerHint};
use tidb_parser::model::CIStr;
use tidb_sessionctx::variable::session::SessionVars;

use crate::PhysicalPlanRef;
use crate::base::{PhysicalKind, PhysicalPlan};
use crate::core::flat_plan::{FlatPhysicalPlan, flatten_physical_plan};
use crate::core::physical_plans::{
    PhysicalHashJoin, PhysicalIndexHashJoin, PhysicalIndexJoin, PhysicalIndexLookUpReader,
    PhysicalIndexMergeJoin, PhysicalIndexMergeReader, PhysicalIndexReader, PhysicalIndexScan,
    PhysicalTableReader, PhysicalTableScan,
};
use crate::hint::hint::{
    HintAggToCop, HintHJ, HintHashAgg, HintHashJoinBuild, HintHashJoinProbe, HintINLHJ, HintINLJ,
    HintINLMJ, HintIndexMerge, HintLeading, HintLimitToCop, HintNoOrderIndex, HintOrderIndex,
    HintReadFromStorage, HintSMJ, HintStreamAgg, HintUseIndex, remove_duplicated_hints,
};
use crate::hint::hint_processor::NodeType;
use crate::hint::hint_query_block::generate_qb_name;
use crate::logicalop::JoinType;

/// GenHintsFromFlatPlan generates hints from a FlatPhysicalPlan.
// go: GenHintsFromFlatPlan L2 (DML Update/Delete are write-path X, not in tidb-rs; SessionVars passed per M-CTX)
pub fn gen_hints_from_flat_plan(
    vars: &SessionVars,
    flat: &FlatPhysicalPlan,
) -> Vec<TableOptimizerHint> {
    if flat.main.0.is_empty() {
        return Vec::new();
    }
    // DML Update/Delete are write-path (X) and do not exist in PhysicalKind.
    let node_tp = NodeType::TypeSelect;
    let mut hints = Vec::new();
    let (select_plan, _) = flat.main.get_select_plan();
    if select_plan.is_empty() || !select_plan[0].is_physical_plan {
        return Vec::new();
    }
    // To generate leading hint, we need to extract join group from the plan tree by traversing children of PhysicalJoin
    // operators. We use this set to avoid revisiting the same operator during this process.
    let mut visited_physical_join_ids = HashSet::new();
    for fop in select_plan {
        let p = fop.origin.as_ref();
        gen_hints_from_single(vars, p, node_tp, fop.store_type, &mut hints);
        if is_physical_join(p)
            && let Some(join_order_hint) = gen_join_order_hint_from_root_physical_join(
                vars,
                p,
                &mut visited_physical_join_ids,
                node_tp,
            )
        {
            hints.push(join_order_hint);
        }
    }
    for cte in &flat.ctes {
        for (i, fop) in cte.0.iter().enumerate() {
            if i == 0 || !fop.is_root {
                continue;
            }
            let p = fop.origin.as_ref();
            gen_hints_from_single(vars, p, node_tp, fop.store_type, &mut hints);
            if is_physical_join(p)
                && let Some(join_order_hint) = gen_join_order_hint_from_root_physical_join(
                    vars,
                    p,
                    &mut visited_physical_join_ids,
                    node_tp,
                )
            {
                hints.push(join_order_hint);
            }
        }
    }
    remove_duplicated_hints(hints)
}

/// GenHintsFromPhysicalPlan generates hints from physical plan.
// go: GenHintsFromPhysicalPlan L2 (SessionVars passed per M-CTX)
pub fn gen_hints_from_physical_plan(
    vars: &SessionVars,
    p: Option<&PhysicalPlanRef>,
) -> Vec<TableOptimizerHint> {
    let Some(flat) = flatten_physical_plan(p, false) else {
        return Vec::new();
    };
    gen_hints_from_flat_plan(vars, &flat)
}

// glue: Go `p.(PhysicalJoin)` interface check (PhysicalApply overrides PhysicalJoinImplement to opt out)
fn is_physical_join(p: &dyn PhysicalPlan) -> bool {
    matches!(
        p.kind(),
        PhysicalKind::HashJoin
            | PhysicalKind::MergeJoin
            | PhysicalKind::IndexJoin
            | PhysicalKind::IndexHashJoin
            | PhysicalKind::IndexMergeJoin
    )
}

// glue: Go `PhysicalJoin.GetJoinType()`
fn physical_join_type(p: &dyn PhysicalPlan) -> Option<JoinType> {
    match p.kind() {
        PhysicalKind::HashJoin => p
            .as_any()
            .downcast_ref::<PhysicalHashJoin>()
            .map(|j| j.join_type),
        PhysicalKind::MergeJoin => p
            .as_any()
            .downcast_ref::<crate::core::physical_plans::PhysicalMergeJoin>()
            .map(|j| j.join_type),
        PhysicalKind::IndexJoin => p
            .as_any()
            .downcast_ref::<PhysicalIndexJoin>()
            .map(|j| j.join_type),
        PhysicalKind::IndexHashJoin => p
            .as_any()
            .downcast_ref::<PhysicalIndexHashJoin>()
            .map(|j| j.join_type),
        PhysicalKind::IndexMergeJoin => p
            .as_any()
            .downcast_ref::<PhysicalIndexMergeJoin>()
            .map(|j| j.join_type),
        _ => None,
    }
}

// go: genHintsFromSingle L1 [M-CTX]
fn gen_hints_from_single(
    vars: &SessionVars,
    p: &dyn PhysicalPlan,
    node_type: NodeType,
    store_type: StoreType,
    res: &mut Vec<TableOptimizerHint>,
) {
    let Ok(qb_name) = generate_qb_name(node_type, p.query_block_offset()) else {
        return;
    };
    match p.kind() {
        PhysicalKind::Limit | PhysicalKind::TopN => {
            if store_type == kv::TiKV {
                res.push(TableOptimizerHint {
                    qb_name,
                    hint_name: CIStr::new(HintLimitToCop),
                    ..Default::default()
                });
            }
        }
        PhysicalKind::TableReader => {
            let Some(pp) = p.as_any().downcast_ref::<PhysicalTableReader>() else {
                return;
            };
            let Some(tbl) = pp
                .table_plans
                .first()
                .and_then(|tp| tp.as_any().downcast_ref::<PhysicalTableScan>())
            else {
                return;
            };
            let tbl_name = get_table_name(&tbl.table.name, tbl.table_as_name.as_ref());
            if tbl.store_type == kv::TiFlash {
                res.push(TableOptimizerHint {
                    qb_name,
                    hint_name: CIStr::new(HintReadFromStorage),
                    hint_data: Some(HintData::ReadFromStorage(CIStr::new(kv::TiFlash.name()))),
                    tables: vec![HintTable {
                        db_name: tbl.db_name.clone(),
                        table_name: tbl_name,
                        ..Default::default()
                    }],
                    ..Default::default()
                });
            } else {
                res.push(TableOptimizerHint {
                    qb_name: qb_name.clone(),
                    hint_name: CIStr::new(HintUseIndex),
                    tables: vec![HintTable {
                        db_name: tbl.db_name.clone(),
                        table_name: tbl_name.clone(),
                        ..Default::default()
                    }],
                    ..Default::default()
                });
                if tbl.table.pk_is_handle || tbl.table.is_common_handle {
                    let order_hint = if tbl.keep_order {
                        HintOrderIndex
                    } else {
                        HintNoOrderIndex
                    };
                    res.push(TableOptimizerHint {
                        qb_name,
                        hint_name: CIStr::new(order_hint),
                        tables: vec![HintTable {
                            db_name: tbl.db_name.clone(),
                            table_name: tbl_name,
                            ..Default::default()
                        }],
                        indexes: vec![CIStr::new("primary")],
                        ..Default::default()
                    });
                }
            }
        }
        PhysicalKind::IndexLookUpReader => {
            let Some(pp) = p.as_any().downcast_ref::<PhysicalIndexLookUpReader>() else {
                return;
            };
            let Some(index) = pp
                .index_plans
                .first()
                .and_then(|ip| ip.as_any().downcast_ref::<PhysicalIndexScan>())
            else {
                return;
            };
            let tbl_name = get_table_name(&index.table.name, index.table_as_name.as_ref());
            res.push(TableOptimizerHint {
                qb_name: qb_name.clone(),
                hint_name: CIStr::new(HintUseIndex),
                tables: vec![HintTable {
                    db_name: index.db_name.clone(),
                    table_name: tbl_name.clone(),
                    ..Default::default()
                }],
                indexes: vec![index.index.name.clone()],
                ..Default::default()
            });
            let order_hint = if index.keep_order {
                HintOrderIndex
            } else {
                HintNoOrderIndex
            };
            res.push(TableOptimizerHint {
                qb_name,
                hint_name: CIStr::new(order_hint),
                tables: vec![HintTable {
                    db_name: index.db_name.clone(),
                    table_name: tbl_name,
                    ..Default::default()
                }],
                indexes: vec![index.index.name.clone()],
                ..Default::default()
            });
        }
        PhysicalKind::IndexReader => {
            let Some(pp) = p.as_any().downcast_ref::<PhysicalIndexReader>() else {
                return;
            };
            let Some(index) = pp
                .index_plans
                .first()
                .and_then(|ip| ip.as_any().downcast_ref::<PhysicalIndexScan>())
            else {
                return;
            };
            let tbl_name = get_table_name(&index.table.name, index.table_as_name.as_ref());
            res.push(TableOptimizerHint {
                qb_name: qb_name.clone(),
                hint_name: CIStr::new(HintUseIndex),
                tables: vec![HintTable {
                    db_name: index.db_name.clone(),
                    table_name: tbl_name.clone(),
                    ..Default::default()
                }],
                indexes: vec![index.index.name.clone()],
                ..Default::default()
            });
            let order_hint = if index.keep_order {
                HintOrderIndex
            } else {
                HintNoOrderIndex
            };
            res.push(TableOptimizerHint {
                qb_name,
                hint_name: CIStr::new(order_hint),
                tables: vec![HintTable {
                    db_name: index.db_name.clone(),
                    table_name: tbl_name,
                    ..Default::default()
                }],
                indexes: vec![index.index.name.clone()],
                ..Default::default()
            });
        }
        PhysicalKind::IndexMergeReader => {
            let Some(pp) = p.as_any().downcast_ref::<PhysicalIndexMergeReader>() else {
                return;
            };
            let mut indexes = Vec::with_capacity(2);
            let mut table_name = CIStr::default();
            let mut table_as_name: Option<CIStr> = None;
            for partial_plan in &pp.partial_plans_flat {
                if let Some(index) = partial_plan
                    .first()
                    .and_then(|ip| ip.as_any().downcast_ref::<PhysicalIndexScan>())
                {
                    indexes.push(index.index.name.clone());
                    table_name = index.table.name.clone();
                    table_as_name = index.table_as_name.clone();
                } else {
                    indexes.push(CIStr::new("PRIMARY"));
                }
            }
            res.push(TableOptimizerHint {
                qb_name,
                hint_name: CIStr::new(HintIndexMerge),
                tables: vec![HintTable {
                    table_name: get_table_name(&table_name, table_as_name.as_ref()),
                    ..Default::default()
                }],
                indexes,
                ..Default::default()
            });
        }
        PhysicalKind::HashAgg => {
            res.push(TableOptimizerHint {
                qb_name: qb_name.clone(),
                hint_name: CIStr::new(HintHashAgg),
                ..Default::default()
            });
            if store_type == kv::TiKV {
                res.push(TableOptimizerHint {
                    qb_name,
                    hint_name: CIStr::new(HintAggToCop),
                    ..Default::default()
                });
            }
        }
        PhysicalKind::StreamAgg => {
            res.push(TableOptimizerHint {
                qb_name: qb_name.clone(),
                hint_name: CIStr::new(HintStreamAgg),
                ..Default::default()
            });
            if store_type == kv::TiKV {
                res.push(TableOptimizerHint {
                    qb_name,
                    hint_name: CIStr::new(HintAggToCop),
                    ..Default::default()
                });
            }
        }
        PhysicalKind::MergeJoin => {
            let children: Vec<&dyn PhysicalPlan> =
                p.children().iter().map(|c| c.as_ref()).collect();
            if let Some(hint) = gen_join_method_hint_for_single_physical_join(
                vars,
                HintSMJ,
                p.query_block_offset(),
                node_type,
                false,
                &children,
            ) {
                res.push(hint);
            }
        }
        PhysicalKind::HashJoin => {
            let Some(pp) = p.as_any().downcast_ref::<PhysicalHashJoin>() else {
                return;
            };
            // For semi join, hash_join_[build|probe] is not supported.
            if pp.join_type.is_semi_join() {
                let children: Vec<&dyn PhysicalPlan> =
                    p.children().iter().map(|c| c.as_ref()).collect();
                if let Some(hint) = gen_join_method_hint_for_single_physical_join(
                    vars,
                    HintHJ,
                    p.query_block_offset(),
                    node_type,
                    false,
                    &children,
                ) {
                    res.push(hint);
                }
                return;
            }
            let children = p.children();
            if children.len() < 2 {
                return;
            }
            let (build_side_child, probe_side_child) = if pp.right_is_build_side() {
                (children[1].as_ref(), children[0].as_ref())
            } else {
                (children[0].as_ref(), children[1].as_ref())
            };
            if let Some(hint) = gen_join_method_hint_for_single_physical_join(
                vars,
                HintHashJoinBuild,
                p.query_block_offset(),
                node_type,
                true,
                &[build_side_child, probe_side_child],
            ) {
                res.push(hint);
            } else if let Some(hint) = gen_join_method_hint_for_single_physical_join(
                vars,
                HintHashJoinProbe,
                p.query_block_offset(),
                node_type,
                true,
                &[probe_side_child, build_side_child],
            ) {
                // In case we failed to generate the hint for build side, we try to generate the hint for probe side.
                res.push(hint);
            }
        }
        PhysicalKind::IndexJoin => {
            let Some(pp) = p.as_any().downcast_ref::<PhysicalIndexJoin>() else {
                return;
            };
            let children = p.children();
            if children.len() < 2 {
                return;
            }
            let inner = pp.inner_child_idx as usize;
            if let Some(hint) = gen_join_method_hint_for_single_physical_join(
                vars,
                HintINLJ,
                p.query_block_offset(),
                node_type,
                true,
                &[children[inner].as_ref(), children[1 - inner].as_ref()],
            ) {
                res.push(hint);
            }
        }
        PhysicalKind::IndexMergeJoin => {
            let Some(pp) = p.as_any().downcast_ref::<PhysicalIndexMergeJoin>() else {
                return;
            };
            let children = p.children();
            if children.len() < 2 {
                return;
            }
            let inner = pp.inner_child_idx as usize;
            if let Some(hint) = gen_join_method_hint_for_single_physical_join(
                vars,
                HintINLMJ,
                p.query_block_offset(),
                node_type,
                true,
                &[children[inner].as_ref(), children[1 - inner].as_ref()],
            ) {
                res.push(hint);
            }
        }
        PhysicalKind::IndexHashJoin => {
            let Some(pp) = p.as_any().downcast_ref::<PhysicalIndexHashJoin>() else {
                return;
            };
            let children = p.children();
            if children.len() < 2 {
                return;
            }
            let inner = pp.inner_child_idx as usize;
            if let Some(hint) = gen_join_method_hint_for_single_physical_join(
                vars,
                HintINLHJ,
                p.query_block_offset(),
                node_type,
                true,
                &[children[inner].as_ref(), children[1 - inner].as_ref()],
            ) {
                res.push(hint);
            }
        }
        _ => {}
    }
}

// go: getTableName L1
fn get_table_name(tbl_name: &CIStr, as_name: Option<&CIStr>) -> CIStr {
    if let Some(as_name) = as_name
        && !as_name.l.is_empty()
    {
        return as_name.clone();
    }
    tbl_name.clone()
}

// go: genJoinMethodHintForSinglePhysicalJoin L1
fn gen_join_method_hint_for_single_physical_join(
    vars: &SessionVars,
    join_type: &str,
    parent_qb_offset: isize,
    node_type: NodeType,
    only_first_tbl: bool,
    children: &[&dyn PhysicalPlan],
) -> Option<TableOptimizerHint> {
    if parent_qb_offset == -1 {
        return None;
    }
    let (hint_tbls, hint_qb_name) =
        gen_hint_tbl_for_join_nodes(vars, children, parent_qb_offset, node_type);
    let effective_first = hint_tbls.iter().find_map(|ht| ht.as_ref())?;
    if only_first_tbl && hint_tbls.first().and_then(|ht| ht.as_ref()).is_none() {
        return None;
    }
    let mut new_hint = TableOptimizerHint {
        hint_name: CIStr::new(join_type),
        tables: vec![effective_first.clone()],
        ..Default::default()
    };
    if let Some(qb) = hint_qb_name {
        new_hint.qb_name = qb;
    }
    Some(new_hint)
}

// go: genHintTblForJoinNodes L1
fn gen_hint_tbl_for_join_nodes(
    vars: &SessionVars,
    joined_nodes: &[&dyn PhysicalPlan],
    parent_qb_offset: isize,
    node_type: NodeType,
) -> (Vec<Option<HintTable>>, Option<CIStr>) {
    // 1. Use genHintTblForSingleJoinNode() to generate QB offset and table name for each join node.
    let mut hint_tbls: Vec<Option<HintTable>> = Vec::with_capacity(joined_nodes.len());
    let mut qb_offsets: Vec<isize> = Vec::with_capacity(joined_nodes.len());
    let mut guess_qb_offsets: HashSet<isize> = HashSet::new();
    for plan in joined_nodes {
        let (qb_offset, guess_offset, ht) =
            gen_hint_tbl_for_single_join_node(vars, *plan, parent_qb_offset);
        let Some(ht) = ht else {
            qb_offsets.push(-1);
            hint_tbls.push(None);
            continue;
        };
        if qb_offset < 0 {
            qb_offsets.push(-1);
            hint_tbls.push(None);
            continue;
        }
        // If we guessed the same QB offset for two different nodes, that's likely incorrect, and we stop using that.
        if guess_offset {
            if guess_qb_offsets.contains(&qb_offset) {
                qb_offsets.push(-1);
                hint_tbls.push(None);
                continue;
            }
            guess_qb_offsets.insert(qb_offset);
        }
        qb_offsets.push(qb_offset);
        hint_tbls.push(Some(ht));
    }

    // 2. Add QB name for each table name in the hint.
    for (i, hint_tbl) in hint_tbls.iter_mut().enumerate() {
        let Some(hint_tbl) = hint_tbl else {
            continue;
        };
        if (qb_offsets[i] <= 1 && node_type == NodeType::TypeSelect)
            || (qb_offsets[i] == 0
                && (node_type == NodeType::TypeUpdate || node_type == NodeType::TypeDelete))
        {
            continue;
        }
        if let Ok(tbl_qb_name) = generate_qb_name(node_type, qb_offsets[i]) {
            hint_tbl.qb_name = tbl_qb_name;
        }
    }

    // 3. Generate QB name for the hint itself based on the QB name of each join node from step 1.
    if qb_offsets.contains(&-1) {
        return (hint_tbls, None);
    }
    let Some(&min_qb_offset) = qb_offsets.iter().min() else {
        return (hint_tbls, None);
    };

    let mut hint_qb_name = None;
    if (min_qb_offset > 1 && node_type == NodeType::TypeSelect)
        || (min_qb_offset > 0
            && (node_type == NodeType::TypeUpdate || node_type == NodeType::TypeDelete))
    {
        match generate_qb_name(node_type, min_qb_offset) {
            Ok(qb) => hint_qb_name = Some(qb),
            Err(_) => return (Vec::new(), None),
        }
    }
    (hint_tbls, hint_qb_name)
}

// go: genHintTblForSingleJoinNode L1
fn gen_hint_tbl_for_single_join_node(
    vars: &SessionVars,
    join_node: &dyn PhysicalPlan,
    parent_offset: isize,
) -> (isize, bool, Option<HintTable>) {
    let self_offset = join_node.query_block_offset();
    let mut qb_offset = self_offset;
    if qb_offset == -1 {
        return (-1, false, None);
    }
    let mut guess_qb_offset = false;
    let mut db_name: Option<CIStr> = None;
    let mut table_name: Option<CIStr> = None;

    // For sub-queries like `(select * from t) t1`, t1 should belong to its surrounding select block.
    if qb_offset != parent_offset {
        let block_as_names = vars.planner_select_block_as_name.as_deref().unwrap_or(&[]);
        if qb_offset < 0 || (qb_offset as usize) >= block_as_names.len() {
            return (-1, false, None);
        }
        let hint_table = &block_as_names[qb_offset as usize];
        db_name = Some(hint_table.db_name.clone());
        table_name = Some(hint_table.table_name.clone());
        qb_offset = parent_offset;
        // Current join reorder will break QB offset of the join operator by setting them to -1.
        if self_offset > 1 && qb_offset == -1 {
            guess_qb_offset = true;
            qb_offset = self_offset - 1;
        }
    }
    if table_name.as_ref().is_none_or(|t| t.l.is_empty()) {
        guess_qb_offset = false;
        qb_offset = join_node.query_block_offset();
        if let Some((db, tbl)) = extract_table_as_name(join_node) {
            db_name = Some(db);
            table_name = Some(tbl);
        } else {
            db_name = None;
            table_name = None;
        }
    }
    let Some(table_name) = table_name.filter(|t| !t.l.is_empty()) else {
        return (-1, false, None);
    };
    let db_name = db_name.unwrap_or_default();
    (
        qb_offset,
        guess_qb_offset,
        Some(HintTable {
            db_name,
            table_name,
            ..Default::default()
        }),
    )
}

// go: extractTableAsName L2 (PhysicalUnionScan is not in PhysicalKind yet)
fn extract_table_as_name(p: &dyn PhysicalPlan) -> Option<(CIStr, CIStr)> {
    if p.children().len() > 1 {
        return None;
    }
    match p.kind() {
        PhysicalKind::TableReader => {
            let x = p.as_any().downcast_ref::<PhysicalTableReader>()?;
            let ts = x
                .table_plans
                .first()?
                .as_any()
                .downcast_ref::<PhysicalTableScan>()?;
            Some((
                ts.db_name.clone(),
                get_table_name(&ts.table.name, ts.table_as_name.as_ref()),
            ))
        }
        PhysicalKind::IndexReader => {
            let x = p.as_any().downcast_ref::<PhysicalIndexReader>()?;
            let is = x
                .index_plans
                .first()?
                .as_any()
                .downcast_ref::<PhysicalIndexScan>()?;
            Some((
                is.db_name.clone(),
                get_table_name(&is.table.name, is.table_as_name.as_ref()),
            ))
        }
        PhysicalKind::IndexLookUpReader => {
            let x = p.as_any().downcast_ref::<PhysicalIndexLookUpReader>()?;
            let is = x
                .index_plans
                .first()?
                .as_any()
                .downcast_ref::<PhysicalIndexScan>()?;
            Some((
                is.db_name.clone(),
                get_table_name(&is.table.name, is.table_as_name.as_ref()),
            ))
        }
        PhysicalKind::Sort
        | PhysicalKind::Selection
        | PhysicalKind::Projection
        | PhysicalKind::HashAgg
        | PhysicalKind::StreamAgg => {
            let child = p.children().first()?;
            extract_table_as_name(child.as_ref())
        }
        _ => None,
    }
}

// go: genJoinOrderHintFromRootPhysicalJoin L1
fn gen_join_order_hint_from_root_physical_join(
    vars: &SessionVars,
    p: &dyn PhysicalPlan,
    visited_ids: &mut HashSet<i32>,
    node_type: NodeType,
) -> Option<TableOptimizerHint> {
    if visited_ids.contains(&p.id()) {
        return None;
    }

    // 1. Get the joined operators in this join group with correct order in the slice.
    let ordered_join_group = extract_ordered_physical_join_group(p, visited_ids, 1);
    // If it only involves two tables, we don't need to generate the join order hint.
    if ordered_join_group.len() <= 2 {
        return None;
    }

    // 2. Generate the leading hint based on the ordered join nodes.
    let (hint_tbls, hint_qb_name) =
        gen_hint_tbl_for_join_nodes(vars, &ordered_join_group, p.query_block_offset(), node_type);

    // For now, we generate the leading hint only if we successfully generate the names for all nodes.
    if hint_tbls.len() != ordered_join_group.len() || hint_tbls.iter().any(Option::is_none) {
        return None;
    }

    let hint_tbl_vals: Vec<HintTable> = hint_tbls.into_iter().flatten().collect();
    let mut res = TableOptimizerHint {
        hint_name: CIStr::new(HintLeading),
        tables: hint_tbl_vals,
        ..Default::default()
    };
    if let Some(qb) = hint_qb_name {
        res.qb_name = qb;
    }
    Some(res)
}

// go: extractOrderedPhysicalJoinGroup L1
fn extract_ordered_physical_join_group<'a>(
    p: &'a dyn PhysicalPlan,
    visited_ids: &mut HashSet<i32>,
    depth: usize,
) -> Vec<&'a dyn PhysicalPlan> {
    visited_ids.insert(p.id());

    // 1. sanity checks
    // Cartesian join breaks the join relationship into two independent join groups.
    if let Some(hash_join) = p.as_any().downcast_ref::<PhysicalHashJoin>()
        && hash_join.equal_conditions.is_empty()
        && hash_join.na_equal_conditions.is_empty()
    {
        return Vec::new();
    }

    let Some(jt) = physical_join_type(p) else {
        return Vec::new();
    };
    // They are the only join types supported by current join reorder.
    if jt != JoinType::InnerJoin && jt != JoinType::LeftOuterJoin && jt != JoinType::RightOuterJoin
    {
        return Vec::new();
    }

    // 2. Extract information from children according to whether the child is another Join.
    let children = p.children();
    if children.len() < 2 {
        return Vec::new();
    }
    let child0 = children[0].as_ref();
    let child1 = children[1].as_ref();
    let child0_is_join = is_physical_join(child0);
    let child1_is_join = is_physical_join(child1);
    let mut child_join_group = Vec::new();
    if child0_is_join {
        child_join_group = extract_ordered_physical_join_group(child0, visited_ids, depth + 1);
    }
    if child1_is_join {
        child_join_group = extract_ordered_physical_join_group(child1, visited_ids, depth + 1);
    }

    // case 1 - bushy join: not supported now, also should not appear now
    if child0_is_join && child1_is_join {
        return Vec::new();
    }
    // case 2 - leaf join operator: initialize the join group with the two children
    if !child0_is_join && !child1_is_join {
        let mut ordered_join_group = Vec::with_capacity(depth + 1);
        ordered_join_group.push(child0);
        ordered_join_group.push(child1);
        return ordered_join_group;
    }
    // case 3 - non-leaf join operator: append the non-join child to the join group from the Join child
    if child_join_group.len() < 2 {
        return Vec::new();
    }
    if child0_is_join {
        child_join_group.push(child1);
    } else {
        child_join_group.push(child0);
    }
    child_join_group
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tidb_base::Error;
    use tidb_model::TableInfo;
    use tidb_parser::model::CIStr;
    use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};

    use super::*;
    use crate::core::physical_plans::{
        BasePhysicalJoin, PhysicalHashJoin, PhysicalTableReader, PhysicalTableScan,
    };
    use crate::core::util::PhysicalSchemaProducer;
    use crate::hint::{restore_optimizer_hints, restore_table_optimizer_hint};
    use crate::physicalop::new_base_physical_plan;
    use crate::planctx::PlanCtx;
    use tidb_sessionctx::exprstatic as es;

    struct NoGlobals;
    impl GlobalVarAccessor for NoGlobals {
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

    fn make_sp(
        ctx: &PlanCtx<'_>,
        tp: &'static str,
        qb_offset: isize,
        children: Vec<PhysicalPlanRef>,
    ) -> PhysicalSchemaProducer {
        let mut base = new_base_physical_plan(ctx, tp, qb_offset);
        base.children = children;
        let mut sp = PhysicalSchemaProducer::default();
        sp.base = base;
        sp
    }

    #[allow(clippy::too_many_arguments)]
    fn make_table_reader(
        ctx: &PlanCtx<'_>,
        qb_offset: isize,
        db: &str,
        tbl: &str,
        alias: Option<&str>,
        store_type: StoreType,
        pk_is_handle: bool,
        keep_order: bool,
    ) -> PhysicalPlanRef {
        let tinfo = TableInfo {
            name: CIStr::new(tbl),
            pk_is_handle,
            ..Default::default()
        };
        let scan = PhysicalTableScan {
            sp: make_sp(ctx, "TableFullScan", qb_offset, Vec::new()),
            table: Arc::new(tinfo),
            db_name: CIStr::new(db),
            table_as_name: alias.map(CIStr::new),
            store_type,
            keep_order,
            ..Default::default()
        };
        let reader = PhysicalTableReader {
            sp: make_sp(ctx, "TableReader", qb_offset, Vec::new()),
            table_plans: vec![Arc::new(scan)],
            store_type,
            ..Default::default()
        };
        Arc::new(reader)
    }

    #[test]
    fn restore_formatting_matches_go_quirks() {
        // 1. use_index with empty indexes still carries a trailing space before ')'.
        let h_empty_idx = TableOptimizerHint {
            hint_name: CIStr::new(HintUseIndex),
            qb_name: CIStr::new("sel_1"),
            tables: vec![HintTable {
                db_name: CIStr::new("TestDB"),
                table_name: CIStr::new("T`1"),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert_eq!(
            restore_table_optimizer_hint(&h_empty_idx),
            "use_index(@`sel_1` `testdb`.`t``1` )"
        );

        // 2. leading omits hint-level qb_name even if set, printing only table-level @qb.
        let h_leading = TableOptimizerHint {
            hint_name: CIStr::new(HintLeading),
            qb_name: CIStr::new("sel_2"),
            tables: vec![
                HintTable {
                    db_name: CIStr::new("test"),
                    table_name: CIStr::new("t1"),
                    qb_name: CIStr::new("sel_2"),
                    ..Default::default()
                },
                HintTable {
                    db_name: CIStr::new("test"),
                    table_name: CIStr::new("t2"),
                    qb_name: CIStr::new("sel_2"),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        assert_eq!(
            restore_table_optimizer_hint(&h_leading),
            "leading(`test`.`t1`@`sel_2`, `test`.`t2`@`sel_2`)"
        );

        // 3. read_from_storage emits unquoted storage keyword and bracketed table list.
        let h_tiflash = TableOptimizerHint {
            hint_name: CIStr::new(HintReadFromStorage),
            qb_name: CIStr::new("sel_1"),
            hint_data: Some(HintData::ReadFromStorage(CIStr::new(kv::TiFlash.name()))),
            tables: vec![HintTable {
                db_name: CIStr::new("test"),
                table_name: CIStr::new("sbtest1"),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert_eq!(
            restore_table_optimizer_hint(&h_tiflash),
            "read_from_storage(@`sel_1` tiflash[`test`.`sbtest1`])"
        );

        // 4. RemoveDuplicatedHints and RestoreOptimizerHints deduplicate preserving order.
        let deduped = remove_duplicated_hints(vec![
            h_tiflash.clone(),
            h_empty_idx.clone(),
            h_tiflash.clone(),
        ]);
        assert_eq!(deduped.len(), 2);
        assert_eq!(
            restore_optimizer_hints(&[h_tiflash.clone(), h_tiflash, h_empty_idx]),
            "read_from_storage(@`sel_1` tiflash[`test`.`sbtest1`]), use_index(@`sel_1` `testdb`.`t``1` )"
        );
    }

    #[test]
    fn generate_qb_name_and_empty_alias_handling() {
        assert_eq!(
            generate_qb_name(NodeType::TypeSelect, 1).unwrap().o,
            "sel_1"
        );
        assert_eq!(
            generate_qb_name(NodeType::TypeUpdate, 0).unwrap().o,
            "upd_1"
        );
        assert_eq!(
            generate_qb_name(NodeType::TypeDelete, 0).unwrap().o,
            "del_1"
        );
        assert!(generate_qb_name(NodeType::TypeSelect, 0).is_err());

        // Rust's logical plan builder sets table_as_name = Some(CIStr::default()) when unaliased.
        let tbl = CIStr::new("sbtest1");
        let empty_alias = CIStr::default();
        assert_eq!(get_table_name(&tbl, Some(&empty_alias)).o, "sbtest1");
        let real_alias = CIStr::new("s1");
        assert_eq!(get_table_name(&tbl, Some(&real_alias)).o, "s1");
    }

    #[test]
    fn tiflash_semi_join_probe_fallback_and_guess_qb_collision() {
        let mut vars = SessionVars::new(Box::new(NoGlobals));
        let ctx = PlanCtx::new(&mut vars, es::new_expr_context(vec![]));

        // 1. TiFlash table reader emits read_from_storage without use_index/order_index.
        let tf_reader = make_table_reader(
            &ctx,
            1,
            "test",
            "sbtest1",
            Some(""),
            kv::TiFlash,
            true,
            false,
        );
        let hints = gen_hints_from_physical_plan(ctx.vars, Some(&tf_reader));
        assert_eq!(
            restore_optimizer_hints(&hints),
            "read_from_storage(@`sel_1` tiflash[`test`.`sbtest1`])"
        );

        // 2. Semi-join HashJoin emits hash_join(...) instead of hash_join_build/probe.
        let t1 = make_table_reader(&ctx, 1, "test", "t1", Some(""), kv::TiKV, true, false);
        let t2 = make_table_reader(&ctx, 1, "test", "t2", Some(""), kv::TiKV, true, false);
        let semi_join: PhysicalPlanRef = Arc::new(PhysicalHashJoin {
            base_join: BasePhysicalJoin {
                sp: make_sp(&ctx, "HashJoin", 1, vec![Arc::clone(&t1), Arc::clone(&t2)]),
                join_type: JoinType::SemiJoin,
                inner_child_idx: 1,
                ..Default::default()
            },
            ..Default::default()
        });
        let hints = gen_hints_from_physical_plan(ctx.vars, Some(&semi_join));
        assert!(
            restore_optimizer_hints(&hints).starts_with("hash_join(`test`.`t1`)"),
            "got: {}",
            restore_optimizer_hints(&hints)
        );

        // 3. HashJoin whose build side is a 2-table join (no single table name) falls back to
        //    hash_join_probe on the probe child.
        let t3 = make_table_reader(&ctx, 1, "test", "t3", Some(""), kv::TiKV, false, false);
        let inner_join: PhysicalPlanRef = Arc::new(PhysicalHashJoin {
            base_join: BasePhysicalJoin {
                sp: make_sp(&ctx, "HashJoin", 1, vec![Arc::clone(&t1), Arc::clone(&t2)]),
                join_type: JoinType::InnerJoin,
                inner_child_idx: 1,
                ..Default::default()
            },
            ..Default::default()
        });
        let top_join: PhysicalPlanRef = Arc::new(PhysicalHashJoin {
            base_join: BasePhysicalJoin {
                sp: make_sp(
                    &ctx,
                    "HashJoin",
                    1,
                    vec![Arc::clone(&inner_join), Arc::clone(&t3)],
                ),
                join_type: JoinType::InnerJoin,
                // Build side is child 0 (inner_join), probe side is child 1 (t3).
                inner_child_idx: 0,
                ..Default::default()
            },
            ..Default::default()
        });
        let hints = gen_hints_from_physical_plan(ctx.vars, Some(&top_join));
        let restored = restore_optimizer_hints(&hints);
        assert!(
            restored.starts_with("hash_join_probe(`test`.`t3`)"),
            "expected hash_join_probe fallback, got: {restored}"
        );
        // Cartesian joins (empty equal_conditions) must not produce a leading() hint.
        assert!(!restored.contains("leading("), "got: {restored}");

        // 4. guess_qb_offset collision: two join nodes from derived block sel_2 under a
        //    reordered join (parent_offset = -1) both guess sel_1; the second is dropped.
        let d1 = make_table_reader(&ctx, 2, "test", "a", None, kv::TiKV, false, false);
        let d2 = make_table_reader(&ctx, 2, "test", "b", None, kv::TiKV, false, false);
        drop(ctx);
        vars.planner_select_block_as_name = Some(vec![
            HintTable::default(),
            HintTable::default(),
            HintTable {
                db_name: CIStr::new("test"),
                table_name: CIStr::new("dt"),
                ..Default::default()
            },
        ]);
        let (tbls, qb) = gen_hint_tbl_for_join_nodes(
            &vars,
            &[d1.as_ref(), d2.as_ref()],
            -1,
            NodeType::TypeSelect,
        );
        assert_eq!(tbls.len(), 2);
        assert_eq!(tbls[0].as_ref().unwrap().table_name.l, "dt");
        assert!(tbls[1].is_none(), "second colliding guess must be dropped");
        assert!(qb.is_none());
    }
}
