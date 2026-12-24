//! Unit tests for `LogicalApply`, `LogicalMaxOneRow`, `PhysicalApply`, `PhysicalMaxOneRow`,
//! `coreusage::extract_cor_columns*`, `enable_parallel_apply`, `propagate_probe_parents`,
//! `PlanBuilder` Apply/MaxOneRow builders, and `FlatPhysicalPlan` / `PlanCache` integration
//! (D09.6 PR 1).

use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::mysql::{NotNullFlag, TypeLonglong, TypeTiny, has_not_null_flag};
use tidb_expression::column::{CorrSlot, CorrelatedColumn};
use tidb_expression::constant::new_one;
use tidb_expression::scalar_function::new_function_internal;
use tidb_expression::{Column, Expr, ExprRef, new_schema};
use tidb_parser::ast::funcs as ast_funcs;
use tidb_parser::model::CIStr;
use tidb_types::field_name::FieldName;
use tidb_types::field_type::new_field_type;

use crate::base::{
    self, LogicalKind, LogicalOptRule, LogicalPlan, PhysicalKind, PhysicalPlan, ReplaceMap,
    exhaust_physical_plans,
};
use crate::core::flat_plan::{OperatorLabel, flatten_physical_plan};
use crate::core::optimizer::post_optimize;
use crate::core::physical_join_tests::{ctx_of, session};
use crate::core::physical_plans::{
    BasePhysicalJoin, PhysicalApply, PhysicalHashJoin, PhysicalMaxOneRow, PhysicalSelection,
    PhysicalTableDual, PhysicalTableScan,
};
use crate::core::plan::get_estimated_probe_cnt_from_probe_parents;
use crate::core::plan_cacheable_checker::is_physical_plan_cacheable;
use crate::core::planbuilder::new_plan_builder;
use crate::core::rule::logical_rules::{
    FlagDecorrelate, FlagEliminateOuterJoin, FlagSemiJoinRewrite,
};
use crate::core::rule_column_pruning::ColumnPruner;
use crate::core::rule_eliminate_projection::ProjectionEliminator;
use crate::core::task::attach2_task;
use crate::core::task_base::{RootTask, Task};
use crate::hint::hint::PreferRewriteSemiJoin;
use crate::logicalop::logical_plans_misc::has_max_one_row;
use crate::logicalop::{
    JoinType, LogicalAggregation, LogicalApply, LogicalMaxOneRow, LogicalProjection,
    LogicalSelection, LogicalTableDual,
};
use crate::physicalop::{PhysicalPlanRef, physical_plan_reads_kv};
use crate::property::{MppTaskType, PhysicalProperty, SortItem, StatsInfo};
use crate::util::coreusage::{
    extract_cor_columns_by_schema4_logical_plan, extract_cor_columns_by_schema4_physical_plan,
};
use crate::util::fixcontrol::Fix45822;
use crate::util::optimizetrace::{LogicalOptimizeOp, PlanCostOption};
use crate::{PlanCtx, PlanId};

fn col_not_null(uid: i64) -> Arc<Column> {
    let mut ft = new_field_type(TypeLonglong);
    ft.add_flag(NotNullFlag);
    Arc::new(Column {
        unique_id: uid,
        id: uid,
        ret_type: Arc::new(ft),
        ..Column::default()
    })
}

fn eq_expr(ctx: &PlanCtx<'_>, lhs: ExprRef, rhs: ExprRef) -> ExprRef {
    new_function_internal(
        &*ctx.expr_ctx,
        ast_funcs::EQ,
        new_field_type(TypeTiny),
        vec![lhs, rhs],
    )
    .expect("EQ")
}

fn logical_dual_with_offset(
    ctx: &mut PlanCtx<'_>,
    cols: Vec<Arc<Column>>,
    rows: f64,
    offset: isize,
) -> PlanId {
    let mut d = LogicalTableDual::init(ctx, offset);
    let names = cols
        .iter()
        .map(|c| {
            let name = format!("c{}", c.unique_id);
            Arc::new(FieldName {
                col_name: tidb_parser::model::CIStr::new(&name),
                ..Default::default()
            })
        })
        .collect();
    d.sp.set_schema(Some(new_schema(cols.clone())));
    d.sp.set_output_names(names);
    let mut col_ndvs = HashMap::new();
    for c in &cols {
        col_ndvs.insert(c.unique_id, rows);
    }
    d.base.plan.set_stats(Some(Arc::new(StatsInfo {
        row_count: rows,
        col_ndvs,
        ..Default::default()
    })));
    ctx.arena.alloc(Box::new(d))
}

fn logical_dual(ctx: &mut PlanCtx<'_>, cols: Vec<Arc<Column>>, rows: f64) -> PlanId {
    logical_dual_with_offset(ctx, cols, rows, 0)
}

fn root_task(p: PhysicalPlanRef) -> Task {
    let mut t = RootTask::default();
    t.set_plan(p);
    Task::Root(t)
}

fn physical_scan(ctx: &PlanCtx<'_>, cols: Vec<Arc<Column>>, rows: f64) -> PhysicalPlanRef {
    let mut ts = PhysicalTableScan {
        table: Arc::new(tidb_model::TableInfo {
            name: tidb_parser::model::CIStr::new("t"),
            ..Default::default()
        }),
        columns: cols
            .iter()
            .map(|c| {
                Arc::new(tidb_model::ColumnInfo {
                    id: c.id,
                    ..Default::default()
                })
            })
            .collect(),
        store_type: tidb_base::kv::TiKV,
        ..Default::default()
    }
    .init(ctx, 0);
    ts.sp.set_schema(Some(new_schema(cols)));
    ts.sp.base.plan.set_stats(Some(Arc::new(StatsInfo {
        row_count: rows,
        ..Default::default()
    })));
    Arc::new(ts)
}

fn physical_dual(ctx: &PlanCtx<'_>, cols: Vec<Arc<Column>>, rows: f64) -> PhysicalPlanRef {
    let mut d = PhysicalTableDual {
        row_count: rows as isize,
        ..Default::default()
    }
    .init(
        ctx,
        Some(Arc::new(StatsInfo {
            row_count: rows,
            ..Default::default()
        })),
        0,
    );
    d.sp.set_schema(Some(new_schema(cols)));
    Arc::new(d)
}

#[test]
fn coreusage_extract_cor_columns_logical_and_physical() {
    let mut vars = session();
    let mut ctx = ctx_of(&mut vars);

    let outer_c1 = col_not_null(1);
    let outer_c2 = col_not_null(2);
    let inner_c3 = col_not_null(3);

    // Inner selection references outer_c1 twice and outer_c2 once.
    let inner_leaf = logical_dual(&mut ctx, vec![Arc::clone(&inner_c3)], 10.0);
    let cor1 = CorrelatedColumn::new((*outer_c1).clone());
    let cor2 = CorrelatedColumn::new((*outer_c2).clone());
    let cond1 = eq_expr(
        &ctx,
        Expr::Column((*inner_c3).clone()).into_ref(),
        Expr::CorrelatedColumn(cor1.clone()).into_ref(),
    );
    let cond2 = eq_expr(
        &ctx,
        Expr::Column((*inner_c3).clone()).into_ref(),
        Expr::CorrelatedColumn(cor1.clone()).into_ref(),
    );
    let cond3 = eq_expr(
        &ctx,
        Expr::Column((*inner_c3).clone()).into_ref(),
        Expr::CorrelatedColumn(cor2.clone()).into_ref(),
    );
    let mut sel = LogicalSelection::init(
        vec![Arc::clone(&cond1), Arc::clone(&cond2), Arc::clone(&cond3)],
        &ctx,
        0,
    );
    sel.set_children(vec![inner_leaf]);
    let sel_id = ctx.arena.alloc(Box::new(sel));

    let outer_schema = new_schema(vec![Arc::clone(&outer_c1), Arc::clone(&outer_c2)]);
    let cor_cols = extract_cor_columns_by_schema4_logical_plan(&ctx.arena, sel_id, &outer_schema);
    // Deduplicated to 2 columns with CorrSlot preserved.
    assert_eq!(cor_cols.len(), 2);
    let uids: Vec<i64> = cor_cols.iter().map(|c| c.column.unique_id).collect();
    assert_eq!(uids, vec![1, 2]);
    assert_eq!(cor_cols[0].slot, CorrSlot(1));
    assert_eq!(cor_cols[1].slot, CorrSlot(2));

    // Physical plan extraction matches logical extraction.
    let p_leaf = physical_dual(&ctx, vec![Arc::clone(&inner_c3)], 10.0);
    let mut p_sel = PhysicalSelection {
        conditions: vec![cond1, cond2, cond3].into(),
        ..Default::default()
    }
    .init(&ctx, None, 0, vec![None]);
    p_sel.set_children(vec![p_leaf]);
    let p_sel_ref: PhysicalPlanRef = Arc::new(p_sel);

    let p_cor = extract_cor_columns_by_schema4_physical_plan(p_sel_ref.as_ref(), &outer_schema);
    assert_eq!(p_cor.len(), 2);
    assert_eq!(p_cor[0].column.unique_id, 1);
    assert_eq!(p_cor[0].slot, CorrSlot(1));
    assert_eq!(p_cor[1].column.unique_id, 2);
    assert_eq!(p_cor[1].slot, CorrSlot(2));
}

#[test]
fn logical_max_one_row_schema_not_null_reset_and_cache_invalidation() {
    let mut vars = session();
    let mut ctx = ctx_of(&mut vars);

    let c1 = col_not_null(10);
    let c2 = col_not_null(11);
    let child = logical_dual(&mut ctx, vec![Arc::clone(&c1), Arc::clone(&c2)], 50.0);

    let mut mor = LogicalMaxOneRow::init(&ctx, 2);
    mor.set_children(vec![child]);
    let mor_id = ctx.arena.alloc(Box::new(mor));

    assert!(has_max_one_row(ctx.arena.get(mor_id), &[false]));

    // Schema clears NotNullFlag on every output column without mutating child's schema.
    {
        let s = ctx.arena.get(mor_id).schema(&ctx.arena);
        assert_eq!(s.len(), 2);
        assert!(!has_not_null_flag(s.columns[0].ret_type.get_flag()));
        assert!(!has_not_null_flag(s.columns[1].ret_type.get_flag()));
        let child_s = ctx.arena.get(child).schema(&ctx.arena);
        assert!(has_not_null_flag(child_s.columns[0].ret_type.get_flag()));
    }

    // PredicatePushDown does NOT push predicates into child.
    let pred = eq_expr(
        &ctx,
        Expr::Column((*c1).clone()).into_ref(),
        Expr::Constant(new_one()).into_ref(),
    );
    let opt = LogicalOptimizeOp::default();
    let (ret, new_id) =
        base::predicate_push_down(&mut ctx, mor_id, vec![pred], &opt).expect("predicate_push_down");
    assert_eq!(new_id, mor_id);
    assert_eq!(ret.len(), 1);

    // DeriveStats produces singleton stats (row_count=1.0, col_ndvs<=1.0).
    let child_stats = ctx
        .arena
        .get(child)
        .base()
        .plan
        .stats_info()
        .cloned()
        .unwrap();
    let mor_stats = base::derive_stats(&mut ctx, mor_id, &[child_stats], &[]).expect("derive");
    assert_eq!(mor_stats.row_count, 1.0);
    assert_eq!(mor_stats.col_ndvs.get(&10), Some(&1.0));
    assert_eq!(mor_stats.col_ndvs.get(&11), Some(&1.0));

    // PruneColumns invalidates OnceCell<Schema> so the pruned schema is observed immediately.
    let pruned =
        base::prune_columns(&mut ctx, mor_id, vec![Arc::clone(&c1)], &opt).expect("prune_columns");
    assert_eq!(pruned, mor_id);
    let s_after = ctx.arena.get(mor_id).schema(&ctx.arena);
    assert_eq!(s_after.len(), 1);
    assert_eq!(s_after.columns[0].unique_id, 10);
    assert!(!has_not_null_flag(s_after.columns[0].ret_type.get_flag()));
}

#[test]
fn logical_apply_prune_columns_fix45822_and_lateral() {
    let opt = LogicalOptimizeOp::default();

    // Case 1: scalar LeftOuterJoin with unused right columns + Fix45822=ON -> Apply eliminated.
    {
        let mut vars = session();
        let mut ctx = ctx_of(&mut vars);
        let c1 = col_not_null(1);
        let c2 = col_not_null(2);
        let outer = logical_dual(&mut ctx, vec![Arc::clone(&c1)], 10.0);
        let inner = logical_dual(&mut ctx, vec![Arc::clone(&c2)], 1.0);
        let mut b = new_plan_builder(&[]);
        let ap_id =
            b.build_apply_with_join_type(&mut ctx, outer, inner, JoinType::LeftOuterJoin, false);
        let pruned = base::prune_columns(&mut ctx, ap_id, vec![Arc::clone(&c1)], &opt)
            .expect("prune_columns");
        assert_eq!(
            pruned, outer,
            "scalar LeftOuterJoin Apply must be eliminated"
        );
    }

    // Case 2: Fix45822=OFF -> Apply preserved.
    {
        let mut vars = session();
        vars.state
            .optimizer_fix_control
            .insert(Fix45822, "OFF".to_owned());
        let mut ctx = ctx_of(&mut vars);
        let c1 = col_not_null(1);
        let c2 = col_not_null(2);
        let outer = logical_dual(&mut ctx, vec![Arc::clone(&c1)], 10.0);
        let inner = logical_dual(&mut ctx, vec![Arc::clone(&c2)], 1.0);
        let mut b = new_plan_builder(&[]);
        let ap_id =
            b.build_apply_with_join_type(&mut ctx, outer, inner, JoinType::LeftOuterJoin, false);
        let pruned = base::prune_columns(&mut ctx, ap_id, vec![Arc::clone(&c1)], &opt)
            .expect("prune_columns");
        assert_eq!(pruned, ap_id, "Apply must be preserved when Fix45822=OFF");
    }

    // Case 3: is_lateral=true -> Apply preserved even with Fix45822=ON.
    {
        let mut vars = session();
        let mut ctx = ctx_of(&mut vars);
        let c1 = col_not_null(1);
        let c2 = col_not_null(2);
        let outer = logical_dual(&mut ctx, vec![Arc::clone(&c1)], 10.0);
        let inner = logical_dual(&mut ctx, vec![Arc::clone(&c2)], 5.0);
        let mut b = new_plan_builder(&[]);
        let ap_id =
            b.build_apply_with_join_type(&mut ctx, outer, inner, JoinType::LeftOuterJoin, false);
        ctx.arena
            .downcast_mut::<LogicalApply>(ap_id)
            .expect("LogicalApply")
            .is_lateral = true;
        let pruned = base::prune_columns(&mut ctx, ap_id, vec![Arc::clone(&c1)], &opt)
            .expect("prune_columns");
        assert_eq!(pruned, ap_id, "LATERAL Apply must not be eliminated");
    }
}

#[test]
fn logical_apply_replace_expr_columns_preserves_corr_slot() {
    let mut vars = session();
    let mut ctx = ctx_of(&mut vars);
    let old_col = col_not_null(100);
    let new_col = col_not_null(200);

    let mut ap = LogicalApply::init(&mut ctx, 0);
    ap.cor_cols = vec![Arc::new(CorrelatedColumn::new((*old_col).clone()))];
    assert_eq!(ap.cor_cols[0].slot, CorrSlot(100));

    let mut replace = ReplaceMap::new();
    replace.insert(old_col.hash_code().to_vec(), Arc::clone(&new_col));
    ap.replace_expr_columns(&replace);

    assert_eq!(ap.cor_cols[0].column.unique_id, 200);
    // Slot must stay CorrSlot(100) to match inner Expr::CorrelatedColumn rewritten by resolve_expr_and_replace.
    assert_eq!(ap.cor_cols[0].slot, CorrSlot(100));
}

#[test]
fn logical_apply_decor_col_and_can_pull_up_agg() {
    let mut vars = session();
    let mut ctx = ctx_of(&mut vars);
    let c_outer = col_not_null(1);
    let c_inner = col_not_null(2);
    let outer = logical_dual(&mut ctx, vec![Arc::clone(&c_outer)], 10.0);
    let inner = logical_dual(&mut ctx, vec![Arc::clone(&c_inner)], 5.0);
    let mut b = new_plan_builder(&[]);
    let ap_id =
        b.build_apply_with_join_type(&mut ctx, outer, inner, JoinType::LeftOuterJoin, false);

    let cor_outer = CorrelatedColumn::new((*c_outer).clone());
    let eq_right_cor = eq_expr(
        &ctx,
        Expr::Column((*c_inner).clone()).into_ref(),
        Expr::CorrelatedColumn(cor_outer.clone()).into_ref(),
    );
    let eq_left_cor = eq_expr(
        &ctx,
        Expr::CorrelatedColumn(cor_outer).into_ref(),
        Expr::Column((*c_inner).clone()).into_ref(),
    );

    // Without unique keys on outer child, can_pull_up_agg is false; with a unique key it is true.
    assert!(
        !ctx.arena
            .downcast_ref::<LogicalApply>(ap_id)
            .unwrap()
            .can_pull_up_agg(&ctx.arena)
    );
    ctx.arena
        .schema_mut(outer)
        .keys
        .push(vec![Arc::clone(&c_outer)]);

    let ap = ctx
        .arena
        .downcast_ref::<LogicalApply>(ap_id)
        .expect("LogicalApply");
    assert!(ap.can_pull_up_agg(&ctx.arena));

    for eq in [eq_right_cor, eq_left_cor] {
        let decor = ap
            .decor_col_from_eq_expr(&ctx, &eq)
            .expect("decorrelated EQ");
        let sf = decor.as_scalar_function().expect("ScalarFunction");
        let args = sf.get_args();
        assert_eq!(args[0].as_column().unwrap().unique_id, 1);
        assert_eq!(args[1].as_column().unwrap().unique_id, 2);
    }
}

#[test]
fn logical_apply_derive_stats_scalar_and_lateral() {
    let mut vars = session();
    let mut ctx = ctx_of(&mut vars);
    let c1 = col_not_null(1);
    let c2 = col_not_null(2);
    let outer = logical_dual(&mut ctx, vec![Arc::clone(&c1)], 100.0);
    let inner = logical_dual(&mut ctx, vec![Arc::clone(&c2)], 20.0);

    let mut b = new_plan_builder(&[]);
    let semi_id = b
        .build_semi_apply(
            &mut ctx,
            outer,
            inner,
            Vec::new(),
            true,
            false,
            false,
            false,
        )
        .expect("build_semi_apply");

    let s0 = ctx
        .arena
        .get(outer)
        .base()
        .plan
        .stats_info()
        .cloned()
        .unwrap();
    let s1 = ctx
        .arena
        .get(inner)
        .base()
        .plan
        .stats_info()
        .cloned()
        .unwrap();
    let semi_stats =
        base::derive_stats(&mut ctx, semi_id, &[Arc::clone(&s0), Arc::clone(&s1)], &[])
            .expect("derive_stats");
    assert_eq!(semi_stats.row_count, 100.0);
    let last_uid = ctx
        .arena
        .get(semi_id)
        .schema(&ctx.arena)
        .columns
        .last()
        .unwrap()
        .unique_id;
    assert_eq!(semi_stats.col_ndvs.get(&last_uid), Some(&2.0));

    // Lateral InnerJoin without join keys or cor_cols -> Cartesian row count.
    let lat_id = b.build_apply_with_join_type(&mut ctx, outer, inner, JoinType::InnerJoin, false);
    ctx.arena
        .downcast_mut::<LogicalApply>(lat_id)
        .expect("LogicalApply")
        .is_lateral = true;
    let lat_stats = base::derive_stats(&mut ctx, lat_id, &[s0, s1], &[]).expect("derive_stats");
    assert_eq!(lat_stats.row_count, 2000.0);
}

#[test]
fn physical_apply_exhaust_attach_resolve_indices_cost_and_explain() {
    let mut vars = session();
    vars.mem_quota_apply_cache = 32 * 1024 * 1024;
    let mut ctx = ctx_of(&mut vars);

    let c_outer0 = col_not_null(10);
    let c_outer1 = col_not_null(11);
    let c_inner0 = col_not_null(20);

    // Put a LogicalAggregation under child 0 so we verify disable_agg_push_down_to_cop.
    let outer_base = logical_dual(
        &mut ctx,
        vec![Arc::clone(&c_outer0), Arc::clone(&c_outer1)],
        100.0,
    );
    let mut agg = LogicalAggregation::init(Vec::new(), Vec::new(), &mut ctx, 0);
    agg.set_children(vec![outer_base]);
    agg.sp.set_schema(Some(new_schema(vec![
        Arc::clone(&c_outer0),
        Arc::clone(&c_outer1),
    ])));
    agg.sp.set_output_names(
        vec![
            Arc::new(FieldName::default()),
            Arc::new(FieldName::default()),
        ]
        .into(),
    );
    let mut outer_ndvs = HashMap::new();
    outer_ndvs.insert(10, 10.0); // 1 - 10/100 = 0.9 > 0.1 -> can_use_cache = true
    outer_ndvs.insert(11, 10.0);
    agg.base.plan.set_stats(Some(Arc::new(StatsInfo {
        row_count: 100.0,
        col_ndvs: outer_ndvs,
        ..Default::default()
    })));
    let outer_id = ctx.arena.alloc(Box::new(agg));
    let inner_id = logical_dual(&mut ctx, vec![Arc::clone(&c_inner0)], 5.0);

    let mut b = new_plan_builder(&[]);
    let ap_id =
        b.build_apply_with_join_type(&mut ctx, outer_id, inner_id, JoinType::LeftOuterJoin, false);
    let eq = eq_expr(
        &ctx,
        Expr::Column((*c_outer1).clone()).into_ref(),
        Expr::Column((*c_inner0).clone()).into_ref(),
    );
    {
        let ap = ctx
            .arena
            .downcast_mut::<LogicalApply>(ap_id)
            .expect("LogicalApply");
        ap.join.equal_conditions.push(eq);
        // Duplicate correlated column entries to verify deduplication in ResolveIndices.
        let cor_a = Arc::new(CorrelatedColumn::new((*c_outer1).clone()));
        let cor_b = Arc::new(CorrelatedColumn::new((*c_outer1).clone()));
        let cor_c = Arc::new(CorrelatedColumn::new((*c_outer0).clone()));
        ap.cor_cols = vec![cor_a, cor_b, cor_c];
        let mut ap_ndvs = HashMap::new();
        ap_ndvs.insert(10, 10.0);
        ap_ndvs.insert(11, 10.0);
        ap.join.base.plan.set_stats(Some(Arc::new(StatsInfo {
            row_count: 100.0,
            col_ndvs: ap_ndvs,
            ..Default::default()
        })));
    }

    // Flash prop is rejected cleanly.
    let flash_prop = PhysicalProperty {
        task_tp: MppTaskType,
        ..Default::default()
    };
    let (flash_plans, _) =
        exhaust_physical_plans(&mut ctx, ap_id, &flash_prop).expect("flash exhaust");
    assert!(flash_plans.is_empty());

    // Normal root prop produces PhysicalApply, disables agg pushdown on child 0, enables cache.
    let root_prop = PhysicalProperty {
        expected_cnt: f64::MAX,
        ..Default::default()
    };
    let (phys_plans, can_push) =
        exhaust_physical_plans(&mut ctx, ap_id, &root_prop).expect("root exhaust");
    assert!(can_push);
    assert_eq!(phys_plans.len(), 1);
    assert!(
        ctx.arena
            .downcast_ref::<LogicalAggregation>(outer_id)
            .unwrap()
            .no_cop_push_down,
        "disable_agg_push_down_to_cop must mark child 0's LogicalAggregation"
    );

    let p_apply_ref = Arc::clone(&phys_plans[0]);
    assert_eq!(p_apply_ref.kind(), PhysicalKind::Apply);
    assert!(p_apply_ref.explain_id(None).starts_with("Apply_"));
    assert!(!p_apply_ref.instance_cacheable());
    assert!(!physical_plan_reads_kv(p_apply_ref.as_dyn()));

    let p_apply = p_apply_ref
        .as_any()
        .downcast_ref::<PhysicalApply>()
        .expect("PhysicalApply");
    assert!(p_apply.can_use_cache);
    assert_eq!(p_apply.outer_schema.len(), 3);

    // Attach2Task + ResolveIndices.
    let t0 = root_task(physical_scan(
        &ctx,
        vec![Arc::clone(&c_outer0), Arc::clone(&c_outer1)],
        100.0,
    ));
    let t1 = root_task(physical_scan(&ctx, vec![Arc::clone(&c_inner0)], 5.0));
    let attached = attach2_task(&ctx, p_apply_ref, &[t0, t1]).expect("attach2_task");
    let attached_plan = attached.plan().expect("root plan");
    assert_eq!(attached_plan.schema().len(), 3);

    // Clone and resolve indices.
    let cloned = attached_plan.clone_plan().expect("clone_plan");
    assert_eq!(cloned.kind(), PhysicalKind::Apply);
    assert!(cloned.explain_id(None).starts_with("Apply_"));

    let mut apply_owned = attached_plan
        .as_any()
        .downcast_ref::<PhysicalApply>()
        .unwrap()
        .clone();
    apply_owned.resolve_indices(&ctx).expect("resolve_indices");

    // OuterSchema deduplicated in insertion order: uid 11 (idx 1) then uid 10 (idx 0).
    assert_eq!(apply_owned.outer_schema.len(), 2);
    assert_eq!(apply_owned.outer_schema[0].column.unique_id, 11);
    assert_eq!(apply_owned.outer_schema[0].column.index, 1);
    assert_eq!(apply_owned.outer_schema[0].slot, CorrSlot(11));
    assert_eq!(apply_owned.outer_schema[1].column.unique_id, 10);
    assert_eq!(apply_owned.outer_schema[1].column.index, 0);
    assert_eq!(apply_owned.outer_schema[1].slot, CorrSlot(10));

    // EqualConditions re-resolved against merged schema [10@0, 11@1, 20@2].
    let eq_sf = apply_owned.hash_join.equal_conditions[0]
        .as_scalar_function()
        .unwrap();
    assert_eq!(eq_sf.get_args()[0].as_column().unwrap().index, 1);
    assert_eq!(eq_sf.get_args()[1].as_column().unwrap().index, 2);

    let resolved_ref: PhysicalPlanRef = Arc::new(apply_owned);

    // PlanCostVer2 computes build + build_rows * probe.
    let cost = resolved_ref
        .get_plan_cost_ver2(
            &ctx,
            crate::property::RootTaskType,
            &PlanCostOption::default(),
        )
        .expect("cost");
    assert!(cost.get_cost() >= 0.0);

    // Plan cacheability checker rejects PhysicalApply.
    let (cacheable, reason) =
        is_physical_plan_cacheable(ctx.vars, &resolved_ref, 0, 0, false).expect("cacheable check");
    assert!(!cacheable);
    assert_eq!(reason, "PhysicalApply plan is un-cacheable");

    // FlatPhysicalPlan labels child 0 (outer) as BuildSide and child 1 (inner) as ProbeSide.
    let flat = flatten_physical_plan(Some(&resolved_ref), false).expect("flatten");
    assert_eq!(flat.main.0.len(), 3);
    assert_eq!(flat.main.0[1].label, OperatorLabel::BuildSide);
    assert_eq!(flat.main.0[2].label, OperatorLabel::ProbeSide);
    assert!(resolved_ref.explain_info(&ctx).contains("left outer join"));
}

#[test]
fn physical_max_one_row_exhaust_attach_cacheable_and_clone() {
    let mut vars = session();
    let mut ctx = ctx_of(&mut vars);
    let c1 = col_not_null(1);
    let child_id = logical_dual(&mut ctx, vec![Arc::clone(&c1)], 10.0);
    let b = new_plan_builder(&[]);
    let mor_id = b.build_max_one_row(&mut ctx, child_id);
    let s0 = ctx
        .arena
        .get(child_id)
        .base()
        .plan
        .stats_info()
        .cloned()
        .unwrap();
    let _ = base::derive_stats(&mut ctx, mor_id, &[s0], &[]).expect("derive_stats");

    let prop = PhysicalProperty {
        expected_cnt: f64::MAX,
        ..Default::default()
    };
    let (plans, can_push) = exhaust_physical_plans(&mut ctx, mor_id, &prop).expect("exhaust");
    assert!(can_push);
    assert_eq!(plans.len(), 1);
    assert_eq!(plans[0].kind(), PhysicalKind::MaxOneRow);
    assert!(plans[0].explain_id(None).starts_with("MaxOneRow_"));
    assert_eq!(plans[0].get_child_req_props(0).unwrap().expected_cnt, 2.0);

    let t0 = root_task(physical_scan(&ctx, vec![c1], 10.0));
    let attached = attach2_task(&ctx, Arc::clone(&plans[0]), &[t0]).expect("attach2_task");
    let p_mor = attached.plan().expect("plan");
    assert_eq!(p_mor.schema().len(), 1);

    let (cacheable, _) =
        is_physical_plan_cacheable(ctx.vars, p_mor, 0, 0, false).expect("cacheable check");
    assert!(cacheable);

    let cloned = p_mor.clone_plan().expect("clone_plan");
    assert_eq!(cloned.kind(), PhysicalKind::MaxOneRow);
    assert!(
        cloned
            .as_any()
            .downcast_ref::<PhysicalMaxOneRow>()
            .is_some()
    );
}

#[test]
fn post_optimize_enable_parallel_apply_and_propagate_probe_parents() {
    let mut vars = session();
    vars.enable_parallel_apply = true;
    vars.executor_concurrency = 4;
    let mut ctx = ctx_of(&mut vars);

    let c1 = col_not_null(1);
    let c2 = col_not_null(2);
    let c3 = col_not_null(3);
    let c4 = col_not_null(4);

    let make_apply = |ctx: &PlanCtx<'_>,
                      outer: PhysicalPlanRef,
                      inner: PhysicalPlanRef,
                      outer_ordered: bool|
     -> PhysicalPlanRef {
        let mut hj = PhysicalHashJoin {
            base_join: BasePhysicalJoin {
                join_type: JoinType::LeftOuterJoin,
                inner_child_idx: 1,
                ..Default::default()
            },
            ..Default::default()
        };
        hj.base_join
            .sp
            .set_schema(Some(new_schema(vec![Arc::clone(&c1)])));
        let outer_prop = if outer_ordered {
            PhysicalProperty {
                sort_items: vec![SortItem {
                    col: Arc::clone(&c1),
                    desc: false,
                }],
                expected_cnt: f64::MAX,
                ..Default::default()
            }
        } else {
            PhysicalProperty {
                expected_cnt: f64::MAX,
                ..Default::default()
            }
        };
        let mut ap = PhysicalApply {
            hash_join: hj,
            can_use_cache: false,
            concurrency: 0,
            outer_schema: Vec::new(),
        }
        .init(
            ctx,
            None,
            0,
            vec![
                Some(Arc::new(outer_prop)),
                Some(Arc::new(PhysicalProperty {
                    expected_cnt: f64::MAX,
                    ..Default::default()
                })),
            ],
        );
        ap.set_children(vec![outer, inner]);
        Arc::new(ap)
    };

    // Topology: A1(A2, A3), where A2 is outer child of A1 and A3 is inner child of A1.
    // By limitation 3: A1 and A2 become parallel (concurrency=4), A3 stays 0.
    let d1 = physical_scan(&ctx, vec![Arc::clone(&c1)], 10.0);
    let d2 = physical_scan(&ctx, vec![Arc::clone(&c2)], 5.0);
    let d3 = physical_scan(&ctx, vec![Arc::clone(&c3)], 7.0);
    let d4 = physical_scan(&ctx, vec![Arc::clone(&c4)], 3.0);

    let a2 = make_apply(&ctx, d1, d2, false);
    let a3 = make_apply(&ctx, d3, d4, false);
    let a1 = make_apply(&ctx, a2, a3, false);

    let opt_plan = post_optimize(&mut ctx, a1).expect("post_optimize");
    let a1_opt = opt_plan
        .as_any()
        .downcast_ref::<PhysicalApply>()
        .expect("A1");
    assert_eq!(a1_opt.concurrency, 4);

    let a2_opt = a1_opt.children()[0]
        .as_any()
        .downcast_ref::<PhysicalApply>()
        .expect("A2");
    assert_eq!(a2_opt.concurrency, 4);

    let a3_opt = a1_opt.children()[1]
        .as_any()
        .downcast_ref::<PhysicalApply>()
        .expect("A3");
    assert_eq!(
        a3_opt.concurrency, 0,
        "Apply in inner side of another Apply must not be parallelized"
    );

    // ProbeParents: d2 has probe parent A2 (outer=d1, rows=10).
    let d2_pp = a2_opt.children()[1].base_physical().probe_parents();
    assert_eq!(d2_pp.len(), 1);
    assert_eq!(d2_pp[0].kind, PhysicalKind::Apply);
    assert_eq!(get_estimated_probe_cnt_from_probe_parents(d2_pp), 10.0);

    // Limitation 1: ordered outer child prevents parallelization and emits a warning.
    let d5 = physical_scan(&ctx, vec![Arc::clone(&c1)], 10.0);
    let d6 = physical_scan(&ctx, vec![Arc::clone(&c2)], 5.0);
    let a_ordered = make_apply(&ctx, d5, d6, true);
    let warns_before = ctx.vars.stmt_ctx().warning_count();
    let opt_ordered = post_optimize(&mut ctx, a_ordered).expect("post_optimize");
    assert_eq!(
        opt_ordered
            .as_any()
            .downcast_ref::<PhysicalApply>()
            .unwrap()
            .concurrency,
        0
    );
    assert!(ctx.vars.stmt_ctx().warning_count() > warns_before);

    // Limitation 2: non-cloneable inner child (PhysicalTableDual) prevents parallelization and emits a warning.
    let d7 = physical_scan(&ctx, vec![Arc::clone(&c1)], 10.0);
    let d8 = physical_dual(&ctx, vec![Arc::clone(&c2)], 5.0);
    let a_uncloneable = make_apply(&ctx, d7, d8, false);
    let warns_before2 = ctx.vars.stmt_ctx().warning_count();
    let opt_uncloneable = post_optimize(&mut ctx, a_uncloneable).expect("post_optimize");
    assert_eq!(
        opt_uncloneable
            .as_any()
            .downcast_ref::<PhysicalApply>()
            .unwrap()
            .concurrency,
        0
    );
    assert!(ctx.vars.stmt_ctx().warning_count() > warns_before2);
}

#[test]
fn plan_builder_apply_semi_apply_and_max_one_row_helpers() {
    let mut vars = session();
    let mut ctx = ctx_of(&mut vars);
    let c1 = col_not_null(1);
    let c2 = col_not_null(2);
    let outer = logical_dual(&mut ctx, vec![Arc::clone(&c1)], 10.0);
    let inner = logical_dual_with_offset(&mut ctx, vec![Arc::clone(&c2)], 5.0, 7);

    let mut b = new_plan_builder(&[]);
    let ap_id = b.build_apply_with_join_type(&mut ctx, outer, inner, JoinType::LeftOuterJoin, true);
    assert_ne!(b.opt_flag & FlagDecorrelate, 0);
    assert_ne!(b.opt_flag & FlagEliminateOuterJoin, 0);
    let ap = ctx
        .arena
        .downcast_ref::<LogicalApply>(ap_id)
        .expect("LogicalApply");
    assert!(ap.no_decorrelate);
    let ap_schema = ap.schema(&ctx.arena);
    assert_eq!(ap_schema.len(), 2);
    assert!(has_not_null_flag(ap_schema.columns[0].ret_type.get_flag()));
    assert!(!has_not_null_flag(ap_schema.columns[1].ret_type.get_flag()));

    // build_semi_apply with as_scalar=false, not=true, consider_rewrite=true -> AntiSemiJoin + PreferRewriteSemiJoin.
    let mut b2 = new_plan_builder(&[]);
    let semi_id = b2
        .build_semi_apply(&mut ctx, outer, inner, Vec::new(), false, true, true, false)
        .expect("build_semi_apply");
    assert_ne!(b2.opt_flag & FlagSemiJoinRewrite, 0);
    let semi = ctx
        .arena
        .downcast_ref::<LogicalApply>(semi_id)
        .expect("LogicalApply");
    assert_eq!(semi.join.join_type, JoinType::AntiSemiJoin);
    assert_ne!(semi.join.prefer_join_type & PreferRewriteSemiJoin, 0);
    assert_eq!(semi.schema(&ctx.arena).len(), 1);
    assert_eq!(ctx.arena.get(semi_id).kind(), LogicalKind::Apply);

    // build_max_one_row preserves child's query block offset.
    let mor_id = b2.build_max_one_row(&mut ctx, inner);
    assert_eq!(ctx.arena.get(mor_id).kind(), LogicalKind::MaxOneRow);
    assert_eq!(ctx.arena.get(mor_id).query_block_offset(), 7);
}

#[test]
fn projection_elimination_preserves_correlated_slots_in_apply_and_outer_schema() {
    let mut vars = session();
    let mut ctx = ctx_of(&mut vars);
    // Outer base table `t1(a)` (unique_id 10), wrapped in derived-table projection
    // `v(x = t1.a, y = t1.a)` (unique_ids 20 and 21).
    let col_a = col_not_null(10);
    let col_x = col_not_null(20);
    let col_y = col_not_null(21);
    let t1 = logical_dual(&mut ctx, vec![Arc::clone(&col_a)], 10.0);

    let mut proj = LogicalProjection::init(
        vec![
            Arc::new(Expr::Column((*col_a).clone())),
            Arc::new(Expr::Column((*col_a).clone())),
        ],
        &ctx,
        0,
    );
    proj.set_children(vec![t1]);
    proj.sp.set_schema(Some(new_schema(vec![
        Arc::clone(&col_x),
        Arc::clone(&col_y),
    ])));
    proj.sp.set_output_names(
        vec![
            Arc::new(FieldName {
                col_name: CIStr::new("x"),
                ..Default::default()
            }),
            Arc::new(FieldName {
                col_name: CIStr::new("y"),
                ..Default::default()
            }),
        ]
        .into(),
    );
    let proj_id = ctx.arena.alloc(Box::new(proj));

    // Inner side `t2(c1, c2)` filtered by `t2.c1 = cor(v.x) AND t2.c2 = cor(v.y)`.
    let t2_c1 = col_not_null(30);
    let t2_c2 = col_not_null(31);
    let t2 = logical_dual(&mut ctx, vec![Arc::clone(&t2_c1), Arc::clone(&t2_c2)], 5.0);
    let cor_x = CorrelatedColumn::new((*col_x).clone());
    let cor_y = CorrelatedColumn::new((*col_y).clone());
    assert_eq!(cor_x.slot, CorrSlot(20));
    assert_eq!(cor_y.slot, CorrSlot(21));

    let eq1 = eq_expr(
        &ctx,
        Arc::new(Expr::Column((*t2_c1).clone())),
        Arc::new(Expr::CorrelatedColumn(cor_x)),
    );
    let eq2 = eq_expr(
        &ctx,
        Arc::new(Expr::Column((*t2_c2).clone())),
        Arc::new(Expr::CorrelatedColumn(cor_y)),
    );
    let mut sel = LogicalSelection::init(vec![eq1, eq2], &ctx, 1);
    sel.set_children(vec![t2]);
    let sel_id = ctx.arena.alloc(Box::new(sel));

    let mut b = new_plan_builder(&[]);
    let ap_id =
        b.build_apply_with_join_type(&mut ctx, proj_id, sel_id, JoinType::LeftOuterJoin, true);

    // Wrap Apply in a top-level projection (matching `SELECT t2.c1 FROM (SELECT a AS x, a AS y
    // FROM t1) v`), which sets `can_eliminate = true` for child projections in
    // `ProjectionEliminator`.
    let out_col = col_not_null(40);
    let mut top_proj =
        LogicalProjection::init(vec![Arc::new(Expr::Column((*t2_c1).clone()))], &ctx, 0);
    top_proj.set_children(vec![ap_id]);
    top_proj
        .sp
        .set_schema(Some(new_schema(vec![Arc::clone(&out_col)])));
    top_proj.sp.set_output_names(
        vec![Arc::new(FieldName {
            col_name: CIStr::new("out_c1"),
            ..Default::default()
        })]
        .into(),
    );
    let root_id = ctx.arena.alloc(Box::new(top_proj));

    // Eliminate `v`'s projection, then run ColumnPruner (which calls
    // `extract_cor_columns_by_schema4_logical_plan` on the rewritten inner plan).
    let opt = LogicalOptimizeOp::default();
    let (root_after_pe, _) = ProjectionEliminator
        .optimize(&mut ctx, root_id, &opt)
        .expect("ProjectionEliminator");
    let (root_after_cp, _) = ColumnPruner
        .optimize(&mut ctx, root_after_pe, &opt)
        .expect("ColumnPruner");

    let ap_after_cp = ctx.arena.get(root_after_cp).children()[0];
    let ap = ctx
        .arena
        .downcast_ref::<LogicalApply>(ap_after_cp)
        .expect("LogicalApply");
    // Outer child is now `t1` directly (projection eliminated).
    assert_eq!(
        ctx.arena.get(ap.children()[0]).kind(),
        LogicalKind::TableDual
    );
    // `LogicalApply.cor_cols` must reference `t1.a` (unique_id 10) while preserving BOTH
    // original inner slots (`CorrSlot(20)` and `CorrSlot(21)`).
    assert_eq!(ap.cor_cols.len(), 2);
    assert!(ap.cor_cols.iter().all(|c| c.column.unique_id == 10));
    let ap_slots: Vec<CorrSlot> = ap.cor_cols.iter().map(|c| c.slot).collect();
    assert_eq!(ap_slots, vec![CorrSlot(20), CorrSlot(21)]);

    // Inner expressions must agree on the exact same slots.
    let inner_sel = ctx
        .arena
        .downcast_ref::<LogicalSelection>(ap.children()[1])
        .expect("LogicalSelection");
    let inner_slots: Vec<CorrSlot> = inner_sel
        .extract_correlated_cols()
        .into_iter()
        .map(|c| c.slot)
        .collect();
    assert_eq!(inner_slots, vec![CorrSlot(20), CorrSlot(21)]);

    // PhysicalApply::resolve_indices must retain BOTH distinct slots in `outer_schema`
    // and resolve both to outer column index 0 (`t1.a`).
    let outer_phys = physical_dual(&ctx, vec![Arc::clone(&col_a)], 10.0);
    let inner_phys_dual = physical_dual(&ctx, vec![Arc::clone(&t2_c1), Arc::clone(&t2_c2)], 5.0);
    let mut inner_phys_sel = PhysicalSelection {
        conditions: inner_sel.conditions.clone().into(),
        ..Default::default()
    }
    .init(&ctx, None, 1, vec![None]);
    inner_phys_sel.set_children(vec![inner_phys_dual]);
    let inner_phys: PhysicalPlanRef = Arc::new(inner_phys_sel);

    let mut phys_ap = PhysicalApply {
        hash_join: PhysicalHashJoin {
            base_join: BasePhysicalJoin {
                join_type: JoinType::LeftOuterJoin,
                ..Default::default()
            },
            ..Default::default()
        },
        outer_schema: ap.cor_cols.clone(),
        ..Default::default()
    }
    .init(&ctx, None, 0, vec![None, None]);
    phys_ap.set_children(vec![outer_phys, inner_phys]);
    phys_ap.resolve_indices(&ctx).expect("resolve_indices");

    assert_eq!(phys_ap.outer_schema.len(), 2);
    assert!(
        phys_ap
            .outer_schema
            .iter()
            .all(|c| c.column.unique_id == 10 && c.column.index == 0)
    );
    let phys_slots: Vec<CorrSlot> = phys_ap.outer_schema.iter().map(|c| c.slot).collect();
    assert_eq!(phys_slots, vec![CorrSlot(20), CorrSlot(21)]);
}

#[test]
fn logical_apply_init_allocates_single_plan_id() {
    let mut vars = session();
    let mut ctx = ctx_of(&mut vars);
    let before = ctx.vars.alloc_new_plan_id();
    let ap = LogicalApply::init(&mut ctx, 0);
    let after = ctx.vars.alloc_new_plan_id();
    assert_eq!(i64::from(ap.join.base.plan.id()), before + 1);
    assert_eq!(after, before + 2);
}

#[test]
fn logical_apply_build_key_info_uses_apply_max_one_row_rule() {
    let mut vars = session();
    let mut ctx = ctx_of(&mut vars);
    let c1 = col_not_null(1);
    let c2 = col_not_null(2);

    // Outer child is guaranteed max_one_row (via LogicalMaxOneRow); inner child is NOT.
    let outer_base = logical_dual(&mut ctx, vec![Arc::clone(&c1)], 10.0);
    let mut b = new_plan_builder(&[]);
    let outer_mor = b.build_max_one_row(&mut ctx, outer_base);
    let inner_many = logical_dual(&mut ctx, vec![Arc::clone(&c2)], 50.0);

    for jt in [JoinType::InnerJoin, JoinType::LeftOuterJoin] {
        let ap_id = b.build_apply_with_join_type(&mut ctx, outer_mor, inner_many, jt, false);
        base::build_key_info(&mut ctx, outer_mor).expect("outer build_key_info");
        base::build_key_info(&mut ctx, inner_many).expect("inner build_key_info");
        base::build_key_info(&mut ctx, ap_id).expect("apply build_key_info");
        assert!(ctx.arena.get(outer_mor).max_one_row());
        assert!(!ctx.arena.get(inner_many).max_one_row());
        assert!(
            ctx.arena.get(ap_id).max_one_row(),
            "LogicalApply({jt:?}) must inherit child0 max_one_row (not child0 && child1)"
        );
    }
}

#[test]
fn logical_max_one_row_schema_cache_refreshes_and_protects_child() {
    let mut vars = session();
    let mut ctx = ctx_of(&mut vars);
    let c1 = col_not_null(1);
    let c2 = col_not_null(2);
    let child1 = logical_dual(&mut ctx, vec![Arc::clone(&c1)], 10.0);
    let child2 = logical_dual(&mut ctx, vec![Arc::clone(&c2)], 10.0);

    let b = new_plan_builder(&[]);
    let mor_id = b.build_max_one_row(&mut ctx, child1);

    // Prime cache on child1.
    assert_eq!(
        ctx.arena.get(mor_id).schema(&ctx.arena).columns[0].unique_id,
        1
    );

    // Mutating mor.schema_mut must NOT mutate child1's real schema.
    ctx.arena.schema_mut(mor_id).columns.clear();
    assert_eq!(ctx.arena.get(child1).schema(&ctx.arena).len(), 1);

    // Swapping child via children_mut invalidates the cache.
    ctx.arena.get_mut(mor_id).children_mut()[0] = child2;
    assert_eq!(
        ctx.arena.get(mor_id).schema(&ctx.arena).columns[0].unique_id,
        2
    );

    // Updating child2's keys then calling mor.build_key_info refreshes the cached schema.
    ctx.arena
        .schema_mut(child2)
        .keys
        .push(vec![Arc::clone(&c2)]);
    base::build_key_info(&mut ctx, mor_id).expect("mor build_key_info");
    assert_eq!(ctx.arena.get(mor_id).schema(&ctx.arena).keys.len(), 1);
    assert!(ctx.arena.get(mor_id).max_one_row());
}
