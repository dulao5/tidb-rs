//! go-file: pkg/planner/core/rule_inject_extra_projection.go
//!
//! `InjectExtraProjection` of `postOptimize` (block D09.13): projections below Sort / TopN
//! (and the conversion of a NominalSort) so that the scalar functions of the ORDER BY items
//! are evaluated once, eagerly.
//!
//! Mapping (N1 §3.4): the plan is an `Arc` tree. Go rewrites the operators in place
//! (`plan.Children()[i] = ...`, `item.Expr = newArg`); here [`map_children`] and
//! [`make_mut_plan`] do the same while the statement owns the tree alone, and copy one node
//! when it is shared. The aggregation arm (`PhysicalHashAgg`, `PhysicalStreamAgg`,
//! `InjectProjBelowAgg`) is implemented here; `PhysicalUnionAll` awaits D09.5 (`blocked-by:D09.5`).

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::kv;
use tidb_expression::{Column, Expr, ExprRef, new_schema};

use crate::base::{PhysicalKind, PhysicalPlan};
use crate::core::optimizer::rewrite_table_plan;
use crate::core::physical_plans::{
    BasePhysicalAgg, NominalSort, PhysicalHashAgg, PhysicalProjection, PhysicalSort,
    PhysicalStreamAgg, PhysicalTableReader, PhysicalTopN,
};
use crate::core::resolve_indices::refine4_neighbour_proj;
use crate::physicalop::{PhysicalPlanRef, make_mut_plan, map_children};
use crate::planctx::PlanCtx;
use crate::util::ByItems;
use crate::util::coreusage::wrap_cast_for_agg_funcs;

/// InjectExtraProjection is used to extract the expressions of specific
/// operators into a physical Projection operator and inject the Projection below
/// the operators. Thus we can accelerate the expression evaluation by eager
/// evaluation.
/// This function will be called in two situations:
/// 1. In postOptimize.
/// 2. TiDB can be used as a coprocessor, when a plan tree been pushed down to
///    TiDB, we need to inject extra projections for the plan tree as well.
///
/// The failpoint `DisableProjectionPostOptimization` is not ported (no failpoints).
// go: InjectExtraProjection L1 [M-CTX]
pub fn inject_extra_projection(
    ctx: &PlanCtx<'_>,
    plan: PhysicalPlanRef,
) -> Result<PhysicalPlanRef, Error> {
    new_proj_injector().inject(ctx, plan)
}

/// projInjector.
#[derive(Clone, Copy, Debug, Default)]
pub struct ProjInjector;

/// NewProjInjector builds a projInjector.
// go: NewProjInjector L1
pub fn new_proj_injector() -> ProjInjector {
    ProjInjector
}

impl ProjInjector {
    /// `inject`. The union arm is not reachable: `PhysicalUnionAll` is not ported.
    // go: projInjector.inject L2 (the PhysicalUnionAll arm comes with that operator)
    pub fn inject(
        &self,
        ctx: &PlanCtx<'_>,
        mut plan: PhysicalPlanRef,
    ) -> Result<PhysicalPlanRef, Error> {
        let mut child_err: Option<Error> = None;
        map_children(&mut plan, |child| {
            if child_err.is_some() {
                return child;
            }
            match self.inject(ctx, child) {
                Ok(c) => c,
                Err(e) => {
                    child_err = Some(e);
                    Arc::new(crate::core::physical_plans::PhysicalTableDual::default())
                }
            }
        });
        if let Some(e) = child_err {
            return Err(e);
        }

        if plan.kind() == PhysicalKind::TableReader {
            let tr = plan
                .as_any()
                .downcast_ref::<PhysicalTableReader>()
                .expect("a PhysicalTableReader");
            if tr.store_type == kv::TiFlash {
                rewrite_table_plan(&mut plan, |table_plan| self.inject(ctx, table_plan))?;
            }
        }

        match plan.kind() {
            PhysicalKind::HashAgg | PhysicalKind::StreamAgg => inject_proj_below_agg(ctx, plan),
            PhysicalKind::Sort | PhysicalKind::TopN => Ok(inject_proj_below_sort(ctx, plan)),
            PhysicalKind::NominalSort => {
                let p = plan
                    .as_any()
                    .downcast_ref::<NominalSort>()
                    .expect("a NominalSort");
                let only_column = p.only_column;
                let by_items = p.by_items.clone();
                Ok(turn_nominal_sort_into_proj(
                    ctx,
                    plan,
                    only_column,
                    &by_items,
                ))
            }
            PhysicalKind::UnionAll => inject_proj_below_union(ctx, plan),
            _ => Ok(plan),
        }
    }
}

/// `injectProjBelowUnion` (`pkg/planner/core/rule_inject_extra_projection.go:83-112`).
// go: injectProjBelowUnion L1 [M-PLAN, M-CTX]
pub fn inject_proj_below_union(
    ctx: &PlanCtx<'_>,
    mut plan: PhysicalPlanRef,
) -> Result<PhysicalPlanRef, Error> {
    let (is_mpp, mut union_schema, children) = {
        let un = plan
            .as_any()
            .downcast_ref::<crate::core::physical_plans::PhysicalUnionAll>()
            .expect("a PhysicalUnionAll");
        if !un.mpp {
            return Ok(plan);
        }
        (un.mpp, un.schema().clone_schema(), un.children().to_vec())
    };
    let _ = is_mpp;
    let mut new_children = children;
    let mut changed = false;
    let mut schema_changed = false;
    let mut injected_indices = Vec::new();
    let eval_ctx = ctx.eval_ctx();
    for (ch_idx, ch) in new_children.iter_mut().enumerate() {
        let mut exprs = Vec::with_capacity(ch.schema().columns.len());
        let mut need_change = false;
        for i in 0..union_schema.columns.len() {
            let dst_type = &union_schema.columns[i].ret_type;
            let mut src_col = (*ch.schema().columns[i]).clone();
            src_col.index = i as isize;
            let src_type = &src_col.ret_type;
            if !src_type.equal(dst_type)
                || (tidb_base::mysql::has_not_null_flag(dst_type.get_flag())
                    != tidb_base::mysql::has_not_null_flag(src_type.get_flag()))
            {
                let src_expr = tidb_expression::Expr::Column(src_col).into_ref();
                let cast_expr = tidb_expression::builtin_cast::build_cast_function4_union(
                    ctx.expr_ctx.as_ref(),
                    src_expr,
                    (**dst_type).clone(),
                )?;
                // Go aliasing (M-FT): reflect in-place `dstType` mutation back onto `un.schema`.
                let new_tp = cast_expr.get_type(&*eval_ctx).into_owned();
                if new_tp != *union_schema.columns[i].ret_type {
                    Arc::make_mut(&mut union_schema.columns[i]).ret_type = Arc::new(new_tp);
                    schema_changed = true;
                }
                exprs.push(cast_expr);
                need_change = true;
            } else {
                exprs.push(tidb_expression::Expr::Column(src_col).into_ref());
            }
        }
        if need_change {
            let mut proj = PhysicalProjection {
                exprs,
                ..Default::default()
            }
            .init(ctx, ch.stats_info().cloned(), 0, Vec::new());
            proj.set_schema(union_schema.clone_schema());
            proj.set_children(vec![Arc::clone(ch)]);
            *ch = Arc::new(proj);
            injected_indices.push(ch_idx);
            changed = true;
        }
    }
    if schema_changed {
        // Go aliasing (M-FT): `proj.SetSchema(un.schema.Clone())` shallow-copies `RetType`
        // pointers, so a mutation triggered by a later child updates earlier injected
        // projections too.
        for ch_idx in injected_indices {
            make_mut_plan(&mut new_children[ch_idx]).set_schema(union_schema.clone_schema());
        }
    }
    if changed || schema_changed {
        let m = make_mut_plan(&mut plan);
        if schema_changed {
            m.set_schema(union_schema);
        }
        if changed {
            m.set_children(new_children);
        }
    }
    Ok(plan)
}

/// The embedded `BasePhysicalAgg` of a `PhysicalHashAgg` / `PhysicalStreamAgg`, for writing.
// glue: Go's aggFuncs / groupByItems arguments of InjectProjBelowAgg (p.AggFuncs, p.GroupByItems)
fn agg_mut(p: &mut dyn PhysicalPlan) -> &mut BasePhysicalAgg {
    match p.kind() {
        PhysicalKind::HashAgg => p
            .as_any_mut()
            .downcast_mut::<PhysicalHashAgg>()
            .expect("a PhysicalHashAgg")
            .get_pointer_mut(),
        PhysicalKind::StreamAgg => p
            .as_any_mut()
            .downcast_mut::<PhysicalStreamAgg>()
            .expect("a PhysicalStreamAgg")
            .get_pointer_mut(),
        k => panic!("{k:?} is not a physical aggregation"),
    }
}

/// InjectProjBelowAgg injects a ProjOperator below AggOperator. So that All
/// scalar functions in aggregation may speed up by vectorized evaluation in
/// the `proj`. If all the args of `aggFuncs`, and all the item of `groupByItems`
/// are columns or constants, we do not need to build the `proj`.
///
/// `aggFuncs` and `groupByItems` are `aggPlan`'s own fields (Go's only callers pass them),
/// read and rewritten through `aggPlan`.
// go: InjectProjBelowAgg L2 (aggFuncs and groupByItems are aggPlan's own fields, matching InjectProjBelowSort)
pub fn inject_proj_below_agg(
    ctx: &PlanCtx<'_>,
    mut agg_plan: PhysicalPlanRef,
) -> Result<PhysicalPlanRef, Error> {
    let mut has_scalar_func = false;
    {
        let base = agg_mut(make_mut_plan(&mut agg_plan));
        wrap_cast_for_agg_funcs(&*ctx.expr_ctx, &mut base.agg_funcs)?;
        let mut i = 0;
        while !has_scalar_func && i < base.agg_funcs.len() {
            for arg in &base.agg_funcs[i].args {
                let is_scalar_func = matches!(&**arg, Expr::ScalarFunction(_));
                has_scalar_func = has_scalar_func || is_scalar_func;
            }
            for by_item in &base.agg_funcs[i].order_by_items {
                let is_scalar_func = matches!(&*by_item.expr, Expr::ScalarFunction(_));
                has_scalar_func = has_scalar_func || is_scalar_func;
            }
            i += 1;
        }
        let mut i = 0;
        while !has_scalar_func && i < base.group_by_items.len() {
            let is_scalar_func = matches!(&*base.group_by_items[i], Expr::ScalarFunction(_));
            has_scalar_func = has_scalar_func || is_scalar_func;
            i += 1;
        }
    }
    if !has_scalar_func {
        return Ok(agg_plan);
    }

    let child = Arc::clone(&agg_plan.children()[0]);
    let prop = child_prop(&*agg_plan);
    let qb_offset = agg_plan.query_block_offset();
    let ectx = ctx.eval_ctx();

    let (proj_schema_cols, proj_exprs) = {
        let base = agg_mut(make_mut_plan(&mut agg_plan));
        let mut proj_schema_cols: Vec<Arc<Column>> =
            Vec::with_capacity(base.agg_funcs.len() + base.group_by_items.len());
        let mut proj_exprs: Vec<ExprRef> = Vec::with_capacity(proj_schema_cols.capacity());
        let mut cursor: isize = 0;

        for f in &mut base.agg_funcs {
            for arg in &mut f.args {
                if matches!(&**arg, Expr::Constant(_)) {
                    continue;
                }
                let orig = Arc::clone(arg);
                proj_exprs.push(Arc::clone(&orig));
                let new_arg = Column {
                    unique_id: ctx.vars.alloc_plan_column_id(),
                    ret_type: Arc::new(orig.get_type(&*ectx).into_owned()),
                    index: cursor,
                    ..Default::default()
                };
                proj_schema_cols.push(Arc::new(new_arg.clone()));
                *arg = Arc::new(Expr::Column(new_arg));
                cursor += 1;
            }
            for by_item in &mut f.order_by_items {
                let bi = Arc::clone(&by_item.expr);
                if matches!(&*bi, Expr::Constant(_)) {
                    continue;
                }
                if let Some(idx) = proj_exprs.iter().position(|a| a.equal(&*ectx, &bi)) {
                    by_item.expr = Arc::new(Expr::Column((*proj_schema_cols[idx]).clone()));
                } else {
                    proj_exprs.push(Arc::clone(&bi));
                    let new_arg = Column {
                        unique_id: ctx.vars.alloc_plan_column_id(),
                        ret_type: Arc::new(bi.get_type(&*ectx).into_owned()),
                        index: cursor,
                        ..Default::default()
                    };
                    proj_schema_cols.push(Arc::new(new_arg.clone()));
                    by_item.expr = Arc::new(Expr::Column(new_arg));
                    cursor += 1;
                }
            }
        }

        for item in &mut base.group_by_items {
            let it = Arc::clone(item);
            if matches!(&*it, Expr::Constant(_)) {
                continue;
            }
            if let Some(idx) = proj_exprs.iter().position(|a| a.equal(&*ectx, &it)) {
                *item = Arc::new(Expr::Column((*proj_schema_cols[idx]).clone()));
            } else {
                proj_exprs.push(Arc::clone(&it));
                let new_arg = Column {
                    unique_id: ctx.vars.alloc_plan_column_id(),
                    ret_type: Arc::new(it.get_type(&*ectx).into_owned()),
                    index: cursor,
                    ..Default::default()
                };
                proj_schema_cols.push(Arc::new(new_arg.clone()));
                *item = Arc::new(Expr::Column(new_arg));
                cursor += 1;
            }
        }
        (proj_schema_cols, proj_exprs)
    };

    let mut proj = PhysicalProjection {
        exprs: proj_exprs,
        ..Default::default()
    }
    .init(
        ctx,
        Some(
            child
                .stats_info()
                .expect("the child's stats")
                .scale_by_expect_cnt(prop.expected_cnt),
        ),
        qb_offset,
        vec![Some(Arc::new(prop))],
    );
    proj.set_schema(new_schema(proj_schema_cols));
    proj.set_children(vec![child]);

    make_mut_plan(&mut agg_plan).set_children(vec![Arc::new(proj)]);
    Ok(agg_plan)
}

/// The ORDER BY items of a Sort / TopN, for writing (Go passes `p.ByItems` next to `p`).
// glue: the orderByItems argument of InjectProjBelowSort (p.ByItems of PhysicalSort / PhysicalTopN)
fn sort_by_items_mut(p: &mut dyn PhysicalPlan) -> &mut Vec<ByItems> {
    match p.kind() {
        PhysicalKind::Sort => {
            &mut p
                .as_any_mut()
                .downcast_mut::<PhysicalSort>()
                .expect("a PhysicalSort")
                .by_items
        }
        PhysicalKind::TopN => {
            &mut p
                .as_any_mut()
                .downcast_mut::<PhysicalTopN>()
                .expect("a PhysicalTopN")
                .by_items
        }
        k => panic!("{k:?} has no ORDER BY items"),
    }
}

/// The ORDER BY items of a Sort / TopN.
// glue: the orderByItems argument of InjectProjBelowSort (p.ByItems of PhysicalSort / PhysicalTopN)
fn sort_by_items(p: &dyn PhysicalPlan) -> &[ByItems] {
    match p.kind() {
        PhysicalKind::Sort => {
            &p.as_any()
                .downcast_ref::<PhysicalSort>()
                .expect("a PhysicalSort")
                .by_items
        }
        PhysicalKind::TopN => {
            &p.as_any()
                .downcast_ref::<PhysicalTopN>()
                .expect("a PhysicalTopN")
                .by_items
        }
        k => panic!("{k:?} has no ORDER BY items"),
    }
}

/// The child columns of a bottom projection: a copy of each column of the child's schema
/// with its index in that schema (the loop shared by `InjectProjBelowSort` and
/// `TurnNominalSortIntoProj`).
// go-part: InjectProjBelowSort (the bottom projection's child columns, also TurnNominalSortIntoProj) L1
fn bottom_proj_child_columns(child_plan: &dyn PhysicalPlan) -> (Vec<Arc<Column>>, Vec<ExprRef>) {
    let child_schema = child_plan.schema();
    let mut bottom_proj_schema_cols = Vec::with_capacity(child_schema.columns.len());
    let mut bottom_proj_exprs = Vec::with_capacity(child_schema.columns.len());
    for col in &child_schema.columns {
        let mut new_col = Column::clone(col);
        new_col.index = child_schema.column_index(&new_col);
        bottom_proj_exprs.push(Arc::new(Expr::Column(new_col.clone())));
        bottom_proj_schema_cols.push(Arc::new(new_col));
    }
    (bottom_proj_schema_cols, bottom_proj_exprs)
}

/// Go puts the same `*Column` into the bottom projection's expressions and its schema for
/// the child's columns, so `refine4NeighbourProj`'s writes to the expressions' indices show in
/// the schema too. Here they are two copies: the schema's first `n` columns take the
/// expressions' indices again.
// glue: Go's shared *Column between a bottom projection's expressions and schema (M-EXPR)
fn sync_aliased_schema_columns(bottom_proj: &mut PhysicalProjection, n: usize) {
    let mut schema = bottom_proj.schema().clone();
    for (i, e) in bottom_proj.exprs.iter().take(n).enumerate() {
        if let Expr::Column(c) = &**e
            && schema.columns[i].index != c.index
        {
            Arc::make_mut(&mut schema.columns[i]).index = c.index;
        }
    }
    bottom_proj.set_schema(schema);
}

/// A projection that outputs the columns of `schema` by position (`col.Index = i`).
// go-part: InjectProjBelowSort (the top projection's expressions, also TurnNominalSortIntoProj) L1
fn top_proj_exprs(schema: &tidb_expression::Schema) -> Vec<ExprRef> {
    let mut top_proj_exprs = Vec::with_capacity(schema.columns.len());
    for (i, c) in schema.columns.iter().enumerate() {
        let mut col = Column::clone(c);
        col.index = i as isize;
        top_proj_exprs.push(Arc::new(Expr::Column(col)));
    }
    top_proj_exprs
}

/// The child's required property (`p.GetChildReqProps(0).CloneEssentialFields()`): Go
/// dereferences it, so a plan without one is a bug (a panic, as in Go).
// go-part: InjectProjBelowSort (childProp, also TurnNominalSortIntoProj) L1
fn child_prop(p: &dyn PhysicalPlan) -> crate::property::PhysicalProperty {
    p.get_child_req_props(0)
        .expect("the child's required property")
        .clone_essential_fields()
}

/// InjectProjBelowSort extracts the ScalarFunctions of `orderByItems` into a
/// PhysicalProjection and injects it below PhysicalTopN/PhysicalSort. The schema
/// of PhysicalSort and PhysicalTopN are the same as the schema of their
/// children. When a projection is injected as the child of PhysicalSort and
/// PhysicalTopN, some extra columns will be added into the schema of the
/// Projection, thus we need to add another Projection upon them to prune the
/// redundant columns.
///
/// `orderByItems` is `p.ByItems` (Go's only callers pass it), read and rewritten through `p`.
// go: InjectProjBelowSort L2 (orderByItems is p's own ByItems, see the doc)
pub fn inject_proj_below_sort(ctx: &PlanCtx<'_>, mut p: PhysicalPlanRef) -> PhysicalPlanRef {
    let mut order_by_items = sort_by_items(&*p).to_vec();
    let num_order_by_items = order_by_items.len();
    let mut has_scalar_func = false;
    let mut i = 0;
    while !has_scalar_func && i < num_order_by_items {
        let is_scalar_func = matches!(&*order_by_items[i].expr, Expr::ScalarFunction(_));
        has_scalar_func = has_scalar_func || is_scalar_func;
        i += 1;
    }
    if !has_scalar_func {
        return p;
    }

    let mut top_proj = PhysicalProjection {
        exprs: top_proj_exprs(p.schema()),
        ..Default::default()
    }
    .init(
        ctx,
        p.stats_info().cloned(),
        p.query_block_offset(),
        vec![None],
    );
    top_proj.set_schema(p.schema().clone());

    let child_plan = Arc::clone(&p.children()[0]);
    let (mut bottom_proj_schema_cols, mut bottom_proj_exprs) =
        bottom_proj_child_columns(&*child_plan);

    let ectx = ctx.eval_ctx();
    for item in order_by_items.iter_mut() {
        let item_expr = Arc::clone(&item.expr);
        if !matches!(&*item_expr, Expr::ScalarFunction(_)) {
            continue;
        }
        let new_arg = Column {
            unique_id: ctx.vars.alloc_plan_column_id(),
            ret_type: Arc::new(item_expr.get_type(&*ectx).into_owned()),
            index: bottom_proj_schema_cols.len() as isize,
            ..Default::default()
        };
        bottom_proj_exprs.push(item_expr);
        item.expr = Arc::new(Expr::Column(new_arg.clone()));
        bottom_proj_schema_cols.push(Arc::new(new_arg));
    }

    let child_prop = child_prop(&*p);
    let mut bottom_proj = PhysicalProjection {
        exprs: bottom_proj_exprs,
        ..Default::default()
    }
    .init(
        ctx,
        Some(
            child_plan
                .stats_info()
                .expect("the child's stats")
                .scale_by_expect_cnt(child_prop.expected_cnt),
        ),
        p.query_block_offset(),
        vec![Some(Arc::new(child_prop))],
    );
    bottom_proj.set_schema(new_schema(bottom_proj_schema_cols));
    bottom_proj.set_children(vec![Arc::clone(&child_plan)]);

    if let Some(orig_child_proj) = child_plan.as_any().downcast_ref::<PhysicalProjection>() {
        refine4_neighbour_proj(&mut bottom_proj, orig_child_proj);
        sync_aliased_schema_columns(&mut bottom_proj, child_plan.schema().len());
    }
    refine4_neighbour_proj(&mut top_proj, &bottom_proj);

    {
        let node = make_mut_plan(&mut p);
        *sort_by_items_mut(node) = order_by_items;
        node.set_children(vec![Arc::new(bottom_proj)]);
    }
    top_proj.set_children(vec![p]);
    Arc::new(top_proj)
}

/// TurnNominalSortIntoProj will turn nominal sort into two projections. This is to check if the scalar functions will
/// overflow.
// go: TurnNominalSortIntoProj L1 [M-CTX]
pub fn turn_nominal_sort_into_proj(
    ctx: &PlanCtx<'_>,
    p: PhysicalPlanRef,
    only_column: bool,
    order_by_items: &[ByItems],
) -> PhysicalPlanRef {
    if only_column {
        return Arc::clone(&p.children()[0]);
    }

    let child_plan = Arc::clone(&p.children()[0]);
    let (mut bottom_proj_schema_cols, mut bottom_proj_exprs) =
        bottom_proj_child_columns(&*child_plan);

    let ectx = ctx.eval_ctx();
    for item in order_by_items {
        let item_expr = Arc::clone(&item.expr);
        if !matches!(&*item_expr, Expr::ScalarFunction(_)) {
            continue;
        }
        let new_arg = Column {
            unique_id: ctx.vars.alloc_plan_column_id(),
            ret_type: Arc::new(item_expr.get_type(&*ectx).into_owned()),
            index: bottom_proj_schema_cols.len() as isize,
            ..Default::default()
        };
        bottom_proj_exprs.push(item_expr);
        bottom_proj_schema_cols.push(Arc::new(new_arg));
    }

    let child_prop = child_prop(&*p);
    let child_stats = child_plan
        .stats_info()
        .expect("the child's stats")
        .scale_by_expect_cnt(child_prop.expected_cnt);
    let child_prop = Arc::new(child_prop);
    let mut bottom_proj = PhysicalProjection {
        exprs: bottom_proj_exprs,
        ..Default::default()
    }
    .init(
        ctx,
        Some(Arc::clone(&child_stats)),
        p.query_block_offset(),
        vec![Some(Arc::clone(&child_prop))],
    );
    bottom_proj.set_schema(new_schema(bottom_proj_schema_cols));
    bottom_proj.set_children(vec![Arc::clone(&child_plan)]);

    let mut top_proj = PhysicalProjection {
        exprs: top_proj_exprs(child_plan.schema()),
        ..Default::default()
    }
    .init(
        ctx,
        Some(child_stats),
        p.query_block_offset(),
        vec![Some(child_prop)],
    );
    top_proj.set_schema(child_plan.schema().clone());

    if let Some(orig_child_proj) = child_plan.as_any().downcast_ref::<PhysicalProjection>() {
        refine4_neighbour_proj(&mut bottom_proj, orig_child_proj);
        sync_aliased_schema_columns(&mut bottom_proj, child_plan.schema().len());
    }
    refine4_neighbour_proj(&mut top_proj, &bottom_proj);
    top_proj.set_children(vec![Arc::new(bottom_proj)]);

    Arc::new(top_proj)
}
