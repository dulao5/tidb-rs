//! go-file: pkg/planner/core/operator/logicalop/logical_union_all.go
//!
//! `LogicalUnionAll`: combines the row streams of two or more children (block D09.5).

use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::Error;
use tidb_expression::{Column, Expr, ExprRef, get_used_list};

use crate::arena::PlanId;
use crate::base::{self, LogicalPlan};
use crate::logicalop::logical_plans_misc::add_selection;
use crate::logicalop::{
    BaseLogicalPlan, LogicalProjection, LogicalSchemaProducer, LogicalTopN, new_base_logical_plan,
};
use crate::physicalop::PhysicalPlanRef;
use crate::planctx::PlanCtx;
use crate::property::{PhysicalProperty, StatsInfo};
use crate::util::ByItems;
use crate::util::logicaltrace;
use crate::util::optimizetrace::LogicalOptimizeOp;

/// `plancodec.TypeUnion`.
pub const TYPE_UNION: &str = "Union";

/// LogicalUnionAll represents LogicalUnionAll plan.
#[derive(Debug)]
pub struct LogicalUnionAll {
    /// Embedded `BaseLogicalPlan`.
    pub base: BaseLogicalPlan,
    /// Embedded `LogicalSchemaProducer`.
    pub sp: LogicalSchemaProducer,
}

impl LogicalUnionAll {
    /// Init initializes LogicalUnionAll.
    // go: LogicalUnionAll.Init L1 [M-SELF, M-CTX]
    pub fn init(ctx: &PlanCtx<'_>, offset: isize) -> LogicalUnionAll {
        LogicalUnionAll {
            base: new_base_logical_plan(ctx, TYPE_UNION, offset),
            sp: LogicalSchemaProducer::new(None),
        }
    }
}

impl LogicalPlan for LogicalUnionAll {
    crate::logical_plan_boilerplate!(UnionAll, producer);

    /// PredicatePushDown implements base.LogicalPlan.<1st> interface.
    // go: LogicalUnionAll.PredicatePushDown L1 [M-PLAN]
    fn predicate_push_down(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        _this: PlanId,
        predicates: Vec<ExprRef>,
        opt: &LogicalOptimizeOp,
    ) -> Result<(Vec<ExprRef>, PlanId), Error> {
        for i in 0..self.base.children.len() {
            let child = self.base.children[i];
            let new_exprs = predicates.clone();
            let (ret_cond, new_child) = base::predicate_push_down(ctx, child, new_exprs, opt)?;
            add_selection(self, ctx, new_child, ret_cond, i, opt);
        }
        Ok((Vec::new(), _this))
    }

    /// PruneColumns implements base.LogicalPlan.<2nd> interface.
    // go: LogicalUnionAll.PruneColumns L1 [M-PLAN, M-CTX]
    fn prune_columns(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        mut parent_used_cols: Vec<Arc<Column>>,
        opt: &LogicalOptimizeOp,
    ) -> Result<PlanId, Error> {
        let ectx = ctx.eval_ctx();
        let mut used = get_used_list(&*ectx, &parent_used_cols, self.schema(&ctx.arena));
        let mut has_been_used = false;
        for &u in &used {
            has_been_used = has_been_used || u;
            if has_been_used {
                break;
            }
        }
        if !has_been_used {
            parent_used_cols = self.schema(&ctx.arena).columns.to_vec();
            used.fill(true);
        }
        for i in 0..self.base.children.len() {
            let child = self.base.children[i];
            let pruned = base::prune_columns(ctx, child, parent_used_cols.clone(), opt)?;
            self.base.children[i] = pruned;
        }

        let mut pruned_columns = Vec::new();
        for i in (0..used.len()).rev() {
            if !used[i] {
                let col = self.schema_mut(&mut ctx.arena).columns.remove(i);
                pruned_columns.push(col);
            }
        }
        logicaltrace::append_column_prune_trace_step(self, ctx, &pruned_columns, opt);
        if has_been_used {
            // It's possible that the child operator adds extra columns to the schema.
            // Currently, (*LogicalAggregation).PruneColumns() might do this.
            // But we don't need such columns, so we add an extra Projection to prune this column when this happened.
            let self_len = self.schema(&ctx.arena).len();
            let qb_offset = self.base.plan.query_block_offset();
            for i in 0..self.base.children.len() {
                let child = self.base.children[i];
                let child_len = ctx.arena.get(child).schema(&ctx.arena).len();
                if self_len < child_len {
                    let schema = self.schema(&ctx.arena).clone_schema();
                    let exprs: Vec<ExprRef> = schema
                        .columns
                        .iter()
                        .map(|c| Expr::Column((**c).clone()).into_ref())
                        .collect();
                    let mut proj = LogicalProjection::init(exprs, ctx, qb_offset);
                    proj.sp.set_schema(Some(schema));
                    proj.set_children(vec![child]);
                    let proj_id = ctx.arena.alloc(Box::new(proj));
                    self.base.children[i] = proj_id;
                }
            }
        }
        Ok(this)
    }

    /// PushDownTopN implements the base.LogicalPlan.<5th> interface.
    // go: LogicalUnionAll.PushDownTopN L1 [M-PLAN]
    fn push_down_top_n(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        top_n: Option<PlanId>,
        opt: &LogicalOptimizeOp,
    ) -> Result<PlanId, Error> {
        let top_n_info = top_n.map(|id| {
            let tn = ctx
                .arena
                .downcast_ref::<LogicalTopN>(id)
                .expect("LogicalTopN");
            (
                tn.count.saturating_add(tn.offset),
                tn.prefer_limit_to_cop,
                tn.query_block_offset(),
                tn.by_items.clone(),
            )
        });
        for i in 0..self.base.children.len() {
            let child = self.base.children[i];
            let new_top_n =
                if let Some((count, prefer_limit_to_cop, qb_offset, ref by_items)) = top_n_info {
                    let copied_items: Vec<ByItems> = by_items
                        .iter()
                        .map(|by| ByItems {
                            expr: Arc::clone(&by.expr),
                            desc: by.desc,
                        })
                        .collect();
                    let mut tn = LogicalTopN::init(copied_items, 0, count, ctx, qb_offset);
                    tn.prefer_limit_to_cop = prefer_limit_to_cop;
                    let tn_id = ctx.arena.alloc(Box::new(tn));
                    if let Some(orig_id) = top_n {
                        append_new_top_n_trace_step(ctx, orig_id, self, opt);
                    }
                    Some(tn_id)
                } else {
                    None
                };
            self.base.children[i] = base::push_down_top_n(ctx, child, new_top_n, opt)?;
        }
        if let Some(top_n_id) = top_n {
            return Ok(LogicalTopN::attach_child_to(ctx, top_n_id, this, self, opt));
        }
        Ok(this)
    }

    /// DeriveStats implements base.LogicalPlan.<11th> interface.
    // go: LogicalUnionAll.DeriveStats L1 [M-PLAN]
    fn derive_stats(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        _this: PlanId,
        child_stats: &[Arc<StatsInfo>],
        _col_groups: &[Vec<Arc<Column>>],
    ) -> Result<Arc<StatsInfo>, Error> {
        if let Some(s) = self.base.plan.stats_info() {
            return Ok(Arc::clone(s));
        }
        let self_schema = self.schema(&ctx.arena);
        let mut row_count = 0.0;
        let mut col_ndvs: HashMap<i64, f64> = HashMap::with_capacity(self_schema.len());
        for child_profile in child_stats {
            row_count += child_profile.row_count;
            for col in &self_schema.columns {
                *col_ndvs.entry(col.unique_id).or_insert(0.0) += child_profile
                    .col_ndvs
                    .get(&col.unique_id)
                    .copied()
                    .unwrap_or(0.0);
            }
        }
        let stats = Arc::new(StatsInfo {
            row_count,
            col_ndvs,
            ..Default::default()
        });
        self.base.plan.set_stats(Some(Arc::clone(&stats)));
        Ok(stats)
    }

    /// ExhaustPhysicalPlans implements base.LogicalPlan.<14th> interface.
    // go: LogicalUnionAll.ExhaustPhysicalPlans L1 [M-PLAN, M-CTX]
    fn exhaust_physical_plans(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        _this: PlanId,
        prop: &PhysicalProperty,
    ) -> Result<(Vec<PhysicalPlanRef>, bool), Error> {
        crate::core::exhaust_physical_plans::exhaust_physical_plans4_logical_union_all(
            self, ctx, prop,
        )
    }

    /// ExtractFD implements base.LogicalPlan.<22nd> interface.
    // go: LogicalUnionAll.ExtractFD L1 [M-PLAN]
    fn extract_fd(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        _this: PlanId,
    ) -> Result<crate::funcdep::FDSet, Error> {
        // basically extract the children's fdSet.
        let children = self.base.children.clone();
        let mut child_fds = Vec::with_capacity(children.len());
        for child in children {
            let child_fd = base::extract_fd(ctx, child)?;
            child_fds.push(child_fd);
        }
        // check the output columns' not-null property.
        let mut res = crate::funcdep::FDSet::default();
        let mut not_null_cols = tidb_base::intset::new_fast_int_set(&[]);
        for col in &self.schema(&ctx.arena).columns {
            not_null_cols.insert(col.unique_id as isize);
        }
        for child_fd in &child_fds {
            not_null_cols.intersection_with(&child_fd.not_null_cols);
        }
        res.make_not_null(not_null_cols);
        // check the equivalency between children.
        let child_fd_refs: Vec<&crate::funcdep::FDSet> = child_fds.iter().collect();
        let equivs = crate::funcdep::find_common_equiv_classes(&child_fd_refs);
        for equiv in &equivs {
            res.add_equivalence_union(equiv);
        }
        self.base.set_fds(res.clone());
        Ok(res)
    }
}

// go: appendNewTopNTraceStep L1
fn append_new_top_n_trace_step(
    ctx: &PlanCtx<'_>,
    top_n_id: PlanId,
    union: &LogicalUnionAll,
    opt: &LogicalOptimizeOp,
) {
    let top_n = ctx
        .arena
        .downcast_ref::<LogicalTopN>(top_n_id)
        .expect("LogicalTopN");
    opt.append_step_to_current(top_n.id() as isize, top_n.tp(), String::new, || {
        format!(
            "{}_{} is added and pushed down across {}_{}",
            top_n.tp(),
            top_n.id(),
            union.tp(),
            union.id()
        )
    });
}
