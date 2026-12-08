//! go-file: pkg/planner/core/operator/logicalop/logical_cte.go
//!
//! `LogicalCTE` and `CTEClass` (block D09.5, non-recursive CTEs first; recursive CTE
//! branches remain `blocked-by:D09.5`).

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::Mutex;
use tidb_base::Error;
use tidb_expression::constant::new_one;
use tidb_expression::util::extract_cor_columns;
use tidb_expression::{
    Column, CorrelatedColumn, Expr, ExprRef, compose_cnf_condition, compose_dnf_condition,
};
use tidb_parser::model::CIStr;
use tidb_sessionctx::planbase::PlanCounterTp;

use crate::arena::{PlanArena, PlanId};
use crate::base::{LogicalPlan, ReplaceMap};
use crate::core::rule::logical_rules::FlagPredicatePushDown;
use crate::core::rule_util::resolve_expr_and_replace;
use crate::core::task_base::Task;
use crate::logicalop::base_logical_plan::TaskMap;
use crate::logicalop::{
    BaseLogicalPlan, LogicalSchemaProducer, LogicalSelection, LogicalTopN, new_base_logical_plan,
};
use crate::physicalop::PhysicalPlanRef;
use crate::planctx::PlanCtx;
use crate::property::{PhysicalProperty, StatsInfo};
use crate::util::coreusage::extract_correlated_cols4_logical_plan;
use crate::util::optimizetrace::{LogicalOptimizeOp, PhysicalOptimizeOp};

/// `plancodec.TypeCTE`.
pub const TYPE_CTE: &str = "CTEFullScan";

/// `plancodec.TypeCTEDefinition`.
pub const TYPE_CTE_DEFINITION: &str = "CTE";

/// Shared mutable handle to a [`CTEClass`] across CTE consumers and physical plans.
pub type CTEClassRef = Arc<Mutex<CTEClass>>;

/// Shared mutable handle to the seed-part [`StatsInfo`] (Go: `*property.StatsInfo` shared
/// between `LogicalCTE` and `LogicalCTETable`).
pub type SeedStatRef = Arc<Mutex<Option<Arc<StatsInfo>>>>;

/// `CTEClass` holds the information and plan for a CTE. Most of the fields in this struct are the
/// same as `CteInfo`. `CteInfo` is used when building the plan, and `CTEClass` is used also for
/// building the executor.
#[derive(Debug)]
pub struct CTEClass {
    /// The union between seed part and recursive part is DISTINCT or ALL.
    pub is_distinct: bool,
    /// `SeedPartLogicalPlan`: logical plan for the seed part of this CTE.
    pub seed_part_logical_plan: PlanId,
    /// `RecursivePartLogicalPlan`: `None` if this CTE is not a recursive CTE.
    pub recursive_part_logical_plan: Option<PlanId>,
    /// `SeedPartPhysicalPlan`: physical plan for the seed part of this CTE.
    pub seed_part_physical_plan: Option<PhysicalPlanRef>,
    /// `RecursivePartPhysicalPlan`: physical plan for the recursive part of this CTE.
    pub recursive_part_physical_plan: Option<PhysicalPlanRef>,
    /// `IDForStorage`: storage ID for this CTE.
    pub id_for_storage: isize,
    /// `OptFlag`: optimization flag for the whole CTE.
    pub opt_flag: u64,
    /// `HasLimit`: whether the CTE has a top-level LIMIT.
    pub has_limit: bool,
    /// `LimitBeg`: offset for LIMIT.
    pub limit_beg: u64,
    /// `LimitEnd`: offset + count for LIMIT.
    pub limit_end: u64,
    /// `IsInApply`: whether this CTE is on the inner side of an Apply and correlated.
    pub is_in_apply: bool,
    /// `PushDownPredicates`: predicates pushed down from different references.
    pub push_down_predicates: Vec<ExprRef>,
    /// `ColumnMap`: maps consumer column hash code -> seed schema column.
    pub column_map: ReplaceMap,
    /// `IsOuterMostCTE`: whether this CTE is referenced only by the main query.
    pub is_outer_most_cte: bool,
}

impl CTEClass {
    /// `MemoryUsage` returns the memory usage of `CTEClass`.
    // go: CTEClass.MemoryUsage L1
    pub fn memory_usage(&self) -> i64 {
        let mut sum = std::mem::size_of::<Self>() as i64;
        if let Some(p) = &self.seed_part_physical_plan {
            sum += p.memory_usage();
        }
        if let Some(p) = &self.recursive_part_physical_plan {
            sum += p.memory_usage();
        }
        for expr in &self.push_down_predicates {
            sum += expr.memory_usage();
        }
        for (key, val) in &self.column_map {
            sum += 16 + key.len() as i64 + 8 + val.memory_usage();
        }
        sum
    }
}

/// `LogicalCTE` is for CTE.
pub struct LogicalCTE {
    /// Embedded `BaseLogicalPlan`.
    pub base: BaseLogicalPlan,
    /// Embedded `LogicalSchemaProducer`.
    pub sp: LogicalSchemaProducer,
    /// Shared `CTEClass`.
    pub cte: CTEClassRef,
    /// `CteAsName`: alias name if given, else CTE name.
    pub cte_as_name: CIStr,
    /// `CteName`: CTE name.
    pub cte_name: CIStr,
    /// Shared seed stats pointer (for `LogicalCTETable`).
    pub seed_stat: SeedStatRef,
    /// `OnlyUsedAsStorage`: used by MPP `LogicalSequence`.
    pub only_used_as_storage: bool,
}

impl LogicalCTE {
    /// `Init` only assigns type and context.
    // go: LogicalCTE.Init L1
    pub fn init(
        ctx: &mut PlanCtx<'_>,
        offset: isize,
        cte: CTEClassRef,
        cte_as_name: CIStr,
        cte_name: CIStr,
        seed_stat: SeedStatRef,
    ) -> Self {
        Self {
            base: new_base_logical_plan(ctx, TYPE_CTE, offset),
            sp: LogicalSchemaProducer::default(),
            cte,
            cte_as_name,
            cte_name,
            seed_stat,
            only_used_as_storage: false,
        }
    }
}

impl LogicalPlan for LogicalCTE {
    crate::logical_plan_boilerplate!(CTE, producer);

    /// `PredicatePushDown` implements `base.LogicalPlan.<1st>` interface.
    // go: LogicalCTE.PredicatePushDown L1
    fn predicate_push_down(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        predicates: Vec<ExprRef>,
        _opt: &LogicalOptimizeOp,
    ) -> Result<(Vec<ExprRef>, PlanId), Error> {
        let mut cte = self.cte.lock();
        if cte.recursive_part_logical_plan.is_some() {
            // Doesn't support recursive CTE yet.
            return Ok((predicates, this));
        }
        if !cte.is_outer_most_cte {
            return Ok((predicates, this));
        }
        let mut pushed_predicates = predicates.clone();
        // The filter might change the correlated status of the cte.
        // We forbid the push down that makes the change for now.
        if !cte.is_in_apply {
            pushed_predicates.retain(|pred| extract_cor_columns(pred).is_empty());
        }
        if pushed_predicates.is_empty() {
            cte.push_down_predicates
                .push(Expr::Constant(new_one()).into_ref());
            return Ok((predicates, this));
        }
        let mut new_pred = Vec::with_capacity(pushed_predicates.len());
        for pred in pushed_predicates {
            let mut cloned = Arc::new((*pred).clone());
            resolve_expr_and_replace(&mut cloned, &cte.column_map);
            new_pred.push(cloned);
        }
        if let Some(composed) = compose_cnf_condition(&*ctx.expr_ctx, &new_pred) {
            cte.push_down_predicates.push(composed);
        }
        Ok((predicates, this))
    }

    /// `PruneColumns` implements `base.LogicalPlan.<2nd>` interface.
    /// `LogicalCTE` just does an empty function call. Its logical optimize is an individual phase.
    // go: LogicalCTE.PruneColumns L1
    fn prune_columns(
        &mut self,
        _ctx: &mut PlanCtx<'_>,
        this: PlanId,
        _parent_used_cols: Vec<Arc<Column>>,
        _opt: &LogicalOptimizeOp,
    ) -> Result<PlanId, Error> {
        Ok(this)
    }

    /// `FindBestTask` implements `base.LogicalPlan.<3rd>` interface.
    // go: LogicalCTE.FindBestTask L1
    fn find_best_task(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        memo: &mut TaskMap,
        prop: &PhysicalProperty,
        plan_counter: &mut PlanCounterTp,
        opt: &PhysicalOptimizeOp,
    ) -> Result<(Task, i64), Error> {
        crate::core::find_best_task::find_best_task4_logical_cte(
            self,
            ctx,
            this,
            memo,
            prop,
            plan_counter,
            opt,
        )
    }

    /// `PushDownTopN` implements `base.LogicalPlan.<5th>` interface.
    // go: LogicalCTE.PushDownTopN L1
    fn push_down_top_n(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        top_n: Option<PlanId>,
        opt: &LogicalOptimizeOp,
    ) -> Result<PlanId, Error> {
        if let Some(top_n_id) = top_n {
            return Ok(LogicalTopN::attach_child_to(ctx, top_n_id, this, self, opt));
        }
        Ok(this)
    }

    /// `DeriveStats` implements `base.LogicalPlan.<11th>` interface.
    // go: LogicalCTE.DeriveStats L2 (recursive CTE part is blocked-by:D09.5)
    fn derive_stats(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        _this: PlanId,
        _child_stats: &[Arc<StatsInfo>],
        _col_groups: &[Vec<Arc<Column>>],
    ) -> Result<Arc<StatsInfo>, Error> {
        if let Some(stats) = self.base.plan.stats_info() {
            return Ok(Arc::clone(stats));
        }

        // Check whether we need to optimize the seed part; release the CTEClass mutex before
        // recursing into `do_optimize` so nested CTEs cannot deadlock.
        let need_seed_opt = {
            let mut cte = self.cte.lock();
            if cte.seed_part_physical_plan.is_none() {
                if !cte.push_down_predicates.is_empty() {
                    let seed_lp = cte.seed_part_logical_plan;
                    let seed_offset = ctx.arena.get(seed_lp).query_block_offset();
                    if let Some(new_cond) =
                        compose_dnf_condition(&*ctx.expr_ctx, &cte.push_down_predicates)
                    {
                        let mut new_sel = LogicalSelection::init(vec![new_cond], ctx, seed_offset);
                        new_sel.set_children(vec![seed_lp]);
                        let sel_id = ctx.arena.alloc(Box::new(new_sel));
                        cte.seed_part_logical_plan = sel_id;
                        cte.opt_flag |= FlagPredicatePushDown;
                    }
                }
                Some((cte.opt_flag, cte.seed_part_logical_plan))
            } else {
                None
            }
        };

        if let Some((opt_flag, seed_lp)) = need_seed_opt {
            let (new_seed_lp, seed_pp, _) =
                crate::core::optimizer::do_optimize(ctx, opt_flag, seed_lp)?;
            let mut cte = self.cte.lock();
            cte.seed_part_logical_plan = new_seed_lp;
            cte.seed_part_physical_plan = Some(seed_pp);
        }

        let (seed_lp, seed_pp, recur_lp, recur_pp_present, opt_flag, is_distinct) = {
            let cte = self.cte.lock();
            (
                cte.seed_part_logical_plan,
                cte.seed_part_physical_plan
                    .as_ref()
                    .map(Arc::clone)
                    .expect("seed_part_physical_plan set above"),
                cte.recursive_part_logical_plan,
                cte.recursive_part_physical_plan.is_some(),
                cte.opt_flag,
                cte.is_distinct,
            )
        };

        if self.only_used_as_storage {
            self.set_children(vec![seed_lp]);
        }

        let res_stat = seed_pp
            .stats_info()
            .cloned()
            .unwrap_or_else(|| Arc::new(StatsInfo::default()));
        // Changing the shared stats so that SeedStat in LogicalCTETable can get the new stat.
        *self.seed_stat.lock() = Some(Arc::clone(&res_stat));

        let self_schema = self.schema(&ctx.arena).clone_schema();
        let seed_schema = ctx.arena.get(seed_lp).schema(&ctx.arena);
        let mut col_ndvs = HashMap::with_capacity(self_schema.len());
        for (i, col) in self_schema.columns.iter().enumerate() {
            if let Some(seed_col) = seed_schema.columns.get(i) {
                let seed_ndv = res_stat
                    .col_ndvs
                    .get(&seed_col.unique_id)
                    .copied()
                    .unwrap_or(0.0);
                *col_ndvs.entry(col.unique_id).or_insert(0.0) += seed_ndv;
            }
        }
        let mut stats = StatsInfo {
            row_count: res_stat.row_count,
            col_ndvs,
            ..StatsInfo::default()
        };

        if let Some(mut recur_plan_id) = recur_lp {
            if !recur_pp_present {
                // Disable parallel apply inside a recursive CTE body (matching Go logical_cte.go:220-227).
                let saved_parallel_apply = ctx.vars.enable_parallel_apply;
                ctx.vars.enable_parallel_apply = false;
                let opt_res = crate::core::optimizer::do_optimize(ctx, opt_flag, recur_plan_id);
                ctx.vars.enable_parallel_apply = saved_parallel_apply;
                let (new_recur_lp, recur_pp, _) = opt_res?;
                recur_plan_id = new_recur_lp;
                let mut cte = self.cte.lock();
                cte.recursive_part_logical_plan = Some(new_recur_lp);
                cte.recursive_part_physical_plan = Some(recur_pp);
            } else {
                recur_plan_id = self
                    .cte
                    .lock()
                    .recursive_part_logical_plan
                    .expect("checked Some above");
            }
            let recur_node = ctx.arena.get(recur_plan_id);
            let recur_stat = recur_node
                .base()
                .plan
                .stats_info()
                .cloned()
                .unwrap_or_else(|| Arc::new(StatsInfo::default()));
            let recur_schema = recur_node.schema(&ctx.arena);
            for (i, col) in self_schema.columns.iter().enumerate() {
                if let Some(recur_col) = recur_schema.columns.get(i) {
                    let recur_ndv = recur_stat
                        .col_ndvs
                        .get(&recur_col.unique_id)
                        .copied()
                        .unwrap_or(0.0);
                    *stats.col_ndvs.entry(col.unique_id).or_insert(0.0) += recur_ndv;
                }
            }
            if is_distinct {
                let (ndv, _) = crate::cardinality::ndv::estimate_cols_ndv_with_matched_len(
                    &self_schema.columns,
                    &self_schema,
                    &stats,
                );
                stats.row_count = ndv;
            } else {
                stats.row_count += recur_stat.row_count;
            }
        }

        let stats = Arc::new(stats);
        self.base.plan.set_stats(Some(Arc::clone(&stats)));
        Ok(stats)
    }

    /// `ExhaustPhysicalPlans` implements `base.LogicalPlan.<14th>` interface.
    // go: LogicalCTE.ExhaustPhysicalPlans L2 (only reachable via MPP LogicalSequence, rejected at try_to_build_sequence)
    fn exhaust_physical_plans(
        &mut self,
        _ctx: &mut PlanCtx<'_>,
        _this: PlanId,
        _prop: &PhysicalProperty,
    ) -> Result<(Vec<PhysicalPlanRef>, bool), Error> {
        unreachable!("LogicalSequence is rejected at try_to_build_sequence")
    }

    /// `ExtractCorrelatedCols` with arena access.
    // go: LogicalCTE.ExtractCorrelatedCols L1
    fn extract_correlated_cols_in(&self, arena: &PlanArena) -> Vec<Arc<CorrelatedColumn>> {
        let (seed_lp, recur_lp) = {
            let cte = self.cte.lock();
            (cte.seed_part_logical_plan, cte.recursive_part_logical_plan)
        };
        let mut cor_cols = extract_correlated_cols4_logical_plan(arena, seed_lp);
        if let Some(recur) = recur_lp {
            cor_cols.extend(extract_correlated_cols4_logical_plan(arena, recur));
        }
        cor_cols
    }
}
