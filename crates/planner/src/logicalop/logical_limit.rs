//! go-file: pkg/planner/core/operator/logicalop/logical_limit.go
//!
//! `LogicalLimit`: OFFSET / LIMIT.

use std::sync::Arc;

use tidb_base::Error;
use tidb_expression::{Column, ExprRef};
use tidb_observe::plancodec::id::type_string_to_physical_id;

use crate::arena::PlanId;
use crate::base::{self, LogicalPlan};
use crate::logicalop::logical_schema_producer::{self, inline_projection};
use crate::logicalop::{
    BaseLogicalPlan, LogicalSchemaProducer, LogicalTopN, new_base_logical_plan,
};
use crate::planctx::PlanCtx;
use crate::property::SortItem;
use crate::util::explain_misc::explain_partition_by;
use crate::util::logicaltrace::{TraceId, trace_id};
use crate::util::optimizetrace::LogicalOptimizeOp;

/// LogicalLimit represents offset and limit plan.
pub struct LogicalLimit {
    /// The embedded `BaseLogicalPlan`.
    pub base: BaseLogicalPlan,
    /// The embedded `LogicalSchemaProducer`.
    pub sp: LogicalSchemaProducer,
    /// PartitionBy is used for enhanced topN optimization.
    pub partition_by: Vec<SortItem>,
    /// Offset.
    pub offset: u64,
    /// Count.
    pub count: u64,
    /// PreferLimitToCop.
    pub prefer_limit_to_cop: bool,
    /// IsPartial.
    pub is_partial: bool,
}

impl LogicalLimit {
    /// Init initializes LogicalLimit (with the struct literal's fields).
    // go: LogicalLimit.Init L1 [M-SELF]
    pub fn init(offset: u64, count: u64, ctx: &PlanCtx<'_>, qb_offset: isize) -> LogicalLimit {
        LogicalLimit {
            base: new_base_logical_plan(ctx, "Limit", qb_offset),
            sp: LogicalSchemaProducer::new(None),
            partition_by: Vec::new(),
            offset,
            count,
            prefer_limit_to_cop: false,
            is_partial: false,
        }
    }

    /// GetPartitionBy returns partition by fields
    // go: LogicalLimit.GetPartitionBy L1
    pub fn get_partition_by(&self) -> &[SortItem] {
        &self.partition_by
    }

    // go: LogicalLimit.convertToTopN L1 [M-PLAN]
    fn convert_to_top_n(&self, ctx: &mut PlanCtx<'_>, opt: &LogicalOptimizeOp) -> PlanId {
        let mut topn = LogicalTopN::init(
            Vec::new(),
            self.offset,
            self.count,
            ctx,
            self.query_block_offset(),
        );
        topn.prefer_limit_to_cop = self.prefer_limit_to_cop;
        append_convert_top_n_trace_step(trace_id(self), trace_id(&topn), opt);
        ctx.arena.alloc(Box::new(topn))
    }

    /// BuildKeyInfo implements base.LogicalPlan.<4th> interface.
    // go: LogicalLimit.BuildKeyInfo L1 [M-PLAN]
    pub fn build_key_info(&mut self, arena: &mut crate::PlanArena) {
        logical_schema_producer::build_key_info(self, arena);
        if self.count == 1 {
            self.base.set_max_one_row(true);
        }
    }
}

// go-exception: EXC.B LogicalLimit.Hash64 (cascades base.HashEquals; D08.1 spec §4 item 2)
// go-exception: EXC.B LogicalLimit.Equals (cascades base.HashEquals; D08.1 spec §4 item 2)

impl LogicalPlan for LogicalLimit {
    crate::logical_plan_boilerplate!(Limit, producer);

    // glue: dispatch to LogicalLimit::build_key_info
    fn build_key_info(&mut self, ctx: &mut PlanCtx<'_>, _this: PlanId) -> Result<(), Error> {
        LogicalLimit::build_key_info(self, &mut ctx.arena);
        Ok(())
    }

    /// DeriveStats implements base.LogicalPlan.<11th> interface.
    // go: LogicalLimit.DeriveStats L1
    fn derive_stats(
        &mut self,
        _ctx: &mut PlanCtx<'_>,
        _this: PlanId,
        child_stats: &[Arc<crate::property::StatsInfo>],
        _col_groups: &[Vec<Arc<Column>>],
    ) -> Result<Arc<crate::property::StatsInfo>, Error> {
        if let Some(s) = self.base.plan.stats_info() {
            return Ok(Arc::clone(s));
        }
        let stats = Arc::new(crate::util::misc::derive_limit_stats(
            &child_stats[0],
            self.count as f64,
        ));
        self.base.plan.set_stats(Some(Arc::clone(&stats)));
        Ok(stats)
    }

    /// ExhaustPhysicalPlans implements base.LogicalPlan.<14th> interface.
    // go: LogicalLimit.ExhaustPhysicalPlans L1 [M-PLAN]
    fn exhaust_physical_plans(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        _this: PlanId,
        prop: &crate::property::PhysicalProperty,
    ) -> Result<(Vec<crate::PhysicalPlanRef>, bool), Error> {
        crate::core::exhaust_physical_plans::exhaust_physical_plans4_logical_limit(self, ctx, prop)
    }

    /// ExplainInfo implements Plan interface.
    // go: LogicalLimit.ExplainInfo L1
    fn explain_info(&self, ctx: &PlanCtx<'_>) -> Result<String, Error> {
        let ectx = ctx.eval_ctx();
        let mut buffer = String::new();
        if !self.get_partition_by().is_empty() {
            explain_partition_by(&*ectx, &mut buffer, self.get_partition_by(), false);
            buffer.push_str(&format!(", offset:{}, count:{}", self.offset, self.count));
        } else {
            buffer.push_str(&format!("offset:{}, count:{}", self.offset, self.count));
        }
        Ok(buffer)
    }

    /// HashCode implements LogicalPlan.<0th> interface.
    // go: LogicalLimit.HashCode L1
    fn hash_code(&self) -> Result<Vec<u8>, Error> {
        // PlanType + SelectOffset + Offset + Count
        let mut result = vec![0u8; 24];
        result[0..4].copy_from_slice(&(type_string_to_physical_id(self.tp()) as u32).to_be_bytes());
        result[4..8].copy_from_slice(&(self.query_block_offset() as u32).to_be_bytes());
        result[8..16].copy_from_slice(&self.offset.to_be_bytes());
        result[16..24].copy_from_slice(&self.count.to_be_bytes());
        Ok(result)
    }

    /// PredicatePushDown implements base.LogicalPlan.<1st> interface.
    // go: LogicalLimit.PredicatePushDown L1
    fn predicate_push_down(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        predicates: Vec<ExprRef>,
        opt: &LogicalOptimizeOp,
    ) -> Result<(Vec<ExprRef>, PlanId), Error> {
        // Limit forbids any condition to push down.
        crate::logicalop::base_logical_plan::predicate_push_down(self, ctx, this, Vec::new(), opt)?;
        Ok((predicates, this))
    }

    /// PruneColumns implements base.LogicalPlan.<2nd> interface.
    // go: LogicalLimit.PruneColumns L1 [M-PLAN]
    fn prune_columns(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        parent_used_cols: Vec<Arc<Column>>,
        opt: &LogicalOptimizeOp,
    ) -> Result<PlanId, Error> {
        let saved_used_cols = parent_used_cols.clone();
        let child = self.children()[0];
        self.children_mut()[0] = base::prune_columns(ctx, child, parent_used_cols, opt)?;
        self.sp.set_schema(None);
        inline_projection(self, ctx, &saved_used_cols, opt);
        Ok(this)
    }

    /// PushDownTopN implements the base.LogicalPlan.<5th> interface.
    // go: LogicalLimit.PushDownTopN L1 [M-PLAN]
    fn push_down_top_n(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        _this: PlanId,
        top_n: Option<PlanId>,
        opt: &LogicalOptimizeOp,
    ) -> Result<PlanId, Error> {
        let converted = self.convert_to_top_n(ctx, opt);
        let child = base::push_down_top_n(ctx, self.children()[0], Some(converted), opt)?;
        if let Some(top_n) = top_n {
            return Ok(LogicalTopN::attach_child(ctx, top_n, child, opt));
        }
        Ok(child)
    }
}

// go: appendConvertTopNTraceStep L1 [M-CTX]
fn append_convert_top_n_trace_step(p: TraceId, top_n: TraceId, opt: &LogicalOptimizeOp) {
    let reason = String::new;
    let action = || format!("{}_{} is converted into {}_{}", p.0, p.1, top_n.0, top_n.1);
    opt.append_step_to_current(top_n.1 as isize, top_n.0, reason, action);
}

#[cfg(test)]
mod hash_code_tests {
    use super::*;
    use crate::logicalop::{LogicalProjection, LogicalSelection, LogicalTableDual};
    use tidb_expression::Expr;
    use tidb_expression::constant::new_int64_const;
    use tidb_observe::plancodec::id::{TypeDual, TypeLimit, TypeProj, TypeSel};
    use tidb_sessionctx::exprstatic::new_expr_context;
    use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};

    struct NoopGlobal;
    impl GlobalVarAccessor for NoopGlobal {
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

    fn test_vars() -> SessionVars {
        SessionVars::new(Box::new(NoopGlobal))
    }

    #[test]
    fn logical_limit_hash_code_matches_go_layout() {
        let mut vars = test_vars();
        let ctx = PlanCtx::new(&mut vars, new_expr_context(vec![]));
        let limit = LogicalLimit::init(0x0102_0304_0506_0708, 0x1112_1314_1516_1718, &ctx, 3);

        let got = limit.hash_code().expect("LogicalLimit.HashCode");
        assert_eq!(got.len(), 24);
        let mut expected = vec![0u8; 24];
        expected[0..4]
            .copy_from_slice(&(type_string_to_physical_id(TypeLimit) as u32).to_be_bytes());
        expected[4..8].copy_from_slice(&3u32.to_be_bytes());
        expected[8..16].copy_from_slice(&0x0102_0304_0506_0708u64.to_be_bytes());
        expected[16..24].copy_from_slice(&0x1112_1314_1516_1718u64.to_be_bytes());
        assert_eq!(got, expected);
    }

    #[test]
    fn logical_table_dual_hash_code_matches_go_layout() {
        let mut vars = test_vars();
        let ctx = PlanCtx::new(&mut vars, new_expr_context(vec![]));
        let mut dual = LogicalTableDual::init(&ctx, 2);
        dual.row_count = 1;

        let got = dual.hash_code().expect("LogicalTableDual.HashCode");
        let mut expected = Vec::new();
        crate::util::misc::encode_int_as_uint32(
            &mut expected,
            type_string_to_physical_id(TypeDual),
        );
        crate::util::misc::encode_int_as_uint32(&mut expected, 2);
        crate::util::misc::encode_int_as_uint32(&mut expected, 1);
        assert_eq!(got, expected);
    }

    #[test]
    fn logical_projection_hash_code_matches_go_layout() {
        let mut vars = test_vars();
        let ctx = PlanCtx::new(&mut vars, new_expr_context(vec![]));
        let e1: ExprRef = Arc::new(Expr::Constant(new_int64_const(10)));
        let e2: ExprRef = Arc::new(Expr::Constant(new_int64_const(20)));
        let proj = LogicalProjection::init(vec![Arc::clone(&e1), Arc::clone(&e2)], &ctx, 1);

        let got = proj.hash_code().expect("LogicalProjection.HashCode");
        let mut expected = Vec::new();
        crate::util::misc::encode_int_as_uint32(
            &mut expected,
            type_string_to_physical_id(TypeProj),
        );
        crate::util::misc::encode_int_as_uint32(&mut expected, 1);
        crate::util::misc::encode_int_as_uint32(&mut expected, 2);
        for e in [&e1, &e2] {
            let hc = e.hash_code();
            crate::util::misc::encode_int_as_uint32(&mut expected, hc.len() as isize);
            expected.extend_from_slice(hc);
        }
        assert_eq!(got, expected);
    }

    #[test]
    fn logical_selection_hash_code_sorts_conditions() {
        let mut vars = test_vars();
        let ctx = PlanCtx::new(&mut vars, new_expr_context(vec![]));
        let c1: ExprRef = Arc::new(Expr::Constant(new_int64_const(1)));
        let c2: ExprRef = Arc::new(Expr::Constant(new_int64_const(999)));

        let sel_a = LogicalSelection::init(vec![Arc::clone(&c1), Arc::clone(&c2)], &ctx, 4);
        let sel_b = LogicalSelection::init(vec![Arc::clone(&c2), Arc::clone(&c1)], &ctx, 4);

        let hash_a = sel_a.hash_code().expect("LogicalSelection.HashCode a");
        let hash_b = sel_b.hash_code().expect("LogicalSelection.HashCode b");
        assert_eq!(
            hash_a, hash_b,
            "condition order must not change LogicalSelection.HashCode"
        );

        let mut conds = [c1.hash_code(), c2.hash_code()];
        conds.sort_unstable();
        let mut expected = Vec::new();
        crate::util::misc::encode_int_as_uint32(&mut expected, type_string_to_physical_id(TypeSel));
        crate::util::misc::encode_int_as_uint32(&mut expected, 4);
        crate::util::misc::encode_int_as_uint32(&mut expected, 2);
        for hc in conds {
            crate::util::misc::encode_int_as_uint32(&mut expected, hc.len() as isize);
            expected.extend_from_slice(hc);
        }
        assert_eq!(hash_a, expected);
    }
}
