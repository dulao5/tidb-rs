//! go-file: pkg/planner/core/optimizer.go
//!
//! The optimizer driver (block D09.13): `DoOptimize` runs the logical rules
//! (`logicalOptimize`), the physical optimization (`physicalOptimize`) and the post passes
//! (`postOptimize`), plus the privilege, table lock and table mode checks the planner runs
//! after building a statement.
//!
//! What the driver reaches that is not ported (each is an explicit boundary, never a
//! silent skip; the spec `specs/D09.13-optimizer/spec.md` lists them):
//!
//! - logical rules in `optRuleList` that are not ported yet (`GcSubstituter`,
//!   `PushDownSequence`, `ResolveExpand`): when their flag is set they return
//!   `blocked-by:<block>` ([`UnportedRule`]); the partition processor's static pruning mode
//!   (exception B1, not ported) is the `EXC.B` boundary [`PartitionProcessorBoundary`]; every
//!   other rule is ported;
//! - the two statistics loading points (`CollectPredicateColumnsPoint`,
//!   `SyncWaitStatsLoadPoint`) are wired to the statistics handle when attached (D11.2 / D09.13),
//!   and act as no-ops when no statistics handle is attached in unit/govec tests;
//! - `physicalOptimize`: the statistics derivation (D10.6), `preparePossibleProperties` and
//!   `FindBestTask` (D10.2) and `ResolveIndices` (D10.9); the plan cost (D10.5) is called;
//! - the post passes' arms for operators the planner cannot produce yet (Lock, UnionScan,
//!   ExchangeSender): not reachable, because planning stops at an earlier boundary.
//!
//! The tracers (`EnableOptimizeTrace`, `EnableOptimizerCETrace`, the debug trace) are only
//! switched on by `TRACE` / `PLAN REPLAYER` statements, which the Rust AST does not have
//! (D02.2): when set they are a boundary.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};

use parking_lot::RwLock;
use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_base::config;
use tidb_base::kv;
use tidb_base::mysql;
use tidb_expression::aggregation::AggFuncDesc;
use tidb_expression::{Column, Expr};
use tidb_model::{TableModeNormal, TempTableLocal};
use tidb_parser::ast::Stmt;
use tidb_parser::model::CIStr;
use tidb_sessionctx::variable::session::SessionVars;

use crate::arena::{PlanId, with_detached};
use crate::base::{LogicalKind, LogicalOptRule, PhysicalKind, PhysicalPlan};
use crate::core::explain::is_full_scan;
use crate::core::initialize::flatten_list_push_down_plan;
use crate::core::physical_plans::{
    PhysicalHashAgg, PhysicalSelection, PhysicalStreamAgg, PhysicalTableReader, PhysicalTableScan,
};
use crate::core::plan_cache_utils::InfoSchemaLookup;
use crate::core::planbuilder::VisitInfo;
use crate::core::resolve::NodeW;
use crate::core::rule::logical_rules::{
    FlagCollectPredicateColumnsPoint, FlagJoinReOrder, FlagPartitionProcessor, FlagPruneColumns,
    FlagPruneColumnsAgain, FlagStabilizeResults, FlagSyncWaitStatsLoadPoint,
};
use crate::core::rule::rule_build_key_info::BuildKeySolver;
use crate::core::rule::rule_constant_propagation::ConstantPropagationSolver;
use crate::core::rule_aggregation_elimination::AggregationEliminator;
use crate::core::rule_aggregation_push_down::AggregationPushDownSolver;
use crate::core::rule_aggregation_skew_rewrite::SkewDistinctAggRewriter;
use crate::core::rule_column_pruning::ColumnPruner;
use crate::core::rule_correlate::CorrelateSolver;
use crate::core::rule_decorrelate::DecorrelateSolver;
use crate::core::rule_derive_topn_from_window::DeriveTopNFromWindow;
use crate::core::rule_eliminate_projection::{ProjectionEliminator, eliminate_physical_projection};
use crate::core::rule_inject_extra_projection::inject_extra_projection;
use crate::core::rule_max_min_eliminate::MaxMinEliminator;
use crate::core::rule_outer_to_inner_join::ConvertOuterToInnerJoin;
use crate::core::rule_predicate_push_down::PPDSolver;
use crate::core::rule_predicate_simplification::PredicateSimplification;
use crate::core::rule_result_reorder::ResultReorder;
use crate::core::rule_semi_join_rewrite::SemiJoinRewriter;
use crate::core::rule_topn_push_down::PushDownTopNOptimizer;
use crate::core::task::get_avg_row_size;
use crate::core::task_base::Task;
use crate::logicalop::DataSource;
use crate::logicalop::base_logical_plan::TaskMap;
use crate::logicalop::{JoinType, LogicalJoin};
use crate::physicalop::base_physical_plan::ProbeParent;
use crate::physicalop::{PhysicalPlanRef, make_mut_plan, map_children};
use crate::planctx::PlanCtx;
use crate::property::{PhysicalProperty, StatsInfo};
use crate::util::optimizetrace::{
    LogicalOptimizeOp, default_logical_optimize_option, default_physical_optimize_option,
};
use tidb_sessionctx::planbase::PlanCounterTp;

/// AllowCartesianProduct means whether tidb allows cartesian join without equal conditions.
pub static ALLOW_CARTESIAN_PRODUCT: AtomicBool = AtomicBool::new(true);

/// A rule of `optRuleList` whose block is not ported: running it is a boundary
/// (`blocked-by:<block>`), so a statement whose flags ask for it falls back.
#[derive(Clone, Copy, Debug)]
pub struct UnportedRule {
    /// The rule's `Name()`.
    pub name: &'static str,
    /// The block that ports the rule.
    pub block: &'static str,
}

impl LogicalOptRule for UnportedRule {
    // glue: interface method of base.LogicalOptRule (a rule of a block that is not ported)
    fn optimize(
        &self,
        _ctx: &mut PlanCtx<'_>,
        _p: PlanId,
        _opt: &LogicalOptimizeOp,
    ) -> Result<(PlanId, bool), Error> {
        Err(blocked(self.block, self.name))
    }

    // glue: interface method of base.LogicalOptRule (a rule of a block that is not ported)
    fn name(&self) -> &'static str {
        self.name
    }
}

const GC_SUBSTITUTER: crate::core::rule_generate_column_substitute::GcSubstituter =
    crate::core::rule_generate_column_substitute::GcSubstituter;
// The "sequence" of this rule is the MPP shared-CTE operator `LogicalSequence`, not a SQL
// SEQUENCE object. Go runs the rule only with `FlagPushDownSequence`, whose only setter is
// `tryToBuildSequence` (logical_plan_builder.go:4709), which returns early unless
// `tidb_opt_enable_mpp_shared_cte_execution` is on (:4683) and is itself the DEF.MPP stub
// `PlanBuilder::try_to_build_sequence`; so the flag is never set here.
// glue: blocked-by:DEF.MPP (PushDownSequenceSolver.Optimize: the MPP shared-CTE LogicalSequence)
// glue: blocked-by:DEF.MPP (PushDownSequenceSolver.Name: the MPP shared-CTE LogicalSequence)
const PUSH_DOWN_SEQUENCE_SOLVER: UnportedRule = UnportedRule {
    name: "push_down_sequence",
    block: "DEF.MPP",
};
const RESOLVE_EXPAND: crate::core::rule_resolve_grouping_expand::ResolveExpand =
    crate::core::rule_resolve_grouping_expand::ResolveExpand;

const COLLECT_PREDICATE_COLUMNS_POINT:
    crate::core::rule_collect_plan_stats::CollectPredicateColumnsPoint =
    crate::core::rule_collect_plan_stats::CollectPredicateColumnsPoint;
const SYNC_WAIT_STATS_LOAD_POINT: crate::core::rule_collect_plan_stats::SyncWaitStatsLoadPoint =
    crate::core::rule_collect_plan_stats::SyncWaitStatsLoadPoint;

/// The static partition pruning rule (`FlagPartitionProcessor`, architecture exception B1 /
/// `EXC.B`): non-partitioned tables pass through unchanged; any partitioned table that enters
/// static mode (via `SET`/`SET_VAR` `tidb_partition_prune_mode = 'static'` or missing global
/// stats with `tidb_skip_missing_partition_stats = OFF`) is rejected before `open()`.
#[derive(Clone, Copy, Debug)]
pub struct PartitionProcessorBoundary;

impl LogicalOptRule for PartitionProcessorBoundary {
    // glue: blocked-by:EXC.B (PartitionProcessor.Optimize: static partition pruning mode B1)
    fn optimize(
        &self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        _opt: &LogicalOptimizeOp,
    ) -> Result<(PlanId, bool), Error> {
        check_no_partitioned_data_source(ctx, p)?;
        Ok((p, false))
    }

    // glue: blocked-by:EXC.B (PartitionProcessor.Name: static partition pruning mode B1)
    fn name(&self) -> &'static str {
        "partition_processor"
    }
}

/// Rejects any partitioned `DataSource` that entered static pruning mode (`EXC.B`).
// glue: static partition pruning boundary (B1 / EXC.B)
fn check_no_partitioned_data_source(ctx: &PlanCtx<'_>, p: PlanId) -> Result<(), Error> {
    let node = ctx.arena.get(p);
    if node.kind() == LogicalKind::DataSource {
        let ds = node
            .as_any()
            .downcast_ref::<DataSource>()
            .expect("a DataSource");
        if ds.table_info.get_partition_info().is_some() {
            return Err(blocked("EXC.B", "static partition pruning mode (B1)"));
        }
    }
    for &child in node.children() {
        check_no_partitioned_data_source(ctx, child)?;
    }
    Ok(())
}

/// `optRuleList`: the logical rules in flag order (the i-th flag bit runs the i-th rule).
// go-part: optRuleList (optimizer.go var) L2 (rules of blocks not ported are UnportedRule boundaries; the statistics loading points and the partition rule: see their types)
pub fn opt_rule_list() -> [&'static dyn LogicalOptRule; 26] {
    [
        &GC_SUBSTITUTER,
        &ColumnPruner,
        &ResultReorder,
        &BuildKeySolver,
        &DecorrelateSolver,
        &SemiJoinRewriter,
        &AggregationEliminator,
        &SkewDistinctAggRewriter,
        &ProjectionEliminator,
        &MaxMinEliminator,
        &ConstantPropagationSolver,
        &ConvertOuterToInnerJoin,
        &PPDSolver,
        &crate::core::rule_join_elimination::OuterJoinEliminator,
        &PartitionProcessorBoundary,
        &COLLECT_PREDICATE_COLUMNS_POINT,
        &AggregationPushDownSolver,
        &DeriveTopNFromWindow,
        &PredicateSimplification,
        &PushDownTopNOptimizer,
        &SYNC_WAIT_STATS_LOAD_POINT,
        &crate::core::rule_join_reorder::JoinReOrderSolver,
        &CorrelateSolver,
        &ColumnPruner, // column pruning again at last, note it will mess up the results of buildKeySolver
        &PUSH_DOWN_SEQUENCE_SOLVER,
        &RESOLVE_EXPAND,
    ]
}

/// CheckPrivilege checks the privilege for a user (first failure wins).
///
/// R30 (table read denied `1142` before column denied `1143`) holds for the whole statement:
/// the table-read entries (`column = "*"`, ruling R29) of every table are checked before any
/// other entry. Slice order alone is not enough in a join, where the left subtree registers
/// its ON / USING column entries before the right data source registers its table-read
/// entry; `SELECT 1 FROM t1 JOIN t2 USING (b) JOIN secret` would then answer 1143 when
/// `secret` exists and 1142 when it does not.
// go: CheckPrivilege L2 (R30: table-read entries of all tables first; R32: synthetic _tidb_rowid full-table checks after ordinary column checks so Go's reported 1143 column is preserved; other entries keep Go's slice order)
pub fn check_privilege(
    active_roles: &[tidb_parser::auth::RoleIdentity],
    pm: &dyn tidb_privilege::PrivilegeManager,
    vs: &[VisitInfo],
) -> Result<(), Error> {
    check_privilege_filtered(active_roles, pm, vs, None)
}

/// Checks `vs` against `pm` while skipping local temporary tables (identical semantics to
/// `visit_info4_priv_check` + `check_privilege`) without cloning `VisitInfo`s.
///
/// When `is.has_temporary_table()` is `false` (the common case on `InfoSchemaV2`), this skips
/// per-entry `table_by_name` lookups completely; otherwise it deduplicates consecutive
/// `(db, table)` lookups while preserving the 3-pass R30/R32 check order.
// go-part: VisitInfo4PrivCheck + CheckPrivilege (zero-clone hot path)
pub fn check_privilege_with_tmp_filter(
    active_roles: &[tidb_parser::auth::RoleIdentity],
    pm: &dyn tidb_privilege::PrivilegeManager,
    is: &dyn InfoSchemaLookup,
    node: Option<&Stmt>,
    vs: &[VisitInfo],
) -> Result<(), Error> {
    if node.is_none() || !is.has_temporary_table() {
        return check_privilege_filtered(active_roles, pm, vs, None);
    }
    let mut keep = Vec::with_capacity(vs.len());
    let mut last: Option<(&str, &str, bool)> = None;
    let mut all_kept = true;
    for v in vs {
        let needed = match last {
            Some((db, tbl, res)) if db == v.db && tbl == v.table => res,
            _ => {
                let res = need_check_tmp_table_priv(is, v);
                last = Some((&v.db, &v.table, res));
                res
            }
        };
        keep.push(needed);
        if !needed {
            all_kept = false;
        }
    }
    if all_kept {
        check_privilege_filtered(active_roles, pm, vs, None)
    } else {
        check_privilege_filtered(active_roles, pm, vs, Some(&keep))
    }
}

// go-part: CheckPrivilege (shared 3-pass R30/R32 implementation with optional keep mask)
fn check_privilege_filtered(
    active_roles: &[tidb_parser::auth::RoleIdentity],
    pm: &dyn tidb_privilege::PrivilegeManager,
    vs: &[VisitInfo],
    keep: Option<&[bool]>,
) -> Result<(), Error> {
    use tidb_base::dbterror::plannererrors::ErrPrivilegeCheckFail;
    use tidb_base::mysql::{ErrColumnaccessDenied, ExtendedPriv, PrivilegeType, SelectPriv};

    let is_deferred_rowid = |v: &VisitInfo| -> bool {
        v.privilege == SelectPriv.0
            && v.column.is_empty()
            && v.err
                .as_ref()
                .is_some_and(|e| e.code() == ErrColumnaccessDenied as isize)
    };

    let check_one = |v: &VisitInfo| -> Result<(), Error> {
        if v.privilege == ExtendedPriv.0 {
            let mut has_priv = false;
            for priv_name in &v.dynamic_privs {
                if pm.request_dynamic_verification(active_roles, priv_name, v.dynamic_with_grant) {
                    has_priv = true;
                    break;
                }
            }
            if !has_priv {
                if let Some(err) = &v.err {
                    return Err(err.clone());
                }
                let formatted = format!("[{}]", v.dynamic_privs.join(" "));
                return Err(
                    ErrPrivilegeCheckFail.gen_with_stack_by_args(tidb_base::go_args![formatted])
                );
            }
        } else if !pm.request_verification(
            active_roles,
            &v.db,
            &v.table,
            &v.column,
            PrivilegeType(v.privilege),
        ) {
            if let Some(err) = &v.err {
                return Err(err.clone());
            }
            let priv_str = PrivilegeType(v.privilege).string();
            return Err(ErrPrivilegeCheckFail.gen_with_stack_by_args(tidb_base::go_args![priv_str]));
        }
        Ok(())
    };

    let is_table_read = |v: &VisitInfo| -> bool { v.column == "*" };
    let included = |idx: usize| -> bool { keep.is_none_or(|mask| mask[idx]) };

    // Pass 1 (R30): the table-read entries of every table of the statement, in slice order,
    // so that a table without read access answers 1142 before any column answers 1143.
    for (idx, v) in vs.iter().enumerate() {
        if included(idx) && is_table_read(v) {
            check_one(v)?;
        }
    }
    // Pass 2: the other entries (dynamic privileges, ordinary columns) in Go's slice order.
    for (idx, v) in vs.iter().enumerate() {
        if included(idx) && !is_table_read(v) && !is_deferred_rowid(v) {
            check_one(v)?;
        }
    }
    // Pass 3: check R32 `_tidb_rowid` entries only after all ordinary column checks succeed,
    // so queries like `SELECT a FROM t WHERE _tidb_rowid = 1` still report Go's denied column `a`.
    for (idx, v) in vs.iter().enumerate() {
        if included(idx) && is_deferred_rowid(v) {
            check_one(v)?;
        }
    }
    Ok(())
}

/// VisitInfo4PrivCheck generates privilege check infos because privilege check of local temporary tables is different
/// with normal tables. `CREATE` statement needs `CREATE TEMPORARY TABLE` privilege from the database, and subsequent
/// statements do not need any privileges.
///
/// `CREATE TABLE`, `DROP TABLE`, `GRANT`, `DROP SEQUENCE` and `DROP PLACEMENT POLICY` are
/// not in the Rust AST (D02.2): every statement takes the default arm.
// go: VisitInfo4PrivCheck L2 (the DDL / GRANT arms need statements the Rust AST does not have)
pub fn visit_info4_priv_check(
    is: &dyn InfoSchemaLookup,
    node: Option<&Stmt>,
    vs: &[VisitInfo],
) -> Vec<VisitInfo> {
    if node.is_none() || !is.has_temporary_table() {
        return vs.to_vec();
    }
    let mut priv_visit_info = Vec::with_capacity(vs.len());
    let mut last: Option<(&str, &str, bool)> = None;
    for v in vs {
        let needed = match last {
            Some((db, tbl, res)) if db == v.db && tbl == v.table => res,
            _ => {
                let res = need_check_tmp_table_priv(is, v);
                last = Some((&v.db, &v.table, res));
                res
            }
        };
        if needed {
            priv_visit_info.push(v.clone());
        }
    }
    priv_visit_info
}

// go: needCheckTmpTablePriv L1
fn need_check_tmp_table_priv(is: &dyn InfoSchemaLookup, v: &VisitInfo) -> bool {
    if !v.db.is_empty() && !v.table.is_empty() {
        // Other statements on local temporary tables except `CREATE` do not check any privileges.
        let tb = is.table_by_name(&CIStr::new(&v.db), &CIStr::new(&v.table));
        // If the table doesn't exist, we do not report errors to avoid leaking the existence of the table.
        if let Ok(tb) = tb
            && tb.temp_table_type == TempTableLocal
        {
            return false;
        }
    }
    true
}

/// CheckTableMode checks if the table is accessible by table mode, only TableModeNormal can be accessed.
///
/// The error of a protected table (`dbutil.CheckTableModeIsNormal`, `ErrProtectedTableMode`)
/// is block X (import / restore table modes): a table that is not in the normal mode is a boundary.
// go: CheckTableMode L2 (the protected-mode error is blocked-by:X)
pub fn check_table_mode(node: &NodeW<'_>) -> Result<(), Error> {
    // First make exceptions for stmt that only visit table meta;
    // For example, `describe <table_name>` and `show create table <table_name>`;
    if matches!(*node.node, Stmt::Show(_) | Stmt::Explain(_)) {
        return Ok(());
    }
    let resolve_ctx = node.get_resolve_context();
    let resolve_ctx = resolve_ctx.lock();
    for tbl_name_w in resolve_ctx.get_table_names().values() {
        if tbl_name_w.table_info.mode != TableModeNormal {
            // glue: blocked-by:X (dbutil.CheckTableModeIsNormal: ErrProtectedTableMode of the import / restore table modes)
            return Err(blocked(
                "X",
                "a table in import / restore mode (ErrProtectedTableMode)",
            ));
        }
    }
    Ok(())
}

/// CheckTableLock checks the table lock.
///
/// The lock checker (`pkg/lock`) is block X (LOCK TABLES): with `enable-table-lock` on
/// (off by default) the check is a boundary stub.
// go: CheckTableLock L2 (the lock checker of an enabled table lock is blocked-by:X)
pub fn check_table_lock(vs: &[VisitInfo]) -> Result<(), Error> {
    if !config::table_lock_enabled() {
        return Ok(());
    }
    // checker := lock.NewChecker(ctx, is); checker.CheckTableLock(...) for each visit info.
    let _ = vs;
    Err(blocked("X", "the table lock check (LOCK TABLES)"))
}

// go: checkStableResultMode L1
pub fn check_stable_result_mode(s: &SessionVars) -> bool {
    let st = s.stmt_ctx();
    s.enable_stable_result_mode
        && (!st.in_insert_stmt && !st.in_update_stmt && !st.in_delete_stmt && !st.in_load_data_stmt)
}

/// doOptimize optimizes a logical plan into a physical plan,
/// while also returning the optimized logical plan, the final physical plan, and the cost of the final plan.
/// The returned logical plan is necessary for generating plans for Common Table Expressions (CTEs).
///
/// The failpoint `ConsumeVolcanoOptimizePanic` is not ported (no failpoints).
// go: doOptimize L1 [M-CTX]
pub fn do_optimize(
    ctx: &mut PlanCtx<'_>,
    flag: u64,
    logic: PlanId,
) -> Result<(PlanId, PhysicalPlanRef, f64), Error> {
    let flag = adjust_optimization_flags(ctx.vars, flag);
    let logic = logical_optimize(ctx, flag, logic)?;

    if !ALLOW_CARTESIAN_PRODUCT.load(Ordering::SeqCst) && exists_cartesian_product(ctx, logic) {
        return Err(tidb_base::dbterror::plannererrors::ErrCartesianProductUnsupported.clone());
    }
    let mut plan_counter = ctx.vars.stmt_ctx().stmt_hints.force_nth_plan;
    if plan_counter == 0 {
        plan_counter = -1;
    }
    let (physical, cost) = physical_optimize(ctx, logic, &mut plan_counter)?;
    let final_plan = post_optimize(ctx, physical)?;

    if ctx.vars.stmt_ctx().enable_optimizer_ce_trace {
        refine_ce_trace(ctx);
    }
    if ctx.vars.stmt_ctx().enable_optimize_trace {
        let final_trace = final_plan.build_plan_trace(ctx);
        if let Some(opt_tracer) = ctx.vars.stmt_ctx().optimize_tracer.as_ref() {
            opt_tracer.lock().record_final_plan(&final_trace);
        }
    }
    Ok((logic, final_plan, cost))
}

/// `adjustOptimizationFlags`. Go reads the session through `logic.SCtx()`; here the session
/// variables are passed (the logical plan is only used for its context).
// go: adjustOptimizationFlags L1 [M-CTX]
pub fn adjust_optimization_flags(vars: &SessionVars, mut flag: u64) -> u64 {
    if check_stable_result_mode(vars) {
        flag |= FlagStabilizeResults;
    }
    if vars.stmt_ctx().stmt_hints.straight_join_order {
        // When we use the straight Join Order hint, we should disable the join reorder optimization.
        flag &= !FlagJoinReOrder;
    }
    // InternalSQLScanUserTable is for ttl scan.
    if !vars.in_restricted_sql || vars.internal_sql_scan_user_table {
        flag |= FlagCollectPredicateColumnsPoint;
        flag |= FlagSyncWaitStatsLoadPoint;
    }
    if !vars.stmt_ctx().use_dynamic_prune_mode {
        flag |= FlagPartitionProcessor; // apply partition pruning under static mode
    }
    // FlagCorrelate is added by the correlate alternative round's flag adjuster,
    // not here. EnableCorrelateSubquery is an internal flag toggled by the round.
    // A second column-prune pass is worthwhile when any rule above column
    // pruning is enabled.
    if flag & FlagPruneColumns != 0 {
        let above_prune_columns: u64 = !(FlagPruneColumns | (FlagPruneColumns - 1));
        if flag & above_prune_columns != 0 {
            flag |= FlagPruneColumnsAgain;
        }
    }
    flag
}

/// DoOptimize optimizes a logical plan to a physical plan.
// go: DoOptimize L1 [M-CTX]
pub fn do_optimize_plan(
    ctx: &mut PlanCtx<'_>,
    flag: u64,
    logic: PlanId,
) -> Result<(PhysicalPlanRef, f64), Error> {
    let _trace_guard = if ctx.vars.stmt_ctx().enable_optimizer_debug_trace {
        Some(tidb_sessionctx::debugtrace::enter_context_common(
            ctx.vars.stmt_ctx(),
            "github.com/pingcap/tidb/pkg/planner/core.DoOptimize",
        ))
    } else {
        None
    };
    let (_, final_plan, cost) = do_optimize(ctx, flag, logic)?;
    Ok((final_plan, cost))
}

/// `refineCETrace` deduplicates, sorts, and populates table names on the collected CE trace
/// records (`TRACE PLAN TARGET = 'estimation'`).
// go: refineCETrace L1
fn refine_ce_trace(ctx: &PlanCtx<'_>) {
    let Some(slot) = ctx.vars.stmt_ctx().optimizer_ce_trace.as_ref() else {
        return;
    };
    let mut guard = slot.lock();
    let raw = guard.take().unwrap_or_default();
    let mut records = tidb_execdetails::tracing::opt_trace::dedup_ce_trace(&raw);
    records.sort_by(|a, b| {
        a.table_id
            .cmp(&b.table_id)
            .then_with(|| a.tp.cmp(&b.tp))
            .then_with(|| a.expr.cmp(&b.expr))
            .then_with(|| a.row_count.cmp(&b.row_count))
    });
    if let Some(is) = ctx.domain_info_schema.as_ref() {
        for rec in &mut records {
            if let Ok(Some(tbl)) = is.find_table_by_tbl_or_part_id(rec.table_id) {
                rec.table_name.clone_from(&tbl.name.o);
                continue;
            }
            tidb_base::log_warn!(
                "Failed to find table in infoschema",
                "category" => "OptimizerTrace",
                "table id" => rec.table_id
            );
        }
    }
    *guard = Some(records);
}

/// mergeContinuousSelections merge continuous selections which may occur after changing plans.
// go: mergeContinuousSelections L1 [M-PLAN]
pub fn merge_continuous_selections(p: &mut PhysicalPlanRef) {
    if p.kind() == PhysicalKind::Selection {
        loop {
            let child_sel = Arc::clone(&p.children()[0]);
            let Some(tmp) = child_sel.as_any().downcast_ref::<PhysicalSelection>() else {
                break;
            };
            let tmp_conditions = tmp.conditions.clone();
            let tmp_child = Arc::clone(&tmp.children()[0]);
            drop(child_sel);
            let sel = make_mut_plan(p)
                .as_any_mut()
                .downcast_mut::<PhysicalSelection>()
                .expect("a PhysicalSelection");
            sel.conditions.extend(tmp_conditions);
            sel.set_child(0, tmp_child);
        }
    }
    map_children(p, |mut child| {
        merge_continuous_selections(&mut child);
        child
    });
    // merge continuous selections in a coprocessor task of tiflash
    if let Some(table_reader) = p.as_any().downcast_ref::<PhysicalTableReader>()
        && table_reader.store_type == kv::TiFlash
    {
        rewrite_table_plan(p, |mut table_plan| {
            merge_continuous_selections(&mut table_plan);
            Ok(table_plan)
        })
        .expect("merging selections does not fail");
    }
}

/// Rewrites the table plan of a `PhysicalTableReader` (Go: `tr.tablePlan = f(tr.tablePlan);
/// tr.TablePlans = flattenListPushDownPlan(tr.tablePlan)`). `TablePlans` holds the same
/// nodes as `tablePlan`, so every node under a reader has two owners: writing through it
/// would copy the nodes and leave `TablePlans` on the old ones (the taskMap spike's finding;
/// `ToPB` reads `TablePlans`). The list is cleared first, so the statement owns the nodes
/// alone and `f` writes them in place, and rebuilt after. When `f` fails the reader is left
/// half-written (the chain went to `f`, the list is empty); the statement then falls back
/// and the plan is dropped, so no caller sees it (spec §4.4).
// glue: N1 §3.4 (the two owners of the nodes under a table reader)
pub(crate) fn rewrite_table_plan(
    plan: &mut PhysicalPlanRef,
    f: impl FnOnce(PhysicalPlanRef) -> Result<PhysicalPlanRef, Error>,
) -> Result<(), Error> {
    let tr = make_mut_plan(plan)
        .as_any_mut()
        .downcast_mut::<PhysicalTableReader>()
        .expect("a PhysicalTableReader");
    tr.table_plans.clear();
    let table_plan = tr.table_plan.take().expect("tablePlan");
    let res = f(table_plan);
    let tr = make_mut_plan(plan)
        .as_any_mut()
        .downcast_mut::<PhysicalTableReader>()
        .expect("a PhysicalTableReader");
    let table_plan = res?;
    tr.table_plans = flatten_list_push_down_plan(&table_plan);
    tr.table_plan = Some(table_plan);
    Ok(())
}

/// Rewrites the index plan of a `PhysicalIndexReader`, clearing `IndexPlans` first so the chain
/// stays owned alone and rebuilding it afterwards (N1 §3.4).
// glue: N1 §3.4 (the two owners of the nodes under an index reader)
pub(crate) fn rewrite_index_plan(
    plan: &mut PhysicalPlanRef,
    f: impl FnOnce(PhysicalPlanRef) -> Result<PhysicalPlanRef, Error>,
) -> Result<(), Error> {
    let ir = make_mut_plan(plan)
        .as_any_mut()
        .downcast_mut::<crate::core::physical_plans::PhysicalIndexReader>()
        .expect("a PhysicalIndexReader");
    ir.index_plans.clear();
    let index_plan = ir.index_plan.take().expect("indexPlan");
    let res = f(index_plan);
    let ir = make_mut_plan(plan)
        .as_any_mut()
        .downcast_mut::<crate::core::physical_plans::PhysicalIndexReader>()
        .expect("a PhysicalIndexReader");
    let index_plan = res?;
    ir.index_plans = flatten_list_push_down_plan(&index_plan);
    ir.index_plan = Some(index_plan);
    Ok(())
}

/// Rewrites the index plan and table plan of a `PhysicalIndexLookUpReader`, clearing flattened
/// slices before mutating so chains stay owned alone and rebuilding with
/// `flatten_tree_push_down_plan` / `flatten_list_push_down_plan` afterwards (N1 §3.4).
// glue: N1 §3.4 (the two owners of the nodes under an index lookup reader)
pub(crate) fn rewrite_index_look_up_plans(
    plan: &mut PhysicalPlanRef,
    f_index: impl FnOnce(PhysicalPlanRef) -> Result<PhysicalPlanRef, Error>,
    f_table: impl FnOnce(PhysicalPlanRef) -> Result<PhysicalPlanRef, Error>,
) -> Result<(), Error> {
    let (index_plan, table_plan) = {
        let ilr = make_mut_plan(plan)
            .as_any_mut()
            .downcast_mut::<crate::core::physical_plans::PhysicalIndexLookUpReader>()
            .expect("a PhysicalIndexLookUpReader");
        ilr.index_plans.clear();
        ilr.index_plans_un_nature_orders.clear();
        ilr.table_plans.clear();
        (
            ilr.index_plan.take().expect("indexPlan"),
            ilr.table_plan.take().expect("tablePlan"),
        )
    };
    let new_index = f_index(index_plan)?;
    let new_table = f_table(table_plan)?;
    let ilr = make_mut_plan(plan)
        .as_any_mut()
        .downcast_mut::<crate::core::physical_plans::PhysicalIndexLookUpReader>()
        .expect("a PhysicalIndexLookUpReader");
    let (flat_idx, uno) = crate::core::initialize::flatten_tree_push_down_plan(&new_index);
    ilr.index_plans = flat_idx;
    ilr.index_plans_un_nature_orders = uno.unwrap_or_default();
    ilr.index_plan = Some(new_index);
    ilr.table_plans = flatten_list_push_down_plan(&new_table).into();
    ilr.table_plan = Some(new_table);
    Ok(())
}

/// Applies `f_partial` to each `partial_plan` and `f_table` to `table_plan` of a
/// `PhysicalIndexMergeReader`, clearing `partial_plans_flat` and `table_plans` first so the
/// reader's sub-plans stay uniquely owned and rebuilding them afterwards (N1 §3.4).
// glue: N1 §3.4 (in-place mutation of PhysicalIndexMergeReader.partialPlans / tablePlan)
pub(crate) fn rewrite_index_merge_plans(
    plan: &mut PhysicalPlanRef,
    mut f_partial: impl FnMut(PhysicalPlanRef) -> Result<PhysicalPlanRef, Error>,
    f_table: impl FnOnce(PhysicalPlanRef) -> Result<PhysicalPlanRef, Error>,
) -> Result<(), Error> {
    let (partial_plans, table_plan) = {
        let imr = make_mut_plan(plan)
            .as_any_mut()
            .downcast_mut::<crate::core::physical_plans::PhysicalIndexMergeReader>()
            .expect("a PhysicalIndexMergeReader");
        imr.partial_plans_flat.clear();
        imr.table_plans.clear();
        (
            std::mem::take(&mut imr.partial_plans),
            imr.table_plan.take(),
        )
    };
    let mut new_partials = Vec::with_capacity(partial_plans.len());
    for pp in partial_plans {
        new_partials.push(f_partial(pp)?);
    }
    let new_table = match table_plan {
        Some(tp) => Some(f_table(tp)?),
        None => None,
    };
    let imr = make_mut_plan(plan)
        .as_any_mut()
        .downcast_mut::<crate::core::physical_plans::PhysicalIndexMergeReader>()
        .expect("a PhysicalIndexMergeReader");
    imr.partial_plans_flat = new_partials
        .iter()
        .map(flatten_list_push_down_plan)
        .collect();
    imr.partial_plans = new_partials;
    if let Some(tp) = new_table {
        imr.table_plans = flatten_list_push_down_plan(&tp);
        imr.table_plan = Some(tp);
    }
    Ok(())
}

/// `postOptimize`: the passes over the physical plan, in Go's order.
// go: postOptimize L1 [M-CTX]
pub fn post_optimize(
    ctx: &mut PlanCtx<'_>,
    plan: PhysicalPlanRef,
) -> Result<PhysicalPlanRef, Error> {
    // some cases from update optimize will require avoiding projection elimination.
    // see comments ahead of call of DoOptimize in function of buildUpdate().
    let plan = eliminate_physical_projection(plan);
    let mut plan = inject_extra_projection(ctx, plan)?;
    merge_continuous_selections(&mut plan);
    let plan = eliminate_union_scan_and_lock(ctx, plan)?;
    let plan = avoid_column_evaluator_for_proj_below_union(plan);
    let mut plan = enable_parallel_apply(ctx, plan);
    handle_fine_grained_shuffle(ctx, &plan);
    propagate_probe_parents(&mut plan, &[]);
    count_star_rewrite(ctx, &mut plan);
    disable_reuse_chunk_if_needed(ctx, &plan);
    try_enable_late_materialization(ctx, &mut plan)?;
    generate_runtime_filter(ctx, &plan)?;
    sync_shuffle_subplans(&mut plan);
    Ok(plan)
}

/// Re-synchronizes `PhysicalShuffle.tails` and `PhysicalShuffle.data_sources` against the
/// post-optimized `children[0]` tree by plan ID so copy-on-write edits during `postOptimize`
/// never leave stale `Arc` references in a `PhysicalShuffle`.
// glue: N1 §3.4 (keep PhysicalShuffle internal subplan references in sync after postOptimize)
fn sync_shuffle_subplans(plan: &mut PhysicalPlanRef) {
    map_children(plan, |mut child| {
        sync_shuffle_subplans(&mut child);
        child
    });
    if plan.kind() == PhysicalKind::Shuffle {
        make_mut_plan(plan)
            .as_any_mut()
            .downcast_mut::<crate::core::physical_plans::PhysicalShuffle>()
            .expect("PhysicalShuffle")
            .sync_subplan_refs();
    }
}

/// `generateRuntimeFilter`. The generator (`RuntimeFilterGenerator`, DEF.MPP) creates
/// filters only at a `PhysicalHashJoin` of TiFlash (not ported) and assigns them to the
/// table scans below it; over a plan without hash joins its walk assigns nothing (and
/// re-flattens a TiFlash reader's unchanged table plan), so with the filter switched on
/// (a fresh `SessionVars` has mode 0, not `RFOff`, as Go's) the pass changes nothing here.
// go: generateRuntimeFilter L2 (the generator only acts at PhysicalHashJoin, not ported: no filter is generated)
fn generate_runtime_filter(ctx: &PlanCtx<'_>, plan: &PhysicalPlanRef) -> Result<(), Error> {
    if !ctx.vars.is_runtime_filter_enabled() || ctx.vars.in_restricted_sql {
        return Ok(());
    }
    tidb_base::log_debug!("Start runtime filter generator");
    let start_rf_generator = std::time::Instant::now();
    // rfGenerator.GenerateRuntimeFilter(plan): its PhysicalHashJoin arm is the only source
    // of filters (see the doc).
    let _ = plan;
    tidb_base::log_debug!(
        "Finish runtime filter generator",
        "Cost" => start_rf_generator.elapsed(),
    );
    Ok(())
}

/// tryEnableLateMaterialization tries to push down some filter conditions to the table scan operator
/// @brief: push down some filter conditions to the table scan operator
/// @param: sctx: session context
/// @param: plan: the physical plan to be pruned
/// @note: this optimization is only applied when the TiFlash is used.
/// @note: the following conditions should be satisfied:
///   - Only the filter conditions with high selectivity should be pushed down.
///   - The filter conditions which contain heavy cost functions should not be pushed down.
///   - Filter conditions that apply to the same column are either pushed down or not pushed down at all.
// go: tryEnableLateMaterialization L1 [M-CTX]
fn try_enable_late_materialization(
    ctx: &mut PlanCtx<'_>,
    plan: &mut PhysicalPlanRef,
) -> Result<(), Error> {
    // check if EnableLateMaterialization is set
    let tiflash_fast_scan = ctx.vars.tiflash_fast_scan;
    if ctx.vars.enable_late_materialization && !tiflash_fast_scan {
        // Go ignores the returned plan (only the children it sets are kept).
        let _ = predicate_push_down_to_table_scan(ctx, plan)?;
    }
    if ctx.vars.enable_late_materialization && tiflash_fast_scan {
        ctx.vars.stmt_ctx().append_warning(tidb_base::errors::new_no_stack_error(
            "FastScan is not compatible with late materialization, late materialization is disabled",
        ));
    }
    Ok(())
}

/// `predicatePushDownToTableScan` (`tiflash_selection_late_materialization.go`): only a
/// Selection over a TiFlash table scan is rewritten (`predicatePushDownToTableScanImpl`,
/// TiFlash late materialization, DEF.MPP), which is a boundary; for every other plan it
/// rebuilds the children as they are. Go sets the children of the node it is given and
/// returns the plan to use in its place.
// go: pkg/planner/core/tiflash_selection_late_materialization.go predicatePushDownToTableScan L2 (the TiFlash rewrite, predicatePushDownToTableScanImpl, is blocked-by:DEF.MPP)
fn predicate_push_down_to_table_scan(
    ctx: &PlanCtx<'_>,
    plan: &mut PhysicalPlanRef,
) -> Result<PhysicalPlanRef, Error> {
    match plan.kind() {
        PhysicalKind::Selection => {
            let child = Arc::clone(&plan.children()[0]);
            if child.kind() == PhysicalKind::TableScan {
                let ts = child
                    .as_any()
                    .downcast_ref::<crate::core::physical_plans::PhysicalTableScan>()
                    .expect("a PhysicalTableScan");
                if ts.store_type == kv::TiFlash {
                    // Only when the the store type is TiFlash, we will try to push down predicates.
                    // glue: blocked-by:DEF.MPP (predicatePushDownToTableScanImpl: TiFlash late materialization)
                    return Err(blocked(
                        "DEF.MPP",
                        "TiFlash late materialization (predicatePushDownToTableScanImpl)",
                    ));
                }
            } else {
                predicate_push_down_children(ctx, plan)?;
            }
        }
        PhysicalKind::TableReader => {
            // p.tablePlan = predicatePushDownToTableScan(sctx, p.tablePlan); TablePlans is
            // rebuilt from it (rewrite_table_plan: the nodes stay single-owned).
            rewrite_table_plan(plan, |mut table_plan| {
                predicate_push_down_to_table_scan(ctx, &mut table_plan)
            })?;
        }
        _ => {
            if !plan.children().is_empty() {
                predicate_push_down_children(ctx, plan)?;
            }
        }
    }
    Ok(Arc::clone(plan))
}

/// `plan.SetChildren(newChildren...)` with each child pushed down.
// go-part: pkg/planner/core/tiflash_selection_late_materialization.go predicatePushDownToTableScan (the children loop) L1
fn predicate_push_down_children(
    ctx: &PlanCtx<'_>,
    plan: &mut PhysicalPlanRef,
) -> Result<(), Error> {
    let mut err = None;
    map_children(plan, |mut child| {
        if err.is_some() {
            return child;
        }
        match predicate_push_down_to_table_scan(ctx, &mut child) {
            Ok(c) => c,
            Err(e) => {
                err = Some(e);
                child
            }
        }
    });
    err.map_or(Ok(()), Err)
}

// glue: avoids copying a shared PhysicalTableReader when no TiFlash count(*) rewrite target exists inside it
fn has_count_star_rewrite_target(plan: &dyn PhysicalPlan) -> bool {
    if matches_count_star_rewrite(plan) {
        return true;
    }
    if plan.kind() == PhysicalKind::TableReader {
        let tr = plan
            .as_any()
            .downcast_ref::<PhysicalTableReader>()
            .expect("a PhysicalTableReader");
        if tr.store_type != kv::TiFlash {
            return false;
        }
        return tr
            .table_plan
            .as_deref()
            .is_some_and(has_count_star_rewrite_target);
    }
    plan.children()
        .iter()
        .any(|c| has_count_star_rewrite_target(c.as_ref()))
}

// glue: predicate split out from count_star_rewrite_internal so TableReader checks avoid extra Arc copies
fn matches_count_star_rewrite(plan: &dyn PhysicalPlan) -> bool {
    let base = match plan.kind() {
        PhysicalKind::HashAgg => plan
            .as_any()
            .downcast_ref::<PhysicalHashAgg>()
            .expect("a PhysicalHashAgg")
            .get_pointer(),
        PhysicalKind::StreamAgg => plan
            .as_any()
            .downcast_ref::<PhysicalStreamAgg>()
            .expect("a PhysicalStreamAgg")
            .get_pointer(),
        _ => return false,
    };
    if !base.group_by_items.is_empty() || plan.children().len() != 1 {
        return false;
    }
    for agg_func in &base.agg_funcs {
        if agg_func.name != "count" || agg_func.args.len() != 1 || agg_func.has_distinct {
            return false;
        }
        if !matches!(&*agg_func.args[0], Expr::Constant(_)) {
            return false;
        }
    }
    let Some(ts) = plan.children()[0]
        .as_any()
        .downcast_ref::<PhysicalTableScan>()
    else {
        return false;
    };
    is_full_scan(ts) && ts.store_type == kv::TiFlash && ts.schema().columns.len() == 1
}

/// countStarRewrite: `count(*) -> count(not null column)`, **only for TiFlash**.
// go: countStarRewrite L1 [M-CTX, M-PLAN]
fn count_star_rewrite(ctx: &PlanCtx<'_>, plan: &mut PhysicalPlanRef) {
    count_star_rewrite_internal(ctx, plan);
    if plan.kind() == PhysicalKind::TableReader {
        if has_count_star_rewrite_target(plan.as_ref()) {
            rewrite_table_plan(plan, |mut table_plan| {
                count_star_rewrite(ctx, &mut table_plan);
                Ok(table_plan)
            })
            .expect("count_star_rewrite does not fail");
        }
    } else if plan
        .children()
        .iter()
        .any(|c| has_count_star_rewrite_target(c.as_ref()))
    {
        map_children(plan, |mut child| {
            count_star_rewrite(ctx, &mut child);
            child
        });
    }
}

/// `countStarRewriteInternal`: matches `any agg(count(constant)) -> tablefullscan(tiflash)`.
// go: countStarRewriteInternal L1 [M-CTX, M-PLAN]
fn count_star_rewrite_internal(ctx: &PlanCtx<'_>, plan: &mut PhysicalPlanRef) {
    // match pattern any agg(count(constant)) -> tablefullscan(tiflash)
    if !matches_count_star_rewrite(plan.as_ref()) {
        return;
    }
    let agg_node = make_mut_plan(plan);
    let base = match agg_node.kind() {
        PhysicalKind::HashAgg => agg_node
            .as_any_mut()
            .downcast_mut::<PhysicalHashAgg>()
            .expect("a PhysicalHashAgg")
            .get_pointer_mut(),
        PhysicalKind::StreamAgg => agg_node
            .as_any_mut()
            .downcast_mut::<PhysicalStreamAgg>()
            .expect("a PhysicalStreamAgg")
            .get_pointer_mut(),
        _ => unreachable!(),
    };
    let mut child = Arc::clone(&base.sp.base.children[0]);
    let ts = make_mut_plan(&mut child)
        .as_any_mut()
        .downcast_mut::<PhysicalTableScan>()
        .expect("a PhysicalTableScan");
    rewrite_table_scan_and_agg_args(ctx, ts, &mut base.agg_funcs);
    base.sp.base.children[0] = child;
}

/// rewriteTableScanAndAggArgs Pick the narrowest and not null column from table.
/// If there is no not null column in Data Source, the row_id or pk column will be retained.
// go: rewriteTableScanAndAggArgs L1 [M-CTX, M-FT]
pub fn rewrite_table_scan_and_agg_args(
    ctx: &PlanCtx<'_>,
    physical_table_scan: &mut PhysicalTableScan,
    agg_funcs: &mut [AggFuncDesc],
) {
    let mut result_column_info = Arc::clone(&physical_table_scan.columns[0]);
    let mut result_column = Arc::clone(&physical_table_scan.schema().columns[0]);
    // prefer not null column from table
    for column_info in physical_table_scan.table.columns.as_deref().unwrap_or(&[]) {
        if column_info.field_type.is_var_length_type() {
            continue;
        }
        if mysql::has_not_null_flag(column_info.get_flag())
            && column_info.get_flen() < result_column_info.get_flen()
        {
            result_column_info = Arc::clone(column_info);
            result_column = Arc::new(Column {
                unique_id: ctx.vars.alloc_plan_column_id(),
                id: result_column_info.id,
                ret_type: Arc::new(result_column_info.field_type.clone()),
                orig_name: format!(
                    "{}.{}.{}",
                    physical_table_scan.db_name.l,
                    physical_table_scan.table.name.l,
                    result_column_info.name.o
                ),
                ..Default::default()
            });
        }
    }
    // table scan (row_id) -> (not null column)
    physical_table_scan.columns.make_mut()[0] = result_column_info;
    physical_table_scan.sp.schema_mut().columns[0] = Arc::clone(&result_column);
    // agg arg count(1) -> count(not null column)
    let arg = Arc::new(Expr::Column((*result_column).clone()));
    for agg_func in agg_funcs {
        let Expr::Constant(const_expr) = &*agg_func.args[0] else {
            return;
        };
        // count(null) shouldn't be rewritten
        if const_expr.value.is_null() {
            continue;
        }
        agg_func.args[0] = Arc::clone(&arg);
    }
}

/// Only for MPP(Window<-[Sort]<-ExchangeReceiver<-ExchangeSender).
///
/// ```text
/// TiFlashFineGrainedShuffleStreamCount:
/// < 0: fine grained shuffle is disabled.
/// > 0: use TiFlashFineGrainedShuffleStreamCount as stream count.
/// == 0: use TiFlashMaxThreads as stream count when it's greater than 0. Otherwise set status as uninitialized.
/// ```
// go: handleFineGrainedShuffle L1 [M-CTX]
fn handle_fine_grained_shuffle(ctx: &PlanCtx<'_>, plan: &PhysicalPlanRef) {
    let mut stream_count = ctx.vars.tiflash_fine_grained_shuffle_stream_count;
    if stream_count < 0 {
        return;
    }
    if stream_count == 0 && ctx.vars.tiflash_max_threads > 0 {
        stream_count = ctx.vars.tiflash_max_threads;
    }
    // use two separate cluster info to avoid grpc calls cost (the stream count info is
    // only read by the MPP arm of setupFineGrainedShuffle)
    let _ = stream_count;
    setup_fine_grained_shuffle(plan);
}

/// `setupFineGrainedShuffle`: only a table reader whose table plan is a
/// `PhysicalExchangeSender` (MPP, DEF.MPP, not ported) is set up; no plan has one yet, so
/// the walk changes nothing.
// go: setupFineGrainedShuffle L2 (the ExchangeSender arm comes with MPP, DEF.MPP)
fn setup_fine_grained_shuffle(plan: &PhysicalPlanRef) {
    if plan.kind() == PhysicalKind::TableReader {
        // if _, isExchangeSender := tableReader.tablePlan.(*PhysicalExchangeSender): not a
        // ported operator.
        return;
    }
    for child in plan.children() {
        setup_fine_grained_shuffle(child);
    }
}

/// propagateProbeParents doesn't affect the execution plan, it only sets the probeParents field of a PhysicalPlan.
/// It's for handling the inconsistency between row count in the statsInfo and the recorded actual row count. Please
/// see comments in PhysicalPlan for details.
///
/// Probe parents are records of the parent's type and outer child (`ProbeParent`, not the
/// parent's `Arc`: see the optimizer spec D09.13).
// go: propagateProbeParents L1 [M-PLAN]
pub(crate) fn propagate_probe_parents(plan: &mut PhysicalPlanRef, probe_parents: &[ProbeParent]) {
    if plan.base_physical().probe_parents().is_empty() && probe_parents.is_empty() {
        // Go's SetProbeParents(nil) on a node that has none: nothing to write (and no copy
        // of a shared node).
    } else {
        make_mut_plan(plan).set_probe_parents(probe_parents.to_vec());
    }
    if matches!(
        plan.kind(),
        PhysicalKind::Apply
            | PhysicalKind::IndexJoin
            | PhysicalKind::IndexHashJoin
            | PhysicalKind::IndexMergeJoin
    ) {
        let inner_idx = probe_parent_inner_child_idx(plan.as_ref());
        let outer_idx = 1 - inner_idx;
        let outer = &plan.children()[outer_idx];
        // The core logic of this method:
        // Record every Apply and Index Join we met, record it in a slice, and set it in their inner children.
        let mut new_parents = Vec::with_capacity(probe_parents.len() + 1);
        new_parents.extend(probe_parents.iter().cloned());
        new_parents.push(ProbeParent {
            kind: plan.kind(),
            outer_child_id: outer.id(),
            outer_child_stats: outer.stats_info().cloned(),
        });
        let mut children = plan.children().to_vec();
        propagate_probe_parents(&mut children[outer_idx], probe_parents);
        propagate_probe_parents(&mut children[inner_idx], &new_parents);
        let unchanged = children
            .iter()
            .zip(plan.children())
            .all(|(a, b)| Arc::ptr_eq(a, b));
        if !unchanged {
            make_mut_plan(plan).set_children(children);
        }
        return;
    }
    if plan.kind() == PhysicalKind::TableReader {
        if probe_parents.is_empty() && !has_probe_parents_below(plan) {
            // SetProbeParents(nil) everywhere below: nothing to write.
            return;
        }
        rewrite_table_plan(plan, |mut table_plan| {
            propagate_probe_parents(&mut table_plan, probe_parents);
            Ok(table_plan)
        })
        .expect("propagating probe parents does not fail");
        return;
    }
    if plan.kind() == PhysicalKind::IndexReader {
        if probe_parents.is_empty() && !has_probe_parents_below(plan) {
            return;
        }
        rewrite_index_plan(plan, |mut index_plan| {
            propagate_probe_parents(&mut index_plan, probe_parents);
            Ok(index_plan)
        })
        .expect("propagating probe parents does not fail");
        return;
    }
    if plan.kind() == PhysicalKind::IndexLookUpReader {
        if probe_parents.is_empty() && !has_probe_parents_below(plan) {
            return;
        }
        rewrite_index_look_up_plans(
            plan,
            |mut index_plan| {
                propagate_probe_parents(&mut index_plan, probe_parents);
                Ok(index_plan)
            },
            |mut table_plan| {
                propagate_probe_parents(&mut table_plan, probe_parents);
                Ok(table_plan)
            },
        )
        .expect("propagating probe parents does not fail");
        return;
    }
    if plan.kind() == PhysicalKind::IndexMergeReader {
        if probe_parents.is_empty() && !has_probe_parents_below(plan) {
            return;
        }
        rewrite_index_merge_plans(
            plan,
            |mut partial_plan| {
                propagate_probe_parents(&mut partial_plan, probe_parents);
                Ok(partial_plan)
            },
            |mut table_plan| {
                propagate_probe_parents(&mut table_plan, probe_parents);
                Ok(table_plan)
            },
        )
        .expect("propagating probe parents does not fail");
        return;
    }
    map_children(plan, |mut child| {
        propagate_probe_parents(&mut child, probe_parents);
        child
    });
}

/// `join.getInnerChildIdx()` of an apply or index join.
// glue: M-IFACE (Go's interface{ getInnerChildIdx() int } assertion)
fn probe_parent_inner_child_idx(p: &dyn PhysicalPlan) -> usize {
    use crate::core::physical_plans::{
        PhysicalApply, PhysicalIndexHashJoin, PhysicalIndexJoin, PhysicalIndexMergeJoin,
    };
    let any = p.as_any();
    let idx = if let Some(a) = any.downcast_ref::<PhysicalApply>() {
        a.hash_join.base_join.inner_child_idx
    } else if let Some(j) = any.downcast_ref::<PhysicalIndexJoin>() {
        j.get_inner_child_idx()
    } else if let Some(j) = any.downcast_ref::<PhysicalIndexHashJoin>() {
        j.get_inner_child_idx()
    } else {
        any.downcast_ref::<PhysicalIndexMergeJoin>()
            .expect("an apply or index join")
            .get_inner_child_idx()
    };
    idx as usize
}

/// Whether a node of the reader's pushed-down plan has probe parents (to clear).
// glue: the no-write shortcut of propagateProbeParents (N1 §3.4)
fn has_probe_parents_below(plan: &PhysicalPlanRef) -> bool {
    let mut found = false;
    let mut check = |p: &PhysicalPlanRef| {
        if !found {
            iterate_physical_plan(p, &mut |node| {
                found |= !node.base_physical().probe_parents().is_empty();
                !found
            });
        }
    };
    if let Some(tr) = plan.as_any().downcast_ref::<PhysicalTableReader>() {
        if let Some(p) = tr.table_plan.as_ref() {
            check(p);
        }
    } else if let Some(ir) = plan
        .as_any()
        .downcast_ref::<crate::core::physical_plans::PhysicalIndexReader>()
    {
        if let Some(p) = ir.index_plan.as_ref() {
            check(p);
        }
    } else if let Some(ilr) = plan
        .as_any()
        .downcast_ref::<crate::core::physical_plans::PhysicalIndexLookUpReader>()
    {
        if let Some(p) = ilr.index_plan.as_ref() {
            check(p);
        }
        if let Some(p) = ilr.table_plan.as_ref() {
            check(p);
        }
    } else if let Some(imr) = plan
        .as_any()
        .downcast_ref::<crate::core::physical_plans::PhysicalIndexMergeReader>()
    {
        for p in &imr.partial_plans {
            check(p);
        }
        if let Some(p) = imr.table_plan.as_ref() {
            check(p);
        }
    }
    found
}

/// `enableParallelApply`: enables parallel execution for `PhysicalApply` when all three
/// parallel-apply constraints hold.
// go: enableParallelApply L1 [M-CTX, M-PLAN]
fn enable_parallel_apply(ctx: &PlanCtx<'_>, mut plan: PhysicalPlanRef) -> PhysicalPlanRef {
    if !ctx.vars.enable_parallel_apply {
        return plan;
    }
    // the parallel apply has three limitation:
    // 1. the parallel implementation now cannot keep order;
    // 2. the inner child has to support clone;
    // 3. if one Apply is in the inner side of another Apply, it cannot be parallel, for example:
    //		The topology of 3 Apply operators are A1(A2, A3), which means A2 is the outer child of A1
    //		while A3 is the inner child. Then A1 and A2 can be parallel and A3 cannot.
    if plan.kind() == PhysicalKind::Apply {
        use crate::core::physical_plans::{PhysicalApply, safe_clone};
        let (inner_idx, outer_idx, no_order, clone_err, outer_child) = {
            let apply = plan
                .as_any()
                .downcast_ref::<PhysicalApply>()
                .expect("PhysicalApply");
            let inner_idx = apply.hash_join.base_join.inner_child_idx as usize;
            let outer_idx = 1 - inner_idx;
            let no_order = apply
                .get_child_req_props(outer_idx as isize)
                .is_none_or(|p| p.sort_items.is_empty()); // limitation 1
            let clone_err = safe_clone(apply.children()[inner_idx].as_ref()).err(); // limitation 2
            (
                inner_idx,
                outer_idx,
                no_order,
                clone_err,
                Arc::clone(&apply.children()[outer_idx]),
            )
        };
        let _ = inner_idx;
        let support_clone = clone_err.is_none();
        if no_order && support_clone {
            let apply = make_mut_plan(&mut plan)
                .as_any_mut()
                .downcast_mut::<PhysicalApply>()
                .expect("PhysicalApply");
            apply.concurrency = ctx.vars.executor_concurrency.max(0) as usize;
        } else if let Some(err) = clone_err {
            ctx.vars
                .stmt_ctx()
                .append_warning(tidb_base::errors::new_no_stack_error(format!(
                    "Some apply operators can not be executed in parallel: {err}"
                )));
        } else {
            ctx.vars
                .stmt_ctx()
                .append_warning(tidb_base::errors::new_no_stack_error(
                    "Some apply operators can not be executed in parallel",
                ));
        }
        // because of the limitation 3, we cannot parallelize Apply operators in this Apply's inner size,
        // so we only invoke recursively for its outer child.
        let new_outer = enable_parallel_apply(ctx, outer_child);
        make_mut_plan(&mut plan).set_child(outer_idx as isize, new_outer);
        return plan;
    }
    map_children(&mut plan, |child| enable_parallel_apply(ctx, child));
    plan
}

/// LogicalOptimizeTest is just exported for test.
// go: LogicalOptimizeTest L1 [M-CTX]
pub fn logical_optimize_test(
    ctx: &mut PlanCtx<'_>,
    flag: u64,
    logic: PlanId,
) -> Result<PlanId, Error> {
    logical_optimize(ctx, flag, logic)
}

/// `logicalOptimize`. Go's `optInteractionRuleList` is an empty map, so no rule runs a
/// second time (the "again" list stays empty).
// go: logicalOptimize L1 [M-CTX]
pub fn logical_optimize(ctx: &mut PlanCtx<'_>, flag: u64, logic: PlanId) -> Result<PlanId, Error> {
    let _trace_guard = if ctx.vars.stmt_ctx().enable_optimizer_debug_trace {
        Some(tidb_sessionctx::debugtrace::enter_context_common(
            ctx.vars.stmt_ctx(),
            "github.com/pingcap/tidb/pkg/planner/core.logicalOptimize",
        ))
    } else {
        None
    };
    let mut opt = default_logical_optimize_option();
    let logical_tracer = if ctx.vars.stmt_ctx().enable_optimize_trace {
        let opt_tracer = Arc::new(parking_lot::Mutex::new(
            tidb_execdetails::tracing::opt_trace::OptimizeTracer::default(),
        ));
        ctx.vars.stmt_ctx_mut().optimize_tracer = Some(opt_tracer);
        let tracer = Arc::new(parking_lot::Mutex::new(
            tidb_execdetails::tracing::opt_trace::LogicalOptimizeTracer::new(),
        ));
        opt.with_enable_optimize_tracer(Some(Arc::clone(&tracer)));
        Some(tracer)
    } else {
        None
    };
    let res: Result<PlanId, Error> = (|| {
        let mut logic = logic;
        let disabled_rules: Option<HashSet<String>> = {
            let guard = DEFAULT_DISABLED_LOGICAL_RULES_LIST.read();
            (!guard.is_empty()).then(|| guard.clone())
        };
        for (i, rule) in opt_rule_list().into_iter().enumerate() {
            // The order of flags is same as the order of optRule in the list.
            // We use a bitmask to record which opt rules should be used. If the i-th bit is 1, it means we should
            // apply i-th optimizing rule.
            if flag & (1 << i) == 0
                || disabled_rules
                    .as_ref()
                    .is_some_and(|set| set.contains(rule.name()))
            {
                continue;
            }
            if !opt.tracer_is_nil() {
                let trace = crate::logicalop::base_logical_plan::build_plan_trace(ctx, logic)?;
                opt.append_before_rule_optimize(i as isize, rule.name(), || trace);
            }
            let (new_logic, _plan_changed) = rule.optimize(ctx, logic, &opt)?;
            logic = new_logic;
            // Compute interaction rules that should be optimized again: optInteractionRuleList
            // is empty.
        }

        // Trigger the interaction rule: the again list is empty.

        if !opt.tracer_is_nil() {
            let trace = crate::logicalop::base_logical_plan::build_plan_trace(ctx, logic)?;
            opt.record_final_logical_plan(|| trace);
        }
        Ok(logic)
    })();
    if let Some(tracer) = logical_tracer
        && let Some(opt_tracer) = ctx.vars.stmt_ctx().optimize_tracer.as_ref()
    {
        opt_tracer.lock().logical = Some(tracer.lock().clone());
    }
    res
}

/// DefaultDisabledLogicalRulesList indicates the logical rules which should be banned.
///
/// Go fills it from `mysql.opt_rule_blacklist` when the domain loads (D06.5); the new
/// stack does not load that table yet, so the list is empty (recorded in the spec).
pub static DEFAULT_DISABLED_LOGICAL_RULES_LIST: LazyLock<RwLock<HashSet<String>>> =
    LazyLock::new(|| RwLock::new(HashSet::new()));

// go: isLogicalRuleDisabled L1
#[allow(dead_code)]
fn is_logical_rule_disabled(r: &dyn LogicalOptRule) -> bool {
    DEFAULT_DISABLED_LOGICAL_RULES_LIST
        .read()
        .contains(r.name())
}

/// `physicalOptimize`: the statistics derivation (`RecursiveDeriveStats`),
/// `preparePossibleProperties`, FindBestTask (D10.2), `ResolveIndices` (D10.9) and the plan
/// cost.
///
/// The memo of FindBestTask ([`TaskMap`], Go's `taskMap` on every logical plan) is created
/// here and dropped before the best plan is written (N1 §3 item 9.3): the plan is moved out
/// of the best task and the memo, so `ResolveIndices` and `postOptimize` write the nodes in
/// place (no `clone_node`).
/// Returns `true` when `p` is a deterministic single-path `SHOW` plan (only `LogicalShow` /
/// `LogicalShowDDLJobs` leaves wrapped in `Selection` / `Projection` / `Sort` / `Limit` / `TopN`),
/// whose physical plan is completely independent of `tidb_cost_model_version` (zero `DataSource`,
/// index choice, or join reorder). Allows `SHOW VARIABLES` / `SHOW TABLES` etc. to run normally
/// after `SET tidb_cost_model_version = 1` while keeping `SELECT` and `EXPLAIN` under `EXC.B`.
// glue: bypass cost-model-v1 EXC.B check for pure metadata SHOW plans without DataSource
fn is_pure_show_plan(ctx: &PlanCtx<'_>, p: PlanId) -> bool {
    let node = ctx.arena.get(p);
    match node.kind() {
        LogicalKind::Show | LogicalKind::ShowDDLJobs => true,
        LogicalKind::Selection
        | LogicalKind::Projection
        | LogicalKind::Sort
        | LogicalKind::Limit
        | LogicalKind::TopN => {
            let children = node.children();
            !children.is_empty() && children.iter().all(|&c| is_pure_show_plan(ctx, c))
        }
        _ => false,
    }
}

// go: physicalOptimize L1 [M-CTX]
pub fn physical_optimize(
    ctx: &mut PlanCtx<'_>,
    logic: PlanId,
    plan_counter: &mut i64,
) -> Result<(PhysicalPlanRef, f64), Error> {
    let _trace_guard = if ctx.vars.stmt_ctx().enable_optimizer_debug_trace {
        Some(tidb_sessionctx::debugtrace::enter_context_common(
            ctx.vars.stmt_ctx(),
            "github.com/pingcap/tidb/pkg/planner/core.physicalOptimize",
        ))
    } else {
        None
    };
    crate::logicalop::base_logical_plan::recursive_derive_stats(ctx, logic, &[])?;

    crate::core::property_cols_prune::prepare_possible_properties(ctx, logic);

    let prop = PhysicalProperty {
        task_tp: crate::property::RootTaskType,
        expected_cnt: f64::MAX,
        ..Default::default()
    };

    let mut opt = default_physical_optimize_option();
    let physical_tracer = if ctx.vars.stmt_ctx().enable_optimize_trace {
        let tracer = Arc::new(parking_lot::Mutex::new(
            tidb_execdetails::tracing::opt_trace::PhysicalOptimizeTracer::new(),
        ));
        opt.with_enable_optimize_tracer(Some(Arc::clone(&tracer)));
        Some(tracer)
    } else {
        None
    };

    // Scope guard so pure metadata `SHOW` plans never leak a temporary cost-model-v2 override
    // across early error returns or unwinds.
    struct CostModelVersionGuard<'a, 'b> {
        ctx: &'a mut PlanCtx<'b>,
        saved: Option<i64>,
    }
    impl Drop for CostModelVersionGuard<'_, '_> {
        fn drop(&mut self) {
            if let Some(prev) = self.saved {
                self.ctx.vars.cost_model_version = prev;
            }
        }
    }

    ctx.vars.stmt_ctx_mut().task_map_bak_ts = 0;
    let mut memo = TaskMap::new();
    let mut counter = PlanCounterTp(*plan_counter);
    let override_cost_ver = ctx.vars.cost_model_version != super::plan_cost_ver1::modelVer2
        && is_pure_show_plan(ctx, logic);
    let cost_guard = CostModelVersionGuard {
        saved: override_cost_ver.then_some(ctx.vars.cost_model_version),
        ctx,
    };
    if override_cost_ver {
        cost_guard.ctx.vars.cost_model_version = super::plan_cost_ver1::modelVer2;
    }
    let r =
        crate::base::find_best_task(cost_guard.ctx, logic, &mut memo, &prop, &mut counter, &opt);
    *plan_counter = counter.0;
    let (t, _) = r?;
    // The memo holds the best task of every node: drop it before writing the plan.
    drop(memo);
    if *plan_counter > 0 {
        cost_guard
            .ctx
            .vars
            .stmt_ctx()
            .append_warning(tidb_base::errors::new_no_stack_error(
                "The parameter of nth_plan() is out of range",
            ));
    }
    if t.invalid() {
        let mut err_msg = "Can't find a proper physical plan for this query".to_owned();
        if config::get_global_config().disaggregated_tiflash
            && !cost_guard.ctx.vars.is_mpp_allowed()
        {
            err_msg += ": cop and batchCop are not allowed in disaggregated tiflash mode, you should turn on tidb_allow_mpp switch";
        }
        return Err(tidb_base::dbterror::plannererrors::ErrInternal
            .gen_with_stack_by_args(vec![tidb_base::gofmt::Arg::from(err_msg)]));
    }

    // Move the plan out of the task (and drop the task) before writing it.
    let mut plan = take_task_plan(t);
    make_mut_plan(&mut plan).resolve_indices(cost_guard.ctx)?;
    let cost = crate::core::plan_cost_ver2::get_plan_cost_impl(
        cost_guard.ctx,
        &*plan,
        crate::property::RootTaskType,
        &crate::util::optimizetrace::new_default_plan_cost_option(),
    )?;
    drop(cost_guard);
    if let Some(tracer) = physical_tracer {
        let final_trace = plan.build_plan_trace(ctx);
        let mut guard = tracer.lock();
        guard.record_final_plan_trace(&final_trace);
        let opt_tracer = ctx
            .vars
            .stmt_ctx_mut()
            .optimize_tracer
            .get_or_insert_with(|| {
                Arc::new(parking_lot::Mutex::new(
                    tidb_execdetails::tracing::opt_trace::OptimizeTracer::default(),
                ))
            });
        opt_tracer.lock().physical = Some(guard.clone());
    }
    Ok((plan, cost))
}

/// `t.Plan()` of the best task, moved out of it (the task is dropped).
// glue: N1 §3 item 9.3 (the best plan leaves the task before it is written)
fn take_task_plan(t: Task) -> PhysicalPlanRef {
    let plan = match t {
        Task::Root(mut rt) => rt.take_plan(),
        Task::Cop(c) => c.into_plan(),
        Task::Mpp(m) => m.p,
    };
    plan.expect("the best task's plan")
}

/// avoidColumnEvaluatorForProjBelowUnion sets AvoidColumnEvaluator to true for the projection operator which is a child of Union operator.
// go: avoidColumnEvaluatorForProjBelowUnion L1 [M-PLAN]
fn avoid_column_evaluator_for_proj_below_union(mut p: PhysicalPlanRef) -> PhysicalPlanRef {
    let mut needs_update = false;
    iterate_physical_plan(&p, &mut |node| {
        if node.kind() == PhysicalKind::UnionAll {
            for ch in node.children() {
                if let Some(proj) = ch
                    .as_any()
                    .downcast_ref::<crate::core::physical_plans::PhysicalProjection>()
                    && !proj.avoid_column_evaluator
                {
                    needs_update = true;
                }
            }
        }
        !needs_update
    });
    if !needs_update {
        return p;
    }
    rewrite_avoid_column_evaluator_for_proj_below_union(&mut p);
    p
}

// glue: in-place child traversal for avoid_column_evaluator_for_proj_below_union
fn rewrite_avoid_column_evaluator_for_proj_below_union(p: &mut PhysicalPlanRef) {
    let is_union = p.kind() == PhysicalKind::UnionAll;
    let node = crate::physicalop::make_mut_plan(p);
    for ch in node.children_mut() {
        if is_union
            && ch.kind() == PhysicalKind::Projection
            && let Some(proj) = crate::physicalop::make_mut_plan(ch)
                .as_any_mut()
                .downcast_mut::<crate::core::physical_plans::PhysicalProjection>()
        {
            proj.avoid_column_evaluator = true;
        }
        rewrite_avoid_column_evaluator_for_proj_below_union(ch);
    }
}

/// eliminateUnionScanAndLock set lock property for PointGet and BatchPointGet and eliminates UnionScan and Lock.
///
/// `PhysicalLock` is not ported (the locking read, write path X); `PhysicalUnionScan` above a
/// `PointGetPlan` or `BatchPointGetPlan` is eliminated here (`optimizer.go:1125`).
// go: eliminateUnionScanAndLock L2 (PhysicalLock is write path X)
fn eliminate_union_scan_and_lock(
    ctx: &PlanCtx<'_>,
    p: PhysicalPlanRef,
) -> Result<PhysicalPlanRef, Error> {
    let _ = ctx;
    let mut point_get = false;
    let mut batch_point_get = false;
    let mut union_scan_id: Option<i32> = None;
    iterate_physical_plan(&p, &mut |p| {
        if p.children().len() > 1 {
            return false;
        }
        match p.kind() {
            PhysicalKind::PointGet => point_get = true,
            PhysicalKind::BatchPointGet => batch_point_get = true,
            PhysicalKind::UnionScan => union_scan_id = Some(p.id()),
            _ => {}
        }
        true
    });
    if !point_get && !batch_point_get {
        return Ok(p);
    }
    let Some(us_id) = union_scan_id else {
        return Ok(p);
    };
    Ok(transform_physical_plan(p, &mut |node| {
        if node.kind() == PhysicalKind::UnionScan && node.id() == us_id {
            return Arc::clone(&node.children()[0]);
        }
        node
    }))
}

// go: iteratePhysicalPlan L1
fn iterate_physical_plan(p: &PhysicalPlanRef, f: &mut dyn FnMut(&dyn PhysicalPlan) -> bool) {
    if !f(&**p) {
        return;
    }
    for child in p.children() {
        iterate_physical_plan(child, f);
    }
}

/// `transformPhysicalPlan`: post-order transform over a physical plan tree (`optimizer.go:1185`).
// go: transformPhysicalPlan L1 [M-PLAN]
fn transform_physical_plan(
    mut p: PhysicalPlanRef,
    f: &mut dyn FnMut(PhysicalPlanRef) -> PhysicalPlanRef,
) -> PhysicalPlanRef {
    map_children(&mut p, |child| transform_physical_plan(child, f));
    f(p)
}

/// existsCartesianProduct reports whether the plan has a join without equal conditions.
// go: existsCartesianProduct L1 [M-PLAN]
fn exists_cartesian_product(ctx: &PlanCtx<'_>, p: PlanId) -> bool {
    if let Some(join) = ctx.arena.downcast_ref::<LogicalJoin>(p)
        && join.equal_conditions.is_empty()
    {
        return join.join_type == JoinType::InnerJoin
            || join.join_type == JoinType::LeftOuterJoin
            || join.join_type == JoinType::RightOuterJoin;
    }
    for &child in ctx.arena.get(p).children() {
        if exists_cartesian_product(ctx, child) {
            return true;
        }
    }
    false
}

// go: disableReuseChunkIfNeeded L1 [M-CTX]
fn disable_reuse_chunk_if_needed(ctx: &mut PlanCtx<'_>, plan: &PhysicalPlanRef) {
    if !ctx.vars.is_alloc_valid() {
        return;
    }
    let (disable_reuse_chunk, continue_iterating) =
        check_skip_reuse_chunk_for_overlong_type(ctx, plan);
    if disable_reuse_chunk || !continue_iterating {
        return;
    }
    for child in plan.children() {
        disable_reuse_chunk_if_needed(ctx, child);
    }
}

/// checkSkipReuseChunkForOverlongType walks the root-side physical plan tree top-down and stops at
/// the first reader / point get boundary. Only those operators materialize rows into the reusable
/// chunk owned by the current statement, so higher-level physical operators only decide whether the
/// traversal should continue.
///
/// The index merge reader is not a ported operator.
// go: checkSkipReuseChunkForOverlongType L1
fn check_skip_reuse_chunk_for_overlong_type(
    ctx: &mut PlanCtx<'_>,
    plan: &PhysicalPlanRef,
) -> (bool, bool) {
    match plan.kind() {
        PhysicalKind::TableReader
        | PhysicalKind::IndexReader
        | PhysicalKind::IndexLookUpReader
        | PhysicalKind::IndexMergeReader
        | PhysicalKind::PointGet
        | PhysicalKind::BatchPointGet => {
            if should_skip_reuse_chunk_for_physical_plan(ctx, &**plan) {
                ctx.vars.clear_alloc(None, false);
                return (true, false);
            }
        }
        // Other physical operators do not read data, so we can continue to iterate.
        _ => return (false, true),
    }
    // Once we reach a reader / point get, its children are nil or stay on the coprocessor side, so
    // no other root-side operator can affect the reusable-chunk decision.
    (false, false)
}

/// MaxMemoryLimitForOverlongType is the memory limit for overlong type column check.
/// Why is it not 128 ?
/// Because many customers allocate a portion of memory to their management programs,
/// the actual amount of usable memory does not align to 128GB.
/// TODO: We are also lacking test data for instances with less than 128GB of memory, so we need to plan the rules here.
/// TODO: internal sql can force to use chunk reuse if we ensure the memory usage is safe.
/// TODO: We can consider the limit/Topn in the future.
pub const MAX_MEMORY_LIMIT_FOR_OVERLONG_TYPE: u64 = 120 * (1 << 30);
/// `maxFlenForOverlongType`.
const MAX_FLEN_FOR_OVERLONG_TYPE: i64 = mysql::MaxBlobWidth as i64 * 2;

/// shouldSkipReuseChunkForPhysicalPlan checks whether one reader / point get should skip chunk reuse
/// because of overlong output columns. The decision is based on retained reusable-chunk memory rather
/// than full query output size.
///
/// For readers with trusted row-count stats, we estimate:
///
/// ```text
/// average size of overlong columns * min(estimated row count, MaxChunkSize)
/// ```
///
/// All relaxed paths first require server memory >= MaxMemoryLimitForOverlongType; otherwise chunk
/// reuse is unconditionally disabled. Point gets and batch point gets have an exact operator-level
/// row bound, while non-point readers only take the relaxed path when row-count stats are trusted.
/// Only readers with trusted row-count stats use observed average sizes.
// go: shouldSkipReuseChunkForPhysicalPlan L1 [M-CTX]
fn should_skip_reuse_chunk_for_physical_plan(ctx: &PlanCtx<'_>, plan: &dyn PhysicalPlan) -> bool {
    let schema = plan.schema();
    let mut total_flen: i64 = 0;
    let mut overlong_columns: Vec<Arc<Column>> = Vec::with_capacity(schema.columns.len());
    for column in &schema.columns {
        match column.ret_type.get_type() {
            mysql::TypeLongBlob
            | mysql::TypeBlob
            | mysql::TypeJSON
            | mysql::TypeTiDBVectorFloat32 => {
                // These types are still treated as unbounded here, so keep the old conservative behavior.
                return true;
            }
            mysql::TypeVarString
            | mysql::TypeVarchar
            | mysql::TypeTinyBlob
            | mysql::TypeMediumBlob => {
                // if the column is varchar and the length of
                // the column is defined to be more than 1000,
                // the column is considered a large type and
                // disable chunk_reuse.
                if column.ret_type.get_flen() <= 1000 {
                    continue;
                }
                total_flen += column.ret_type.get_flen() as i64;
                overlong_columns.push(Arc::clone(column));
            }
            _ => {}
        }
    }
    if total_flen == 0 {
        return false;
    }
    !allow_reuse_chunk_for_overlong_type(ctx, plan, &overlong_columns, total_flen)
}

/// allowReuseChunkForOverlongType applies the relaxed rule for bounded overlong columns. It first
/// checks the host-memory gate, then estimates the retained memory of one reusable chunk instead of
/// the whole result set.
// go: allowReuseChunkForOverlongType L1 [M-CTX]
fn allow_reuse_chunk_for_overlong_type(
    ctx: &PlanCtx<'_>,
    plan: &dyn PhysicalPlan,
    overlong_columns: &[Arc<Column>],
    total_flen: i64,
) -> bool {
    let total_memory = match tidb_memory::meminfo::mem_total() {
        Ok(m) => m,
        Err(_) => return false,
    };
    if total_memory == 0 || total_memory < MAX_MEMORY_LIMIT_FOR_OVERLONG_TYPE {
        return false;
    }
    let (estimated_rows, has_trusted_stats) = estimate_reusable_chunk_rows_for_overlong_type(plan);
    if estimated_rows <= 0.0 {
        // Without a trusted row bound, keep the old conservative behavior for non-point readers.
        return false;
    }

    // Estimate the retained reusable chunk size as rows per chunk * bytes per row.
    let mut rows_per_reusable_chunk = estimated_rows;
    if plan.kind() != PhysicalKind::PointGet {
        rows_per_reusable_chunk = rows_per_reusable_chunk.min(ctx.vars.max_chunk_size as f64);
    }

    let stats_info = plan.stats_info();
    let mut estimated_bytes_per_row = total_flen as f64;
    if has_trusted_stats && has_usable_overlong_type_size_stats(stats_info, overlong_columns) {
        // Real stats let us use the observed average size instead of the schema worst case.
        estimated_bytes_per_row =
            get_avg_row_size(stats_info.expect("checked above"), overlong_columns);
    }
    let estimated_reusable_chunk_bytes = rows_per_reusable_chunk * estimated_bytes_per_row;
    estimated_reusable_chunk_bytes <= MAX_FLEN_FOR_OVERLONG_TYPE as f64
}

// go: hasUsableOverlongTypeSizeStats L1
fn has_usable_overlong_type_size_stats(
    stats_info: Option<&Arc<StatsInfo>>,
    overlong_columns: &[Arc<Column>],
) -> bool {
    let Some(stats_info) = stats_info else {
        return false;
    };
    let Some(hist_coll) = &stats_info.hist_coll else {
        return false;
    };
    if hist_coll.pseudo || hist_coll.realtime_count == 0 || hist_coll.col_num() == 0 {
        return false;
    }
    for column in overlong_columns {
        let Some(col_stats) = hist_coll.get_col(column.unique_id) else {
            return false;
        };
        // Keep the schema-level fallback when this column would still fall back to EstimateTypeWidth.
        if !col_stats.is_handle
            && col_stats.histogram.tot_col_size == 0
            && col_stats.histogram.null_count != hist_coll.realtime_count
        {
            return false;
        }
    }
    true
}

/// estimateReusableChunkRowsForOverlongType returns the row bound used by the reusable-chunk memory
/// estimate together with a flag indicating whether the caller may use observed average row sizes.
/// Point gets and batch point gets have an exact operator-level row bound. Non-point readers only
/// enter the relaxed path when row-count stats are trusted.
// go: estimateReusableChunkRowsForOverlongType L1
fn estimate_reusable_chunk_rows_for_overlong_type(plan: &dyn PhysicalPlan) -> (f64, bool) {
    let Some(stats_info) = plan.stats_info() else {
        return (0.0, false);
    };
    if stats_info.row_count <= 0.0 {
        return (0.0, false);
    }

    match plan.kind() {
        PhysicalKind::PointGet => (stats_info.row_count.ceil(), true),
        PhysicalKind::BatchPointGet => match &stats_info.hist_coll {
            Some(h) if !h.pseudo => (stats_info.row_count.ceil(), true),
            _ => (stats_info.row_count.ceil(), false),
        },
        PhysicalKind::TableReader
        | PhysicalKind::IndexReader
        | PhysicalKind::IndexLookUpReader
        | PhysicalKind::IndexMergeReader => {
            // Non-point readers only take the relaxed path when row-count stats are trusted.
            match &stats_info.hist_coll {
                Some(h) if !h.pseudo && h.realtime_count != 0 && h.col_num() != 0 => {
                    (stats_info.row_count.ceil(), true)
                }
                _ => (0.0, false),
            }
        }
        _ => (0.0, false),
    }
}

/// `BuildLogicalPlanForTest`: the plan builder with plan / column ids from 0 (the replays
/// do the same in their harness).
// go: BuildLogicalPlanForTest L1
pub fn build_logical_plan_for_test<'ast>(
    ctx: &mut PlanCtx<'_>,
    node: &'ast Stmt,
    builder: &mut crate::core::planbuilder::PlanBuilder<'ast>,
) -> Result<PlanId, Error> {
    ctx.vars.state.plan_id.0.store(0, Ordering::SeqCst);
    ctx.vars.state.plan_column_id.0.store(0, Ordering::SeqCst);
    let p = builder.build(ctx, node)?;
    crate::core::recheck_cte::recheck_cte(&ctx.arena, p);
    Ok(p)
}

/// The arena node of `constant_propagation`, for the solver (`currentPlan.ConstantPropagation`).
// glue: N1 (interface dispatch of ConstantPropagation, whose first argument is the parent, not the node)
pub fn dispatch_constant_propagation(
    ctx: &mut PlanCtx<'_>,
    p: PlanId,
    parent: Option<PlanId>,
    current_child_idx: usize,
    opt: &LogicalOptimizeOp,
) -> Result<Option<PlanId>, Error> {
    with_detached(ctx, p, |node, ctx| {
        node.constant_propagation(ctx, p, parent, current_child_idx, opt)
    })
}
