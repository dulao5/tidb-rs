//! go-file: pkg/planner/optimize.go
//! go-file: pkg/parser/ast/util.go
//!
//! Go package `pkg/planner`: `Optimize`, the entry point the compiler calls, and the
//! optimizer driver around it (block D09.13): the statement hints (D13.3), the fast plan
//! (`TryFastPlan`, D10.8), the plan cache (D13.1, prepared statements: `OptimizeExecStmt`),
//! then `optimize`, which builds the logical plan (`PlanBuilder.Build`) and runs
//! `DoOptimize` (`core::optimizer`).
//!
//! The planning context (`PlanCtx`) is built by the caller from the session's parts
//! ([`crate::planctx::SessionPlanCtx`]); PREPARE (`GeneratePlanCacheStmtWithAST`) builds its
//! plan with the same context.
//!
//! Boundaries on the way (each explicit, see the spec `specs/D09.13-optimizer/spec.md`):
//! global SQL bindings (`D13.2`) are read from `mysql.bind_info`, matched, and applied via
//! `hint::bind_hint` (failing closed with `blocked-by:D13.2` only while the initial
//! `mysql.bind_info` load is pending or when a binding uses an unported AST), the cascades
//! planner (D09.17), and the debug trace.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use tidb_base::Error;
use tidb_base::blocked::{blocked, blocked_by};
use tidb_base::dbterror::plannererrors::{
    ErrNotHintUpdatable, ErrSQLInReadOnlyMode, ErrUnresolvedHintName,
};
use tidb_base::gofmt::Arg;
use tidb_base::kv;
use tidb_base::mysql::SQLMode;
use tidb_parser::ast::{ExecuteStmt, SelectLockType, SelectStmt, SetOprNode, Stmt};
use tidb_parser::model::CIStr;
use tidb_sessionctx::variable::names::TiDBDisableTxnAutoRetry;
use tidb_sessionctx::variable::session::SessionVars;
use tidb_sessionctx::variable::tidb_vars::{RestrictedReadOnly, VarTiDBSuperReadOnly};
use tidb_sessionctx::variable::variable::get_sys_var;
use tidb_sessionctx::variable::varsutil::tidb_opt_on;
use tidb_types::explain_format::ExplainFormatPlanCache;
use tidb_types::field_name::NameSlice;

use crate::base::PhysicalPlan;
use crate::core::common_plans::Execute;
use crate::core::optimizer::{
    check_privilege_with_tmp_filter, check_table_lock, check_table_mode, do_optimize_plan,
};
use crate::core::plan_cache::{
    get_param_sql_from_ast, get_plan_from_plan_cache_with_privs, params_to_expressions,
    parse_parameterized_sql_with_markers, set_parameter_values_into_sctx,
};
use crate::core::plan_cache_utils::{
    InfoSchemaLookup, PlanCacheStmt, PlanCacheStmtRef, generate_plan_cache_stmt_with_ast_bytes,
    get_prepared_stmt,
};
use crate::core::plan_cacheable_checker::{
    CNode, Visit, Walker, non_prepared_plan_cacheable_with_ctx,
};
use crate::core::planbuilder::{PlanBuilder, get_db_table_info, new_plan_builder};
use crate::core::point_get_plan::try_fast_plan;
use crate::core::preprocess::{InfoSchemaHandle, extra_limit_slot, try_add_extra_limit};
use crate::core::resolve::NodeW;
use crate::hint::hint::parse_stmt_hints;
use crate::hint::hint_processor::extract_table_hints_from_stmt_node;
use crate::hint::{QBHintHandler, StmtHints};
use crate::physicalop::PhysicalPlanRef;
use crate::planctx::{PlanCtx, SessionPlanCtx};

/// The plan `Optimize` returns (Go's `base.Plan`): the `Execute` plan of an `EXECUTE`
/// statement, or the final physical plan.
pub enum OptimizedPlan {
    /// `*core.Execute`.
    Execute(Box<Execute>),
    /// A `base.PhysicalPlan`.
    Physical(PhysicalPlanRef),
}

/// IsReadOnly check whether the ast.Node is a read only statement.
// go: pkg/planner/optimize.go IsReadOnly L1
pub fn is_read_only(node: &Stmt, vars: &SessionVars) -> Result<bool, Error> {
    if let Stmt::Execute(exec_stmt) = node {
        let prepare_stmt = match get_prepared_stmt(exec_stmt, vars) {
            Ok(p) => p,
            Err(err) => {
                tidb_base::log_warn!("GetPreparedStmt failed", "error" => &err);
                return Ok(false);
            }
        };
        let prepare_stmt = prepare_stmt.lock();
        return ast_is_read_only(&prepare_stmt.prepared_ast.stmt);
    }
    ast_is_read_only(node)
}

/// `ast.IsReadOnly` of the parser for the statements of the Rust AST: SELECT (with the
/// `readOnlyChecker` walk), EXPLAIN, DO, SHOW, set operations and read-only ADMIN are Go's arms;
/// the other statements take Go's `default: return false`.
// go: pkg/parser/ast/util.go IsReadOnly L1
pub fn ast_is_read_only(node: &Stmt) -> Result<bool, Error> {
    match node {
        Stmt::Select(st) => select_is_read_only(st),
        Stmt::Explain(st) => Ok(!st.analyze || ast_is_read_only(&st.stmt)?),
        Stmt::Do(_) | Stmt::Show(_) => Ok(true),
        Stmt::Admin(st) => {
            use tidb_parser::ast::AdminStmtType as A;
            Ok(matches!(
                st.tp,
                A::AdminShowDDL
                    | A::AdminShowDDLJobs
                    | A::AdminShowDDLJobQueries
                    | A::AdminShowDDLJobQueriesWithRange
                    | A::AdminShowSlow
            ))
        }
        Stmt::SetOpr(st) => {
            for sel in &st.select_list.selects {
                if !set_opr_node_is_read_only(sel)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        s if crate::core::plan_cache_utils::is_prepare_only_dml(s) => Ok(false),
        // Go `ast.IsReadOnly` (`pkg/parser/ast/util.go:24-71`) returns `false` for `*ast.TraceStmt`
        // (controls strict-mode TiFlash filtering and read-only mode rejection).
        Stmt::Trace(_) => Ok(false),
        Stmt::Unported(n) => Err(blocked(
            "D09.15",
            &tidb_sessionctx::stmtctx::unported_stmt_name(n.kind),
        )),
        _ => Ok(false),
    }
}

/// The `*SelectStmt` arm of `ast.IsReadOnly`.
// go-part: pkg/parser/ast/util.go IsReadOnly (the SelectStmt arm) L1
fn select_is_read_only(st: &SelectStmt) -> Result<bool, Error> {
    if let Some(lock_info) = &st.lock_info {
        match lock_info.lock_type {
            SelectLockType::ForUpdate
            | SelectLockType::ForUpdateNoWait
            | SelectLockType::ForUpdateWaitN
            | SelectLockType::ForShare
            | SelectLockType::ForShareNoWait => return Ok(false),
            _ => {}
        }
    }

    let mut checker = ReadOnlyChecker {
        read_only: true,
        err: None,
    };
    Walker(&mut checker).select(st);
    if let Some(e) = checker.err {
        return Err(e);
    }
    Ok(checker.read_only)
}

/// The `*SetOprSelectList` arm of `ast.IsReadOnly` (a list operand) and the SELECT operand.
// go-part: pkg/parser/ast/util.go IsReadOnly (the SetOprSelectList arm) L1
fn set_opr_node_is_read_only(sel: &SetOprNode) -> Result<bool, Error> {
    match sel {
        SetOprNode::Select(s) => select_is_read_only(s),
        SetOprNode::List(list) => {
            for sel in &list.selects {
                if !set_opr_node_is_read_only(sel)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        SetOprNode::Unported(_) => Err(Error::plain("internal: unported SetOprNode")),
    }
}

/// readOnlyChecker checks whether a query's ast is readonly, if it satisfied
/// 1. selectstmt;
/// 2. need not to set var;
///
/// it is readonly statement.
struct ReadOnlyChecker {
    read_only: bool,
    /// A node the Rust AST does not have (the walk stops: the answer is unknown).
    err: Option<Error>,
}

impl Visit for ReadOnlyChecker {
    /// Enter implements Visitor interface.
    // go: pkg/parser/ast/util.go readOnlyChecker.Enter L1
    fn enter(&mut self, n: CNode<'_>) -> bool {
        if let CNode::Variable(node) = n {
            // like func rewriteVariable(), this stands for SetVar.
            if !node.is_system && node.value.is_some() {
                self.read_only = false;
                return true;
            }
        }
        false
    }

    /// Leave implements Visitor interface.
    // go: pkg/parser/ast/util.go readOnlyChecker.Leave L1
    fn leave(&mut self, _n: CNode<'_>) -> bool {
        self.read_only
    }

    // glue: ast.Visitor (a node the Rust AST does not have)
    fn fail(&mut self, e: Error) {
        self.err = Some(e);
    }
}

/// `getPlanFromNonPreparedPlanCache` tries to get an available cached plan from the
/// NonPrepared Plan Cache for this statement (`pkg/planner/optimize.go:72-135`).
///
/// Shares the domain's `InstancePlanCacheImpl` with the prepared plan cache (A3 decision 10 /
/// `R14`) and keys the per-session parameterized AST LRU by `(paramSQL, sql_mode,
/// charset_client, charset_connection, collation_connection)` (`R111` / `#1393`).
// go: getPlanFromNonPreparedPlanCache L2 (reuses InstancePlanCacheImpl per A3/R14; session AST LRU uses R111/#1393 composite key; no intest fault-injection context keys)
fn get_plan_from_non_prepared_plan_cache(
    ctx: &mut PlanCtx<'_>,
    node: &NodeW<'_>,
    is: &dyn InfoSchemaLookup,
    domain_is: Option<&dyn InfoSchemaLookup>,
) -> Result<Option<(PhysicalPlanRef, NameSlice)>, Error> {
    let stmt = &*node.node;
    let is_explain = matches!(stmt, Stmt::Explain(_));
    let disable_txn_auto_retry = match ctx.vars.get_system_var(TiDBDisableTxnAutoRetry) {
        (val, true) => tidb_opt_on(&val),
        (_, false) => true,
    };
    {
        let stmt_ctx = ctx.vars.stmt_ctx();
        if !ctx.vars.enable_non_prepared_plan_cache // disabled
            || stmt_ctx.in_prepared_plan_building // already in cached plan rebuilding phase
            || stmt_ctx.enable_optimizer_ce_trace
            || stmt_ctx.enable_optimize_trace // in trace
            || stmt_ctx.in_restricted_sql // is internal SQL
            || is_explain // explain external
            || !disable_txn_auto_retry // txn-auto-retry
            || ctx.vars.in_multi_stmts // in multi-stmt
            || (stmt_ctx.in_explain_stmt && stmt_ctx.explain_format != ExplainFormatPlanCache)
        // in explain internal
        {
            return Ok(None);
        }
    }

    let (ok, reason) = non_prepared_plan_cacheable_with_ctx(ctx.vars, stmt, Some(is))?;
    if !ok {
        let stmt_ctx = ctx.vars.stmt_ctx();
        if !is_explain
            && stmt_ctx.in_explain_stmt
            && stmt_ctx.explain_format == ExplainFormatPlanCache
        {
            stmt_ctx.append_warning(tidb_base::errors::new_no_stack_error(format!(
                "skip non-prepared plan-cache: {reason}"
            )));
        }
        return Ok(None);
    }

    let default_db = ctx.vars.current_db.clone();
    let (param_sql, param_vals) = get_param_sql_from_ast(stmt, node.raw_sql(), &default_db)?;
    let cached_any = ctx.vars.get_non_prepared_plan_cache_stmt(&param_sql);
    let param_exprs = params_to_expressions(param_vals);

    let cached_stmt_ref: PlanCacheStmtRef = match cached_any {
        Some(val) => val
            .downcast::<parking_lot::Mutex<PlanCacheStmt>>()
            .map_err(|_| tidb_base::errors::new("invalid PlanCacheStmt type".to_owned()))?,
        None => {
            // Create a new AST upon this parameterized SQL instead of using the original AST.
            // Keep the original AST unchanged to avoid any side effect.
            let parse_opts = ctx.vars.parse_options(true);
            let (param_stmt, parsed_param_markers) =
                match parse_parameterized_sql_with_markers(ctx.vars, &param_sql) {
                    Ok(parsed) => parsed,
                    Err(err) => {
                        // This can happen rarely, cannot parse the parameterized(restored) SQL
                        // successfully, skip the plan cache in this case.
                        ctx.vars.stmt_ctx().append_warning(err);
                        return Ok(None);
                    }
                };
            // GeneratePlanCacheStmtWithAST may evaluate these parameters so set their values
            // into SCtx in advance.
            let eval_ctx = ctx.expr_ctx.get_eval_ctx();
            set_parameter_values_into_sctx(ctx.vars, eval_ctx.as_ref(), true, &param_exprs)?;
            let param_sql_text = tidb_parser::go_utf8_replace_per_byte(&param_sql);
            let (cached_stmt, _, _) = generate_plan_cache_stmt_with_ast_bytes(
                ctx,
                false,
                &param_sql,
                &param_sql_text,
                &parse_opts,
                param_stmt,
                parsed_param_markers,
                is,
                domain_is,
                tidb_sessiontxn::staleread::StaleReadInputs::default(),
            )?;
            let stmt_ref = Arc::new(parking_lot::Mutex::new(cached_stmt));
            ctx.vars.add_non_prepared_plan_cache_stmt(
                &param_sql,
                Arc::clone(&stmt_ref) as tidb_sessionctx::variable::session::StmtCacheValue,
            );
            stmt_ref
        }
    };

    let parts = SessionPlanCtx::of(ctx);
    let mut cached_stmt = cached_stmt_ref.lock();
    let before_visit_infos = Arc::clone(&cached_stmt.visit_infos);
    ctx.vars.stmt_ctx_mut().tables = get_db_table_info(&cached_stmt.visit_infos);
    let (plan, names) = get_plan_from_plan_cache_with_privs(
        &parts,
        ctx.vars,
        true,
        is,
        domain_is,
        &mut cached_stmt,
        &param_exprs,
        &mut |vars, node, is| optimize_ast_node_with_visit_infos(&parts, vars, node, is),
    )?;
    if !Arc::ptr_eq(&before_visit_infos, &cached_stmt.visit_infos) {
        ctx.vars.stmt_ctx_mut().tables = get_db_table_info(&cached_stmt.visit_infos);
    }

    Ok(Some((plan, names)))
}

/// Optimize does optimization and creates a Plan.
///
/// `domain_is` is the domain's newest InfoSchema, for the metadata lock of the plan cache's
/// preprocessing (`OptimizeExecStmt`, `getPlanFromNonPreparedPlanCache`). Differences, all
/// boundaries or recorded in the spec: Go's `recover` of a panic is the router's (it answers
/// error 1105, port-block rules); the session keeps no `PointPlanKey` value (multi-statement
/// point plans are not routed to the new stack); global SQL bindings from `mysql.bind_info`
/// are matched and applied in `optimize_stmt_plan` (`#832`).
// glue: drop guard recording planner.Optimize on exit, matching Go pkg/planner/optimize.go:139-140
struct OptimizeExitTraceGuard(Option<tidb_execdetails::tracing::util::SpanHandle>);

impl Drop for OptimizeExitTraceGuard {
    // glue: Go defer func() { tracing.StartRegion(ctx, "planner.Optimize").End() }()
    fn drop(&mut self) {
        if let Some(span) = &self.0 {
            let _ = span.start_region("planner.Optimize");
        }
    }
}

// go: Optimize L2 (panics: the router's recovery; global SQL bindings applied, session bindings stay on Go)
pub fn optimize_stmt(
    ctx: &mut PlanCtx<'_>,
    node: &mut NodeW<'_>,
    is: &dyn InfoSchemaLookup,
    domain_is: Option<&dyn InfoSchemaLookup>,
) -> Result<(OptimizedPlan, NameSlice), Error> {
    let _exit_trace = OptimizeExitTraceGuard(ctx.trace_span.clone());
    optimize_stmt_with_binding(ctx, node, is, domain_is, true)
}

/// Internal entry used by `PlanBuilder::build_explain` to optimize the inner statement of an
/// `EXPLAIN` without re-matching SQL bindings (mirroring Go `norm/normalize.go:113`, where
/// `len(explain.Stmt.Text()) == 0` suppresses binding lookup inside `buildExplain` after the
/// outer `Optimize(ExplainStmt)` has already matched and applied `BindHint`).
// glue: buildExplain inner Optimize call without double-matching SQL bindings
pub(crate) fn optimize_stmt_for_explain(
    ctx: &mut PlanCtx<'_>,
    node: &mut NodeW<'_>,
    is: &dyn InfoSchemaLookup,
    domain_is: Option<&dyn InfoSchemaLookup>,
) -> Result<(OptimizedPlan, NameSlice), Error> {
    optimize_stmt_with_binding(ctx, node, is, domain_is, false)
}

// go-part: Optimize (entry) L2
fn optimize_stmt_with_binding(
    ctx: &mut PlanCtx<'_>,
    node: &mut NodeW<'_>,
    is: &dyn InfoSchemaLookup,
    domain_is: Option<&dyn InfoSchemaLookup>,
    allow_sql_binding: bool,
) -> Result<(OptimizedPlan, NameSlice), Error> {
    let _trace_guard = if ctx.vars.stmt_ctx().enable_optimizer_debug_trace {
        Some(tidb_sessionctx::debugtrace::enter_context_common(
            ctx.vars.stmt_ctx(),
            "github.com/pingcap/tidb/pkg/planner.Optimize",
        ))
    } else {
        None
    };

    if !ctx.vars.in_restricted_sql
        && (RestrictedReadOnly.load(Ordering::SeqCst)
            || VarTiDBSuperReadOnly.load(Ordering::SeqCst))
    {
        let allowed = allow_in_read_only_mode(ctx, node.node)?;
        if !allowed {
            return Err(ErrSQLInReadOnlyMode.clone());
        }
    }

    let res = optimize_stmt_body(ctx, node, is, domain_is, allow_sql_binding);

    // The deferred function: override the resource group if the hint is set, and handle
    // the SetVars hints for cached plans.
    match res {
        Ok(ok) => {
            if let Err(err) = optimize_stmt_on_success(ctx) {
                if blocked_by(&err).is_some() {
                    revert_set_var_hints(ctx);
                }
                return Err(err);
            }
            // Freeze immutable post-planning execution metadata (RetFieldTypes, ChunkDecoderMeta)
            // once the finalized plan leaves the optimizer (rs-native-opt).
            match &ok.0 {
                OptimizedPlan::Physical(p) => {
                    crate::core::plan_cache_heap_size::seal_exec_meta_tree(p.as_ref());
                }
                OptimizedPlan::Execute(exec) => {
                    if let Some(p) = &exec.plan {
                        crate::core::plan_cache_heap_size::seal_exec_meta_tree(p.as_ref());
                    }
                }
            }
            Ok(ok)
        }
        Err(err) => {
            if blocked_by(&err).is_some()
                || crate::planctx::is_subquery_retry_sentinel(&err)
                || crate::planctx::is_stats_load_needs_async_wait(&err)
                || crate::util::domainmisc::is_latest_table_not_resident(&err).is_some()
                || crate::core::plan_cache_utils::is_table_not_resident(&err).is_some()
            {
                revert_set_var_hints(ctx);
            }
            Err(err)
        }
    }
}

/// The deferred function of `Optimize` that runs when it succeeds: the resource group hint
/// and the `SET_VAR` hints.
// go-part: Optimize (the deferred resource group / SetVars handling) L1
fn optimize_stmt_on_success(ctx: &mut PlanCtx<'_>) -> Result<(), Error> {
    // Override the resource group if the hint is set (`pkg/planner/optimize.go:164-191`).
    if ctx.vars.stmt_ctx().stmt_hints.has_resource_group {
        if tidb_sessionctx::variable::tidb_vars::EnableResourceControl
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            let mut has_priv = true;
            // only check dynamic privilege when strict-mode is enabled.
            if tidb_sessionctx::variable::tidb_vars::EnableResourceControlStrictMode
                .load(std::sync::atomic::Ordering::SeqCst)
                && let Some(checker) = ctx.privilege_manager.as_deref()
            {
                let active_roles = &ctx.vars.active_roles;
                let has_rg_admin_priv = checker.request_dynamic_verification(
                    active_roles,
                    "RESOURCE_GROUP_ADMIN",
                    false,
                );
                let has_rg_user_priv = checker.request_dynamic_verification(
                    active_roles,
                    "RESOURCE_GROUP_USER",
                    false,
                );
                has_priv = has_rg_admin_priv || has_rg_user_priv;
            }
            if has_priv {
                let rg = ctx.vars.stmt_ctx().stmt_hints.resource_group.clone();
                ctx.vars.stmt_ctx_mut().resource_group_name = rg;
            } else {
                let err = tidb_base::dbterror::plannererrors::ErrSpecificAccessDenied
                    .gen_with_stack_by_args(tidb_base::go_args![
                        "SUPER or RESOURCE_GROUP_ADMIN or RESOURCE_GROUP_USER"
                    ]);
                ctx.vars.stmt_ctx().append_warning(err);
            }
        } else {
            let err = tidb_infoschema::error::ErrResourceGroupSupportDisabled.clone();
            ctx.vars.stmt_ctx().append_warning(err);
        }
    }

    // Handle SetVars hints for cached plans.
    set_var_hints(ctx);
    Ok(())
}

/// `for name, val := range sessVars.StmtCtx.StmtHints.SetVars { ... }`: set the `SET_VAR`
/// hints' values, remember the old ones to restore after the statement, and refresh the
/// snapshotted expression context so constant folding sees the updated session variables.
// go-part: Optimize (the SetVars loop) L1
fn set_var_hints(ctx: &mut PlanCtx<'_>) {
    let set_vars: Vec<(String, String)> = ctx
        .vars
        .stmt_ctx()
        .stmt_hints
        .set_vars
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    if set_vars.is_empty() {
        return;
    }
    for (name, val) in set_vars {
        let (old_v, err) = ctx.vars.set_system_var_with_old_val_as_ret(&name, &val);
        if let Err(err) = err {
            ctx.vars.stmt_ctx().append_warning(err);
        }
        ctx.vars
            .stmt_ctx_mut()
            .add_set_var_hint_restore(name, old_v);
    }
    ctx.refresh_expr_ctx();
}

/// Restores any session variables recorded in `stmt_ctx.set_var_hint_restore` and clears the
/// restore map, refreshing `ctx`'s snapshotted expression context.
// glue: revert SET_VAR hints applied before a binding error or boundary block
fn revert_set_var_hints(ctx: &mut PlanCtx<'_>) {
    let Some(restore_map) = ctx.vars.stmt_ctx_mut().set_var_hint_restore.take() else {
        return;
    };
    if restore_map.is_empty() {
        return;
    }
    for (name, old_val) in restore_map {
        let _ = ctx.vars.set_system_var(&name, &old_val);
    }
    ctx.refresh_expr_ctx();
}

/// `Optimize` after the read-only check, up to the deferred functions.
// go-part: Optimize (the body between the read-only check and the deferred functions) L2 (see optimize_stmt)
fn optimize_stmt_body(
    ctx: &mut PlanCtx<'_>,
    node: &mut NodeW<'_>,
    is: &dyn InfoSchemaLookup,
    domain_is: Option<&dyn InfoSchemaLookup>,
    allow_sql_binding: bool,
) -> Result<(OptimizedPlan, NameSlice), Error> {
    // Handle the execute statement. This calls into the prepared plan cache.
    if let Stmt::Execute(exec_ast) = &*node.node {
        let (p, names) = optimize_exec_stmt(ctx, exec_ast, is, domain_is)?;
        return Ok((OptimizedPlan::Execute(Box::new(p)), names));
    }

    let table_hints = extract_table_hints_from_stmt_node(node.node);
    let current_db = ctx.vars.current_db.clone();
    let hypo_checker = |db: &CIStr, tbl: &CIStr, col: &CIStr| hypo_index_checker(is, db, tbl, col);
    let (origin_stmt_hints, _, warns) = parse_stmt_hints(
        &table_hints,
        &set_var_hint_checker,
        &hypo_checker,
        &current_db,
        tidb_kv::option::ReplicaReadFollower.0,
    );
    let has_table_hints = !table_hints.is_empty();
    drop(table_hints);
    ctx.vars.stmt_ctx_mut().stmt_hints = origin_stmt_hints.clone_shallow();
    if ctx.vars.stmt_ctx().stmt_hints.has_resource_group {
        ctx.refresh_expr_ctx();
    }
    for warn in warns {
        ctx.vars.stmt_ctx().append_warning(warn);
    }

    set_var_hints(ctx);

    // This should be handled after `set_var`
    let mut tiflash_removed = None;
    if SQLMode(ctx.vars.sql_mode).has_strict_mode() && !is_read_only(node.node, ctx.vars)? {
        ctx.vars
            .stmt_ctx_mut()
            .tiflash_engine_removed_due_to_strict_sql_mode = true;
        let has_tiflash_access = ctx.vars.state.isolation_read_engines.contains(&kv::TiFlash);
        if has_tiflash_access {
            ctx.vars.state.isolation_read_engines.remove(&kv::TiFlash);
        }
        tiflash_removed = Some(has_tiflash_access);
    }
    let no_own_limit = matches!(extra_limit_slot(node.node), Some(None));
    let res = optimize_stmt_plan(
        ctx,
        node,
        is,
        domain_is,
        origin_stmt_hints,
        has_table_hints,
        allow_sql_binding,
    );
    // TryAddExtraLimit limits a copy of the statement in Go: the caller's statement stays as it was.
    if no_own_limit && let Some(limit) = extra_limit_slot(node.node) {
        *limit = None;
    }
    if let Some(has_tiflash_access) = tiflash_removed {
        // the deferred restore of the TiFlash engine
        ctx.vars
            .stmt_ctx_mut()
            .tiflash_engine_removed_due_to_strict_sql_mode = false;
        if has_tiflash_access {
            ctx.vars.state.isolation_read_engines.insert(kv::TiFlash);
        }
    }
    res
}

/// `Optimize` from the fast plan on (inside the strict-mode TiFlash defer).
// go-part: Optimize (the fast plan, bindings, plan cache and optimize) L2 (see optimize_stmt)
fn optimize_stmt_plan(
    ctx: &mut PlanCtx<'_>,
    node: &mut NodeW<'_>,
    is: &dyn InfoSchemaLookup,
    domain_is: Option<&dyn InfoSchemaLookup>,
    origin_stmt_hints: StmtHints,
    has_table_hints: bool,
    allow_sql_binding: bool,
) -> Result<(OptimizedPlan, NameSlice), Error> {
    if ctx.vars.state.isolation_read_engines.contains(&kv::TiKV)
        && !crate::core::plan_cache_utils::stmt_has_select_lock(node.node)
    {
        // if fpv, ok := sctx.Value(core.PointPlanKey).(core.PointPlanVal): the session keeps
        // no point plan of a multi-statement query (see optimize_stmt).
        let fp = try_fast_plan(ctx, node)?;
        if let Some(fp) = fp {
            let names = fp.output_names();
            return Ok((OptimizedPlan::Physical(fp), names));
        }
    }

    // Match enabled global SQL bindings before advise_txn_warmup / try_add_extra_limit so
    // unported binding AST errors return before any side effects (CacheNotLoaded skips silently
    // per D13.2 Decision 6B).
    let matched_binding = if allow_sql_binding {
        crate::bindinfo::match_sql_binding(
            ctx.vars,
            ctx.domain_accessor.as_deref(),
            node.node,
            None,
        )?
    } else {
        None
    };

    ctx.advise_txn_warmup()?;

    let enable_use_binding = ctx.vars.use_plan_baselines;
    let is_stmt_node = true;
    let matched = matched_binding.is_some();
    let scope = matched_binding.as_ref().map_or("", |m| m.scope);
    let use_binding = enable_use_binding && is_stmt_node && matched;
    if ctx.vars.stmt_ctx().enable_optimizer_debug_trace {
        let bindings_val = match &matched_binding {
            Some(m) => tidb_sessionctx::debugtrace::TraceValue::array(vec![
                crate::core::debugtrace::binding_to_trace_value(&m.entry),
            ]),
            None => tidb_sessionctx::debugtrace::TraceValue::null(),
        };
        tidb_sessionctx::debugtrace::record_named_values(
            ctx.vars.stmt_ctx(),
            vec![
                (
                    "Used binding",
                    tidb_sessionctx::debugtrace::TraceValue::bool(use_binding),
                ),
                (
                    "Enable binding",
                    tidb_sessionctx::debugtrace::TraceValue::bool(enable_use_binding),
                ),
                (
                    "IsStmtNode",
                    tidb_sessionctx::debugtrace::TraceValue::bool(is_stmt_node),
                ),
                (
                    "Matched",
                    tidb_sessionctx::debugtrace::TraceValue::bool(matched),
                ),
                (
                    "Scope",
                    tidb_sessionctx::debugtrace::TraceValue::string(scope),
                ),
                ("Matched bindings", bindings_val),
            ],
        );
    }
    // add the extra Limit after matching the bind record
    try_add_extra_limit(ctx.vars, node.node);

    // try to get Plan from the NonPrepared Plan Cache
    if ctx.vars.enable_non_prepared_plan_cache && !use_binding {
        // TODO: support binding
        if let Some((plan, names)) =
            get_plan_from_non_prepared_plan_cache(ctx, node, is, domain_is)?
        {
            return Ok((OptimizedPlan::Physical(plan), names));
        }
    }

    if let Some(matched) = matched_binding
        && use_binding
        && matched.entry.is_binding_enabled()
    {
        let origin_hints = crate::hint::collect_hint(node.node);
        if ctx.vars.stmt_ctx().enable_optimizer_debug_trace {
            crate::core::debugtrace::debug_trace_try_binding(ctx, Some(&matched.hints_set));
        }
        crate::hint::bind_hint(node.node, &matched.hints_set);
        let stmt_hints_list = matched.hints_set.get_stmt_hints();
        let stmt_hint_refs: Vec<&tidb_parser::ast::TableOptimizerHint> =
            stmt_hints_list.iter().collect();
        let current_db = ctx.vars.current_db.clone();
        let hypo_checker =
            |db: &CIStr, tbl: &CIStr, col: &CIStr| hypo_index_checker(is, db, tbl, col);
        let (cur_stmt_hints, _, cur_warns) = parse_stmt_hints(
            &stmt_hint_refs,
            &set_var_hint_checker,
            &hypo_checker,
            &current_db,
            tidb_kv::option::ReplicaReadFollower.0,
        );
        let had_rg = ctx.vars.stmt_ctx().stmt_hints.has_resource_group;
        ctx.vars.stmt_ctx_mut().stmt_hints = cur_stmt_hints.clone_shallow();
        if had_rg || ctx.vars.stmt_ctx().stmt_hints.has_resource_group {
            ctx.refresh_expr_ctx();
        }
        set_var_hints(ctx);

        let opt_res = optimize(ctx, node, is);
        // Always restore the original hints to avoid mutating the AST across retries / prepared executes.
        crate::hint::bind_hint(node.node, &origin_hints);

        match opt_res {
            Ok((best_plan, names, _cost)) => {
                ctx.vars.stmt_ctx_mut().stmt_hints = cur_stmt_hints;
                for warn in cur_warns {
                    ctx.vars.stmt_ctx().append_warning(warn);
                }
                let bind_sql = matched.entry.bind_sql.clone();
                ctx.vars.stmt_ctx_mut().bind_sql = bind_sql.clone();
                ctx.vars.found_in_binding = true;
                let note =
                    tidb_base::errors::new_no_stack_error(format!("Using the bindSQL: {bind_sql}"));
                if ctx.vars.stmt_ctx().in_verbose_explain {
                    ctx.vars.stmt_ctx().append_note(note);
                } else {
                    ctx.vars.stmt_ctx().append_extra_note(note);
                }
                if has_table_hints {
                    ctx.vars.stmt_ctx().append_warning(tidb_base::errors::new_no_stack_error(format!(
                        "The system ignores the hints in the current query and uses the hints specified in the bindSQL: {bind_sql}"
                    )));
                }
                if ctx.vars.stmt_ctx().enable_optimizer_debug_trace {
                    crate::core::debugtrace::debug_trace_best_binding(
                        ctx,
                        Some(&matched.hints_set),
                    );
                }
                return Ok((OptimizedPlan::Physical(best_plan), names));
            }
            Err(err)
                if blocked_by(&err).is_some()
                    || crate::planctx::is_subquery_retry_sentinel(&err)
                    || crate::planctx::is_stats_load_needs_async_wait(&err)
                    || crate::util::domainmisc::is_latest_table_not_resident(&err).is_some()
                    || crate::core::plan_cache_utils::is_table_not_resident(&err).is_some() =>
            {
                // Propagate boundary blocks and internal retry sentinels (R62 TiFlash replan,
                // D10.7 index merge, D15.2, lazy EvalSubqueryFirstRow read-TS, SIEVE cache miss)
                // cleanly instead of treating them as an invalid binding, reverting any SET_VARs
                // applied before the stop so they do not leak into the session.
                revert_set_var_hints(ctx);
                return Err(err);
            }
            Err(_err) => {
                handle_invalid_binding(ctx.vars, matched.scope, &matched.entry);
                ctx.vars
                    .stmt_ctx()
                    .append_warning(tidb_base::errors::new_no_stack_error(
                        "no plan generated from bindings",
                    ));
            }
        }
    }

    // No plan found from the bindings, or the bindings are ignored.
    let had_rg = ctx.vars.stmt_ctx().stmt_hints.has_resource_group;
    ctx.vars.stmt_ctx_mut().stmt_hints = origin_stmt_hints;
    if had_rg || ctx.vars.stmt_ctx().stmt_hints.has_resource_group {
        ctx.refresh_expr_ctx();
    }
    let (best_plan, names, _) = optimize(ctx, node, is)?;

    Ok((OptimizedPlan::Physical(best_plan), names))
}

/// `OptimizeAstNode` (the function the plan cache's miss path calls, `generateNewPlan`):
/// `planner.Optimize` for the prepared statement's AST, with the planning context of the
/// statement that runs it (`parts`) over the session variables the cache hands back.
// glue: OptimizeAstNode (core's function variable set to planner.Optimize by Go's init)
pub fn optimize_ast_node(
    parts: &SessionPlanCtx,
    vars: &mut SessionVars,
    node: &mut NodeW<'_>,
    is: &dyn InfoSchemaLookup,
) -> Result<(PhysicalPlanRef, NameSlice), Error> {
    let (p, names, _) = optimize_ast_node_with_visit_infos(parts, vars, node, is)?;
    Ok((p, names))
}

/// Like [`optimize_ast_node`], also returning the freshly built `(visit_infos, definer_visit_infos)`
/// so prepared plan-cache rebuilds refresh `PlanCacheStmt` and `PlanCacheValue` after schema changes.
// glue: OptimizeAstNode returning rebuilt privilege VisitInfos for plan cache
pub fn optimize_ast_node_with_visit_infos(
    parts: &SessionPlanCtx,
    vars: &mut SessionVars,
    node: &mut NodeW<'_>,
    is: &dyn InfoSchemaLookup,
) -> Result<
    (
        PhysicalPlanRef,
        NameSlice,
        Option<crate::core::plan_cache::BuiltPrivInfos>,
    ),
    Error,
> {
    let mut ctx = parts.plan_ctx(vars);
    let (p, names) = optimize_stmt(&mut ctx, node, is, None)?;
    let built_privs = ctx.built_visit_infos.take();
    match p {
        OptimizedPlan::Physical(p) => Ok((p, names, built_privs)),
        // A prepared statement is never an EXECUTE (PREPARE rejects it).
        OptimizedPlan::Execute(_) => Err(tidb_base::errors::new(
            "invalid result plan type, should be a physical plan",
        )),
    }
}

/// `allowInReadOnlyMode` (`pkg/planner/optimize.go:433-471`): checks whether `node` is permitted
/// while `tidb_restricted_read_only` or `tidb_super_read_only` is enabled. Returns `true` when no
/// privilege manager is registered (matching Go's `pm == nil`), when the session holds an explicit
/// `RESTRICTED_REPLICA_WRITER_ADMIN` dynamic privilege, when the statement is in Go's read-only
/// control allowlist, or when `IsReadOnly(node, vars)` is `true`.
// go: allowInReadOnlyMode L2 (read-only node: CommitStmt has no write txn rollback branch)
pub fn allow_in_read_only_mode(ctx: &PlanCtx<'_>, node: &Stmt) -> Result<bool, Error> {
    let Some(pm) = ctx.privilege_manager.as_ref() else {
        return Ok(true);
    };
    if pm.has_explicitly_granted_dynamic_privilege(
        &ctx.vars.active_roles,
        "RESTRICTED_REPLICA_WRITER_ADMIN",
        false,
    ) {
        return Ok(true);
    }
    match node {
        Stmt::Set(_)
        | Stmt::Use(_)
        | Stmt::Show(_)
        | Stmt::Prepare(_)
        | Stmt::Begin(_)
        | Stmt::Rollback(_)
        | Stmt::CreateBinding(_)
        | Stmt::DropBinding(_) => return Ok(true),
        // Write transactions are permanently rejected before execution on the read-only node
        // (write fence + N11 D8 1792), so `txn.IsReadOnly()` is always true and the write-txn
        // rollback branch of `allowInReadOnlyMode` (`optimize.go:459-466`) is unreachable (X).
        Stmt::Commit(_) => return Ok(true),
        Stmt::Unported(n) => {
            let kind = n.kind.split('#').next().unwrap_or("");
            if matches!(kind, "AnalyzeTableStmt") {
                return Ok(true);
            }
        }
        _ => {}
    }
    is_read_only(node, ctx.vars)
}

/// Snapshot of session/statement logical-plan build context saved between alternative
/// logical-plan rounds (`pkg/planner/optimize.go:479` `logicalPlanBuildCtx`).
#[derive(Clone)]
struct LogicalPlanBuildCtx {
    stmt_ctx_state: tidb_sessionctx::stmtctx::LogicalPlanBuildState,
    planner_select_block_as_name: Option<Vec<tidb_parser::ast::HintTable>>,
    map_scalar_sub_q: Vec<Arc<dyn std::any::Any + Send + Sync>>,
    map_hash_code_to_unique_id: HashMap<Vec<u8>, isize>,
    duration_rewrite: i64,
    duration_preprocess_sub_query: i64,
    preprocess_sub_queries: i64,
}

/// `saveLogicalPlanBuildCtx` (`pkg/planner/optimize.go:487`): captures statement and session
/// planning state before trying an alternative logical-plan build round.
// go: saveLogicalPlanBuildCtx L1
fn save_logical_plan_build_ctx(sess_vars: &SessionVars) -> LogicalPlanBuildCtx {
    LogicalPlanBuildCtx {
        stmt_ctx_state: sess_vars.stmt_ctx().save_logical_plan_build_state(),
        planner_select_block_as_name: sess_vars.planner_select_block_as_name.clone(),
        map_scalar_sub_q: sess_vars.state.map_scalar_sub_q.clone(),
        map_hash_code_to_unique_id: sess_vars
            .state
            .map_hash_code_to_unique_id_4_extended_col
            .clone(),
        duration_rewrite: sess_vars.duration_rewrite,
        duration_preprocess_sub_query: sess_vars.duration_preprocess_sub_query,
        preprocess_sub_queries: sess_vars.preprocess_sub_queries,
    }
}

/// `restoreLogicalPlanBuildCtx` (`pkg/planner/optimize.go:497`): restores the captured planning
/// state before running another alternative round or when finalizing the winning round.
// go: restoreLogicalPlanBuildCtx L1
fn restore_logical_plan_build_ctx(
    sess_vars: &mut SessionVars,
    logical_plan_ctx: &LogicalPlanBuildCtx,
) {
    sess_vars
        .stmt_ctx_mut()
        .restore_logical_plan_build_state(&logical_plan_ctx.stmt_ctx_state);
    sess_vars.planner_select_block_as_name = logical_plan_ctx.planner_select_block_as_name.clone();
    sess_vars.state.map_scalar_sub_q = logical_plan_ctx.map_scalar_sub_q.clone();
    sess_vars.state.map_hash_code_to_unique_id_4_extended_col =
        logical_plan_ctx.map_hash_code_to_unique_id.clone();
    sess_vars.duration_rewrite = logical_plan_ctx.duration_rewrite;
    sess_vars.duration_preprocess_sub_query = logical_plan_ctx.duration_preprocess_sub_query;
    sess_vars.preprocess_sub_queries = logical_plan_ctx.preprocess_sub_queries;
}

/// `shouldTryNonDecorrelationRound` (`pkg/planner/optimize.go:600`).
// go: shouldTryNonDecorrelationRound L1
fn should_try_non_decorrelation_round(sess_vars: &SessionVars) -> bool {
    let sc = sess_vars.stmt_ctx();
    sess_vars.enable_alternative_logical_plans
        && sc.alternative_logical_plan_decorrelated_apply
        && !sc
            .alternative_logical_plan_same_order_index_join
            .load(Ordering::SeqCst)
}

/// `shouldTryCorrelateRound` (`pkg/planner/optimize.go:606`).
// go: shouldTryCorrelateRound L1
fn should_try_correlate_round(sess_vars: &SessionVars) -> bool {
    sess_vars.enable_alternative_logical_plans
        && sess_vars
            .stmt_ctx()
            .alternative_logical_plan_prefer_correlate
}

/// `handleInvalidBinding` (`pkg/planner/optimize.go:839-851`): marks the matched binding invalid
/// in memory and drops any matching session binding from the session binding store.
///
/// Deliberately does NOT enqueue into `InvalidBindingCache` / write `status='deleted'` to
/// `mysql.bind_info` for global bindings yet (`go-gap` #1406): while planner error parity is
/// incomplete, a Rust-only error must not delete a valid global binding cluster-wide (Go nodes
/// in mixed clusters still auto-drop genuinely invalid bindings).
// go: handleInvalidBinding L2 (global AddInvalidGlobalBinding deferred per #1406)
fn handle_invalid_binding(
    vars: &SessionVars,
    _level: &str,
    entry: &tidb_sessionctx::context::SqlBindingEntry,
) {
    entry.mark_invalid();
    if let Some(session_handle) = vars.state.session_binding_handle.as_deref().and_then(|s| {
        s.as_any()
            .downcast_ref::<crate::session_binding::SessionBindingHandle>()
    }) && !entry.sql_digest.is_empty()
        && session_handle
            .drop_session_binding(std::slice::from_ref(&entry.sql_digest))
            .is_err()
    {
        tidb_base::log_info!("drop session bindings failed");
    }
    // Global AddInvalidGlobalBinding (mysql.bind_info deletion) is deferred per #1406.
}

/// `buildAndOptimizeLogicalPlanRound`: one build of the logical plan and its optimization.
///
/// Returns `(plan, names, cost, non_logical)`. When `non_logical` is `true`, the statement built
/// a direct non-logical plan (EXPLAIN/SHOW/SET/PREPARE/etc.) and `optimize` returns it without
/// running alternative logical-plan rounds. When a privilege manager is bound on `ctx`,
/// `visit_info4_priv_check` + `check_privilege` run fail-fast once (`!*checked`); otherwise Go's
/// nil-manager skip is taken. The cascades planner (`tidb_enable_cascades_planner` / the
/// `USE_CASCADES` hint) is a boundary.
///
/// Go's builder reads each node's own text (`SelectField.Text()` names an expression
/// column); the Rust AST keeps spans into the statement's text, which the node wrapper
/// carries, so the builder's `sql_text` is set from it after `Init`.
// go: buildAndOptimizeLogicalPlanRound L2 (cascades is blocked-by:D09.17; the builder takes the node's text)
fn build_and_optimize_logical_plan_round(
    ctx: &mut PlanCtx<'_>,
    node: &mut NodeW<'_>,
    is: &dyn InfoSchemaLookup,
    hint_processor: &Arc<QBHintHandler>,
    checked: &mut bool,
    opt_flag_adjust: Option<fn(u64) -> u64>,
) -> Result<(PhysicalPlanRef, NameSlice, f64, bool), Error> {
    let mut builder = new_plan_builder(&[]);
    builder.init(
        ctx.vars,
        Some(InfoSchemaHandle(is.snapshot())),
        Some(Arc::clone(hint_processor)),
    );
    builder.domain_is = ctx
        .domain_info_schema
        .as_ref()
        .map(|d| InfoSchemaHandle(Arc::clone(d)));
    // The Rust AST keeps byte spans into the raw bytes it was parsed from (Go: ast.Node.SetText).
    builder.raw_sql = node.raw_sql();
    builder.client_enc = Some(node.client_enc());

    let res =
        build_and_optimize_with_builder(ctx, node, is, &mut builder, checked, opt_flag_adjust);
    // defer builder.HandleUnusedViewHints()
    builder.handle_unused_view_hints(ctx.vars);
    if res.is_ok() {
        ctx.built_visit_infos = Some((
            builder.get_visit_info().to_vec(),
            builder.definer_visit_infos.clone(),
        ));
    }
    res
}

/// Shared privilege, table-lock, and table-mode checks run once for the first build round.
// go-part: buildAndOptimizeLogicalPlanRound (if !checked) L1
fn check_build_privileges_and_mode(
    ctx: &PlanCtx<'_>,
    node: &NodeW<'_>,
    is: &dyn InfoSchemaLookup,
    builder: &PlanBuilder<'_>,
    checked: &mut bool,
) -> Result<(), Error> {
    if !*checked {
        // Keep privilege and lock checks fail-fast. These depend on visitInfo
        // produced by the build, but not on the later cost winner.
        if let Some(pm) = ctx.privilege_manager.as_deref() {
            check_privilege_with_tmp_filter(
                &ctx.vars.active_roles,
                pm,
                is,
                Some(node.node),
                builder.get_visit_info(),
            )?;
        }

        check_table_lock(builder.get_visit_info())?;
        check_table_mode(node)?;
        *checked = true;
    }
    Ok(())
}

/// The body of [`build_and_optimize_logical_plan_round`] after `builder.Init`.
// go-part: buildAndOptimizeLogicalPlanRound (after Init) L2 (see build_and_optimize_logical_plan_round)
fn build_and_optimize_with_builder<'ast>(
    ctx: &mut PlanCtx<'_>,
    node: &'ast mut NodeW<'_>,
    is: &dyn InfoSchemaLookup,
    builder: &mut PlanBuilder<'ast>,
    checked: &mut bool,
    opt_flag_adjust: Option<fn(u64) -> u64>,
) -> Result<(PhysicalPlanRef, NameSlice, f64, bool), Error> {
    if matches!(*node.node, Stmt::Explain(ref e) if !matches!(e.stmt, Stmt::Show(_))) {
        reset_for_build(ctx.vars);
        builder.resolve_ctx = Some(node.get_resolve_context());
        let begin_rewrite = std::time::Instant::now();
        let explain_plan = {
            let Stmt::Explain(ref mut explain) = *node.node else {
                unreachable!()
            };
            builder.build_explain(ctx, explain, is)?
        };
        ctx.vars.duration_rewrite = begin_rewrite.elapsed().as_nanos() as i64;
        ctx.vars.stmt_ctx_mut().tables = get_db_table_info(builder.get_visit_info());
        check_build_privileges_and_mode(ctx, node, is, builder, checked)?;
        let names = explain_plan.output_names();
        return Ok((Arc::new(explain_plan) as PhysicalPlanRef, names, 0.0, true));
    }
    if let Stmt::ExplainFor(ref explain_for) = *node.node {
        reset_for_build(ctx.vars);
        builder.resolve_ctx = Some(node.get_resolve_context());
        let begin_rewrite = std::time::Instant::now();
        let explain_plan = builder.build_explain_for(ctx, explain_for)?;
        ctx.vars.duration_rewrite = begin_rewrite.elapsed().as_nanos() as i64;
        ctx.vars.stmt_ctx_mut().tables = get_db_table_info(builder.get_visit_info());
        check_build_privileges_and_mode(ctx, node, is, builder, checked)?;
        let names = explain_plan.output_names();
        return Ok((Arc::new(explain_plan) as PhysicalPlanRef, names, 0.0, true));
    }
    if matches!(
        *node.node,
        Stmt::Kill(_)
            | Stmt::Begin(_)
            | Stmt::Commit(_)
            | Stmt::Rollback(_)
            | Stmt::Use(_)
            | Stmt::SetResourceGroup(_)
            | Stmt::DropQueryWatch(_)
            | Stmt::SetRole(_)
    ) {
        reset_for_build(ctx.vars);
        builder.resolve_ctx = Some(node.get_resolve_context());
        let begin_rewrite = std::time::Instant::now();
        let simple = builder.build_simple(ctx, node.node)?;
        ctx.vars.duration_rewrite = begin_rewrite.elapsed().as_nanos() as i64;
        ctx.vars.stmt_ctx_mut().tables = get_db_table_info(builder.get_visit_info());
        check_build_privileges_and_mode(ctx, node, is, builder, checked)?;
        let names = simple.output_names();
        return Ok((Arc::new(simple) as PhysicalPlanRef, names, 0.0, true));
    }
    if let Stmt::Set(ref raw) = *node.node {
        reset_for_build(ctx.vars);
        builder.resolve_ctx = Some(node.get_resolve_context());
        let begin_rewrite = std::time::Instant::now();
        let set_plan = builder.build_set(ctx, raw)?;
        ctx.vars.duration_rewrite = begin_rewrite.elapsed().as_nanos() as i64;
        ctx.vars.stmt_ctx_mut().tables = get_db_table_info(builder.get_visit_info());
        check_build_privileges_and_mode(ctx, node, is, builder, checked)?;
        let names = set_plan.output_names();
        return Ok((Arc::new(set_plan) as PhysicalPlanRef, names, 0.0, true));
    }
    if let Stmt::Prepare(ref raw) = *node.node {
        reset_for_build(ctx.vars);
        builder.resolve_ctx = Some(node.get_resolve_context());
        let begin_rewrite = std::time::Instant::now();
        let prep_plan = builder.build_prepare(ctx, raw);
        ctx.vars.duration_rewrite = begin_rewrite.elapsed().as_nanos() as i64;
        ctx.vars.stmt_ctx_mut().tables = get_db_table_info(builder.get_visit_info());
        check_build_privileges_and_mode(ctx, node, is, builder, checked)?;
        let names = prep_plan.output_names();
        return Ok((Arc::new(prep_plan) as PhysicalPlanRef, names, 0.0, true));
    }
    if let Stmt::Deallocate(ref raw) = *node.node {
        reset_for_build(ctx.vars);
        builder.resolve_ctx = Some(node.get_resolve_context());
        let begin_rewrite = std::time::Instant::now();
        let dealloc_plan = builder.build_deallocate(raw);
        ctx.vars.duration_rewrite = begin_rewrite.elapsed().as_nanos() as i64;
        ctx.vars.stmt_ctx_mut().tables = get_db_table_info(builder.get_visit_info());
        check_build_privileges_and_mode(ctx, node, is, builder, checked)?;
        let names = dealloc_plan.output_names();
        return Ok((Arc::new(dealloc_plan) as PhysicalPlanRef, names, 0.0, true));
    }
    if let Stmt::SetSessionStates(ref raw) = *node.node {
        reset_for_build(ctx.vars);
        builder.resolve_ctx = Some(node.get_resolve_context());
        let begin_rewrite = std::time::Instant::now();
        let simple = builder.build_set_session_states(raw);
        ctx.vars.duration_rewrite = begin_rewrite.elapsed().as_nanos() as i64;
        ctx.vars.stmt_ctx_mut().tables = get_db_table_info(builder.get_visit_info());
        check_build_privileges_and_mode(ctx, node, is, builder, checked)?;
        let names = simple.output_names();
        return Ok((Arc::new(simple) as PhysicalPlanRef, names, 0.0, true));
    }
    if matches!(&*node.node, Stmt::CreateIndex(c) if c.is_hypo())
        || matches!(&*node.node, Stmt::DropIndex(d) if d.is_hypo)
    {
        reset_for_build(ctx.vars);
        builder.resolve_ctx = Some(node.get_resolve_context());
        let begin_rewrite = std::time::Instant::now();
        let ddl = builder.build_ddl(ctx, node.node)?;
        ctx.vars.duration_rewrite = begin_rewrite.elapsed().as_nanos() as i64;
        ctx.vars.stmt_ctx_mut().tables = get_db_table_info(builder.get_visit_info());
        check_build_privileges_and_mode(ctx, node, is, builder, checked)?;
        let names = ddl.output_names();
        return Ok((Arc::new(ddl) as PhysicalPlanRef, names, 0.0, true));
    }
    if let Stmt::Admin(ref admin) = *node.node
        && admin.tp != tidb_parser::ast::AdminStmtType::AdminShowDDLJobs
    {
        reset_for_build(ctx.vars);
        builder.resolve_ctx = Some(node.get_resolve_context());
        let begin_rewrite = std::time::Instant::now();
        let plan = builder.build_admin(ctx, admin)?;
        ctx.vars.duration_rewrite = begin_rewrite.elapsed().as_nanos() as i64;
        ctx.vars.stmt_ctx_mut().tables = get_db_table_info(builder.get_visit_info());
        check_build_privileges_and_mode(ctx, node, is, builder, checked)?;
        let names = plan.output_names();
        return Ok((plan, names, 0.0, true));
    }
    if matches!(
        *node.node,
        Stmt::CreateBinding(_) | Stmt::DropBinding(_) | Stmt::SetBinding(_)
    ) {
        reset_for_build(ctx.vars);
        builder.resolve_ctx = Some(node.get_resolve_context());
        let begin_rewrite = std::time::Instant::now();
        let plan = match &*node.node {
            Stmt::CreateBinding(cb) => builder.build_create_bind_plan(ctx, cb)?,
            Stmt::DropBinding(db) => builder.build_drop_bind_plan(ctx, db)?,
            Stmt::SetBinding(sb) => builder.build_set_binding_status_plan(ctx, sb)?,
            _ => unreachable!(),
        };
        ctx.vars.duration_rewrite = begin_rewrite.elapsed().as_nanos() as i64;
        ctx.vars.stmt_ctx_mut().tables = get_db_table_info(builder.get_visit_info());
        check_build_privileges_and_mode(ctx, node, is, builder, checked)?;
        let names = plan.output_names();
        return Ok((plan, names, 0.0, true));
    }
    if let Stmt::Show(ref show) = *node.node
        && show.tp == tidb_parser::ast::ShowStmtType::TableNextRowId
    {
        reset_for_build(ctx.vars);
        builder.resolve_ctx = Some(node.get_resolve_context());
        let begin_rewrite = std::time::Instant::now();
        let plan = builder.build_show_next_row_id_plan(ctx, show);
        ctx.vars.duration_rewrite = begin_rewrite.elapsed().as_nanos() as i64;
        ctx.vars.stmt_ctx_mut().tables = get_db_table_info(builder.get_visit_info());
        check_build_privileges_and_mode(ctx, node, is, builder, checked)?;
        let names = plan.output_names();
        return Ok((Arc::new(plan) as PhysicalPlanRef, names, 0.0, true));
    }
    if matches!(*node.node, Stmt::Trace(_)) {
        reset_for_build(ctx.vars);
        builder.resolve_ctx = Some(node.get_resolve_context());
        let begin_rewrite = std::time::Instant::now();
        let trace_plan = {
            let Stmt::Trace(ref mut trace) = *node.node else {
                unreachable!()
            };
            builder.build_trace(trace)?
        };
        ctx.vars.duration_rewrite = begin_rewrite.elapsed().as_nanos() as i64;
        ctx.vars.stmt_ctx_mut().tables = get_db_table_info(builder.get_visit_info());
        if let Err(err) = check_build_privileges_and_mode(ctx, node, is, builder, checked) {
            if let Stmt::Trace(ref mut trace) = *node.node
                && let Some(inner) = trace_plan.stmt_node.lock().take()
            {
                trace.stmt = inner;
            }
            return Err(err);
        }
        let names = trace_plan.output_names();
        return Ok((Arc::new(trace_plan) as PhysicalPlanRef, names, 0.0, true));
    }

    // todo: you can customize each round's special builder (like semi join rewrite or not by signal)
    let p = build_logical_plan(ctx, node, builder)?;
    let names = ctx.arena.get(p).output_names(&ctx.arena).clone();

    check_build_privileges_and_mode(ctx, node, is, builder, checked)?;

    crate::core::recheck_cte::recheck_cte(&ctx.arena, p);

    // todo: also you can customize each round's special logical opt flag here (like decorrelate rule or not)
    let mut opt_flag = builder.get_opt_flag();
    if let Some(adjust) = opt_flag_adjust {
        opt_flag = adjust(opt_flag);
    }
    if ctx.vars.get_enable_cascades_planner() {
        // glue: blocked-by:D09.17 (the cascades planner: cascades.DefaultOptimizer.FindBestPlan)
        return Err(blocked("D09.17", "the cascades planner"));
    }
    let (final_plan, cost) = do_optimize_plan(ctx, opt_flag, p)?;
    Ok((final_plan, names, cost, false))
}

/// `optimize` (`pkg/planner/optimize.go:648-785`): builds and optimizes the default logical
/// plan, and when `tidb_opt_enable_alternative_logical_plans` is enabled, evaluates eligible
/// alternative rounds (`non-decorrelate`, `correlate`), picking the lowest-cost physical plan
/// and restoring its build context. `DurationOptimization` is recorded across all rounds.
// go: optimize L1
pub fn optimize(
    ctx: &mut PlanCtx<'_>,
    node: &mut NodeW<'_>,
    is: &dyn InfoSchemaLookup,
) -> Result<(PhysicalPlanRef, NameSlice, f64), Error> {
    let _trace_guard = if ctx.vars.stmt_ctx().enable_optimizer_debug_trace {
        Some(tidb_sessionctx::debugtrace::enter_context_common(
            ctx.vars.stmt_ctx(),
            "github.com/pingcap/tidb/pkg/planner.optimize",
        ))
    } else {
        None
    };
    let begin_opt = std::time::Instant::now();

    // Build the logical plan from the raw AST. The hint processor only keeps
    // AST-derived metadata; per-build state is allocated inside PlanBuilder.
    let mut hint_processor = crate::hint::hint_query_block::new_qb_hint_handler();
    hint_processor.accept(node.node, Some(ctx.vars.stmt_ctx()))?;
    let hint_processor = Arc::new(hint_processor);

    // build multi logical plan from raw AST.
    let need_restore_logical_plan_ctx = ctx.vars.enable_alternative_logical_plans;
    let mut checked = false;
    let initial_logical_plan_ctx = if need_restore_logical_plan_ctx {
        let saved = save_logical_plan_build_ctx(ctx.vars);
        ctx.vars
            .stmt_ctx_mut()
            .reset_alternative_logical_plan_signals();
        Some(saved)
    } else {
        None
    };

    let (mut best_plan, mut best_names, mut best_cost, non_logical) =
        build_and_optimize_logical_plan_round(ctx, node, is, &hint_processor, &mut checked, None)?;
    if non_logical {
        ctx.vars.duration_optimization = begin_opt.elapsed().as_nanos() as i64;
        return Ok((best_plan, best_names, 0.0));
    }
    let mut best_logical_plan_ctx =
        need_restore_logical_plan_ctx.then(|| save_logical_plan_build_ctx(ctx.vars));
    let mut best_visit_infos = ctx.built_visit_infos.clone();

    struct AlternativeRound {
        name: &'static str,
        adjust_flag: fn(u64) -> u64,
        enable_correlate_subquery: bool,
    }

    // Pre-compute which rounds are enabled based on the signals from the first
    // (default) build to prevent signal leakage across alternative rounds (Go optimize.go:721-732).
    let mut enabled_rounds: Vec<AlternativeRound> = Vec::new();
    if should_try_non_decorrelation_round(ctx.vars) {
        enabled_rounds.push(AlternativeRound {
            name: "non-decorrelate",
            adjust_flag: |flag| flag & !crate::core::rule::logical_rules::FlagDecorrelate,
            enable_correlate_subquery: false,
        });
    }
    if should_try_correlate_round(ctx.vars) {
        enabled_rounds.push(AlternativeRound {
            name: "correlate",
            adjust_flag: |flag| flag | crate::core::rule::logical_rules::FlagCorrelate,
            enable_correlate_subquery: true,
        });
    }

    if let Some(ref initial_ctx) = initial_logical_plan_ctx {
        for round in enabled_rounds {
            restore_logical_plan_build_ctx(ctx.vars, initial_ctx);
            ctx.arena = crate::arena::PlanArena::new();

            let saved_enable_correlate = ctx.vars.enable_correlate_subquery;
            if round.enable_correlate_subquery {
                ctx.vars.enable_correlate_subquery = true;
            }
            let round_res = build_and_optimize_logical_plan_round(
                ctx,
                node,
                is,
                &hint_processor,
                &mut checked,
                Some(round.adjust_flag),
            );
            if round.enable_correlate_subquery {
                ctx.vars.enable_correlate_subquery = saved_enable_correlate;
            }

            match round_res {
                Ok((plan, names, _cost, true)) => {
                    ctx.vars.duration_optimization = begin_opt.elapsed().as_nanos() as i64;
                    return Ok((plan, names, 0.0));
                }
                Ok((plan, names, cost, false)) => {
                    if cost < best_cost {
                        best_cost = cost;
                        best_plan = plan;
                        best_names = names;
                        best_logical_plan_ctx = Some(save_logical_plan_build_ctx(ctx.vars));
                        best_visit_infos = ctx.built_visit_infos.clone();
                    }
                }
                Err(err)
                    if crate::planctx::is_subquery_retry_sentinel(&err)
                        || crate::planctx::is_stats_load_needs_async_wait(&err)
                        || crate::util::domainmisc::is_latest_table_not_resident(&err)
                            .is_some()
                        || crate::core::plan_cache_utils::is_table_not_resident(&err).is_some() =>
                {
                    if let Some(ref best_ctx) = best_logical_plan_ctx {
                        restore_logical_plan_build_ctx(ctx.vars, best_ctx);
                    }
                    ctx.built_visit_infos = best_visit_infos;
                    ctx.vars.duration_optimization = begin_opt.elapsed().as_nanos() as i64;
                    return Err(err);
                }
                Err(err) => {
                    // Alternative rounds are optional optimizations. If one fails,
                    // log and continue — the first round's plan is still valid.
                    tidb_base::log_warn!(
                        "alternative logical plan round failed",
                        "round" => round.name,
                        "error" => &err
                    );
                }
            }
        }
    }

    if let Some(ref best_ctx) = best_logical_plan_ctx {
        restore_logical_plan_build_ctx(ctx.vars, best_ctx);
    }
    ctx.built_visit_infos = best_visit_infos;
    ctx.vars.duration_optimization = begin_opt.elapsed().as_nanos() as i64;
    Ok((best_plan, best_names, best_cost))
}

/// OptimizeExecStmt to handle the "execute" statement
///
/// `buildLogicalPlan` (`PlanBuilder.Build`) has no `EXECUTE` arm yet, so its arm
/// (`buildExecute`) is called directly after the same resets. `GetPlanFromPlanCache` is the
/// plan cache's miss path (nothing is cached, the plan-cache exception A3); it ends in
/// `OptimizeAstNode` with this statement's planning context. `exec.Stmt` (the prepared AST)
/// stays in `exec.prep_stmt`. `domain_is` is the session's newest InfoSchema for the metadata
/// lock of the cache's preprocessing (`domain.GetDomain(sctx).InfoSchema()`).
// go: OptimizeExecStmt L2 (Build has no EXECUTE arm yet: buildExecute is called directly)
pub fn optimize_exec_stmt(
    ctx: &mut PlanCtx<'_>,
    exec_ast: &ExecuteStmt,
    is: &dyn InfoSchemaLookup,
    domain_is: Option<&dyn InfoSchemaLookup>,
) -> Result<(Execute, NameSlice), Error> {
    let mut builder = new_plan_builder(&[]);
    builder.init(ctx.vars, Some(InfoSchemaHandle(is.snapshot())), None);

    reset_for_build(ctx.vars);
    let mut exec = builder.build_execute(ctx, exec_ast)?;
    let prep_stmt = Arc::clone(&exec.prep_stmt);
    let mut prep_stmt = prep_stmt.lock();
    let before_visit_infos = Arc::clone(&prep_stmt.visit_infos);
    ctx.vars.stmt_ctx_mut().tables = get_db_table_info(&prep_stmt.visit_infos);
    if crate::core::plan_cache_utils::is_prepare_only_dml(&prep_stmt.prepared_ast.stmt) {
        ctx.vars
            .stmt_ctx()
            .set_stmt_type(prep_stmt.prepared_ast.stmt_type.clone());
        if prep_stmt.params.len() != exec.params.len() {
            return Err(tidb_base::dbterror::plannererrors::ErrWrongParamCount.clone());
        }
        return Err(blocked("X", "executing DML statement on read-only node"));
    }
    let parts = SessionPlanCtx::take_from(ctx);
    let planned = get_plan_from_plan_cache_with_privs(
        &parts,
        ctx.vars,
        false,
        is,
        domain_is,
        &mut prep_stmt,
        &exec.params,
        &mut |vars, node, is| optimize_ast_node_with_visit_infos(&parts, vars, node, is),
    );
    parts.put_back(ctx);
    let (plan, names) = planned?;
    if !Arc::ptr_eq(&before_visit_infos, &prep_stmt.visit_infos) {
        ctx.vars.stmt_ctx_mut().tables = get_db_table_info(&prep_stmt.visit_infos);
    }
    exec.plan = Some(plan);
    exec.output_names = names.clone();
    Ok((exec, names))
}

/// The resets of `buildLogicalPlan` before `Build`: the plan and column ids,
/// `MapScalarSubQ`, `MapHashCode2UniqueID4ExtendedCol` and the rewrite phase information.
// go-part: buildLogicalPlan (the resets before Build) L1
pub(crate) fn reset_for_build(vars: &mut SessionVars) {
    vars.state.plan_id.0.store(0, Ordering::SeqCst);
    vars.state.plan_column_id.0.store(0, Ordering::SeqCst);
    vars.state.map_scalar_sub_q = Vec::new();
    vars.state.map_hash_code_to_unique_id_4_extended_col.clear();
    // failpoint mockRandomPlanID: not ported (no failpoints).

    // reset fields about rewrite (RewritePhaseInfo.Reset: the fields are flattened into the
    // session variables)
    vars.duration_rewrite = 0;
    vars.duration_preprocess_sub_query = 0;
    vars.preprocess_sub_queries = 0;
}

/// `buildLogicalPlan`: `PlanBuilder.Build` after the resets, then the statement's table
/// list. The `Execute` branch of the table list is [`optimize_exec_stmt`]'s (Build has no
/// EXECUTE arm yet).
// go: buildLogicalPlan L2 (the Execute branch is optimize_exec_stmt's)
pub fn build_logical_plan<'ast>(
    ctx: &mut PlanCtx<'_>,
    node: &'ast NodeW<'_>,
    builder: &mut PlanBuilder<'ast>,
) -> Result<crate::PlanId, Error> {
    reset_for_build(ctx.vars);
    builder.resolve_ctx = Some(node.get_resolve_context());
    let begin_rewrite = std::time::Instant::now();
    let p = builder.build(ctx, node.node)?;
    ctx.vars.duration_rewrite = begin_rewrite.elapsed().as_nanos() as i64;
    ctx.vars.stmt_ctx_mut().tables = get_db_table_info(builder.get_visit_info());
    Ok(p)
}

/// `setVarHintChecker` checks a `SET_VAR` hint: the variable exists and may be set by a
/// hint (a warning otherwise).
// go: setVarHintChecker L1 [M-ERRVAL]
pub fn set_var_hint_checker(var_name: &str, hint: &str) -> (bool, Option<Error>) {
    let Some(sys_var) = get_sys_var(var_name) else {
        // no such a variable
        return (
            false,
            Some(ErrUnresolvedHintName.fast_gen_by_args(vec![
                Arg::go_string(var_name.as_bytes().to_vec()),
                Arg::go_string(hint.as_bytes().to_vec()),
            ])),
        );
    };
    let mut warning = None;
    if !sys_var.is_hint_updatable_verified {
        warning = Some(
            ErrNotHintUpdatable
                .fast_gen_by_args(vec![Arg::go_string(var_name.as_bytes().to_vec())]),
        );
    }
    (true, warning)
}

/// `hypoIndexChecker(ctx, is)`: resolves the column offset of a `HYPO_INDEX` hint's column.
// go: hypoIndexChecker L1
fn hypo_index_checker(
    is: &dyn InfoSchemaLookup,
    db: &CIStr,
    tbl: &CIStr,
    col: &CIStr,
) -> Result<isize, Error> {
    let t = match is.table_by_name(db, tbl) {
        Ok(t) => t,
        Err(err)
            if tidb_base::incompatible_metadata::is_incompatible_metadata(&err)
                || crate::core::plan_cache_utils::is_table_not_resident(&err).is_some() =>
        {
            return Err(err);
        }
        Err(_) => {
            return Err(tidb_base::errors::new_no_stack_error(format!(
                "table '{}.{}' doesn't exist",
                db.o, tbl.o
            )));
        }
    };
    if let Some(cols) = &t.columns {
        for (i, tbl_col) in cols.iter().enumerate() {
            if tbl_col.name.l == col.l {
                return Ok(i as isize);
            }
        }
    }
    Err(tidb_base::errors::new_no_stack_error(format!(
        "can't find column {} in table {}.{}",
        col.o, db.o, tbl.o
    )))
}

// Go's `init` stores `Optimize` / `IsReadOnly` into function variables of `core`,
// `indexadvisor` and `bindinfo` (import cycles); the crate calls them directly.
// go: init L2 (cross-package function variables; the crate calls the functions directly)

#[cfg(test)]
mod kill_privilege_tests {
    use super::*;
    use std::collections::HashMap;
    use tidb_parser::auth::UserIdentity;
    use tidb_parser::{ParseOptions, parse};
    use tidb_privilege::{DynamicPrivRecord, Handle, MySQLPrivilege, UserPrivileges, UserRecord};
    use tidb_sessionctx::exprstatic as es;
    use tidb_sessionctx::session_mgr::{ProcessInfo, SessionManager};
    use tidb_sessionctx::variable::session::GlobalVarAccessor;

    struct DummyAcc;
    impl GlobalVarAccessor for DummyAcc {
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

    struct EmptyIs;
    impl InfoSchemaLookup for EmptyIs {
        fn table_by_name(
            &self,
            schema: &CIStr,
            table: &CIStr,
        ) -> Result<Arc<tidb_model::TableInfo>, Error> {
            Err(
                tidb_infoschema::error::ErrTableNotExists.fast_gen_by_args(vec![
                    tidb_base::gofmt::Arg::from(schema.o.clone()),
                    tidb_base::gofmt::Arg::from(table.o.clone()),
                ]),
            )
        }
        fn table_by_id(&self, _id: i64) -> Result<Option<Arc<tidb_model::TableInfo>>, Error> {
            Ok(None)
        }
        fn schema_name_by_id(&self, _id: i64) -> Option<CIStr> {
            None
        }
        fn schema_meta_version(&self) -> i64 {
            1
        }
        fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
            Arc::new(EmptyIs)
        }
    }

    struct MockSm(HashMap<u64, Arc<ProcessInfo>>);
    impl SessionManager for MockSm {
        fn show_process_list(&self) -> HashMap<u64, Arc<ProcessInfo>> {
            self.0.clone()
        }
        fn get_process_info(&self, id: u64) -> Option<Arc<ProcessInfo>> {
            self.0.get(&id).cloned()
        }
        fn kill(&self, _conn_id: u64, _query: bool, _max_exec_time: bool, _runaway: bool) {}
        fn kill_all_connections(&self) {}
        fn server_id(&self) -> u64 {
            1
        }
        fn has_valid_server_id(&self) -> bool {
            true
        }
    }

    fn run_kill_plan(
        sql: &str,
        login_user: &str,
        priv_handle: &Arc<Handle>,
        sm: Arc<dyn SessionManager>,
    ) -> Result<OptimizedPlan, Error> {
        let mut stmt = parse(sql, &ParseOptions::default())
            .unwrap()
            .stmts
            .remove(0);
        let mut vars = SessionVars::new(Box::new(DummyAcc));
        vars.user = Some(UserIdentity {
            username: login_user.to_owned(),
            hostname: "%".to_owned(),
            ..Default::default()
        });
        let ev = es::new_eval_context(vec![]);
        let expr_ctx = es::new_expr_context(vec![es::with_eval_ctx(ev)]);
        let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
        ctx.has_dirty_content = Some(Arc::new(|_| false));
        ctx.privilege_manager = Some(Arc::new(UserPrivileges::new(
            login_user,
            "%",
            Arc::clone(priv_handle),
        )));
        ctx.session_manager = Some(sm);
        let mut node = crate::core::resolve::new_node_w(&mut stmt);
        let (plan, _) = optimize_stmt(&mut ctx, &mut node, &EmptyIs, None)?;
        Ok(plan)
    }

    #[test]
    fn kill_privilege_enforcement_matches_go() {
        let mut mp = MySQLPrivilege::new();
        mp.add_user(UserRecord::new(
            "%",
            "alice",
            tidb_base::mysql::PrivilegeType(0),
        ));
        mp.add_user(UserRecord::new("%", "super_u", tidb_base::mysql::SuperPriv));
        mp.add_user(UserRecord::new(
            "%",
            "conn_admin",
            tidb_base::mysql::PrivilegeType(0),
        ));
        mp.add_dynamic_priv(DynamicPrivRecord::new(
            "conn_admin",
            "%",
            "CONNECTION_ADMIN",
            false,
        ));
        let handle = Arc::new(Handle::new(mp));

        let mut procs = HashMap::new();
        procs.insert(
            100,
            Arc::new(ProcessInfo {
                id: 100,
                user: "bob".to_owned(),
                host: "127.0.0.1:40000".to_owned(),
                ..Default::default()
            }),
        );
        procs.insert(
            101,
            Arc::new(ProcessInfo {
                id: 101,
                user: "alice".to_owned(),
                host: "127.0.0.1:40001".to_owned(),
                ..Default::default()
            }),
        );
        let sm: Arc<dyn SessionManager> = Arc::new(MockSm(procs));

        let denied = match run_kill_plan("KILL QUERY 100", "alice", &handle, Arc::clone(&sm)) {
            Ok(_) => panic!("alice must not kill bob's conn"),
            Err(e) => e,
        };
        assert_eq!(denied.code(), 1227);
        assert!(
            denied.to_string().contains("SUPER or CONNECTION_ADMIN"),
            "{denied}"
        );

        assert!(matches!(
            run_kill_plan("KILL 100", "super_u", &handle, Arc::clone(&sm)).unwrap(),
            OptimizedPlan::Physical(p) if p.kind() == crate::base::PhysicalKind::Simple
        ));
        assert!(matches!(
            run_kill_plan("KILL QUERY 100", "conn_admin", &handle, Arc::clone(&sm)).unwrap(),
            OptimizedPlan::Physical(p) if p.kind() == crate::base::PhysicalKind::Simple
        ));
        // Own connection, CONNECTION_ID(), and unknown ID require no extra privilege.
        run_kill_plan("KILL QUERY 101", "alice", &handle, Arc::clone(&sm)).unwrap();
        run_kill_plan("KILL CONNECTION_ID()", "alice", &handle, Arc::clone(&sm)).unwrap();
        run_kill_plan("KILL CONNECTION_ID(1)", "alice", &handle, Arc::clone(&sm)).unwrap();
        run_kill_plan("KILL 99999", "alice", &handle, sm).unwrap();
    }

    #[test]
    fn explain_bypasses_non_prepared_plan_cache_except_plan_cache_format() {
        let run = |sql: &str, vars: &mut SessionVars| -> Result<OptimizedPlan, Error> {
            let mut stmt = parse(sql, &ParseOptions::default())
                .unwrap()
                .stmts
                .remove(0);
            // Mirror ResetContextOfStmt (crates/executor/src/select.rs:744-755), which runs
            // before planner::optimize_stmt in real execution.
            if let Stmt::Explain(explain) = &stmt {
                let sc = vars.stmt_ctx_mut();
                sc.in_explain_stmt = true;
                sc.explain_format = explain.format.clone();
            }
            let ev = es::new_eval_context(vec![]);
            let expr_ctx = es::new_expr_context(vec![es::with_eval_ctx(ev)]);
            let mut ctx = PlanCtx::new(vars, expr_ctx);
            let mut node = crate::core::resolve::new_node_w(&mut stmt);
            let (plan, _) = optimize_stmt(&mut ctx, &mut node, &EmptyIs, None)?;
            Ok(plan)
        };

        // When tidb_enable_non_prepared_plan_cache = ON (e.g., via SysVarSync in a mixed
        // cluster), outer EXPLAIN and inner non-plan_cache formats bypass the cache just like
        // Go pkg/planner/optimize.go:72-84.
        for sql in [
            "EXPLAIN SELECT 1",
            "EXPLAIN FORMAT = 'brief' SELECT 1",
            "EXPLAIN FORMAT = 'row' SELECT 1",
            "EXPLAIN FORMAT = 'verbose' SELECT 1",
        ] {
            let mut vars = SessionVars::new(Box::new(DummyAcc));
            vars.enable_non_prepared_plan_cache = true;
            let plan = run(sql, &mut vars).unwrap_or_else(|e| panic!("{sql} failed: {e}"));
            assert!(matches!(
                plan,
                OptimizedPlan::Physical(p) if p.kind() == crate::base::PhysicalKind::Explain
            ));
        }

        // Non-fast-plan EXPLAIN FORMAT = 'plan_cache' enters the non-prepared plan cache checker
        // and emits a `skip non-prepared plan-cache:` warning for tableless `SELECT 1`.
        let mut vars = SessionVars::new(Box::new(DummyAcc));
        vars.enable_non_prepared_plan_cache = true;
        vars.session_plan_cache_size = 100;
        let plan = run("EXPLAIN FORMAT = 'plan_cache' SELECT 1", &mut vars)
            .expect("EXPLAIN FORMAT='plan_cache' should succeed with warning");
        assert!(matches!(
            plan,
            OptimizedPlan::Physical(p) if p.kind() == crate::base::PhysicalKind::Explain
        ));
        let warns: Vec<String> = vars
            .stmt_ctx()
            .get_warnings()
            .into_iter()
            .map(|w| w.err.to_string())
            .collect();
        assert!(
            warns.iter().any(|w| w.contains(
                "skip non-prepared plan-cache: queries that have sub-queries are not supported"
            )),
            "expected skip non-prepared plan-cache warning, got {warns:?}"
        );

        let mut vars = SessionVars::new(Box::new(DummyAcc));
        vars.enable_non_prepared_plan_cache = true;
        vars.session_plan_cache_size = 100;
        let plan = run("SELECT 1", &mut vars).expect("literal SELECT should fall through cleanly");
        assert!(matches!(plan, OptimizedPlan::Physical(_)));
        assert!(
            vars.stmt_ctx().get_warnings().is_empty(),
            "plain literal SELECT must not warn on non-prepared skip"
        );

        let mut vars = SessionVars::new(Box::new(DummyAcc));
        vars.enable_non_prepared_plan_cache = true;
        vars.in_multi_stmts = true;
        run("SELECT 1", &mut vars).unwrap();

        let mut vars = SessionVars::new(Box::new(DummyAcc));
        vars.enable_non_prepared_plan_cache = true;
        vars.stmt_ctx_mut().in_restricted_sql = true;
        run("SELECT 1", &mut vars).unwrap();
    }

    #[test]
    fn parse_parameterized_sql_failure_warns_and_falls_back_cleanly() {
        use tidb_base::mysql::{NotNullFlag, PriKeyFlag, TypeLong};
        use tidb_model::{ColumnInfo, StatePublic, TableInfo};
        use tidb_parser::types::FieldType;

        struct OneTableIs(Arc<TableInfo>);
        impl InfoSchemaLookup for OneTableIs {
            fn schema_meta_version(&self) -> i64 {
                1
            }
            fn table_by_name(
                &self,
                schema: &CIStr,
                table: &CIStr,
            ) -> Result<Arc<TableInfo>, Error> {
                if schema.l == "test" && table.l == "t" {
                    Ok(Arc::clone(&self.0))
                } else {
                    Err(
                        tidb_infoschema::error::ErrTableNotExists.fast_gen_by_args(vec![
                            tidb_base::gofmt::Arg::from(schema.o.clone()),
                            tidb_base::gofmt::Arg::from(table.o.clone()),
                        ]),
                    )
                }
            }
            fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
                Ok((id == self.0.id).then(|| Arc::clone(&self.0)))
            }
            fn schema_name_by_id(&self, id: i64) -> Option<CIStr> {
                (id == 2).then(|| CIStr::new("test"))
            }
            fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
                Arc::new(OneTableIs(Arc::clone(&self.0)))
            }
        }

        let mut ft = FieldType::new(TypeLong);
        ft.set_flen(11);
        ft.set_charset("binary");
        ft.set_collate("binary");
        ft.add_flag(NotNullFlag | PriKeyFlag);
        let tbl = Arc::new(TableInfo {
            id: 100,
            dbid: 2,
            name: CIStr::new("t"),
            columns: Some(vec![Arc::new(ColumnInfo {
                id: 1,
                name: CIStr::new("id"),
                offset: 0,
                field_type: ft,
                state: StatePublic,
                ..Default::default()
            })]),
            pk_is_handle: true,
            state: StatePublic,
            version: 5,
            max_column_id: 1,
            ..Default::default()
        });
        let is = OneTableIs(tbl);

        let sql = "SELECT id FROM t WHERE id > 1";
        let mut stmt = parse(sql, &ParseOptions::default())
            .unwrap()
            .stmts
            .remove(0);
        let mut vars = SessionVars::new(Box::new(DummyAcc));
        vars.current_db = "test".to_owned();
        vars.enable_non_prepared_plan_cache = true;
        vars.session_plan_cache_size = 100;
        let ev = es::new_eval_context(vec![]);
        let expr_ctx = es::new_expr_context(vec![es::with_eval_ctx(ev)]);
        let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
        ctx.has_dirty_content = Some(Arc::new(|_| false));
        let mut node = crate::core::resolve::new_node_w(&mut stmt);
        // Point SelectField.text span (7..9) at unparseable tokens so
        // `restore_for_non_prep_plan_cache` emits invalid parameterized SQL and triggers
        // `ParseParameterizedSQL` failure fallback (Go optimize.go:106-111).
        node.set_raw_sql(
            b"SELECT (( FROM t WHERE id > 1",
            tidb_parser::gocharset::encoding::Encoding::UTF8,
        );

        let res = get_plan_from_non_prepared_plan_cache(&mut ctx, &node, &is, None)
            .expect("ParseParameterizedSQL failure must return Ok(None) fallback");
        assert!(res.is_none(), "expected Ok(None) fallback on parse error");
        assert!(
            !vars.found_in_plan_cache,
            "fallback must not report a cache hit"
        );
        assert!(
            vars.state
                .plan_cache_params
                .lock()
                .all_param_values()
                .is_empty(),
            "ParseParameterizedSQL failure must not pollute plan_cache_params"
        );
        let warns: Vec<String> = vars
            .stmt_ctx()
            .get_warnings()
            .into_iter()
            .map(|w| w.err.to_string())
            .collect();
        assert!(
            !warns.is_empty(),
            "expected ParseParameterizedSQL warning on fallback"
        );
    }

    #[test]
    fn incompatible_1105_propagates_through_hypo_index_checker_and_view_check() {
        use tidb_infoschema::infoschema_v2::{
            IncompatibleTableEntry, TableItem, new_data, new_info_schema_v2,
        };
        use tidb_model::DBInfo;

        let data = new_data();
        data.add_db(
            1,
            DBInfo {
                id: 10,
                name: CIStr::new("test"),
                ..Default::default()
            },
        );
        data.add_name_only(TableItem {
            db_name: CIStr::new("test"),
            db_id: 10,
            table_name: CIStr::new("incompat_v6"),
            table_id: 101,
            schema_version: 1,
            tomb: false,
        });
        let _ = data.record_incompatible_table(IncompatibleTableEntry {
            table_id: 101,
            db_name: "test".to_owned(),
            table_name: "incompat_v6".to_owned(),
            version: 6,
            error: "unsupported table version 6".to_owned(),
        });
        let is = new_info_schema_v2(None, None, data);

        // 1. `hypo_index_checker` must propagate 1105 instead of turning it into "doesn't exist".
        let err = hypo_index_checker(
            &is,
            &CIStr::new("test"),
            &CIStr::new("incompat_v6"),
            &CIStr::new("id"),
        )
        .unwrap_err();
        assert!(
            tidb_base::incompatible_metadata::is_incompatible_metadata(&err),
            "hypo_index_checker must propagate 1105, got {err:?}"
        );

        // 2. `PlanBuilder::check_table_is_view` must propagate 1105 instead of returning `false`.
        let mut pb = PlanBuilder {
            is: Some(crate::core::preprocess::InfoSchemaHandle(Arc::new(is))),
            ..Default::default()
        };
        let view_err = pb
            .check_table_is_view(&CIStr::new("test"), &CIStr::new("incompat_v6"))
            .unwrap_err();
        assert!(
            tidb_base::incompatible_metadata::is_incompatible_metadata(&view_err),
            "check_table_is_view must propagate 1105, got {view_err:?}"
        );
    }

    #[test]
    fn handle_invalid_binding_drops_matching_session_binding_for_global_scope() {
        let make_entry = |digest: &str, bind_sql: &str| tidb_sessionctx::context::SqlBindingEntry {
            original_sql: "select * from `t` where `a` = ?".to_owned(),
            bind_sql: bind_sql.to_owned(),
            default_db: "test".to_owned(),
            status: "enabled".to_owned(),
            create_time: tidb_types::time::Time::default(),
            update_time: tidb_types::time::Time::default(),
            charset: "utf8mb4".to_owned(),
            collation: "utf8mb4_bin".to_owned(),
            source: "manual".to_owned(),
            sql_digest: digest.to_owned(),
            raw_sql_digest: digest.to_owned(),
            plan_digest: String::new(),
            fuzzy_digest: String::new(),
            table_names: vec![("test".to_owned(), "t".to_owned())],
            is_universal: false,
            unported_ast: false,
            invalid: std::sync::atomic::AtomicBool::new(false),
            compiled_hints: std::sync::OnceLock::new(),
            compiled_id: std::sync::OnceLock::new(),
        };
        let mut vars = SessionVars::new(Box::new(DummyAcc));
        let handle = Arc::new(crate::session_binding::new_session_binding_handle());
        let session_entry = Arc::new(make_entry(
            "digest_shared",
            "SELECT /*+ USE_INDEX(t, idx_a) */ * FROM t WHERE a = ?",
        ));
        let unrelated_entry = Arc::new(make_entry(
            "digest_other",
            "SELECT /*+ USE_INDEX(t, idx_b) */ * FROM t WHERE b = ?",
        ));
        handle.append_session_binding("digest_shared", vec![Arc::clone(&session_entry)]);
        handle.append_session_binding("digest_other", vec![Arc::clone(&unrelated_entry)]);
        vars.state.session_binding_handle = Some(Arc::clone(&handle) as _);

        let global_entry = make_entry(
            "digest_shared",
            "SELECT /*+ USE_INDEX(t, missing_idx) */ * FROM t WHERE a = ?",
        );
        // Go `optimize.go:839-851` unconditionally drops any matching session binding before
        // returning for `level == "session"`, even when the failing binding came from global scope.
        handle_invalid_binding(&vars, "global", &global_entry);

        assert!(
            global_entry
                .invalid
                .load(std::sync::atomic::Ordering::Acquire)
        );
        let remaining: Vec<String> = handle
            .get_all_session_bindings()
            .into_iter()
            .map(|b| b.sql_digest.clone())
            .collect();
        assert_eq!(remaining, vec!["digest_other".to_owned()]);
    }
}
