//! go-file: pkg/executor/compiler.go
//!
//! `Compiler.Compile`: an AST statement to an `ExecStmt` (preprocess, optimize, the
//! transaction's MaxTS / TSO decision). `Compile` runs the planner's `IsReadOnly`,
//! `Preprocess` and `planner.Optimize` over the session's planning context
//! (`SessionContext::get_plan_ctx`, whose expression context is the session's
//! `sessionexpr`), D05.3 spec §9. Where the plan is not ready yet (physical optimization
//! stops at the statistics derivation / FindBestTask boundaries, D10.6 / D10.2), `Optimize`
//! returns the boundary error and the statement is refused before anything ran
//! (VS1 plan §4.3).

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::dbterror::plannererrors::ErrInternal;
use tidb_base::mysql::NoPriority;
use tidb_parser::ast;
use tidb_planner::PhysicalKind;
use tidb_planner::core::common_plans::Execute;
use tidb_planner::core::plan_cache::is_safe_to_reuse_point_get_executor;
use tidb_planner::core::plan_cache_utils::InfoSchemaLookup;
use tidb_planner::core::preprocess::{
    InfoSchemaHandle, PreprocessOpt, PreprocessorReturn, init_txn_context_provider,
    with_domain_info_schema, with_preprocessor_return, with_stale_read_inputs,
};
use tidb_planner::core::resolve::{NodeW, new_node_w};
use tidb_planner::optimize::{OptimizedPlan, optimize_stmt};
use tidb_types::field_name::NameSlice;

use crate::adapter::{ExecStmt, TelemetryInfo};
use crate::glue::{Plan, PlanCacheStmtRef, SessionContext};

/// Compiler compiles an ast.StmtNode to a physical plan.
///
/// Go keeps the session in the compiler; here `compile` takes it.
#[derive(Default)]
pub struct Compiler;

/// `plannercore.Preprocess(ctx, sctx, nodeW, WithPreprocessorReturn(ret),
/// InitTxnContextProvider)`, then the session's `SetReadonlyUserVarMap` that Go's
/// `Preprocess` makes.
///
/// Go's `ensureInfoSchema` reads the transaction manager's InfoSchema when the return value
/// has none; the Rust preprocessor takes it in the return value (as PREPARE hands it in), so
/// the transaction's InfoSchema is set there. The domain's InfoSchema is for the metadata
/// lock (`with_domain_info_schema`).
///
/// The stale read processor takes the inputs the session evaluated for this statement
/// (D05.4 stale read spec §2.7), and the provider switch of `updateStateFromStaleReadProcessor`
/// ([`PreprocessorReturn::stale_read_provider`]) is made here, right after the walk: Go
/// makes it during the walk, so it stays made when the walk fails later, and its error
/// (Go's walk stops there) comes before the walk's.
// glue: Compile's plannercore.Preprocess call (the InfoSchemas are handed in, M-CTX)
fn preprocess(
    sctx: &mut dyn SessionContext,
    node_w: &mut NodeW<'_>,
    txn_is: Option<&Arc<dyn InfoSchemaLookup>>,
    domain_is: Option<&Arc<dyn InfoSchemaLookup>>,
) -> Result<(), Error> {
    let ret = PreprocessorReturn {
        info_schema: txn_is.map(|is| InfoSchemaHandle(Arc::clone(is))),
        ..Default::default()
    };
    let mut opts: Vec<PreprocessOpt> = vec![
        with_preprocessor_return(ret),
        Box::new(init_txn_context_provider),
        with_stale_read_inputs(sctx.take_stale_read_inputs()),
    ];
    if let Some(d) = domain_is {
        opts.push(with_domain_info_schema(Arc::clone(d)));
    }
    let (domain_accessor, privilege_manager) = sctx.preprocess_services();
    if let Some(da) = domain_accessor {
        opts.push(tidb_planner::core::preprocess::with_domain_accessor(da));
    }
    if let Some(pm) = privilege_manager {
        opts.push(tidb_planner::core::preprocess::with_privilege_manager(pm));
    }
    if let Some(span) = sctx.trace_span() {
        opts.push(tidb_planner::core::preprocess::with_trace_span(Some(span)));
    }
    let (ret, res) =
        tidb_planner::core::preprocess::preprocess(sctx.get_session_vars_mut(), node_w, opts);
    sctx.set_readonly_user_var_map(ret.readonly_user_vars);
    if let Some(provider) = ret.stale_read_provider {
        sctx.enter_new_txn_with_stale_read_provider(provider.ts, provider.is, node_w.node)?;
    }
    res
}

/// `plannercore.GetPreparedStmt(execStmt, sessVars)` for an `EXECUTE` statement.
// glue: Compile's `if execStmt, ok := stmtNode.(*ast.ExecuteStmt)` around plannercore.GetPreparedStmt
fn get_prepared_stmt(
    sctx: &dyn SessionContext,
    stmt_node: &ast::Stmt,
) -> Result<Option<PlanCacheStmtRef>, Error> {
    match stmt_node {
        ast::Stmt::Execute(exec_stmt) => Ok(Some(
            tidb_planner::core::plan_cache_utils::get_prepared_stmt(
                exec_stmt,
                sctx.get_session_vars(),
            )?,
        )),
        _ => Ok(None),
    }
}

/// `planner.Optimize(ctx, c.Ctx, nodeW, is)` over the session's planning context
/// (`GetPlanCtx`). The domain's InfoSchema is for the plan cache's metadata lock. The
/// transaction's InfoSchema is always there in Go (`GetTxnInfoSchema` never returns nil): a
/// session without one is a defect of whoever built it, an internal error (D05.4 stale read
/// spec §1.3), not a boundary.
// glue: Compile's planner.Optimize call (the session's planning context, N2)
fn planner_optimize(
    sctx: &mut dyn SessionContext,
    node_w: &mut NodeW<'_>,
    is: Option<&Arc<dyn InfoSchemaLookup>>,
    domain_is: Option<&Arc<dyn InfoSchemaLookup>>,
    prepared: Option<&PlanCacheStmtRef>,
) -> Result<(OptimizedPlan, NameSlice), Error> {
    let Some(is) = is else {
        return Err(ErrInternal.gen_with_stack("the session has no transaction InfoSchema", vec![]));
    };
    let mut parts = sctx.get_plan_ctx();
    let may_eval_subquery = match prepared {
        // The prepared statement was checked by `PREPARE`.
        Some(prepared) => prepared_may_eval_subquery(&prepared.lock(), is.schema_meta_version()),
        None => {
            let may = stmt_may_eval_subquery(node_w);
            if may {
                crate::retry_guard::check_retry_safe_subqueries(node_w.node)?;
            }
            may
        }
    };
    if may_eval_subquery {
        let side_effect = match prepared {
            Some(prepared) => {
                crate::retry_guard::subquery_side_effect(&prepared.lock().prepared_ast.stmt)
            }
            None => crate::retry_guard::subquery_side_effect(node_w.node),
        };
        parts.eval_subquery_first_row = sctx.build_eval_subquery_first_row(&parts, side_effect);
    }
    // Go requests a timestamp for every statement that has no point plan, also when nothing will
    // read it (`SELECT 1`, `SET`). Without a table there is no reader, so none is requested here.
    let has_table =
        |ctx: &tidb_planner::core::resolve::ContextRef| !ctx.lock().get_table_names().is_empty();
    let has_table = match prepared {
        Some(prepared) => has_table(&prepared.lock().resolve_ctx),
        None => has_table(&node_w.get_resolve_context()),
    };
    let started_ts = has_table
        .then(|| sctx.txn_warmup())
        .flatten()
        .map(|warmup| {
            parts.advise_txn_warmup = Some(warmup.advise);
            warmup.started
        });
    let trace_span = sctx.trace_span();
    let mut ctx = parts.into_plan_ctx(sctx.get_session_vars_mut());
    ctx.trace_span = trace_span;
    let planned = optimize_stmt(&mut ctx, node_w, is.as_ref(), domain_is.map(|d| d.as_ref()));
    drop(ctx);
    // Also after an error, like Go, whose hook prepares the transaction itself: planning is
    // repeated with this timestamp when a subquery needs one. Nothing outlives this call.
    if let Some(started) = started_ts.and_then(|s| s.lock().take()) {
        sctx.adopt_txn_warmup(started)?;
    }
    planned
}

/// Returns true if compiling `node_w` could invoke `EvalSubqueryFirstRow`: the AST contains a
/// subquery, a resolved table is a view (whose body may contain a subquery after expansion), or
/// the statement is `EXECUTE` (whose prepared body is not in `node_w.node`).
///
/// Keeping this cheap pre-check in `planner_optimize` avoids allocating the subquery evaluation
/// closure on point-get and plain base-table queries.
// glue: N2 lazy EvalSubqueryFirstRow guard
pub(crate) fn stmt_may_eval_subquery(node_w: &NodeW<'_>) -> bool {
    if node_w
        .get_resolve_context()
        .lock()
        .get_table_names()
        .values()
        .any(|tw| tw.table_info.is_view())
    {
        return true;
    }
    stmt_has_subquery(node_w.node)
}

/// [`stmt_may_eval_subquery`] for an `EXECUTE`, over the prepared statement it runs. After a
/// schema change the answer is always yes: a table the statement names may have become a view,
/// which is only seen when the plan cache preprocesses the statement again. Statements other
/// than a plain `SELECT` are not looked into.
// glue: N2 lazy EvalSubqueryFirstRow guard of a prepared statement
fn prepared_may_eval_subquery(
    prepared: &tidb_planner::core::plan_cache_utils::PlanCacheStmt,
    schema_version: i64,
) -> bool {
    prepared.schema_version != schema_version
        || prepared
            .resolve_ctx
            .lock()
            .get_table_names()
            .values()
            .any(|tw| tw.table_info.is_view())
        || *prepared
            .ast_has_subquery
            .get_or_init(|| match prepared.prepared_ast.stmt.as_ref() {
                ast::Stmt::Select(sel) => select_has_subquery(sel),
                _ => true,
            })
}

fn order_by_has_subquery(order_by: Option<&ast::OrderByClause>) -> bool {
    order_by.is_some_and(|o| o.items.iter().any(|i| expr_has_subquery(&i.expr)))
}

fn limit_has_subquery(limit: Option<&ast::Limit>) -> bool {
    limit.is_some_and(|l| {
        expr_has_subquery(&l.count) || l.offset.as_ref().is_some_and(expr_has_subquery)
    })
}

fn set_opr_has_subquery(set: &ast::SetOprStmt) -> bool {
    set.with.is_some()
        || set_opr_list_has_subquery(&set.select_list)
        || order_by_has_subquery(set.order_by.as_deref())
        || limit_has_subquery(set.limit.as_deref())
}

fn set_opr_list_has_subquery(list: &ast::SetOprSelectList) -> bool {
    list.with.is_some()
        || order_by_has_subquery(list.order_by.as_deref())
        || limit_has_subquery(list.limit.as_deref())
        || list.selects.iter().any(|s| match s {
            ast::SetOprNode::Select(sel) => select_has_subquery(sel),
            ast::SetOprNode::List(inner) => set_opr_list_has_subquery(inner),
            ast::SetOprNode::Unported(_) => false,
        })
}

fn stmt_has_subquery(stmt: &ast::Stmt) -> bool {
    match stmt {
        ast::Stmt::Select(sel) => select_has_subquery(sel),
        ast::Stmt::Explain(ex) => stmt_has_subquery(&ex.stmt),
        ast::Stmt::Trace(tr) => stmt_has_subquery(&tr.stmt),
        ast::Stmt::Execute(_) => true,
        ast::Stmt::SetOpr(set) => set_opr_has_subquery(set),
        ast::Stmt::Show(show) => {
            show.pattern.as_ref().is_some_and(expr_has_subquery)
                || show.where_.as_ref().is_some_and(expr_has_subquery)
                || limit_has_subquery(show.limit.as_deref())
        }
        ast::Stmt::Admin(admin) => admin.where_.as_ref().is_some_and(expr_has_subquery),
        ast::Stmt::Set(set) => set.variables.iter().any(|v| expr_has_subquery(&v.value)),
        ast::Stmt::Do(do_stmt) => do_stmt.exprs.iter().any(expr_has_subquery),
        _ => false,
    }
}

fn select_has_subquery(sel: &ast::SelectStmt) -> bool {
    if sel.with.is_some() {
        return true;
    }
    if let Some(from) = &sel.from
        && join_has_subquery(&from.table_refs)
    {
        return true;
    }
    if sel
        .fields
        .fields
        .iter()
        .any(|f| f.expr.as_ref().is_some_and(expr_has_subquery))
    {
        return true;
    }
    if sel.where_.as_ref().is_some_and(expr_has_subquery) {
        return true;
    }
    if let Some(g) = &sel.group_by
        && g.items.iter().any(|i| expr_has_subquery(&i.expr))
    {
        return true;
    }
    if sel
        .having
        .as_ref()
        .is_some_and(|h| expr_has_subquery(&h.expr))
    {
        return true;
    }
    sel.window_specs.iter().any(window_spec_has_subquery)
        || order_by_has_subquery(sel.order_by.as_deref())
        || limit_has_subquery(sel.limit.as_deref())
}

fn window_spec_has_subquery(spec: &ast::WindowSpec) -> bool {
    let bound = |b: &ast::FrameBound| b.expr.as_ref().is_some_and(expr_has_subquery);
    spec.partition_by
        .as_ref()
        .is_some_and(|p| p.items.iter().any(|i| expr_has_subquery(&i.expr)))
        || order_by_has_subquery(spec.order_by.as_deref())
        || spec
            .frame
            .as_ref()
            .is_some_and(|f| bound(&f.extent.start) || bound(&f.extent.end))
}

fn join_has_subquery(j: &ast::Join) -> bool {
    j.left.as_ref().is_some_and(rsn_has_subquery)
        || j.right.as_ref().is_some_and(rsn_has_subquery)
        || j.on.as_ref().is_some_and(|on| expr_has_subquery(&on.expr))
}

fn rsn_has_subquery(n: &ast::ResultSetNode) -> bool {
    match n {
        ast::ResultSetNode::TableSource(ts) => rsn_has_subquery(&ts.source),
        ast::ResultSetNode::Join(inner) => join_has_subquery(inner),
        ast::ResultSetNode::Select(sel) => select_has_subquery(sel),
        ast::ResultSetNode::SetOpr(set) => set_opr_has_subquery(set),
        ast::ResultSetNode::TableName(_) | ast::ResultSetNode::Unported(_) => false,
    }
}

fn expr_has_subquery(e: &ast::Expr) -> bool {
    match e {
        ast::Expr::Subquery(_) | ast::Expr::Exists(_) | ast::Expr::CompareSubquery(_) => true,
        ast::Expr::Aggregate(a) => {
            a.args.iter().any(expr_has_subquery) || order_by_has_subquery(a.order.as_deref())
        }
        ast::Expr::FuncCall(f) => f.args.iter().any(expr_has_subquery),
        ast::Expr::PatternIn(p) => {
            expr_has_subquery(&p.expr)
                || p.sel.as_ref().is_some_and(expr_has_subquery)
                || p.list.iter().any(expr_has_subquery)
        }
        ast::Expr::Binary(b) => expr_has_subquery(&b.l) || expr_has_subquery(&b.r),
        ast::Expr::Unary(u) => expr_has_subquery(&u.v),
        ast::Expr::FuncCast(c) => expr_has_subquery(&c.expr),
        ast::Expr::Paren(inner) => expr_has_subquery(inner),
        ast::Expr::PatternLike(p) => expr_has_subquery(&p.expr) || expr_has_subquery(&p.pattern),
        ast::Expr::PatternRegexp(p) => expr_has_subquery(&p.expr) || expr_has_subquery(&p.pattern),
        ast::Expr::Between(b) => {
            expr_has_subquery(&b.expr) || expr_has_subquery(&b.left) || expr_has_subquery(&b.right)
        }
        ast::Expr::IsNull(i) => expr_has_subquery(&i.expr),
        ast::Expr::IsTruth(i) => expr_has_subquery(&i.expr),
        ast::Expr::Case(c) => {
            c.value.as_ref().is_some_and(expr_has_subquery)
                || c.when_clauses
                    .iter()
                    .any(|w| expr_has_subquery(&w.expr) || expr_has_subquery(&w.result))
                || c.else_clause.as_ref().is_some_and(expr_has_subquery)
        }
        ast::Expr::Row(r) => r.values.iter().any(expr_has_subquery),
        ast::Expr::SetCollation(s) => expr_has_subquery(&s.expr),
        ast::Expr::MatchAgainst(m) => expr_has_subquery(&m.against),
        ast::Expr::Variable(v) => v.value.as_ref().is_some_and(expr_has_subquery),
        ast::Expr::Window(w) => {
            w.args.iter().any(expr_has_subquery) || window_spec_has_subquery(&w.spec)
        }
        ast::Expr::Column(_)
        | ast::Expr::Value(_)
        | ast::Expr::ParamMarker(_)
        | ast::Expr::Default(_)
        | ast::Expr::Values(_)
        | ast::Expr::TableName(_)
        | ast::Expr::TimeUnit(_)
        | ast::Expr::GetFormatSelector(_)
        | ast::Expr::TrimDirection(_)
        | ast::Expr::Position(_)
        | ast::Expr::Unported(_) => false,
    }
}

/// Warns at most once per session (until `tidb_replica_read` switches away from
/// `closest-replicas`) when `tidb_replica_read = 'closest-replicas'` runs without a configured
/// `labels.zone`.
///
/// Note: Go TiDB v8.5.8 (`pkg/executor/adapter.go:462-465`) logs this only in
/// `ExecStmt.RebuildPlan` on retry; deduplicating per session avoids per-query log flooding.
// glue: Go adapter.go:462-465 missing zone label warning for closest-replicas (session-deduplicated)
pub fn warn_missing_closest_zone_label(sctx: &dyn SessionContext) -> bool {
    let replica_read_scope = sctx.get_read_replica_scope();
    let vars = sctx.get_session_vars();
    if vars.get_replica_read().is_closest_read()
        && (replica_read_scope.is_empty() || replica_read_scope == tidb_kv::kv::GlobalReplicaScope)
        && vars.take_missing_closest_zone_warn()
    {
        tidb_base::log_warn!("tidb can't read closest replicas due to it haven't zone label");
        return true;
    }
    false
}

/// The "compile SQL panic" log of `Compile`'s deferred recover: Go panics with a kill or OOM error
/// there, tidb-rs returns it.
// go-part: Compiler.Compile
fn log_compile_panic(sctx: &dyn SessionContext, text: &str, err: &Error) {
    if !tidb_memory::sqlkiller::is_runtime_kill_or_oom_error(err) {
        return;
    }
    let vars = sctx.get_session_vars();
    let stack =
        tidb_base::errors::format_backtrace_string(&std::backtrace::Backtrace::force_capture());
    tidb_base::log_error!(
        "compile SQL panic",
        "conn" => vars.connection_id,
        "session_alias" => vars.session_alias.as_str(),
        "SQL" => text,
        "stack" => stack.as_str(),
        "recover" => err,
    );
}

impl Compiler {
    /// Compile compiles an ast.StmtNode to a physical plan.
    ///
    /// `text` is `stmtNode.Text()` (the parser AST does not keep the text, the session
    /// passes it); the node wrapper carries it to the planner, whose builder reads the
    /// select fields' text in it (expression column names). The statement is handed over (D05.3 spec §9.2): Go's preprocessor and
    /// optimizer write to the node they share by pointer; here they write to the statement
    /// `Compile` owns, which is then frozen into the `Arc` of `ExecStmt.StmtNode` (the session
    /// hands the same `Arc` to the transaction manager). An `Execute` plan of a point get
    /// takes the point plan short path when `IsSafeToReusePointGetExecutor` says so (D05.3
    /// spec §10).
    // go: Compiler.Compile L2 (emits Go's compile SQL panic error log on 1317/3024/8175/8176, N3 §3.4 & Decision 10)
    pub fn compile(
        &self,
        sctx: &mut dyn SessionContext,
        stmt_node: ast::Stmt,
        text: &str,
    ) -> Result<ExecStmt, Error> {
        self.compile_retryable(sctx, stmt_node, text)
            .map_err(|(_, err)| err)
    }

    /// Like [`Compiler::compile`], returning `Err((Some(stmt_node), err))` when compilation stops
    /// before freezing `stmt_node` into an `Arc` (used by `tidb-session` for bounded async SIEVE
    /// table-cache warm-up retries on concurrent DDL).
    // go-part: Compiler.Compile
    pub fn compile_retryable(
        &self,
        sctx: &mut dyn SessionContext,
        stmt_node: ast::Stmt,
        text: &str,
    ) -> Result<ExecStmt, (Option<ast::Stmt>, Error)> {
        self.compile_retryable_with_span(sctx, stmt_node, text, text)
    }

    /// Like [`Compiler::compile_retryable`], using `span_text` for AST `Span` resolution (when
    /// parser byte offsets index the full multi-statement or untrimmed query text) while keeping
    /// `text` as the per-statement `ExecStmt::text` and diagnostic SQL text.
    // go-part: Compiler.Compile
    pub fn compile_retryable_with_span(
        &self,
        sctx: &mut dyn SessionContext,
        stmt_node: ast::Stmt,
        text: &str,
        span_text: &str,
    ) -> Result<ExecStmt, (Option<ast::Stmt>, Error)> {
        self.compile_retryable_with_raw_span(
            sctx,
            stmt_node,
            text,
            span_text.as_bytes(),
            tidb_parser::gocharset::encoding::Encoding::UTF8,
        )
    }

    /// Like [`Compiler::compile_retryable_with_span`], accepting the original raw SQL wire bytes
    /// and parse-time `client_enc` so `SelectField` `Span` offsets slice raw bytes without
    /// non-UTF-8 drift or panics (`#582`).
    // go-part: Compiler.Compile
    pub fn compile_retryable_with_raw_span(
        &self,
        sctx: &mut dyn SessionContext,
        stmt_node: ast::Stmt,
        text: &str,
        raw_span_bytes: &[u8],
        client_enc: tidb_parser::gocharset::encoding::Encoding,
    ) -> Result<ExecStmt, (Option<ast::Stmt>, Error)> {
        let res = {
            let mut trace_guard = crate::trace::SctxTraceSpanGuard::enter(sctx, "executor.Compile");
            self.compile_inner(
                trace_guard.sctx(),
                stmt_node,
                text,
                raw_span_bytes,
                client_enc,
            )
        };
        if let Err((_, err)) = &res {
            log_compile_panic(sctx, text, err);
        }
        res
    }

    // go-part: Compiler.Compile
    fn compile_inner(
        &self,
        sctx: &mut dyn SessionContext,
        mut stmt_node: ast::Stmt,
        text: &str,
        raw_span_bytes: &[u8],
        client_enc: tidb_parser::gocharset::encoding::Encoding,
    ) -> Result<ExecStmt, (Option<ast::Stmt>, Error)> {
        let is_read_only =
            match tidb_planner::optimize::is_read_only(&stmt_node, sctx.get_session_vars()) {
                Ok(v) => v,
                Err(e) => return Err((Some(stmt_node), e)),
            };
        sctx.get_session_vars_mut().stmt_ctx_mut().is_read_only = is_read_only;

        // Do preprocess and validate.
        let (is, is_lookup, prepared_obj, final_plan, names, resolve_ctx) = {
            let domain_lookup = sctx.get_domain_info_schema_lookup();
            let mut node_w = new_node_w(&mut stmt_node);
            node_w.set_raw_sql(raw_span_bytes, client_enc);
            let txn_lookup = sctx.get_txn_info_schema_lookup();
            let prep_res = preprocess(
                sctx,
                &mut node_w,
                txn_lookup.as_ref(),
                domain_lookup.as_ref(),
            );
            if let Err(e) = prep_res {
                drop(node_w);
                return Err((Some(stmt_node), e));
            }
            let is = sctx.get_txn_info_schema();
            let is_lookup = sctx.get_txn_info_schema_lookup();
            warn_missing_closest_zone_label(sctx);
            // handle the execute statement
            let prepared_obj = match get_prepared_stmt(sctx, node_w.node) {
                Ok(v) => v,
                Err(e) => {
                    drop(node_w);
                    return Err((Some(stmt_node), e));
                }
            };
            // Build the final physical plan.
            let (final_plan, names) = match planner_optimize(
                sctx,
                &mut node_w,
                is_lookup.as_ref(),
                domain_lookup.as_ref(),
                prepared_obj.as_ref(),
            ) {
                Ok(v) => v,
                Err(e) => {
                    drop(node_w);
                    return Err((Some(stmt_node), e));
                }
            };
            let resolve_ctx = node_w.get_resolve_context();
            (is, is_lookup, prepared_obj, final_plan, names, resolve_ctx)
        };
        Self::finish_compile(
            sctx,
            stmt_node,
            text,
            is,
            is_lookup.as_deref(),
            prepared_obj,
            (final_plan, names),
            Some(resolve_ctx),
        )
        .map_err(|e| (None, e))
    }

    /// Compiles an autocommit `EXECUTE` of the binary protocol whose prepared statement has
    /// already run as a point get, when its plan is in the plan cache: only what
    /// [`Compiler::compile`] does for such a statement that something can see. Gives the
    /// statement back when it needs the general path; then nothing but the warnings the caller
    /// takes back has changed.
    ///
    /// The caller has checked that nothing outside the statement asks for the general path (a
    /// stale read, a trace, an evicted SQL binding, the read-only switches).
    // glue: short compile path of a cached point get (rs-native-opt)
    #[allow(
        clippy::result_large_err,
        reason = "the statement goes back to the caller, as in compile_retryable"
    )]
    pub fn compile_cached_point_get(
        &self,
        sctx: &mut dyn SessionContext,
        stmt_node: ast::Stmt,
        text: &str,
        is: crate::glue::InfoSchemaRef,
        domain_is: &dyn InfoSchemaLookup,
        parts: &tidb_planner::planctx::SessionPlanCtx,
    ) -> Result<Result<ExecStmt, Error>, ast::Stmt> {
        let ast::Stmt::Execute(exec_ast) = &stmt_node else {
            return Err(stmt_node);
        };
        let Ok(prepared_obj) = tidb_planner::core::plan_cache_utils::get_prepared_stmt(
            exec_ast,
            sctx.get_session_vars(),
        ) else {
            return Err(stmt_node);
        };
        // Most statements that are not point gets stop here.
        if prepared_obj.lock().point_get.executor.is_none() {
            return Err(stmt_node);
        }
        let Some(args) = &exec_ast.binary_args else {
            return Err(stmt_node);
        };
        let params: Vec<tidb_expression::ExprRef> =
            if let Some(exprs) = args.downcast_ref::<Vec<tidb_expression::ExprRef>>() {
                exprs.clone()
            } else if let Some(datums) = args.downcast_ref::<Vec<tidb_types::datum::Datum>>() {
                tidb_planner::core::plan_cache::datums_to_const_exprs(datums)
            } else {
                return Err(stmt_node);
            };
        let planned = {
            let mut prepared = prepared_obj.lock();
            if let Ok(is_read_only) =
                tidb_planner::optimize::ast_is_read_only(&prepared.prepared_ast.stmt)
            {
                let vars = sctx.get_session_vars_mut();
                vars.stmt_ctx_mut().is_read_only = is_read_only;
                tidb_planner::core::plan_cache::optimize_cached_point_get(
                    parts,
                    vars,
                    is.as_ref(),
                    Some(domain_is),
                    &mut prepared,
                    &params,
                )
            } else {
                None
            }
        };
        let Some((plan, names)) = planned else {
            return Err(stmt_node);
        };
        let execute = Execute {
            name: exec_ast.name.clone(),
            params,
            prep_stmt: Arc::clone(&prepared_obj),
            plan: Some(plan),
            output_names: names.clone(),
            stmt_text: String::new(),
        };
        let is_lookup = Arc::clone(&is);
        let compiled = Self::finish_compile(
            sctx,
            stmt_node,
            text,
            Some(is),
            Some(is_lookup.as_ref()),
            Some(prepared_obj),
            (OptimizedPlan::Execute(Box::new(execute)), names),
            None,
        );
        if let Err(err) = &compiled {
            log_compile_panic(sctx, text, err);
        }
        Ok(compiled)
    }

    /// `Compile` after `Optimize`: builds the `ExecStmt`. `resolve_ctx` is the statement's own
    /// (an `EXECUTE` is counted by its prepared statement's).
    // go-part: Compiler.Compile
    #[allow(clippy::too_many_arguments)]
    fn finish_compile(
        sctx: &mut dyn SessionContext,
        stmt_node: ast::Stmt,
        text: &str,
        is: Option<crate::glue::InfoSchemaRef>,
        is_lookup: Option<&dyn InfoSchemaLookup>,
        prepared_obj: Option<PlanCacheStmtRef>,
        (final_plan, names): (OptimizedPlan, NameSlice),
        resolve_ctx: Option<tidb_planner::core::resolve::ContextRef>,
    ) -> Result<ExecStmt, Error> {
        // The planner is done writing: from here on the statement is shared (ExecStmt, the
        // transaction manager), D05.3 spec §9.2.
        let stmt_node = Arc::new(stmt_node);

        let (in_restricted_sql, resource_group) = {
            let vars = sctx.get_session_vars();
            (
                vars.in_restricted_sql,
                vars.stmt_ctx().resource_group_name.clone(),
            )
        };
        if let Some(prepared_obj) = &prepared_obj {
            let guard = prepared_obj.lock();
            let prep_resolve_ctx = guard.resolve_ctx.lock();
            count_stmt_node(
                &guard.prepared_ast.stmt,
                &prep_resolve_ctx,
                in_restricted_sql,
                &resource_group,
            );
        } else if let Some(resolve_ctx) = resolve_ctx {
            let rctx = resolve_ctx.lock();
            count_stmt_node(&stmt_node, &rctx, in_restricted_sql, &resource_group);
        }
        if !in_restricted_sql {
            sctx.get_session_vars_mut().last_stmt_node_counted = true;
        }
        let mut lower_priority = false;
        if sctx.get_session_vars().stmt_ctx().priority == NoPriority {
            lower_priority = need_lower_priority(&final_plan);
        }
        let mut stmt = ExecStmt::new(text.to_owned(), None, is.clone());
        let plan_any: Arc<dyn std::any::Any + Send + Sync> = match final_plan {
            OptimizedPlan::Physical(p) => {
                stmt.plan = Some(Arc::clone(&p));
                Arc::new(p)
            }
            OptimizedPlan::Execute(mut exec) => {
                // One Execute plan, shared by the statement context and the statement (Go
                // stores the same pointer in both).
                // `executePlan.Stmt.Text()`: the prepared statement, not the EXECUTE.
                exec.stmt_text = sctx.get_session_vars().stmt_ctx().original_sql.to_string();
                let exec: Arc<Execute> = Arc::from(exec);
                stmt.execute_plan = Some(Arc::clone(&exec));
                exec
            }
        };
        sctx.get_session_vars_mut()
            .stmt_ctx_mut()
            .set_plan(Some(plan_any));
        stmt.lower_priority = lower_priority;
        stmt.stmt_node = Some(stmt_node);
        stmt.output_names = names;
        stmt.ti = Arc::new(TelemetryInfo::default());
        // Use cached plan if possible.
        // The point plan short path (D05.3 spec §10.1): the session sees `PsStmt` and calls
        // `ExecStmt.PointGet`, which reuses the point get executor kept in the prepared
        // statement (MaxTS).
        if let (Some(prepared_obj), Some(is_lookup)) = (&prepared_obj, is_lookup) {
            let safe = is_safe_to_reuse_point_get_executor(
                sctx.get_session_vars(),
                is_lookup,
                &prepared_obj.lock(),
            );
            if safe
                && let Some(exec) = &stmt.execute_plan
                && let Some(point_plan) = exec
                    .plan
                    .as_ref()
                    .filter(|p| p.kind() == PhysicalKind::PointGet)
            {
                // notify to re-use the cached plan
                stmt.ps_stmt = Some(Arc::clone(prepared_obj));
                stmt.plan = Some(Arc::clone(point_plan));
                stmt.execute_plan = None;
            }
        }

        // `AdviseOptimizeWithPlan` of every transaction context provider looks through an
        // Execute plan to the plan inside it (`if execute, ok := plan.(*plannercore.Execute)`),
        // which is what the session's hook takes.
        let advised = match (&stmt.plan, &stmt.execute_plan) {
            (Some(p), _) => Some(p),
            (None, Some(e)) => e.plan.as_ref(),
            (None, None) => None,
        };
        if let Some(p) = advised {
            sctx.advise_optimize_with_plan_and_then_warm_up(p)?;
        }

        Ok(stmt)
    }
}

/// needLowerPriority checks whether it's needed to lower the execution priority of a query.
/// If the estimated output row count of any operator in the physical plan tree is greater
/// than the specific threshold, we'll set it to lowPriority when sending it to the
/// coprocessor.
///
/// The plans here are physical or `Execute` (no `Insert`, `Delete`, `Update`: the
/// write path).
// go: needLowerPriority L1
fn need_lower_priority(p: &OptimizedPlan) -> bool {
    match p {
        OptimizedPlan::Physical(x) => is_physical_plan_need_lower_priority(x),
        OptimizedPlan::Execute(x) => match &x.plan {
            Some(p) => need_lower_priority(&OptimizedPlan::Physical(Arc::clone(p))),
            None => false,
        },
    }
}

/// Returns whether any operator in the physical plan tree has an estimated row count exceeding
/// `config.log.expensive_threshold` (Go `isPhysicalPlanNeedLowerPriority`).
///
/// In Go, non-physical plans (`Explain`, `Set`, `Simple`, `Prepare`, `Deallocate`, etc.) do not
/// implement `base.PhysicalPlan` and return `false` in `needLowerPriority`; in Rust they share
/// `PhysicalPlanRef` with `stats_info() == None`, so checking `stats_info().is_some()` (plus
/// `PointGet`, whose `StatsCount` is always `1.0`) avoids panicking on stats-less plans.
// go: isPhysicalPlanNeedLowerPriority L1
fn is_physical_plan_need_lower_priority(p: &Plan) -> bool {
    let expensive_threshold = tidb_base::config::get_global_config()
        .log
        .expensive_threshold as i64;
    if (p.stats_info().is_some() || matches!(p.kind(), tidb_planner::base::PhysicalKind::PointGet))
        && (p.stats_count() as i64) > expensive_threshold
    {
        return true;
    }

    for child in p.children() {
        if is_physical_plan_need_lower_priority(child) {
            return true;
        }
    }

    false
}

/// CountStmtNode records the number of statements with the same type.
// go: CountStmtNode L1
pub fn count_stmt_node(
    stmt_node: &ast::Stmt,
    resolve_ctx: &tidb_planner::core::resolve::Context,
    in_restricted_sql: bool,
    resource_group: &str,
) {
    if in_restricted_sql {
        return;
    }

    let type_label =
        tidb_sessionctx::stmtctx::get_stmt_label(stmt_node).unwrap_or_else(|_| "other".to_owned());
    let cfg = tidb_base::config::get_global_config();
    if cfg.status.record_qps_by_db || cfg.status.record_db_label {
        let db_labels = get_stmt_db_label(stmt_node, resolve_ctx);
        if cfg.status.record_qps_by_db {
            for db_label in db_labels {
                tidb_metrics::db_stmt_node_inc(&db_label, &type_label);
            }
        } else if cfg.status.record_db_label {
            for db_label in db_labels {
                tidb_metrics::stmt_node_inc(&type_label, &db_label, resource_group);
            }
        }
    } else {
        tidb_metrics::stmt_node_inc(&type_label, "", resource_group);
    }
}

/// Extracts the distinct database labels referenced by `stmt_node` (`pkg/executor/compiler.go:216`).
// go: getStmtDbLabel L2 (covers ported AST statement variants; unported write/DDL variants fall through to default "")
pub(crate) fn get_stmt_db_label(
    stmt_node: &ast::Stmt,
    resolve_ctx: &tidb_planner::core::resolve::Context,
) -> std::collections::BTreeSet<String> {
    let mut db_label_set = std::collections::BTreeSet::new();

    match stmt_node {
        ast::Stmt::CreateIndex(x) => {
            db_label_set.insert(x.table.schema.o.clone());
        }
        ast::Stmt::DropIndex(x) => {
            db_label_set.insert(x.table.schema.o.clone());
        }
        ast::Stmt::Select(x) => {
            if let Some(from) = &x.from {
                for db in get_db_from_join(&from.table_refs, resolve_ctx) {
                    db_label_set.insert(db);
                }
            }
        }
        ast::Stmt::Show(x) => {
            db_label_set.insert(x.db_name.clone());
            if let Some(t) = &x.table {
                db_label_set.insert(t.schema.o.clone());
            }
        }
        ast::Stmt::Use(x) => {
            db_label_set.insert(x.db_name.clone());
        }
        ast::Stmt::CreateBinding(x) => {
            if let Some(ast::Stmt::Select(sel)) = x.origin_node.as_deref()
                && let Some(from) = &sel.from
            {
                for db in get_db_from_join(&from.table_refs, resolve_ctx) {
                    db_label_set.insert(db);
                }
            }
            if db_label_set.is_empty()
                && let Some(ast::Stmt::Select(sel)) = x.hinted_node.as_deref()
                && let Some(from) = &sel.from
            {
                for db in get_db_from_join(&from.table_refs, resolve_ctx) {
                    db_label_set.insert(db);
                }
            }
        }
        ast::Stmt::DropBinding(x) => {
            if let Some(ast::Stmt::Select(sel)) = x.origin_node.as_deref()
                && let Some(from) = &sel.from
            {
                for db in get_db_from_join(&from.table_refs, resolve_ctx) {
                    db_label_set.insert(db);
                }
            }
            if db_label_set.is_empty()
                && let Some(ast::Stmt::Select(sel)) = x.hinted_node.as_deref()
                && let Some(from) = &sel.from
            {
                for db in get_db_from_join(&from.table_refs, resolve_ctx) {
                    db_label_set.insert(db);
                }
            }
        }
        ast::Stmt::SetBinding(x) => {
            if let Some(ast::Stmt::Select(sel)) = x.origin_node.as_deref()
                && let Some(from) = &sel.from
            {
                for db in get_db_from_join(&from.table_refs, resolve_ctx) {
                    db_label_set.insert(db);
                }
            }
            if db_label_set.is_empty()
                && let Some(ast::Stmt::Select(sel)) = x.hinted_node.as_deref()
                && let Some(from) = &sel.from
            {
                for db in get_db_from_join(&from.table_refs, resolve_ctx) {
                    db_label_set.insert(db);
                }
            }
        }
        _ => {}
    }

    if db_label_set.is_empty() {
        db_label_set.insert(String::new());
    }
    db_label_set
}

/// Extracts database names from a `Join` without cloning (preserving `TableName` pointer keys).
// glue: borrowed Join traversal for getDbFromResultNode so TableName pointer keys match resolve_ctx
fn get_db_from_join(
    join: &ast::Join,
    resolve_ctx: &tidb_planner::core::resolve::Context,
) -> Vec<String> {
    let mut db_labels = Vec::new();
    if let Some(left) = &join.left {
        db_labels.extend(get_db_from_result_node(left, resolve_ctx));
    }
    if let Some(right) = &join.right {
        db_labels.extend(get_db_from_result_node(right, resolve_ctx));
    }
    db_labels
}

/// Extracts database names referenced inside a `ResultSetNode` (`pkg/executor/compiler.go:542`).
// go: getDbFromResultNode L1
pub(crate) fn get_db_from_result_node(
    result_node: &ast::ResultSetNode,
    resolve_ctx: &tidb_planner::core::resolve::Context,
) -> Vec<String> {
    let mut db_labels = Vec::new();
    match result_node {
        ast::ResultSetNode::TableSource(x) => {
            return get_db_from_result_node(&x.source, resolve_ctx);
        }
        ast::ResultSetNode::Select(x) => {
            if let Some(from) = &x.from {
                return get_db_from_join(&from.table_refs, resolve_ctx);
            }
        }
        ast::ResultSetNode::TableName(x) => {
            if let Some(x_w) = resolve_ctx.get_table_name(x)
                && let Some(db_info) = &x_w.db_info
            {
                db_labels.push(db_info.name.o.clone());
            }
        }
        ast::ResultSetNode::Join(x) => {
            return get_db_from_join(x, resolve_ctx);
        }
        _ => {}
    }
    db_labels
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapter::tests::MockSession;

    fn compile_err(sql: &str) -> Error {
        let mut s = MockSession::new(u64::MAX);
        let stmt = tidb_parser::parse(sql, &Default::default())
            .expect("parse")
            .stmts
            .remove(0);
        Compiler.compile(&mut s, stmt, sql).err().unwrap()
    }

    /// A plain statement is handed over and planned (D05.3 spec §9.2): the mock session has
    /// no transaction InfoSchema, which Go never lacks, so `Optimize` stops with an internal
    /// error (not a boundary); an EXECUTE of an unknown statement is Go's `ErrStmtNotFound`
    /// from `planner.IsReadOnly`.
    #[test]
    fn compile_plans_a_plain_statement() {
        let e = compile_err("select 1");
        assert!(ErrInternal.equal(&e), "{e}");
        assert_eq!(tidb_base::blocked::blocked_by(&e), None);
        assert_eq!(
            e.to_string(),
            "[planner:1815]the preprocessor has no transaction InfoSchema"
        );
        let e = compile_err("execute s");
        assert_eq!(e.code(), 8111, "{e}");
    }

    #[test]
    fn missing_closest_zone_warning_emits_once_per_session_until_mode_switches() {
        let mut s = MockSession::new(u64::MAX);
        s.vars.stmt_ctx_mut().is_read_only = true;
        s.vars
            .set_system_var("tidb_replica_read", "closest-replicas")
            .unwrap();

        // First read-only check without labels.zone emits the warning; repeat calls do not spam.
        assert!(warn_missing_closest_zone_label(&s));
        assert!(!warn_missing_closest_zone_label(&s));
        assert!(!warn_missing_closest_zone_label(&s));

        // Re-setting closest-replicas without leaving does not re-trigger the warning.
        s.vars
            .set_system_var("tidb_replica_read", "closest-replicas")
            .unwrap();
        assert!(!warn_missing_closest_zone_label(&s));

        // Switching away and back re-arms the one-shot warning.
        s.vars
            .set_system_var("tidb_replica_read", "leader")
            .unwrap();
        assert!(!warn_missing_closest_zone_label(&s));
        s.vars
            .set_system_var("tidb_replica_read", "closest-replicas")
            .unwrap();
        assert!(warn_missing_closest_zone_label(&s));
        assert!(!warn_missing_closest_zone_label(&s));
    }

    #[test]
    fn is_physical_plan_need_lower_priority_uses_stats_count_and_handles_statsless_plans() {
        use tidb_planner::PhysicalPlan;
        use tidb_planner::core::common_plans::{Simple, SimpleKillStmt, SimpleStmt};
        use tidb_planner::core::physical_plans::{PhysicalLimit, PhysicalTableDual};
        use tidb_planner::core::point_get_plan::{BatchPointGetPlan, PointGetPlan};
        use tidb_planner::property::StatsInfo;

        let threshold = tidb_base::config::get_global_config()
            .log
            .expensive_threshold as f64;
        let mut s = MockSession::new(u64::MAX);
        let expr_ctx = tidb_sessionctx::exprstatic::new_expr_context(Vec::new());
        let ctx = tidb_planner::PlanCtx::new(&mut s.vars, expr_ctx);

        // 1. Stats-less non-physical plan (Simple) must not panic and returns false.
        let simple: Plan = Arc::new(Simple::from_stmt(
            SimpleStmt::Kill(SimpleKillStmt {
                query: true,
                connection_id: 1,
                tidb_extension: false,
                expr_func_name: None,
                expr_invalid: false,
            }),
            0,
            None,
        ));
        assert!(!is_physical_plan_need_lower_priority(&simple));

        // 2. PointGetPlan has stats_count() == 1.0 (below default expensive_threshold).
        let pg: Plan = Arc::new(PointGetPlan::default());
        assert!(!is_physical_plan_need_lower_priority(&pg));

        // 2b. BatchPointGetPlan carries stats_info (set by BatchPointGetPlan::init) and is
        //     evaluated via StatsCount() just like Go.
        let bpg_small: Plan = Arc::new(BatchPointGetPlan::default().init(
            &ctx,
            Some(Arc::new(StatsInfo {
                row_count: threshold,
                ..Default::default()
            })),
            tidb_expression::new_schema(Vec::new()),
            tidb_types::field_name::NameSlice::new(),
            0,
        ));
        assert!(!is_physical_plan_need_lower_priority(&bpg_small));
        let bpg_large: Plan = Arc::new(BatchPointGetPlan::default().init(
            &ctx,
            Some(Arc::new(StatsInfo {
                row_count: threshold + 1.0,
                ..Default::default()
            })),
            tidb_expression::new_schema(Vec::new()),
            tidb_types::field_name::NameSlice::new(),
            0,
        ));
        assert!(is_physical_plan_need_lower_priority(&bpg_large));

        // 3. Plan at or below threshold returns false; strictly above returns true.
        let at_thresh: Plan = Arc::new(
            PhysicalTableDual {
                row_count: 1,
                ..Default::default()
            }
            .init(
                &ctx,
                Some(Arc::new(StatsInfo {
                    row_count: threshold,
                    ..Default::default()
                })),
                0,
            ),
        );
        assert!(!is_physical_plan_need_lower_priority(&at_thresh));

        let over_thresh: Plan = Arc::new(
            PhysicalTableDual {
                row_count: 1,
                ..Default::default()
            }
            .init(
                &ctx,
                Some(Arc::new(StatsInfo {
                    row_count: threshold + 1.0,
                    ..Default::default()
                })),
                0,
            ),
        );
        assert!(is_physical_plan_need_lower_priority(&over_thresh));

        // 4. Child exceeding threshold makes parent return true even when parent is small.
        let mut parent = PhysicalLimit {
            count: 5,
            ..Default::default()
        }
        .init(
            &ctx,
            Some(Arc::new(StatsInfo {
                row_count: 5.0,
                ..Default::default()
            })),
            0,
            Vec::new(),
        );
        parent.set_children(vec![over_thresh]);
        let parent_ref: Plan = Arc::new(parent);
        assert!(is_physical_plan_need_lower_priority(&parent_ref));
    }

    #[test]
    fn count_stmt_node_and_db_labels() {
        use tidb_model::{DBInfo, TableInfo};
        use tidb_parser::ast::ResultSetNode;
        use tidb_planner::core::resolve::{TableNameW, new_context, table_name_key};

        let mut stmt = tidb_parser::parse("SELECT * FROM mydb.t1", &Default::default())
            .expect("parse")
            .stmts
            .remove(0);
        let mut rctx = new_context();
        if let ast::Stmt::Select(sel) = &mut stmt
            && let Some(from) = &sel.from
            && let Some(ResultSetNode::TableSource(ts)) = from.table_refs.left.as_ref()
            && let ResultSetNode::TableName(tn) = &ts.source
        {
            rctx.add_table_name(TableNameW {
                table_name: table_name_key(tn),
                db_info: Some(Arc::new(DBInfo {
                    name: tidb_parser::model::CIStr::new("mydb"),
                    ..Default::default()
                })),
                table_info: Arc::new(TableInfo::default()),
            });
        }

        let dbs = get_stmt_db_label(&stmt, &rctx);
        assert_eq!(dbs.into_iter().collect::<Vec<_>>(), vec!["mydb"]);

        let rg = "rg_count_stmt_test";
        let before = tidb_metrics::stmt_node_total("Select", "", rg);
        // Restricted SQL is ignored.
        count_stmt_node(&stmt, &rctx, true, rg);
        assert_eq!(tidb_metrics::stmt_node_total("Select", "", rg), before);
        // Normal SQL increments tidb_executor_statement_total.
        count_stmt_node(&stmt, &rctx, false, rg);
        assert_eq!(tidb_metrics::stmt_node_total("Select", "", rg), before + 1);

        // USE statement extracts its target db name.
        let use_stmt = tidb_parser::parse("USE analytics", &Default::default())
            .expect("parse")
            .stmts
            .remove(0);
        let use_dbs = get_stmt_db_label(&use_stmt, &rctx);
        assert_eq!(use_dbs.into_iter().collect::<Vec<_>>(), vec!["analytics"]);
    }
}
