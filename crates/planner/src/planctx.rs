//! go-file: pkg/planner/plannersession/context.go
//!
//! `PlanCtx` of N1 §6.3 / N2 §3.3: what Go reaches through `p.SCtx()` while planning.
//!
//! glue: N1/N2 (Go: `base.PlanContext`, carried by every plan node).

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_expr_pushdown::infer_pushdown::{
    PushDownContext, new_push_down_context_from_session_vars,
};
use tidb_kv::kv::Client;
use tidb_privilege::PrivilegeManagerRef;
use tidb_sessionctx::context::{DomainAccessor, InstancePlanCache};
use tidb_sessionctx::exprctx::{
    BuildContextRef, EvalContextRef, ExprContext, ExprContextRef, with_null_reject_check,
};
use tidb_sessionctx::ranger::context::RangerContext;
use tidb_sessionctx::session_mgr::SessionManager;
use tidb_sessionctx::variable::session::SessionVars;

use crate::PhysicalPlanRef;
use crate::arena::PlanArena;
use crate::core::plan_cache_utils::InfoSchemaLookup;
use crate::core::preprocess::InfoSchemaHandle;
use tidb_types::datum::Datum;

/// The planning context of one statement.
///
/// Fields are public on purpose: inside one function, `ctx.arena`, `ctx.expr_ctx` and
/// `ctx.vars` are disjoint field borrows and need no [`PlanCtx::split`] (pilot finding F3).
///
/// TODO(VS1-10): the statement context (`&'s StmtCtx`) and the InfoSchema the statement was
/// routed with (VS1 plan §4.1) join these fields with the plan builder.
pub struct PlanCtx<'s> {
    /// The statement's logical plan arena (N1).
    pub arena: PlanArena,
    /// `p.SCtx().GetSessionVars()` (N2: the session's vars, borrowed for the statement).
    pub vars: &'s mut SessionVars,
    /// `p.SCtx().GetExprCtx()`: a shared `Arc<dyn ExprContext>` whose warnings and
    /// column-id allocator are interior-mutable (N4), so reading it never needs `&mut`.
    pub expr_ctx: ExprContextRef,
    /// Rebuilds `expr_ctx` from updated `SessionVars` after `SET_VAR` hints mutate `vars`
    /// during planning (Go's `SessionExprCtx` reads `SessionVars` live; Rust snapshots it per view).
    pub refresh_expr_ctx: Option<RefreshExprCtxFn>,
    /// `p.SCtx().GetClient()`: the store's coprocessor client, read by the push down checks
    /// (`util.GetPushDownCtx`). `None` until the session hands it over with the routed
    /// statement (VS1-24 / VS1-37); the push down functions then return a boundary error.
    pub client: Option<Arc<dyn Client>>,
    /// `p.SCtx().HasDirtyContent(tid)`: whether the session's transaction has written the
    /// table (its membuffer). `None` until the session hands it over with the routed
    /// statement (VS1-24 / VS1-37); the plan builder then returns a boundary error.
    pub has_dirty_content: Option<HasDirtyContentFn>,
    /// `p.SCtx().AdviseTxnWarmup()`: advises the transaction to warm up (fetch its start
    /// TSO early). `None` is the mock contexts' `EmptyPlanContextExtended.AdviseTxnWarmup`
    /// (nothing to do).
    pub advise_txn_warmup: Option<AdviseTxnWarmupFn>,
    /// `p.SCtx().GetDomainInfoSchema()`: the domain's newest InfoSchema, read by the plan
    /// replayer capture's `recordSingleTableRuntimeStats`. `None` for a context without a
    /// domain (the test contexts), where that lookup finds no table.
    pub domain_info_schema: Option<Arc<dyn InfoSchemaLookup>>,
    /// `domain.GetDomain(sctx).GetInstancePlanCache()`: the instance-level plan cache (the
    /// plan-cache exception A3). `None` without a domain: nothing is cached.
    pub instance_plan_cache: Option<Arc<dyn InstancePlanCache>>,
    /// `privilege.GetPrivilegeManager(sctx)`: the session's privilege manager (D04.1). `None`
    /// when unbound (Go's `pm == nil` path, skipping runtime privilege checks).
    pub privilege_manager: Option<PrivilegeManagerRef>,
    /// `p.SCtx().GetSessionManager()`: session registry used by `KILL` privilege checks.
    pub session_manager: Option<Arc<dyn SessionManager>>,
    /// `domain.GetDomain(sctx)` via `N0` interface inversion (`GetLatestIndexInfo`, MDL fallback).
    pub domain_accessor: Option<Arc<dyn DomainAccessor>>,
    /// Active `TRACE` span handle (`None` outside `TRACE`, D14.3).
    pub trace_span: Option<tidb_execdetails::tracing::util::SpanHandle>,
    /// `domain.GetDomain(sctx).StatsHandle()`: the read-only statistics handle (D11.2).
    /// `None` in unit/govec tests without a domain stats handle (uses pseudo statistics).
    pub stats_handle: Option<Arc<tidb_statistics::handle::Handle>>,
    /// `EvalSubqueryFirstRow`: evaluates an uncorrelated subquery physical plan during
    /// optimization and returns its first row (or `None` if empty). Injected by the executor
    /// layer (`N0` interface inversion); `None` in standalone planner tests without an executor.
    pub eval_subquery_first_row: Option<EvalSubqueryFirstRowFn>,
    /// The stale read inputs of the plan cache's second `Preprocess` of a prepared statement
    /// ([`crate::core::plan_cache::PlanCacheStaleRead`]; `None`: the caller does not
    /// evaluate them, a stale read there is an internal error).
    pub plan_cache_stale_read: Option<crate::core::plan_cache::PlanCacheStaleReadRef>,
    /// `(visit_infos, definer_visit_infos)` captured from the winning `PlanBuilder` round so
    /// prepared plan-cache rebuilds refresh both `PlanCacheStmt` and `PlanCacheValue` after
    /// schema changes (e.g. `CREATE OR REPLACE VIEW`).
    // glue: refresh prepared plan-cache VisitInfos / DefinerViewVisitInfos on rebuild
    pub built_visit_infos: Option<(
        Vec<crate::core::planbuilder::VisitInfo>,
        Vec<crate::core::planbuilder::DefinerViewVisitInfo>,
    )>,
}

/// `EvalSubqueryFirstRow(ctx, p, is, pctx)` injected by the executor layer.
pub type EvalSubqueryFirstRowFn = Arc<
    dyn Fn(
            &mut SessionVars,
            &PhysicalPlanRef,
            Option<&InfoSchemaHandle>,
        ) -> Result<Option<Vec<Datum>>, Error>
        + Send
        + Sync,
>;

/// `HasDirtyContent(tid)` of the session.
pub type HasDirtyContentFn = Arc<dyn Fn(i64) -> bool + Send + Sync>;

/// `AdviseTxnWarmup()` of the session.
pub type AdviseTxnWarmupFn = Arc<dyn Fn() -> Result<(), Error> + Send + Sync>;

/// Rebuilds `ExprContextRef` from updated `SessionVars` after `SET_VAR` hints mutate `vars`.
pub type RefreshExprCtxFn = Arc<dyn Fn(&SessionVars) -> ExprContextRef + Send + Sync>;

/// What the session hands the planner for each statement, besides its session variables:
/// the expression context, the store client, the transaction's dirty-table check and the
/// warm-up hook. `planner.Optimize` and PREPARE (`GeneratePlanCacheStmtWithAST`) build their
/// planning context from the same parts ([`SessionPlanCtx::plan_ctx`]), as Go's both use
/// `sctx.GetPlanCtx()`.
// glue: N2 (the session side of base.PlanContext: sctx.GetPlanCtx())
#[derive(Clone)]
pub struct SessionPlanCtx {
    /// `GetExprCtx()`.
    pub expr_ctx: ExprContextRef,
    /// Optional hook to rebuild `expr_ctx` from updated `SessionVars` after `SET_VAR` hints.
    pub refresh_expr_ctx: Option<RefreshExprCtxFn>,
    /// `GetClient()` (`None`: no store client; the push down checks are then a boundary).
    pub client: Option<Arc<dyn Client>>,
    /// `HasDirtyContent(tid)` (`None`: the transaction's dirty tables are unknown; the
    /// plan builder is then a boundary).
    pub has_dirty_content: Option<HasDirtyContentFn>,
    /// `AdviseTxnWarmup()`.
    pub advise_txn_warmup: Option<AdviseTxnWarmupFn>,
    /// `GetDomainInfoSchema()` (`None`: no domain).
    pub domain_info_schema: Option<Arc<dyn InfoSchemaLookup>>,
    /// `domain.GetDomain(sctx).GetInstancePlanCache()` (`None`: no domain, nothing cached).
    pub instance_plan_cache: Option<Arc<dyn InstancePlanCache>>,
    /// `privilege.GetPrivilegeManager(sctx)` (`None`: no privilege manager bound).
    pub privilege_manager: Option<PrivilegeManagerRef>,
    /// `sctx.GetSessionManager()` (`None`: no session manager bound).
    pub session_manager: Option<Arc<dyn SessionManager>>,
    /// `domain.GetDomain(sctx)` (`None`: no domain bound).
    pub domain_accessor: Option<Arc<dyn DomainAccessor>>,
    /// `domain.GetDomain(sctx).StatsHandle()` (`None`: no stats handle, pseudo stats).
    pub stats_handle: Option<Arc<tidb_statistics::handle::Handle>>,
    /// `EvalSubqueryFirstRow`: evaluates an uncorrelated subquery physical plan during
    /// optimization and returns its first row (or `None` if empty).
    pub eval_subquery_first_row: Option<EvalSubqueryFirstRowFn>,
    /// The stale read inputs of the plan cache's second `Preprocess` of a prepared statement
    /// ([`crate::core::plan_cache::PlanCacheStaleRead`]; `None`: not evaluated by the
    /// caller, a stale read there is an internal error).
    pub plan_cache_stale_read: Option<crate::core::plan_cache::PlanCacheStaleReadRef>,
}

impl SessionPlanCtx {
    /// The planning context of one statement over the session's variables
    /// (`pkg/planner/plannersession/context.go:38` `NewPlanCtxExtended`).
    // go: NewPlanCtxExtended L2 (constructs statement PlanCtx over SessionVars and ExprContext)
    pub fn plan_ctx<'s>(&self, vars: &'s mut SessionVars) -> PlanCtx<'s> {
        let mut ctx = PlanCtx::new(vars, Arc::clone(&self.expr_ctx));
        ctx.refresh_expr_ctx = self.refresh_expr_ctx.as_ref().map(Arc::clone);
        ctx.client = self.client.as_ref().map(Arc::clone);
        ctx.has_dirty_content = self.has_dirty_content.as_ref().map(Arc::clone);
        ctx.advise_txn_warmup = self.advise_txn_warmup.as_ref().map(Arc::clone);
        ctx.domain_info_schema = self.domain_info_schema.as_ref().map(Arc::clone);
        ctx.instance_plan_cache = self.instance_plan_cache.as_ref().map(Arc::clone);
        ctx.privilege_manager = self.privilege_manager.as_ref().map(Arc::clone);
        ctx.session_manager = self.session_manager.as_ref().map(Arc::clone);
        ctx.domain_accessor = self.domain_accessor.as_ref().map(Arc::clone);
        ctx.stats_handle = self.stats_handle.as_ref().map(Arc::clone);
        ctx.eval_subquery_first_row = self.eval_subquery_first_row.as_ref().map(Arc::clone);
        ctx.plan_cache_stale_read = self.plan_cache_stale_read.as_ref().map(Arc::clone);
        ctx
    }

    /// [`Self::plan_ctx`] from parts used only once: moves the handles, most of which every
    /// session shares, instead of copying them.
    // glue: NewPlanCtxExtended over owned parts
    pub fn into_plan_ctx<'s>(self, vars: &'s mut SessionVars) -> PlanCtx<'s> {
        PlanCtx {
            refresh_expr_ctx: self.refresh_expr_ctx,
            client: self.client,
            has_dirty_content: self.has_dirty_content,
            advise_txn_warmup: self.advise_txn_warmup,
            domain_info_schema: self.domain_info_schema,
            instance_plan_cache: self.instance_plan_cache,
            privilege_manager: self.privilege_manager,
            session_manager: self.session_manager,
            domain_accessor: self.domain_accessor,
            stats_handle: self.stats_handle,
            eval_subquery_first_row: self.eval_subquery_first_row,
            plan_cache_stale_read: self.plan_cache_stale_read,
            ..PlanCtx::new(vars, self.expr_ctx)
        }
    }

    /// Moves the parts out of `ctx` for a nested `Optimize` of the same statement, instead of
    /// copying every handle; [`Self::put_back`] returns them. Only the expression context stays
    /// in `ctx`.
    // glue: N2 (the planning context of the same statement)
    pub(crate) fn take_from(ctx: &mut PlanCtx<'_>) -> SessionPlanCtx {
        SessionPlanCtx {
            expr_ctx: Arc::clone(&ctx.expr_ctx),
            refresh_expr_ctx: ctx.refresh_expr_ctx.take(),
            client: ctx.client.take(),
            has_dirty_content: ctx.has_dirty_content.take(),
            advise_txn_warmup: ctx.advise_txn_warmup.take(),
            domain_info_schema: ctx.domain_info_schema.take(),
            instance_plan_cache: ctx.instance_plan_cache.take(),
            privilege_manager: ctx.privilege_manager.take(),
            session_manager: ctx.session_manager.take(),
            domain_accessor: ctx.domain_accessor.take(),
            stats_handle: ctx.stats_handle.take(),
            eval_subquery_first_row: ctx.eval_subquery_first_row.take(),
            plan_cache_stale_read: ctx.plan_cache_stale_read.take(),
        }
    }

    /// Returns the parts taken by [`Self::take_from`].
    // glue: N2 (the planning context of the same statement)
    pub(crate) fn put_back(self, ctx: &mut PlanCtx<'_>) {
        ctx.refresh_expr_ctx = self.refresh_expr_ctx;
        ctx.client = self.client;
        ctx.has_dirty_content = self.has_dirty_content;
        ctx.advise_txn_warmup = self.advise_txn_warmup;
        ctx.domain_info_schema = self.domain_info_schema;
        ctx.instance_plan_cache = self.instance_plan_cache;
        ctx.privilege_manager = self.privilege_manager;
        ctx.session_manager = self.session_manager;
        ctx.domain_accessor = self.domain_accessor;
        ctx.stats_handle = self.stats_handle;
        ctx.eval_subquery_first_row = self.eval_subquery_first_row;
        ctx.plan_cache_stale_read = self.plan_cache_stale_read;
    }

    /// The parts of an existing planning context (for the nested `Optimize` of the plan
    /// cache's miss path, which gets the session variables again).
    // glue: N2 (the planning context of the same statement)
    pub fn of(ctx: &PlanCtx<'_>) -> SessionPlanCtx {
        SessionPlanCtx {
            expr_ctx: Arc::clone(&ctx.expr_ctx),
            refresh_expr_ctx: ctx.refresh_expr_ctx.as_ref().map(Arc::clone),
            client: ctx.client.as_ref().map(Arc::clone),
            has_dirty_content: ctx.has_dirty_content.as_ref().map(Arc::clone),
            advise_txn_warmup: ctx.advise_txn_warmup.as_ref().map(Arc::clone),
            domain_info_schema: ctx.domain_info_schema.as_ref().map(Arc::clone),
            instance_plan_cache: ctx.instance_plan_cache.as_ref().map(Arc::clone),
            privilege_manager: ctx.privilege_manager.as_ref().map(Arc::clone),
            session_manager: ctx.session_manager.as_ref().map(Arc::clone),
            domain_accessor: ctx.domain_accessor.as_ref().map(Arc::clone),
            stats_handle: ctx.stats_handle.as_ref().map(Arc::clone),
            eval_subquery_first_row: ctx.eval_subquery_first_row.as_ref().map(Arc::clone),
            plan_cache_stale_read: ctx.plan_cache_stale_read.as_ref().map(Arc::clone),
        }
    }
}

impl<'s> PlanCtx<'s> {
    /// A context with an empty arena.
    // glue: N1
    pub fn new(vars: &'s mut SessionVars, expr_ctx: ExprContextRef) -> PlanCtx<'s> {
        PlanCtx {
            arena: PlanArena::new(),
            vars,
            expr_ctx,
            refresh_expr_ctx: None,
            client: None,
            has_dirty_content: None,
            advise_txn_warmup: None,
            domain_info_schema: None,
            instance_plan_cache: None,
            privilege_manager: None,
            session_manager: None,
            domain_accessor: None,
            trace_span: None,
            stats_handle: None,
            eval_subquery_first_row: None,
            plan_cache_stale_read: None,
            built_visit_infos: None,
        }
    }

    /// Runs `EvalSubqueryFirstRow`, then rebuilds `self.expr_ctx` when the evaluation changed
    /// the transaction start TS (the subquery activated the transaction, or a compile retry
    /// reached the subquery that did, #1633): Go's `@@tidb_current_ts` / `TIDB_CURRENT_TSO()`
    /// read `TxnCtx.StartTS` through the session, so what is planned after the subquery reads
    /// the new value.
    // glue: N2 (the snapshotted SessionExprCtx follows TxnCtx.StartTS across EvalSubqueryFirstRow)
    pub fn eval_subquery_first_row(
        &mut self,
        eval_fn: &EvalSubqueryFirstRowFn,
        plan: &crate::PhysicalPlanRef,
        is: Option<&crate::core::preprocess::InfoSchemaHandle>,
    ) -> Result<Option<Vec<tidb_types::datum::Datum>>, Error> {
        let start_ts = self.vars.state.txn_ctx.start_ts;
        let res = eval_fn(self.vars, plan, is);
        if self.vars.state.txn_ctx.start_ts != start_ts {
            self.refresh_expr_ctx();
        }
        res
    }

    /// Rebuilds `self.expr_ctx` from the current `self.vars` when a refresh hook is bound.
    // glue: N2 (keep snapshotted SessionExprCtx in sync after SET_VAR hints mutate SessionVars)
    pub fn refresh_expr_ctx(&mut self) {
        if let Some(ref refresh) = self.refresh_expr_ctx {
            self.expr_ctx = refresh(self.vars);
        }
    }

    /// `util.GetPushDownCtx(p.SCtx())`: the context of the expression push down checks,
    /// from the session vars, the statement's warning handlers and the store client.
    // glue: N2 (util.GetPushDownCtx over the PlanCtx; the fields are the BuildPBContext's)
    pub fn push_down_ctx(&self) -> Result<PushDownContext<'static>, Error> {
        let Some(client) = &self.client else {
            // Unwired stand-in store (tests / no TiKV client); D09.13 itself is closed (#1539).
            return Err(blocked(
                "X",
                "the store client of the planning context (GetPushDownCtx)",
            ));
        };
        Ok(new_push_down_context_from_session_vars(
            self.eval_ctx(),
            self.vars,
            Arc::clone(client),
        ))
    }

    /// `p.SCtx().GetNullRejectCheckExprCtx()`: the expression context wrapped by
    /// `exprctx.WithNullRejectCheck`, which the null-reject proof (`util.IsNullRejected`)
    /// evaluates with.
    ///
    /// L2: Go's `PlanCtxExtended` builds the wrapper once in `NewPlanCtxExtended` and asserts
    /// the wrapped context stays `sctx.GetExprCtx()`; here it wraps the statement's
    /// `expr_ctx` on each call (the wrapper holds no state, so the contexts are equal).
    // go: PlanCtxExtended.GetNullRejectCheckExprCtx L2 (wraps expr_ctx on each call; stateless wrapper)
    pub fn get_null_reject_check_expr_ctx(&self) -> BuildContextRef {
        Arc::new(with_null_reject_check(Arc::clone(&self.expr_ctx)))
    }

    /// `p.SCtx().AdviseTxnWarmup()`: advises the session transaction to warm up
    /// (`pkg/planner/plannersession/context.go:55` `PlanCtxExtended.AdviseTxnWarmup`).
    // go: PlanCtxExtended.AdviseTxnWarmup L2 (dispatches through optional txn-warmup callback)
    pub fn advise_txn_warmup(&self) -> Result<(), Error> {
        if let Some(warmup) = &self.advise_txn_warmup {
            warmup()?;
        }
        Ok(())
    }

    /// `p.SCtx().GetExprCtx().GetEvalCtx()`.
    // glue: N2
    pub fn eval_ctx(&self) -> EvalContextRef {
        self.expr_ctx.get_eval_ctx()
    }

    /// `p.SCtx().GetRangerCtx()`: the context of the ranger functions, from the session
    /// vars and the statement context (Go's mock context builds it on each call, the
    /// session caches it in the statement context; the fields are the same). The plan
    /// cache tracker and the range fallback handler are the statement's.
    // glue: N2 (planctx.PlanContext.GetRangerCtx)
    pub fn ranger_ctx(&self) -> RangerContext {
        let sc = self.vars.stmt_ctx();
        RangerContext {
            expr_ctx: Arc::clone(&self.expr_ctx) as BuildContextRef,
            type_ctx: sc.type_ctx(),
            err_ctx: sc.err_ctx(),
            in_prepared_plan_building: sc.in_prepared_plan_building,
            regard_null_as_point: self.vars.regard_null_as_point,
            opt_prefix_index_single_scan: self.vars.opt_prefix_index_single_scan,
            optimizer_fix_control: self.vars.get_optimizer_fix_control_map().clone(),
            plan_cache_tracker: Arc::clone(&sc.plan_cache_tracker),
            range_fallback_handler: Arc::clone(&sc.range_fallback_handler),
            use_cache: false,
        }
    }

    /// N1 §4, the fallback idiom: disjoint borrows of the arena (mutable), the expression
    /// context (shared) and the session vars (mutable), for code that must hand them out
    /// through one `&mut PlanCtx` across a function boundary. The standard idiom is detached
    /// dispatch plus field borrows; a block plan that uses `split()` says why.
    // glue: N1
    pub fn split(&mut self) -> (&mut PlanArena, &dyn ExprContext, &mut SessionVars) {
        (&mut self.arena, &*self.expr_ctx, &mut *self.vars)
    }

    /// Go's plan id (`SessionVars.PlanID.Add(1)` in `baseimpl.NewBasePlan`), allocated where
    /// Go allocates it so that EXPLAIN ids match (N1 §3.6).
    // glue: N1
    pub fn alloc_plan_id(&self) -> i32 {
        i32::try_from(self.vars.alloc_new_plan_id()).expect("plan id")
    }
}

/// Internal RFC code identifying a lazy read-timestamp request from `EvalSubqueryFirstRow`.
const ERR_SUBQUERY_NEEDS_READ_TS_RFC: &str = "internal:executor:SubqueryNeedsReadTs";

/// Typed sentinel error returned when `EvalSubqueryFirstRow` needs a KV read timestamp that the
/// session's `TxnManager` has not resolved yet, prompting `Session` to resolve `GetStmtReadTS`
/// once and retry compilation under the shared statement snapshot.
#[allow(non_upper_case_globals)]
static ErrSubqueryNeedsReadTs: std::sync::LazyLock<Error> = std::sync::LazyLock::new(|| {
    tidb_base::errors::normalize(
        "uncorrelated subquery evaluation requires statement read timestamp",
        [tidb_base::errors::rfc_code_text(
            ERR_SUBQUERY_NEEDS_READ_TS_RFC,
        )],
    )
});

/// Constructs the typed sentinel error signaling that `EvalSubqueryFirstRow` needs the session
/// to resolve `GetStmtReadTS` and retry compilation.
// glue: retry sentinel for lazy statement read-TS resolution during EvalSubqueryFirstRow
pub fn err_subquery_needs_read_ts() -> Error {
    ErrSubqueryNeedsReadTs.gen_with_stack_by_args(Vec::new())
}

/// Returns true if `err` (or any cause in its chain) is the `ErrSubqueryNeedsReadTs` sentinel.
// glue: retry sentinel detector for Session and planner view/binding error preservation
pub fn is_subquery_needs_read_ts(mut err: &Error) -> bool {
    loop {
        if err.equal(&ErrSubqueryNeedsReadTs) {
            return true;
        }
        let Some(cause) = err.cause() else {
            return false;
        };
        err = cause;
    }
}

/// Sentinel RFC code for [`ErrStatsLoadNeedsAsyncWait`].
const ERR_STATS_LOAD_NEEDS_ASYNC_WAIT_RFC: &str = "planner:StatsLoadNeedsAsyncWait";

/// Internal retry sentinel returned by `SyncWaitStatsLoadPoint` so `Session`'s async compile loop
/// awaits [`tidb_statistics::handle::Handle::sync_wait_stats_load_async`] natively via `.await`
/// without blocking any Tokio worker thread (`#1270`).
#[allow(non_upper_case_globals)]
static ErrStatsLoadNeedsAsyncWait: std::sync::LazyLock<Error> = std::sync::LazyLock::new(|| {
    tidb_base::errors::normalize(
        "stats sync load wait requires async execution",
        [tidb_base::errors::rfc_code_text(
            ERR_STATS_LOAD_NEEDS_ASYNC_WAIT_RFC,
        )],
    )
});

/// Constructs the typed sentinel error signaling that `SyncWaitStatsLoadPoint` needs `Session`'s
/// async compile loop to await pending `StatsLoadWaiter`s and retry compilation.
// glue: retry sentinel for async SyncWaitStatsLoad trampoline (#1270)
pub fn err_stats_load_needs_async_wait() -> Error {
    ErrStatsLoadNeedsAsyncWait.gen_with_stack_by_args(Vec::new())
}

/// Returns true if `err` (or any cause in its chain) is the `ErrStatsLoadNeedsAsyncWait` sentinel.
// glue: retry sentinel detector for async SyncWaitStatsLoad trampoline (#1270)
pub fn is_stats_load_needs_async_wait(mut err: &Error) -> bool {
    loop {
        if err.equal(&ErrStatsLoadNeedsAsyncWait) {
            return true;
        }
        let Some(cause) = err.cause() else {
            return false;
        };
        err = cause;
    }
}

/// Sentinel RFC code for [`ErrSubqueryNeedsAsyncEval`].
const ERR_SUBQUERY_NEEDS_ASYNC_EVAL_RFC: &str = "planner:SubqueryNeedsAsyncEval";

/// Internal retry sentinel returned by `EvalSubqueryFirstRow` so `Session`'s async compile loop
/// executes the uncorrelated subquery natively via `.await` without blocking any tokio worker
/// thread (required under `--runtime-topology no-steal` and avoids `block_in_place` under `steal`).
#[allow(non_upper_case_globals)]
static ErrSubqueryNeedsAsyncEval: std::sync::LazyLock<Error> = std::sync::LazyLock::new(|| {
    tidb_base::errors::normalize(
        "uncorrelated subquery evaluation requires async execution",
        [tidb_base::errors::rfc_code_text(
            ERR_SUBQUERY_NEEDS_ASYNC_EVAL_RFC,
        )],
    )
});

/// Constructs the typed sentinel error signaling that `EvalSubqueryFirstRow` needs the session's
/// async compile loop to evaluate the pending uncorrelated subquery and retry compilation.
// glue: retry sentinel for async EvalSubqueryFirstRow trampoline (#1270)
pub fn err_subquery_needs_async_eval() -> Error {
    ErrSubqueryNeedsAsyncEval.gen_with_stack_by_args(Vec::new())
}

/// Returns true if `err` (or any cause in its chain) is the `ErrSubqueryNeedsAsyncEval` sentinel.
// glue: retry sentinel detector for async EvalSubqueryFirstRow trampoline (#1270)
pub fn is_subquery_needs_async_eval(mut err: &Error) -> bool {
    loop {
        if err.equal(&ErrSubqueryNeedsAsyncEval) {
            return true;
        }
        let Some(cause) = err.cause() else {
            return false;
        };
        err = cause;
    }
}

/// Returns true if `err` is any internal subquery retry sentinel that must pass through planner
/// error wrappers (view expansion, SQL bindings, correlated-agg probing) untouched.
// glue: combined subquery retry sentinel detector
pub fn is_subquery_retry_sentinel(err: &Error) -> bool {
    is_subquery_needs_read_ts(err) || is_subquery_needs_async_eval(err)
}
