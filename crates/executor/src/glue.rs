//! glue: what the executor framework (D12.0, VS1-13) needs from blocks above it or not ported
//! yet, as narrow interfaces and stand-in types (constitution §2.4).
//!
//! - [`SessionContext`]: the `sessionctx.Context` methods (and the `sessiontxn` transaction
//!   manager calls) that `ExecStmt`, `recordSet`, the compiler and the executor builder make.
//!   The session (D05.3, rank 15, above this crate) implements it in VS1-14, as it implements
//!   `tidb_sessiontxn::sctx::SessionCtx` (#219).
//! - [`ResultField`]: `resolve.ResultField` (`pkg/planner/core/resolve/result.go`, D09.0,
//!   VS1-10); moves to the planner when D09.0 lands.
//! - [`PlanCacheStmt`]: `plannercore.PlanCacheStmt` (D13.1) of the planner; `ExecStmt.PointGet`
//!   reads its cached point get executor.
//! - [`Plan`]: Go's `base.Plan`. tidb-rs only builds physical plans in VS1 (no
//!   `Execute`, `Set`, `Simple`, ... plans), so it is the physical plan.

use std::sync::Arc;
use std::time::SystemTime;

use futures::future::BoxFuture;
use tidb_base::Error;
use tidb_kv::kv::Snapshot;
use tidb_memory::sqlkiller::SqlKiller;
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_runtime::cancel::KillCancel;
use tidb_sessionctx::distsql_ctx::DistSQLContext;
use tidb_sessionctx::exprctx::ExprContextRef;
use tidb_sessionctx::planctx::BuildPBContext;
use tidb_sessionctx::ranger::context::RangerContext;
use tidb_sessionctx::session_mgr::SessionManager;
use tidb_sessionctx::variable::session::SessionVars;
use tidb_sessionctx::variable::session_state::PlanReplayerTaskKey;

use crate::internal::exec::executor::Executor;

/// `infoschema.InfoSchema` (tidb-rs only knows v2, VS1 plan §4.1).
pub type InfoSchemaRef = Arc<tidb_infoschema::InfoSchemaV2>;

/// Go's `base.Plan` (see the module comment).
pub type Plan = tidb_planner::PhysicalPlanRef;

/// The `AdviseTxnWarmup` hook of one planning call and the timestamp request it started
/// ([`SessionContext::txn_warmup`]).
pub struct TxnWarmup {
    pub advise: tidb_planner::planctx::AdviseTxnWarmupFn,
    pub started: Arc<parking_lot::Mutex<Option<tidb_kv::kv::TsFuture>>>,
}

/// `*domain.planReplayerHandle` as far as the capture check reads it: the capture tasks its
/// collector loaded from `mysql.plan_replayer_task`.
pub trait PlanReplayerHandle: Send + Sync {
    /// `GetTasks()`.
    // glue: method planReplayerTaskCollectorHandle.GetTasks
    fn get_tasks(&self) -> Vec<PlanReplayerTaskKey>;
}

/// Whether the session sees the system variables that Security Enhanced Mode hides: SEM is off,
/// there is no privilege manager, or the user has `RESTRICTED_VARIABLES_ADMIN`.
// go-part: SysVarHiddenForSem (the privilege check)
pub(crate) fn sees_restricted_sys_vars(sctx: &dyn SessionContext) -> bool {
    !tidb_base::sem::is_enabled()
        || sctx.get_privilege_manager().is_none_or(|c| {
            c.request_dynamic_verification(
                &sctx.get_session_vars().active_roles,
                "RESTRICTED_VARIABLES_ADMIN",
                false,
            )
        })
}

/// Whether Security Enhanced Mode hides addresses and other details of the cluster's instances:
/// SEM is on and the user lacks `RESTRICTED_TABLES_ADMIN`, or there is no privilege manager.
// go-part: GetInstanceAddr, memtableRetriever.{dataForTiKVStoreStatus,dataForTiDBClusterInfo,setDataForServersInfo} (the SEM check)
pub fn hides_instance_details(
    checker: Option<&dyn tidb_privilege::PrivilegeManager>,
    active_roles: &[tidb_parser::auth::RoleIdentity],
) -> bool {
    tidb_base::sem::is_enabled()
        && !checker.is_some_and(|c| {
            c.request_dynamic_verification(active_roles, "RESTRICTED_TABLES_ADMIN", false)
        })
}

/// The `sessionctx.Context` surface of the executor framework (see the module comment).
pub trait SessionContext: Send {
    /// `GetSessionVars()`.
    // glue: interface method sessionctx.Context.GetSessionVars
    fn get_session_vars(&self) -> &SessionVars;
    /// `GetSessionVars()`, for writing.
    // glue: interface method sessionctx.Context.GetSessionVars
    fn get_session_vars_mut(&mut self) -> &mut SessionVars;
    /// `GetSessionVars().SQLKiller` (the session's shared part, N2 `SessionShared`).
    // glue: SessionVars.SQLKiller (N2 SessionShared)
    fn sql_killer(&self) -> Arc<SqlKiller>;
    /// Resettable session-level cancellation notifier paired with [`Self::sql_killer`].
    // glue: N3 §3.3 KillCancel paired with SqlKiller
    fn kill_cancel(&self) -> KillCancel {
        let killer = self.sql_killer();
        KillCancel::with_conn_id(killer.signal_handle(), killer.conn_id_handle())
    }
    /// Active `TRACE` span handle (`None` outside `TRACE`, D14.3).
    // glue: D14.3 TRACE span accessor on SessionContext
    fn trace_span(&self) -> Option<tidb_execdetails::tracing::util::SpanHandle> {
        None
    }
    /// Replaces the active `TRACE` span handle and returns the previous one (D14.3).
    // glue: D14.3 TRACE span scoped swap on SessionContext
    fn set_trace_span(
        &mut self,
        _span: Option<tidb_execdetails::tracing::util::SpanHandle>,
    ) -> Option<tidb_execdetails::tracing::util::SpanHandle> {
        None
    }
    /// Per-command `TraceInfo` (`connection_id`, `session_alias`) snapshotted once at
    /// `ClientConn::dispatch` entry (matching Go `pkg/server/conn.go:1103-1112`, `#1454`).
    /// Returns `None` outside a client command scope (e.g., direct `Session` calls in tests).
    // glue: Go conn.go:1103-1112 per-command TraceInfo snapshot on SessionContext (#1454)
    fn command_trace_info(&self) -> Option<tidb_kv::TraceInfo> {
        None
    }
    /// `GoCtx.Value(execdetails.StmtExecDetailKey)`: the statement's execution details the
    /// server records (the time spent writing the response), read by the slow log. `None`:
    /// a context without the value (not a statement of a client connection).
    // glue: the GoCtx value StmtExecDetailKey (M-GOCTX)
    fn stmt_exec_details(&self) -> Option<tidb_execdetails::execdetails::StmtExecDetails> {
        None
    }
    /// `GoCtx.Value(util.ExecDetailsKey)`: shared atomic handle carrying per-statement
    /// client-go KV/PD/backoff wait timings for this statement.
    // glue: the GoCtx value util.ExecDetailsKey handle (M-GOCTX)
    fn kv_exec_details_handle(&self) -> Option<Arc<tidb_execdetails::clientgo::AtomicExecDetails>> {
        None
    }
    /// Point-in-time snapshot of [`Self::kv_exec_details_handle`] for the slow log.
    // glue: the GoCtx value util.ExecDetailsKey snapshot (M-GOCTX)
    fn kv_exec_details(&self) -> Option<tidb_execdetails::clientgo::ExecDetails> {
        self.kv_exec_details_handle().map(|d| d.snapshot())
    }
    /// `GoCtx.Value(util.RUDetailsCtxKey)`: shared atomic handle carrying per-statement
    /// resource-unit (RRU / WRU / wait) totals for this statement (block D15.2).
    // glue: the GoCtx value util.RUDetailsCtxKey handle (M-GOCTX)
    fn ru_details_handle(&self) -> Option<Arc<tidb_execdetails::clientgo::AtomicRUDetails>> {
        None
    }
    /// Point-in-time snapshot of [`Self::ru_details_handle`].
    // glue: the GoCtx value util.RUDetailsCtxKey snapshot (M-GOCTX)
    fn ru_details(&self) -> Option<tidb_execdetails::clientgo::RUDetails> {
        self.ru_details_handle().map(|d| d.snapshot())
    }
    /// `domain.GetDomain(sctx).RunawayManager()` (block D15.2).
    // glue: RunawayManager accessor on SessionContext
    fn runaway_manager(&self) -> Option<Arc<tidb_domain::runaway::Manager>> {
        None
    }
    /// `GetSessionManager()` for `KILL` statement execution (`N0` interface inversion).
    // glue: SessionManager accessor on SessionContext
    fn session_manager(&self) -> Option<Arc<dyn SessionManager>> {
        None
    }
    /// `domain.GetDomain(ctx).ExpensiveQueryHandle().LogOnQueryExceedMemQuota` (`N0` interface
    /// inversion at rank 14, wired by `tidb-session` rank 15).
    // glue: ExpensiveQueryHandle.LogOnQueryExceedMemQuota hook on SessionContext
    fn mem_exceed_log_hook(&self) -> Option<tidb_memory::action::LogHook> {
        None
    }
    /// `sessiontxn.GetTxnManager(sctx).GetStmtReadTS()`. Async: the provider may wait for
    /// the TSO its warm-up requested (`TxnContextProvider::get_stmt_read_ts` of D05.4 returns
    /// a future), which must not block the session's task.
    // glue: interface method sessiontxn.TxnManager.GetStmtReadTS (D05.3 / D05.4, VS1-14)
    fn get_stmt_read_ts(&mut self) -> BoxFuture<'_, Result<u64, Error>>;
    /// `sessiontxn.GetTxnManager(sctx).GetTxnInfoSchema()`.
    // glue: interface method sessiontxn.TxnManager.GetTxnInfoSchema (VS1-14)
    fn get_txn_info_schema(&mut self) -> Option<InfoSchemaRef>;
    /// Synchronous [`tidb_planner::core::plan_cache_utils::InfoSchemaLookup`] overlay for the
    /// transaction (`SessionExtendedLookup -> PreloadedInfoSchema -> InfoSchemaV2`, D06.3 §2.1 &
    /// §2.3). Defaults to the raw [`Self::get_txn_info_schema`] `Arc<InfoSchemaV2>`.
    // glue: synchronous planner InfoSchemaLookup overlay (D06.3 §2.1 & §2.3)
    fn get_txn_info_schema_lookup(
        &mut self,
    ) -> Option<Arc<dyn tidb_planner::core::plan_cache_utils::InfoSchemaLookup>> {
        self.get_txn_info_schema()
            .map(|is| is as Arc<dyn tidb_planner::core::plan_cache_utils::InfoSchemaLookup>)
    }
    /// `domain.GetDomain(sctx).InfoSchema()`: the newest InfoSchema, read by the metadata
    /// lock (`tryLockMDLAndUpdateSchemaIfNecessary`). None without a domain: a statement
    /// that takes the lock then stops at a boundary stub (D06.5, the session's domain).
    // glue: domain.GetDomain(sctx).InfoSchema() (D06.5)
    fn get_domain_info_schema(&self) -> Option<InfoSchemaRef> {
        None
    }
    /// Synchronous [`tidb_planner::core::plan_cache_utils::InfoSchemaLookup`] overlay for the
    /// domain (`PreloadedInfoSchema -> InfoSchemaV2`, D06.3 §2.3). Defaults to the raw
    /// [`Self::get_domain_info_schema`] `Arc<InfoSchemaV2>`.
    // glue: synchronous planner domain InfoSchemaLookup overlay (D06.3 §2.3)
    fn get_domain_info_schema_lookup(
        &self,
    ) -> Option<Arc<dyn tidb_planner::core::plan_cache_utils::InfoSchemaLookup>> {
        self.get_domain_info_schema()
            .map(|is| is as Arc<dyn tidb_planner::core::plan_cache_utils::InfoSchemaLookup>)
    }
    /// `domain.GetDomain(sctx)` narrow accessor (`N0` interface inversion for `LogSlowQuery`
    /// and `ShowSlowQuery`).
    // glue: domain.GetDomain(sctx) accessor on SessionContext
    fn domain_accessor(&self) -> Option<Arc<dyn tidb_sessionctx::context::DomainAccessor>> {
        None
    }
    /// `domain.GetDomain(sctx).GetPlanReplayerHandle()`: the plan replayer handle, whose task
    /// collector loads the capture tasks from `mysql.plan_replayer_task`. None: the plan
    /// replayer handle is not ported (its task collector and dump worker), so no capture task
    /// is ever loaded and statements on tidb-rs are not captured (docs/compatibility.md).
    // glue: stub of domain.Domain.GetPlanReplayerHandle, blocked-by:X (the plan replayer handle is not ported: no capture task is loaded)
    fn get_plan_replayer_handle(&self) -> Option<Arc<dyn PlanReplayerHandle>> {
        None
    }
    /// `sessionctx.Context.GetStmtStats()`: per-session Top SQL statement execution stats
    /// (`D14.3`). Default `None` for minimal test mock contexts.
    // glue: interface method sessionctx.Context.GetStmtStats (D14.3 Top SQL)
    fn get_stmt_stats(&self) -> Option<Arc<tidb_observe::topsql::stmtstats::StatementStats>> {
        None
    }
    /// `sessiontxn.GetTxnManager(sctx).GetTxnScope()`.
    // glue: interface method sessiontxn.TxnManager.GetTxnScope (VS1-14)
    fn get_txn_scope(&self) -> String;
    /// `sessiontxn.GetTxnManager(sctx).GetReadReplicaScope()`.
    // glue: interface method sessiontxn.TxnManager.GetReadReplicaScope (VS1-14)
    fn get_read_replica_scope(&self) -> String;
    /// `staleread.IsStmtStaleness(sctx)`.
    // glue: sessiontxn/staleread.IsStmtStaleness (D05.4)
    fn is_stmt_staleness(&self) -> bool;
    /// The stale read processor's inputs of the `Preprocess` run the caller makes next over
    /// `stmt` (D05.4 stale read spec §2.7): Go's processor reads PD / TiKV and the domain
    /// during the walk; the session evaluates those values before it, where Go evaluates
    /// them, and loads the statement's tables into the InfoSchema at the stale read ts. The
    /// default (contexts that are not a session) evaluates nothing: a stale read there stops
    /// with the processor's internal error.
    // glue: D05.4 stale read spec §2.7 (the session's prefetch before a Preprocess run)
    fn prefetch_stale_read_inputs<'a>(
        &'a mut self,
        stmt: &'a tidb_parser::ast::Stmt,
    ) -> BoxFuture<'a, Result<tidb_sessiontxn::staleread::StaleReadInputs, Error>> {
        let _ = stmt;
        Box::pin(async { Ok(tidb_sessiontxn::staleread::StaleReadInputs::default()) })
    }
    /// The inputs the session evaluated for the statement `Compile` preprocesses now
    /// (`prefetch_stale_read_inputs` over it). The default has none.
    // glue: D05.4 stale read spec §2.7 (the prefetched inputs of Compile's Preprocess)
    fn take_stale_read_inputs(&mut self) -> tidb_sessiontxn::staleread::StaleReadInputs {
        tidb_sessiontxn::staleread::StaleReadInputs::default()
    }
    /// The provider switch of `updateStateFromStaleReadProcessor` for an autocommit stale
    /// read: `txnManager.EnterNewTxn` with `EnterNewTxnWithReplaceProvider` and
    /// `NewStalenessTxnContextProvider(sctx, ts, is)`, then
    /// `txnManager.OnStmtStart(GetCurrentStmt())`, `current_stmt` being the statement being
    /// compiled (Go's current statement since the session's `OnStmtStart`). Synchronous: with the InfoSchema given, the
    /// provider's `OnInitialize` reads nothing. The default (contexts without a transaction
    /// manager) is an internal error.
    // glue: the transaction manager calls of preprocessor.updateStateFromStaleReadProcessor (D05.4 stale read spec §2.7 item 3)
    fn enter_new_txn_with_stale_read_provider(
        &mut self,
        ts: u64,
        is: InfoSchemaRef,
        current_stmt: &tidb_parser::ast::Stmt,
    ) -> Result<(), Error> {
        let _ = (ts, is, current_stmt);
        Err(tidb_base::dbterror::plannererrors::ErrInternal
            .gen_with_stack("the context has no transaction manager", vec![]))
    }
    /// `sctx.Txn(false)`: the start ts of the transaction when it is valid, `None` otherwise.
    // glue: interface method sessionctx.Context.Txn (VS1-14)
    fn txn_start_ts(&mut self) -> Result<Option<u64>, Error>;
    /// `sctx.Txn(true)`: activates the lazy transaction so `TxnCtx.StartTS` is populated
    /// (`ExecutorBuilder::build_show` for `SHOW MASTER STATUS` / `SHOW BINARY LOG STATUS`).
    // glue: interface method sessionctx.Context.Txn(true)
    fn activate_txn(&mut self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async { Ok(()) })
    }
    /// `SetValue(sessionctx.QueryString, text)`: the current statement's text in the
    /// session values. The default (contexts that are not a session) keeps nothing.
    // glue: interface method sessionctx.Context.SetValue with the key sessionctx.QueryString
    fn set_query_string(&mut self, text: String) {
        let _ = text;
    }
    /// `processinfoSetter.SetProcessInfo` when the session is one (Go type-asserts it).
    // glue: interface method processinfoSetter.SetProcessInfo (D05.3)
    fn set_process_info(&mut self, sql: &str, t: SystemTime, command: u8, max_execution_time: u64);
    /// `processinfoSetter.UpdateProcessInfo`, called by [`crate::select::eval_subquery_first_row`].
    /// Go does nothing when the context is not a `processinfoSetter`; so does the default.
    // glue: interface method processinfoSetter.UpdateProcessInfo (D05.3)
    fn update_process_info(&mut self) {}
    /// `sessiontxn.AdviseOptimizeWithPlanAndThenWarmUp(sctx, plan)`: the MaxTS decision of an
    /// autocommit point get (`OptimisticTxnContextProvider.AdviseOptimizeWithPlan`) and the
    /// TSO prefetch.
    // glue: sessiontxn.AdviseOptimizeWithPlanAndThenWarmUp (D05.4, VS1-14)
    fn advise_optimize_with_plan_and_then_warm_up(&mut self, plan: &Plan) -> Result<(), Error>;
    /// The `AdviseTxnWarmup` hook of the statement's planning, or `None` when the statement
    /// needs no new timestamp. The compiler gives what it started to
    /// [`Self::adopt_txn_warmup`] right after planning, also when planning failed.
    // glue: planctx.PlanContext.AdviseTxnWarmup (the planner holds the session variables, N2)
    fn txn_warmup(&self) -> Option<TxnWarmup> {
        None
    }
    /// Hands the timestamp request started by [`Self::txn_warmup`] to the transaction.
    // glue: planctx.PlanContext.AdviseTxnWarmup (second half)
    fn adopt_txn_warmup(&mut self, started: tidb_kv::kv::TsFuture) -> Result<(), Error> {
        drop(started);
        Ok(())
    }
    /// `GetExprCtx()`: the session's expression context. An executor keeps it from the
    /// moment it is built (N2: executors do not hold the session).
    // glue: interface method sessionctx.Context.GetExprCtx (VS1-14)
    fn get_expr_ctx(&self) -> ExprContextRef;
    /// `GetDistSQLCtx()`: the session's `DistSQLContext` for coprocessor reads.
    // glue: interface method sessionctx.Context.GetDistSQLCtx (D05.3 / D07.3)
    fn get_dist_sql_ctx(&self) -> Arc<DistSQLContext>;
    /// `GetBuildPBCtx()`: the session's `BuildPBContext` for `PhysicalPlan.ToPB`.
    // glue: interface method sessionctx.Context.GetBuildPBCtx (D05.3 / D10.9)
    fn get_build_pb_ctx(&self) -> Result<Arc<BuildPBContext>, Error>;
    /// `GetRangerCtx()`: the session's `RangerContext` for range building.
    // glue: interface method planctx.PlanContext.GetRangerCtx (D05.3 / D12.1)
    fn get_ranger_ctx(&self) -> Arc<RangerContext>;
    /// `GetInfoSchema()`: the active info schema of the statement (transaction's if present,
    /// otherwise domain's).
    // glue: interface method planctx.PlanContext.GetInfoSchema (D05.3 / D12.1)
    fn get_info_schema(&self) -> Option<InfoSchemaRef> {
        self.get_domain_info_schema()
    }
    /// `GetPlanCtx()`: what the session hands the planner for a statement (its expression
    /// context, store client, the transaction's dirty-table check), from which
    /// `planner.Optimize` and PREPARE build the same planning context.
    // glue: interface method sessionctx.Context.GetPlanCtx (the session's parts of the planning context, N2)
    fn get_plan_ctx(&self) -> tidb_planner::planctx::SessionPlanCtx;
    /// The two services of [`SessionContext::get_plan_ctx`] that `Preprocess` reads.
    // glue: interface method sessionctx.Context.GetPlanCtx (the part Preprocess needs)
    fn preprocess_services(
        &self,
    ) -> (
        Option<Arc<dyn tidb_sessionctx::context::DomainAccessor>>,
        Option<tidb_privilege::PrivilegeManagerRef>,
    ) {
        let plan_ctx = self.get_plan_ctx();
        (plan_ctx.domain_accessor, plan_ctx.privilege_manager)
    }
    /// Builds the `EvalSubqueryFirstRow` hook used by `PlanBuilder` when evaluating
    /// uncorrelated subqueries during planning. Only called from `compiler::planner_optimize`
    /// (for statements that contain a subquery, a view, or `EXECUTE`) and `prepared::prepare_stmt`,
    /// keeping `get_plan_ctx()` free of subquery-context overhead on the point-get and execution
    /// paths.
    ///
    /// `subquery_side_effect` is the statement's first side effect inside a subquery
    /// ([`crate::retry_guard::subquery_side_effect`]): a compile retry that cannot replay a
    /// subquery's kept result refuses the statement instead of running that side effect again.
    // glue: N2 lazy EvalSubqueryFirstRow hook builder
    fn build_eval_subquery_first_row(
        &self,
        _base_plan_ctx: &tidb_planner::planctx::SessionPlanCtx,
        _subquery_side_effect: Option<String>,
    ) -> Option<tidb_planner::planctx::EvalSubqueryFirstRowFn> {
        None
    }
    /// `GetPlanCtx().SetReadonlyUserVarMap(m)`: the read-only user variables the
    /// preprocessor found, read by the expression context's `IsReadonlyUserVar`. The default
    /// is `EmptyPlanContextExtended`'s (nothing kept), for contexts that are not a session.
    // glue: interface method planctx.PlanContext.SetReadonlyUserVarMap
    fn set_readonly_user_var_map(&mut self, readonly_user_vars: std::collections::HashSet<String>) {
        tidb_sessionctx::planctx::EmptyPlanContextExtended
            .set_readonly_user_var_map(readonly_user_vars);
    }
    /// `GetPlanCtx().Reset()`: forgets the read-only user variables (`ResetContextOfStmt`).
    /// The default is `EmptyPlanContextExtended`'s.
    // glue: interface method planctx.PlanContext.Reset
    fn reset_plan_ctx(&mut self) {
        tidb_sessionctx::planctx::EmptyPlanContextExtended.reset();
    }
    /// `sessiontxn.GetTxnManager(sctx).GetSnapshotWithStmtReadTS()`. Async like
    /// [`SessionContext::get_stmt_read_ts`]: the provider may wait for the TSO.
    // glue: interface method sessiontxn.TxnManager.GetSnapshotWithStmtReadTS (D05.4, VS1-14)
    fn get_snapshot_with_stmt_read_ts(&mut self)
    -> BoxFuture<'_, Result<Arc<dyn Snapshot>, Error>>;
    /// The `ExecPool` the statement's executors start their tasks on (N3-A1 §3.1 items 3
    /// and 5, mapping rule M-GO): the pool the session's connection runs on, so that the
    /// executors' tasks get the time-sliced checkpoints, the stall detection and the CPU
    /// accounting of the pool's instrumentation. Go has no counterpart (its goroutines all
    /// run on the Go scheduler). `None` (the default, for contexts that are not a session and
    /// a session given no pool): the tasks go to the current tokio runtime, without that
    /// instrumentation.
    // glue: N3 ExecPool handle of the session (N3-A1 §3.1)
    fn exec_pool(&self) -> Option<tidb_runtime::pool::ExecPool> {
        None
    }
    /// Cached zero-blocking DDL owner lookup returning the owner's `server_id` (D06.5 Part 2b).
    // glue: cached non-blocking DDLOwner lookup (N3 M-BLOCK)
    fn get_ddl_owner_fn(&self) -> Option<crate::table_reader::GetDDLOwnerFn> {
        None
    }
    /// `sessiontxn.GetTxnManager(sctx).EnterNewTxn(ctx, &EnterNewTxnRequest{Type: EnterNewTxnWithBeginStmt, ...})`
    /// invoked by `SimpleExec::execute_begin` (D12.12 / D05.4).
    // glue: interface method sessiontxn.TxnManager.EnterNewTxn for SimpleExec.executeBegin
    fn enter_new_txn_with_begin_stmt(
        &mut self,
        _txn_mode: String,
        _causal_consistency_only: bool,
        _stale_read_ts: u64,
    ) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async { Err(tidb_base::errors::new("EnterNewTxn requires a Session")) })
    }
    /// `sessiontxn.NewTxnInStmt(ctx, sctx)` invoked by `DDLExec::next_with_sctx`
    /// (`pkg/executor/ddl.go:142`). Commits any active transaction before entering a new
    /// optimistic transaction for the statement.
    // glue: interface method sessiontxn.NewTxnInStmt for DDLExec.Next
    fn new_txn_in_stmt(&mut self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async { Err(tidb_base::errors::new("NewTxnInStmt requires a Session")) })
    }
    /// Reports `(txn.Valid(), is_internal)` for `SimpleExec::execute_rollback`.
    // glue: interface method sessionctx.Context.Txn(false) valid & RequestSourceInternal check
    fn txn_valid_and_internal(&self) -> (bool, bool) {
        (false, false)
    }
    /// Encodes the session-layer `SessionStates` fields for `SHOW SESSION_STATES`
    /// (Go `session.EncodeSessionStates`, `pkg/session/session.go:4665-4743`): active transaction
    /// check, `SessionVars::encode_session_states`, session SQL bindings, and session-scoped
    /// writable system variables.
    ///
    /// Default implementation covers executor-only unit-test mocks; `SessionCore` overrides with
    /// the canonical `// go: session.EncodeSessionStates` implementation.
    // glue: interface method session.EncodeSessionStates for ShowExec.fetchShowSessionStates (N2)
    fn encode_session_states(
        &mut self,
        states: &mut tidb_sessionctx::sessionstates::SessionStates,
    ) -> Result<(), Error> {
        use std::collections::HashMap;
        use tidb_base::go_args;
        use tidb_privilege::ErrCannotMigrateSession;
        use tidb_sessionctx::variable::variable::get_sys_vars;

        if self.txn_valid_and_internal().0 {
            return Err(ErrCannotMigrateSession
                .gen_with_stack_by_args(go_args!("session has an active transaction")));
        }
        let vars = self.get_session_vars_mut();
        vars.encode_session_states(states)?;
        if let Some(handle) = &vars.state.session_binding_handle {
            handle.encode_session_states(states)?;
        }
        let mut sys_vars = HashMap::new();
        for sv in get_sys_vars() {
            if sv.has_none_scope() || !sv.has_session_scope() || sv.read_only {
                continue;
            }
            let (val, keep) = vars.get_session_states_system_var(sv.name)?;
            if !keep {
                continue;
            }
            sys_vars.insert(sv.name.to_owned(), val);
        }
        states.system_vars = Some(sys_vars);
        Ok(())
    }
    /// Sets a global system variable on the session (Go `session.SetGlobalSysVar`,
    /// `pkg/session/session.go:1336-1353`).
    ///
    /// Default implementation delegates to [`SessionVars::set_global_sys_var`] for executor-only
    /// unit-test mocks; `SessionCore` overrides with the canonical `// go: session.SetGlobalSysVar`
    /// implementation (INSTANCE-scope variables run their local hook; non-instance variables
    /// return not-supported per owner #58(a)).
    // glue: interface method session.SetGlobalSysVar for SetExecutor.setSysVariable (N2)
    fn set_global_sys_var(&mut self, name: &str, value: &str) -> Result<(), Error> {
        self.get_session_vars_mut().set_global_sys_var(name, value)
    }
    /// `txn.Rollback()` for `SimpleExec::execute_rollback`.
    // glue: interface method kv.Transaction.Rollback for SimpleExec.executeRollback
    fn rollback_active_txn(&mut self) -> Result<(), Error> {
        Ok(())
    }
    /// `privilege.GetPrivilegeManager(ctx).DBIsVisible(active_roles, db)` for
    /// `SimpleExec::execute_use`. Returns `true` when no privilege manager is bound
    /// (matching Go `checker == nil`).
    // glue: interface method privilege.Manager.DBIsVisible for SimpleExec.executeUse
    fn db_is_visible(&self, _db: &str) -> bool {
        true
    }
    /// Returns the session's bound [`tidb_privilege::PrivilegeManagerRef`], if any
    /// (Go `privilege.GetPrivilegeManager(sctx)`).
    // glue: privilege.GetPrivilegeManager accessor for CoprocessorDAGHandler
    fn get_privilege_manager(&self) -> Option<tidb_privilege::PrivilegeManagerRef> {
        None
    }
    /// Replaces the session's bound [`tidb_privilege::PrivilegeManagerRef`] (used by
    /// `CoprocessorDAGHandler` when binding `dagReq.User`).
    // glue: privilege manager setter for CoprocessorDAGHandler
    fn set_privilege_manager(&mut self, _pm: Option<tidb_privilege::PrivilegeManagerRef>) {}
    /// Returns this TiDB instance's `IP:StatusPort` address (`infoschema.GetInstanceAddr`,
    /// `pkg/infoschema/cluster.go:151-164`).
    // glue: host-side hook for infoschema.GetInstanceAddr (tidb-domain::infosync lives above tidb-executor)
    fn get_instance_addr(&self) -> Result<String, Error> {
        Err(tidb_base::errors::new("info syncer is not initialized"))
    }
    /// `domain.GetDomain(ctx).BindHandle().GetAllGlobalBindings()` for
    /// `ShowExec.fetchShowBind` (`SHOW GLOBAL BINDINGS`). Reads the in-memory `BindInfoCache`
    /// directly without triggering a KV scan (matching Go `pkg/executor/show.go:338`).
    // glue: interface method BindHandle.GetAllGlobalBindings for ShowExec.fetchShowBind
    fn get_all_global_bindings(
        &mut self,
    ) -> BoxFuture<'_, Result<Vec<Arc<tidb_sessionctx::context::SqlBindingEntry>>, Error>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    /// Fresh-TSO scan of `mysql.user` returning `(user, host, attribute)` rows for
    /// `INFORMATION_SCHEMA.USER_ATTRIBUTES` (`D12.13 SM4`, replaces Go `ExecRestrictedSQL`).
    // glue: D12.13 SM4 Domain::fetch_user_attributes hook for MemTableRetriever
    fn fetch_user_attributes(&mut self) -> BoxFuture<'_, Result<Vec<UserAttributeEntry>, Error>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    /// Snapshot of process-global server memory limit observation counters for
    /// `INFORMATION_SCHEMA.MEMORY_USAGE` (`D12.13 RL1`, N0 inversion from `tidb-session`).
    // glue: D12.13 RL1 servermemorylimit globals hook for MemTableRetriever
    fn memory_usage_snapshot(&self) -> MemoryUsageSnapshot {
        MemoryUsageSnapshot::default()
    }
    /// Snapshot of the 50-slot `GLOBAL_MEMORY_OPS_HISTORY_MANAGER` ring buffer for
    /// `INFORMATION_SCHEMA.MEMORY_USAGE_OPS_HISTORY` (`D12.13 RL1`, N0 inversion from `tidb-session`).
    // glue: D12.13 RL1 servermemorylimit.GlobalMemoryOpsHistoryManager.GetRows hook
    fn memory_usage_ops_history(&self) -> Vec<MemoryUsageOpsHistoryEntry> {
        Vec::new()
    }
    /// `GetStore()`: the underlying KV [`tidb_kv::kv::Storage`] for fresh-TSO internal reads
    /// (`INFORMATION_SCHEMA.DDL_JOBS`, `D12.13 RL5`).
    // glue: interface method sessionctx.Context.GetStore
    fn get_store(&self) -> Option<Arc<dyn tidb_kv::kv::Storage>> {
        None
    }
    /// `domain.GetDomain(ctx)`: returns the live [`tidb_domain::Domain`] bound to this session
    /// (used by `SQLBindExec` for `ADMIN RELOAD BINDINGS`, D13.2 Slice 3).
    // glue: domain.GetDomain(sctx) accessor for SQLBindExec
    fn get_domain(&self) -> Option<Arc<tidb_domain::Domain>> {
        None
    }
    /// Fresh-TSO scan of `mysql.tidb_runaway_watch` returning active, deduplicated rows for
    /// `INFORMATION_SCHEMA.RUNAWAY_WATCHES` (`D12.13 RL6`, Option A).
    // glue: D12.13 RL6 Domain::fetch_runaway_watches hook for MemTableRetriever
    fn fetch_runaway_watches(&mut self) -> BoxFuture<'_, Result<Vec<RunawayWatchEntry>, Error>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    /// Removes a node-local runaway auto-watch by ID (`QUERY WATCH REMOVE <id>`, D15.2 Option 1B).
    // glue: D15.2 Option 1B node-local QUERY WATCH REMOVE hook for SimpleExec
    fn remove_local_runaway_watch(&mut self, _id: i64) -> Result<(), Error> {
        Err(tidb_base::errors::new(
            "no runaway watch with the specific ID",
        ))
    }
    /// Fetches all registered TiDB servers from `InfoSyncer` (falling back to local server info
    /// when `--schema-sync=false` leaves no `InfoSyncer` initialized) for
    /// `INFORMATION_SCHEMA.TIDB_SERVERS_INFO` (`D12.13 CSD1`) and `CLUSTER_*` (`CSD6`).
    // glue: D12.13 CSD1 infosync.GetAllServerInfo hook for MemTableRetriever
    fn fetch_all_server_info(&mut self) -> BoxFuture<'_, Result<Vec<ServerInfoEntry>, Error>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    /// Fetches all registered TiProxy servers from `InfoSyncer` (`/topology/tiproxy`) for
    /// `GetClusterServerInfo` (`D12.13 CSD6`).
    // glue: D12.13 CSD6 infosync.GetTiProxyServerInfo hook
    fn fetch_tiproxy_server_info(
        &mut self,
    ) -> BoxFuture<'_, Result<Vec<TiProxyServerInfoEntry>, Error>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    /// Fetches all registered TiCDC servers from `InfoSyncer` (`/topology/ticdc`) for
    /// `GetClusterServerInfo` (`D12.13 CSD6`).
    // glue: D12.13 CSD6 infosync.GetTiCDCServerInfo hook
    fn fetch_ticdc_server_info(
        &mut self,
    ) -> BoxFuture<'_, Result<Vec<TiCDCServerInfoEntry>, Error>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    /// Local CPU profiler callback for `PERFORMANCE_SCHEMA.tidb_profile_cpu` (`D06.6` S2, N0).
    // glue: D06.6 S2 local CPU profiler hook (defaults to process-global tidb-server hook)
    fn local_cpu_profiler(&self) -> Option<crate::profile::LocalCpuProfileFn> {
        crate::profile::global_local_cpu_profiler()
    }
    /// Local jemalloc heap profiler callback for `PERFORMANCE_SCHEMA.tidb_profile_memory` (`D06.6` S2, N0).
    // glue: D06.6 S2 local heap profiler hook (defaults to process-global tidb-server-bin hook)
    fn local_heap_profiler(&self) -> Option<crate::profile::LocalHeapProfileFn> {
        crate::profile::global_local_heap_profiler()
    }
    /// Fresh-TSO scan of `mysql.analyze_jobs` returning up to 30 latest analyze jobs ordered by
    /// `update_time DESC` for `INFORMATION_SCHEMA.ANALYZE_STATUS` (`D12.13 CSD3`).
    // glue: D12.13 CSD3 Domain::fetch_analyze_jobs hook for MemTableRetriever
    fn fetch_analyze_jobs(&mut self) -> BoxFuture<'_, Result<Vec<AnalyzeJobEntry>, Error>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    /// Fresh-TSO scan of `mysql.column_stats_usage` for `SHOW COLUMN_STATS_USAGE` (`D12.12 SHOW6b`).
    // glue: D12.12 SHOW6b Domain::fetch_column_stats_usage hook for ShowExec
    fn fetch_column_stats_usage(
        &mut self,
    ) -> BoxFuture<'_, Result<Vec<ColumnStatsUsageEntry>, Error>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    /// Fresh-TSO read of `mysql.user` and `mysql.global_priv` for `SHOW CREATE USER` (`D12.12 SHOW6b`).
    // glue: D12.12 SHOW6b Domain::fetch_show_create_user hook for ShowExec
    fn fetch_show_create_user<'a>(
        &'a mut self,
        _user: &'a str,
        _host: &'a str,
    ) -> BoxFuture<'a, Result<Option<ShowCreateUserEntry>, Error>> {
        Box::pin(async { Ok(None) })
    }
    /// Returns `(bindings_in_cache, bindings_in_table, mem_usage_bytes, mem_capacity_bytes)`
    /// for `SHOW BINDING_CACHE STATUS` (`D12.12 SHOW6b`, `D13.2 S1`).
    // glue: D12.12 SHOW6b / D13.2 S1 Domain::fetch_binding_cache_status hook for ShowExec
    fn fetch_binding_cache_status(&mut self) -> BoxFuture<'_, Result<(i64, i64, i64, i64), Error>> {
        let cap = tidb_sessionctx::variable::tidb_vars::MemQuotaBindingCache
            .load(std::sync::atomic::Ordering::SeqCst);
        Box::pin(async move { Ok((0, 0, 0, cap)) })
    }
    /// Loads the historical [`InfoSchemaRef`] at `snapshot_ts` from the domain when present
    /// (`SHOW TABLE STATUS` snapshot precedence: `SnapshotTS > txn.StartTS`, and `SET
    /// tidb_snapshot` / `SET tx_read_ts` `loadSnapshotInfoSchemaIfNeeded`).
    // glue: D12.12 SHOW6b / D05.4 Domain::get_snapshot_info_schema hook
    fn get_snapshot_info_schema(
        &mut self,
        _snapshot_ts: u64,
    ) -> BoxFuture<'_, Result<Option<InfoSchemaRef>, Error>> {
        Box::pin(async { Ok(None) })
    }
    /// Validates that `read_ts` does not exceed PD's current TSO (`sessionctx.ValidateSnapshotReadTS`),
    /// setting `ValidateReadTSForTidbSnapshot` on the KV context when `for_tidb_snapshot` is true
    /// (`pkg/executor/set.go:224-231`).
    // glue: D05.4 sessionctx.ValidateSnapshotReadTS hook for SetExecutor.setSysVariable
    fn validate_snapshot_read_ts(
        &mut self,
        _read_ts: u64,
        _is_stale_read: bool,
        _for_tidb_snapshot: bool,
    ) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async { Ok(()) })
    }
    /// Fetches `(ddl_owner_id, owner_address, self_id)` for `ADMIN SHOW DDL` (`D12.12 Slice 4`).
    // glue: D12.12 ADMIN SHOW DDL Domain::fetch_ddl_owner_info hook
    fn fetch_ddl_owner_info(&mut self) -> BoxFuture<'_, Result<(String, String, String), Error>> {
        Box::pin(async { Ok((String::new(), String::new(), String::new())) })
    }
    /// Returns the session's restricted SQL executor (`sctx.GetRestrictedSQLExecutor()`,
    /// converged on [`tidb_sessionctx::expropt::SQLExecutor`], `D12.15 P0`).
    ///
    /// Statements run on an isolated internal session (`User == nil`, internal default
    /// `time_zone`/`sql_mode`/`StatementContext`, `in_restricted_sql = true`), sharing only
    /// `inspection_table_cache`, `optimizer_use_invisible_indexes`, and
    /// `skip_missing_partition_stats` from the caller session, and copying non-ignored warnings
    /// back to the caller's `StatementContext` via RAII guard.
    // glue: interface method sessionctx.Context.GetRestrictedSQLExecutor (D12.15 P0)
    fn get_restricted_sql_executor(&self) -> Option<tidb_sessionctx::expropt::SQLExecutorRef> {
        None
    }
    /// Returns the statement-scoped [`tidb_sessionctx::expropt::PrefetchedSqlDigests`] cache
    /// used by `TIDB_DECODE_SQL_DIGESTS` async prefetch (`#1526`).
    // glue: statement-scoped SQL digest prefetch cache accessor (#1526)
    fn prefetched_sql_digests(
        &self,
    ) -> Option<Arc<tidb_sessionctx::expropt::PrefetchedSqlDigests>> {
        None
    }
}

/// One column stats usage row scanned from `mysql.column_stats_usage` (`D12.12 SHOW6b`).
#[derive(Clone, Debug, PartialEq)]
pub struct ColumnStatsUsageEntry {
    pub table_id: i64,
    pub column_id: i64,
    pub last_used_at_utc: Option<tidb_base::gostd::time::Time>,
    pub last_analyzed_at_utc: Option<tidb_base::gostd::time::Time>,
}

/// One user + global_priv record read from `mysql.user` / `mysql.global_priv` for `SHOW CREATE USER` (`D12.12 SHOW6b`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShowCreateUserEntry {
    pub plugin: String,
    pub account_locked: String,
    pub user_attributes_metadata: String,
    pub token_issuer: String,
    pub password_reuse_history: Option<u64>,
    pub password_reuse_time: Option<u64>,
    pub password_expired: String,
    pub password_lifetime: Option<i64>,
    pub failed_login_attempts: String,
    pub password_lock_time_days: String,
    pub authentication_string: String,
    pub max_user_connections: i64,
    pub global_priv_json: Option<String>,
}

/// One analyze job row scanned from `mysql.analyze_jobs` for `INFORMATION_SCHEMA.ANALYZE_STATUS`
/// (`D12.13 CSD3`).
#[derive(Clone, Debug, PartialEq)]
pub struct AnalyzeJobEntry {
    pub table_schema: String,
    pub table_name: String,
    pub partition_name: String,
    pub job_info: String,
    pub processed_rows: i64,
    pub start_time_utc: Option<tidb_base::gostd::time::Time>,
    pub end_time_utc: Option<tidb_base::gostd::time::Time>,
    pub state: String,
    pub fail_reason: Option<String>,
    pub instance: String,
    pub process_id: Option<u64>,
}

/// One TiDB server info row from `infosync.GetAllServerInfo` for
/// `INFORMATION_SCHEMA.TIDB_SERVERS_INFO` (`D12.13 CSD1`) and `CLUSTER_*` (`CSD6`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ServerInfoEntry {
    pub ddl_id: String,
    pub ip: String,
    pub port: u32,
    pub status_port: u32,
    pub lease: String,
    pub version: String,
    pub git_hash: String,
    pub labels: std::collections::BTreeMap<String, String>,
    pub start_timestamp: i64,
    pub server_id: u64,
}

/// One TiProxy server info row from `infosync.GetTiProxyServerInfo` (`D12.13 CSD6`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TiProxyServerInfoEntry {
    pub ip: String,
    pub port: String,
    pub status_port: String,
    pub version: String,
    pub git_hash: String,
    pub start_timestamp: i64,
}

/// One TiCDC server info row from `infosync.GetTiCDCServerInfo` (`D12.13 CSD6`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TiCDCServerInfoEntry {
    pub address: String,
    pub version: String,
    pub git_hash: String,
    pub start_timestamp: i64,
}

/// One raw `(user, host, attribute)` row scanned from `mysql.user` for
/// `INFORMATION_SCHEMA.USER_ATTRIBUTES` (`D12.13 SM4`).
pub type UserAttributeEntry = (String, String, Option<String>);

/// One active runaway watch row scanned from `mysql.tidb_runaway_watch` for
/// `INFORMATION_SCHEMA.RUNAWAY_WATCHES` (`D12.13 RL6`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunawayWatchEntry {
    pub id: i64,
    pub resource_group_name: String,
    pub start_time: String,
    pub end_time: String,
    pub watch: String,
    pub watch_text: String,
    pub source: String,
    pub action: String,
    pub rule: String,
}

/// Snapshot of `servermemorylimit` process globals for `INFORMATION_SCHEMA.MEMORY_USAGE` (`D12.13 RL1`).
#[derive(Clone, Debug, Default)]
pub struct MemoryUsageSnapshot {
    pub memory_max_used: u64,
    pub session_kill_last: Option<std::time::SystemTime>,
    pub session_kill_total: i64,
    pub is_killing: bool,
}

/// One row from `servermemorylimit.GlobalMemoryOpsHistoryManager` for
/// `INFORMATION_SCHEMA.MEMORY_USAGE_OPS_HISTORY` (`D12.13 RL1`).
#[derive(Clone, Debug)]
pub struct MemoryUsageOpsHistoryEntry {
    pub time: std::time::SystemTime,
    pub ops: &'static str,
    pub memory_limit: u64,
    pub memory_current: u64,
    pub process_id: u64,
    pub mem: i64,
    pub disk: i64,
    pub client: String,
    pub db: String,
    pub user: String,
    pub sql_digest: String,
    pub sql_text: String,
}

/// `resolve.ResultField`: one column of a result set, as the protocol layer describes it.
/// Go's `Column *model.ColumnInfo` and `Table *model.TableInfo` are reduced to the fields
/// `colNames2ResultFields` sets.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ResultField {
    /// `Column.Name`.
    pub column_name: CIStr,
    /// `Column.FieldType`.
    pub column_type: FieldType,
    pub column_as_name: CIStr,
    /// Optional raw (possibly non-UTF-8) column header bytes preserved for wire metadata
    /// (`#582`), propagated from `FieldName.raw_col_name` into `column::Info.raw_name`.
    pub raw_col_name: Option<Vec<u8>>,
    /// EmptyOrgName indicates whether this field has an empty org_name. A field has an empty
    /// org name, if it's an expression. It's not sure whether it's safe to use empty string
    /// in `.Column.Name`, so a new field is added to indicate whether it's empty.
    pub empty_org_name: bool,
    /// `Table.Name`.
    pub table_name: CIStr,
    pub table_as_name: CIStr,
    pub db_name: CIStr,
    /// Optional column default value bytes formatted like Go `fmt.Sprintf("%v", Column.GetDefaultValue())`
    /// (used by `COM_FIELD_LIST`).
    pub default_value: Option<Vec<u8>>,
}

/// `plannercore.PlanCacheStmt` (D13.1): its `PointGet.Executor` holds the cached point get
/// executor as a `Box<Box<dyn Executor>>` (the planner, below this crate, keeps it as `Any`).
pub type PlanCacheStmt = tidb_planner::core::plan_cache_utils::PlanCacheStmt;

/// A prepared statement shared by the session's statement map and the statements that
/// execute it.
pub type PlanCacheStmtRef = tidb_planner::core::plan_cache_utils::PlanCacheStmtRef;

/// `stmt.PointGet.Executor = e`.
// glue: PointGetExecutorCache.Executor (an Any in the planner)
pub fn set_cached_point_get_executor(stmt: &mut PlanCacheStmt, e: Option<Box<dyn Executor>>) {
    stmt.point_get.executor = e.map(|e| Box::new(e) as Box<dyn std::any::Any + Send>);
}

/// `stmt.PointGet.Executor`, taken out of the statement.
// glue: PointGetExecutorCache.Executor (an Any in the planner)
pub fn take_cached_point_get_executor(stmt: &mut PlanCacheStmt) -> Option<Box<dyn Executor>> {
    stmt.point_get
        .executor
        .take()
        .and_then(|b| b.downcast::<Box<dyn Executor>>().ok())
        .map(|b| *b)
}

/// The `*PointGetExecutor` methods `ExecStmt.PointGet` calls on a cached executor (D12.1,
/// VS1-12): Go type-asserts `exec.Executor` to `*PointGetExecutor`; here the point get
/// executor returns itself from [`Executor::as_point_get`].
pub trait PointGetExecutor {
    /// `PointGetExecutor.Init(p)`: re-initialises a cached executor for a new execution.
    /// `sctx` is Go's `e.Ctx()`: the executor does not hold the session (N2).
    // glue: Go method PointGetExecutor.Init (D12.1)
    fn init(&mut self, sctx: &mut dyn SessionContext, plan: &Plan) -> Result<(), Error>;
    /// `partitionDefIdx != nil`.
    // glue: Go field PointGetExecutor.partitionDefIdx (D12.1)
    fn is_partitioned(&self) -> bool;
    /// Drops what the executor holds of the statement that just finished (its statement
    /// context, the base executor's runtime stats, the index usage reporter; the snapshot's
    /// runtime stats stay, as in Go) before the executor is kept in the
    /// prepared statement. Go's executor reaches the statement context through the session
    /// and `Init` replaces the rest; here the executor holds the statement context itself
    /// (`Arc`, N3), which the session writes after `Finish` (`FinishExecuteStmt`) and must
    /// then own alone. `Init` builds all of it again.
    // glue: N3 (the statement context an executor holds)
    fn release_stmt_state(&mut self);
}

pub use tidb_execdetails::clientgo::SnapshotRuntimeStats;
