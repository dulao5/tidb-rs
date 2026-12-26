//! go-file: pkg/executor/adapter.go
//!
//! `ExecStmt` (a compiled statement: plan + info schema) and `recordSet` (its result), the
//! part of block D12.0 in VS1-13.
//!
//! Carriers (N2, M-GOCTX):
//! - Go's `ExecStmt.Ctx` (`sessionctx.Context`) and `GoCtx` are not fields: the methods take
//!   the session ([`SessionContext`]), which owns the statement and its record set on its
//!   task. Go's `recordSet.stmt` pointer is the same: the record set's methods take the
//!   statement.
//! - The executors run with an [`ExecCtx`] made from the statement context when the
//!   executor is opened (N3).
//!
//! Not on the read-only node's path, so not ported here (no function of VS1-13): the
//! pessimistic DML / SELECT FOR UPDATE retry loop, foreign key cascades, Top SQL (D14.2), the
//! plan replayer dump task, audit plugins, the runaway checker (N10). The slow log
//! (`LogSlowQuery`) and the statements summary (`SummaryStmt`) are D14.2's (the statements
//! summary and slow log block); the slow log items are filled in `adapter_slow_log`. The plan replayer capture check is ported and runs before the
//! statement executes (`check_plan_replayer_capture`).

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant, SystemTime};

use tidb_base::structured_log::{LogField, LogLevel};

use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_base::mysql::{HighPriority, LowPriority, MaxAliasIdentifierLen, NoPriority};
use tidb_chunk::alloc::Allocator;
use tidb_chunk::chunk::Chunk;
use tidb_expression::Schema;
use tidb_parser::ast;
use tidb_parser::model::CIStr;
use tidb_planner::PhysicalKind;
use tidb_sessionctx::sessionstates::QueryInfo;
use tidb_sessionctx::stmtctx::StatementContext;
use tidb_sessionctx::variable::hook_state::GenerateBinaryPlan;
use tidb_sessionctx::variable::hook_state::GlobalSlowLogRateLimiter;
use tidb_sessionctx::variable::session_state::PlanReplayerTaskKey;
use tidb_sessionctx::variable::slow_log::{
    SlowLogPlanPrefix, SlowLogPlanSuffix, SlowQueryLogItems,
};
use tidb_sessionctx::variable::slow_log_rules::GlobalSlowLogRules;
use tidb_types::field_name::FieldName;
use tidb_types::field_name::NameSlice;

use crate::adapter_slow_log::{
    SAMPLE_LOGGER_FACTORY, check_slow_log_rules_boundary, prepare_slow_log_items_for_rules,
    set_slow_log_items, should_write_slow_log, slow_log_ctx, slow_log_forced,
};
use crate::builder::new_executor_builder;
use crate::detach::detach_opened;
use crate::exec::ExecCtx;
use crate::glue::{InfoSchemaRef, Plan, PlanCacheStmtRef, ResultField, SessionContext};
use crate::internal::exec::executor::{self as exec, Executor};
use crate::metrics::{self as executor_metrics, METRICS, Observer};
use tidb_parser::Digest;
use tidb_planner::core::common_plans::{Execute, binary_plan_str_from_flat_plan};
use tidb_planner::core::encode::{encode_flat_plan, normalize_flat_plan};
use tidb_planner::core::flat_plan::{
    FlatPhysicalPlan, flatten_execute_plan, flatten_physical_plan,
};

/// recordSet wraps an executor, implements sqlexec.RecordSet interface
///
/// **No `Drop`.** `finish` / `close` are async and need the statement and the session, so
/// dropping a record set without `close` (the statement's future cancelled, KILL, the client
/// disconnecting) closes nothing on the session side: `ExecStmt::close_record_set` /
/// `FinishExecuteStmt` (last query info, phase metrics, the statement context resets) does
/// not run and `last_errs` is lost; the executor tree is just dropped. The session (VS1-14)
/// must notice a statement that did not finish and do the missing finish before it runs the
/// next statement (Go always runs `Close` through `defer` in the protocol layer).
pub struct RecordSet {
    fields: Option<Arc<[ResultField]>>,
    executor: Option<Box<dyn Executor>>,
    /// The `Fields` method may be called after `Close`, and the executor is cleared in the
    /// `Close` function. Therefore, we need to store the schema in `recordSet` to avoid a null
    /// pointer exception when calling `executor.Schema()`.
    schema: Schema,
    last_errs: Vec<Error>,
    txn_start_ts: u64,
    /// `once` of `Finish`.
    finished: bool,
    /// The context the executor runs with (N3); dropped by `Finish` with the executor.
    exec_ctx: Option<ExecCtx>,
    /// The prepared statement whose cache gets the point get executor back when the record
    /// set finishes (Go caches the executor pointer while it runs, `ExecStmt.PointGet`).
    point_get_cache: Option<PlanCacheStmtRef>,
    /// Optional per-`PlanCacheValue` server column-metadata & wire-packet cache slot
    /// (`rs-native-opt`, #658). `None` for uncached queries, `SHOW`, `EXPLAIN`, or any
    /// execution with dynamic `show_widened_flens`.
    plan_cache_col_slot: Option<Arc<tidb_sessionctx::stmtctx::PlanCacheColSlot>>,
}

impl RecordSet {
    // glue: N13 live schema resolution (merges Executor::runtime_schema with ExecCtx show_widened_flens across task-moved join/apply children)
    fn live_schema(&self) -> Schema {
        let mut schema = self
            .executor
            .as_deref()
            .map_or_else(|| self.schema.clone(), |e| e.runtime_schema());
        if let Some(ctx) = &self.exec_ctx {
            ctx.apply_show_widened_flens(&mut schema);
        }
        schema
    }

    // go: recordSet.Fields L2 (the statement and the session are passed in)
    pub fn fields(&mut self, stmt: &ExecStmt, sctx: &dyn SessionContext) -> &[ResultField] {
        if self.fields.is_none() {
            let schema = self.live_schema();
            self.fields = Some(
                col_names2_result_fields(
                    &schema,
                    &stmt.output_names,
                    &sctx.get_session_vars().current_db,
                )
                .into(),
            );
        }
        self.fields.as_deref().unwrap_or(&[])
    }

    /// Returns the result fields as a shared `Arc<[ResultField]>` without deep-cloning
    /// (`rs-native-opt`, #658).
    // glue: zero-clone Arc accessor for RecordSet::fields
    pub fn fields_arc(&mut self, stmt: &ExecStmt, sctx: &dyn SessionContext) -> Arc<[ResultField]> {
        let _ = self.fields(stmt, sctx);
        self.fields
            .as_ref()
            .map(Arc::clone)
            .unwrap_or_else(|| Arc::from([]))
    }

    /// Returns the per-`PlanCacheValue` server column-metadata cache slot when this record set
    /// came from a sealed cached plan without dynamic `ShowExec` flen widening (`#658`).
    // glue: accessor for PlanCacheColSlot attached to cached-plan RecordSet
    pub fn plan_cache_col_slot(&self) -> Option<Arc<tidb_sessionctx::stmtctx::PlanCacheColSlot>> {
        self.plan_cache_col_slot.as_ref().map(Arc::clone)
    }

    /// Next use uses recordSet's executor to get next available chunk for later usage.
    /// If chunk does not contain any rows, then we update last query found rows in session
    /// variable as current found rows. The reason we need update is that chunk with 0 rows
    /// indicating we already finished current query, we need prepare for next query.
    /// If stmt is not nil and chunk with some rows inside, we simply update last query found
    /// rows by the number of row in chunk.
    // go: recordSet.Next L1
    pub async fn next(
        &mut self,
        stmt: &mut ExecStmt,
        sctx: &mut dyn SessionContext,
        req: &mut Chunk,
    ) -> Result<(), Error> {
        // log-skip: recordSet.Next:164 only recover() logs in Go; HandleSignal() returns directly
        sctx.sql_killer().handle_signal()?;
        let (Some(e), Some(base_ctx)) = (self.executor.as_deref_mut(), self.exec_ctx.as_ref())
        else {
            return Err(Error::plain("the record set is closed"));
        };
        let trace_span = sctx.trace_span();
        let next_ctx;
        let ctx = if trace_span.is_some() || base_ctx.trace_span.is_some() {
            next_ctx = base_ctx.with_trace_span(trace_span);
            &next_ctx
        } else {
            base_ctx
        };
        match stmt.next(ctx, e, req).await {
            Ok(()) => {
                let num_rows = req.num_rows();
                let vars = sctx.get_session_vars_mut();
                if num_rows == 0 {
                    vars.last_found_rows = vars.stmt_ctx().found_rows();
                } else {
                    vars.stmt_ctx().add_found_rows(num_rows as u64);
                }
                Ok(())
            }
            Err(mut err) => {
                // Fill real `[conn=<id>]` (and emit throttled `8176` NeedKill WARN) when a store
                // layer returned an OOM error before an executor checkpoint ran `handle_signal()`.
                if (tidb_base::dbterror::exeerrors::ErrMemoryExceedForQuery.equal(&err)
                    || tidb_base::dbterror::exeerrors::ErrMemoryExceedForInstance.equal(&err))
                    && let Err(kill_err) = sctx.sql_killer().handle_signal()
                {
                    err = kill_err;
                }
                self.last_errs.push(err.clone());
                Err(err)
            }
        }
    }

    /// NewChunk create a chunk base on top-level executor's exec.NewFirstChunk().
    // go: recordSet.NewChunk L1
    pub fn new_chunk(&self, alloc: Option<&dyn Allocator>) -> Chunk {
        let e = self.executor.as_deref().expect("record set is open");
        let Some(alloc) = alloc else {
            return exec::new_first_chunk(e);
        };

        alloc.alloc(
            e.ret_field_types(),
            e.init_cap().max(0) as usize,
            e.max_chunk_size().max(0) as usize,
        )
    }

    /// Reuses `cached` in place if its column layout and capacity match the top-level executor,
    /// otherwise allocates a fresh chunk via [`exec::new_first_chunk`] (#1415).
    // glue: per-connection result chunk reuse matching Go clientConn.chunkAlloc
    pub fn reuse_or_new_chunk(&self, cached: &mut Option<Chunk>) -> Chunk {
        let e = self.executor.as_deref().expect("record set is open");
        if let Some(mut chk) = cached.take()
            && chk.try_reuse_for(
                e.ret_field_types(),
                e.init_cap().max(0) as usize,
                e.max_chunk_size().max(0) as usize,
            )
        {
            return chk;
        }
        exec::new_first_chunk(e)
    }

    // go: recordSet.Finish L1
    pub async fn finish(&mut self, sctx: &mut dyn SessionContext) -> Result<(), Error> {
        let mut result = Ok(());
        if !self.finished {
            self.finished = true;
            // Cached plans never contain `ShowExec` (dynamic VARCHAR flen widening), so skip
            // the redundant `runtime_schema()` executor-tree walk + Schema clone (`#658`).
            let live = if self.plan_cache_col_slot.is_none() {
                Some(self.live_schema())
            } else {
                None
            };
            if let Some(e) = self.executor.as_deref_mut() {
                result = exec::close(e).await;
            }
            if let Some(live) = live {
                self.schema = live;
            }
            if let Err(cte_err) = reset_cte_storage_map(sctx).await {
                tidb_base::log_error!(
                    "got error when reset cte storage, should check if the spill disk file deleted or not",
                    "error" => &cte_err,
                );
                if result.is_ok() {
                    result = Err(cte_err);
                }
            }
            let executor = self.executor.take();
            if let (Some(cache), Some(mut e)) = (self.point_get_cache.take(), executor) {
                // The session writes the statement context after this (`FinishExecuteStmt`):
                // the kept executor must not hold it (N3; `Init` builds it again).
                if let Some(pg) = e.as_point_get() {
                    pg.release_stmt_state();
                }
                crate::glue::set_cached_point_get_executor(&mut cache.lock(), Some(e));
            }
            self.exec_ctx = None;
            let killer = sctx.sql_killer();
            let status = killer.get_kill_signal();
            let in_write_result_set = killer.in_write_result_set.load(Ordering::SeqCst);
            if status > 0 && in_write_result_set {
                tidb_base::log_warn!(
                    "kill, this SQL might be stuck in the network stack while writing packets to the client.",
                    "connection ID" => sctx.get_session_vars().connection_id,
                );
            }
        }
        if let Err(err) = &result {
            self.last_errs.push(err.clone());
        }
        result
    }

    // go: recordSet.Close L2 (the statement and the session are passed in)
    pub async fn close(
        &mut self,
        stmt: &mut ExecStmt,
        sctx: &mut dyn SessionContext,
    ) -> Result<(), Error> {
        let err = self.finish(sctx).await;
        if let Err(e) = &err {
            tidb_base::log_error!("close recordSet error", "error" => e);
        }
        stmt.close_record_set(sctx, self.txn_start_ts, join_errors(&self.last_errs));
        err
    }

    /// OnFetchReturned implements commandLifeCycle#OnFetchReturned
    // go: recordSet.OnFetchReturned L2 (the statement and the session are passed in)
    pub fn on_fetch_returned(&self, stmt: &ExecStmt, sctx: &mut dyn SessionContext) {
        stmt.log_slow_query(sctx, self.txn_start_ts, self.last_errs.is_empty(), true);
    }

    /// TryDetach creates a new [`StaticRecordSet`] which doesn't depend on the current session
    /// context. `Ok(None)` is Go's `(nil, false, nil)`.
    // go: recordSet.TryDetach L1
    pub fn try_detach(
        &mut self,
        stmt: &ExecStmt,
        sctx: &dyn SessionContext,
    ) -> Result<Option<crate::staticrecordset::StaticRecordSet>, Error> {
        let Some(e) = self.executor.as_deref_mut() else {
            return Ok(None);
        };
        let Some(detached_exec) = detach_opened(e) else {
            return Ok(None);
        };
        let exec_ctx = self
            .exec_ctx
            .clone()
            .unwrap_or_else(|| ExecCtx::new(sctx.get_session_vars().stmt_ctx_arc()));
        let fields = self.fields(stmt, sctx).to_vec();
        let sql_text = stmt.get_text_to_log(sctx, false);
        Ok(Some(crate::staticrecordset::new(
            fields,
            detached_exec,
            exec_ctx,
            sql_text,
        )))
    }

    /// GetExecutor4Test exports the internal executor for test purpose.
    // go: recordSet.GetExecutor4Test L1
    pub fn get_executor4_test(&self) -> Option<&dyn Executor> {
        self.executor.as_deref()
    }

    /// The start ts of the statement's transaction (Go's `txnStartTS` field).
    // glue: accessor
    pub fn txn_start_ts(&self) -> u64 {
        self.txn_start_ts
    }
}

/// Computes Go's `"execute sql panic"` structured fields so `RecordSet::next` and
/// `ExecStmt::exec` each emit one literal `log_warn!` matching Go's call sites.
// glue: shared fields for recordSet.Next and ExecStmt.Exec (M-PANIC log parity, Decision 10)
fn execute_sql_panic_fields<'a>(
    stmt: &ExecStmt,
    sctx: &'a dyn SessionContext,
) -> (u64, &'a str, String, String) {
    let vars = sctx.get_session_vars();
    let sql = stmt.get_text_to_log(sctx, false);
    let stack =
        tidb_base::errors::format_backtrace_string(&std::backtrace::Backtrace::force_capture());
    (vars.connection_id, vars.session_alias.as_str(), sql, stack)
}

/// `errors.Join(errs...)`: `None` for none, the messages joined by newlines otherwise.
// go-std: errors.Join L1
/// `resetCTEStorageMap` closes all CTE storage leases registered on the statement context
/// and clears `StmtCtx.cte_storage_map`.
// go: resetCTEStorageMap L2 (async close_async drains in-flight ReadOnly background CTE spills before tracker detach [M-LOCK, D01.10 SP8])
pub(crate) async fn reset_cte_storage_map(sctx: &mut dyn SessionContext) -> Result<(), Error> {
    let Some(raw) = sctx.get_session_vars().stmt_ctx().take_cte_storage_map() else {
        return Ok(());
    };
    let leases = raw
        .downcast::<Vec<std::sync::Weak<crate::cteutil::CteStorageLease>>>()
        .map_err(|_| Error::plain("type assertion for CTEStorageMap failed"))?;
    let mut first_err: Option<Error> = None;
    for weak in *leases {
        if let Some(lease) = weak.upgrade()
            && let Err(err) = lease.close_async().await
            && first_err.is_none()
        {
            first_err = Some(err);
        }
    }
    match first_err {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

fn join_errors(errs: &[Error]) -> Option<Error> {
    match errs {
        [] => None,
        [e] => Some(e.clone()),
        _ => Some(Error::plain(
            errs.iter()
                .map(|e| e.to_string())
                .collect::<Vec<_>>()
                .join("\n"),
        )),
    }
}

// go: colNames2ResultFields L1
#[allow(clippy::needless_range_loop)] // Go's index loop over two slices
pub(crate) fn col_names2_result_fields(
    schema: &Schema,
    names: &[Arc<FieldName>],
    default_db: &str,
) -> Vec<ResultField> {
    let mut rfs = Vec::with_capacity(schema.len());
    let default_db_ci_str = CIStr::new(default_db);
    for i in 0..schema.len() {
        let mut db_name = names[i].db_name.clone();
        if db_name.l.is_empty() && !names[i].tbl_name.l.is_empty() {
            db_name = default_db_ci_str.clone();
        }
        let mut orig_col_name = names[i].orig_col_name.clone();
        let mut empty_org_name = false;
        if orig_col_name.l.is_empty() {
            orig_col_name = names[i].col_name.clone();
            empty_org_name = true;
        }
        let mut raw_col_name = names[i].raw_col_name.clone();
        if let Some(raw) = raw_col_name.as_mut()
            && raw.len() > MaxAliasIdentifierLen as usize
        {
            raw.truncate(MaxAliasIdentifierLen as usize);
        }
        let mut rf = ResultField {
            column_name: orig_col_name,
            column_type: tidb_parser::types::FieldType::clone(&schema.columns[i].ret_type),
            column_as_name: names[i].col_name.clone(),
            raw_col_name,
            empty_org_name,
            table_name: names[i].orig_tbl_name.clone(),
            table_as_name: names[i].tbl_name.clone(),
            db_name,
            default_value: None,
        };
        // This is for compatibility.
        // See issue https://github.com/pingcap/tidb/issues/10513 .
        if rf.column_as_name.o.len() > MaxAliasIdentifierLen as usize {
            rf.column_as_name.o =
                truncate_bytes(&rf.column_as_name.o, MaxAliasIdentifierLen as usize);
        }
        // Usually the length of O equals the length of L.
        // Add this len judgement to avoid panic.
        if rf.column_as_name.l.len() > MaxAliasIdentifierLen as usize {
            rf.column_as_name.l =
                truncate_bytes(&rf.column_as_name.l, MaxAliasIdentifierLen as usize);
        }
        rfs.push(rf);
    }
    rfs
}

/// Go's `s[:n]` on a string: the first `n` bytes (`String` holds UTF-8, so a cut inside a
/// character is replaced as Go's bytes would print, M-BYTES).
// glue: Go string slicing on a Rust String
fn truncate_bytes(s: &str, n: usize) -> String {
    String::from_utf8_lossy(&s.as_bytes()[..n]).into_owned()
}

/// TelemetryInfo records some telemetry information during execution.
///
/// The partition and account-lock telemetry are the DDL / user statements' (not ported).
#[derive(Debug, Default)]
pub struct TelemetryInfo {
    pub use_non_recursive: std::sync::atomic::AtomicBool,
    pub use_recursive: std::sync::atomic::AtomicBool,
    pub use_multi_schema_change: bool,
    pub use_exchange_partition: bool,
    pub use_flashback_to_cluster: bool,
    pub use_index_merge: std::sync::atomic::AtomicBool,
    pub use_table_look_up: std::sync::atomic::AtomicBool,
}

/// ExecStmt implements the sqlexec.Statement interface, it builds a planner.Plan to an
/// sqlexec.Statement.
pub struct ExecStmt {
    /// InfoSchema stores a reference to the schema information.
    pub info_schema: Option<InfoSchemaRef>,
    /// Plan stores a reference to the final physical plan.
    pub plan: Option<Plan>,
    /// Go's `Plan` when it is a `*plannercore.Execute` (the EXECUTE of a prepared
    /// statement): `plan` is then `None` until `inheritContextFromExecuteStmt` replaces the
    /// Execute plan with the physical plan inside it, as Go does at the start of `Exec`.
    // glue: the Execute case of Go's `Plan base.Plan` (the physical plan type has no Execute)
    pub execute_plan: Option<Arc<Execute>>,
    /// Text represents the origin query text.
    pub text: String,

    pub stmt_node: Option<Arc<ast::Stmt>>,

    /// LowerPriority represents whether to lower the execution priority of a query.
    pub lower_priority: bool,
    pub is_prepared_stmt: bool,
    pub is_select_for_update: bool,
    pub retry_count: u32,
    pub retry_start_time: Option<Instant>,

    /// Phase durations are splited into two parts: 1. trying to lock keys (but failed); 2.
    /// the final iteration of the retry loop. Here we use [2]time.Duration to record such
    /// info for each phase. The first duration is increased only within the current
    /// iteration. When we meet a pessimistic lock error and decide to retry, we add the first
    /// duration to the second and reset the first to 0 by calling `resetPhaseDurations`.
    pub phase_build_durations: [Duration; 2],
    pub phase_open_durations: [Duration; 2],
    pub phase_next_durations: [Duration; 2],
    pub phase_lock_durations: [Duration; 2],

    /// OutputNames will be set if using cached plan
    pub output_names: NameSlice,
    pub ps_stmt: Option<PlanCacheStmtRef>,
    pub ti: Arc<TelemetryInfo>,
    /// The statement's executor was built and opened (not in Go). The VS1 router (plan
    /// §4.3) may fall back to the PoC only before this: a builder that returns a boundary
    /// stub (`Blocked`) is a normal fallback, a `Blocked` after it is a bug.
    // glue: VS1 plan §4.3 (router check)
    pub executor_opened: bool,
    /// Per-statement client-go `util.ExecDetails` accumulator captured from the session
    /// when execution begins (Go's `a.GoCtx.Value(util.ExecDetailsKey)`), so slow logging
    /// snapshots this statement's own totals even if the session later resets its handle
    /// (e.g. interleaved statements with lazy cursor fetch, D12.12).
    // glue: per-statement KV/PD/backoff exec details handle (M-GOCTX)
    pub kv_exec_details: Option<Arc<tidb_execdetails::clientgo::AtomicExecDetails>>,
    /// Per-statement resource-unit accumulator captured from the session when execution begins
    /// (Go's `a.GoCtx.Value(util.RUDetailsCtxKey)`, block D15.2).
    // glue: per-statement RU details handle (M-GOCTX)
    pub ru_details: Option<Arc<tidb_execdetails::clientgo::AtomicRUDetails>>,
    /// Per-statement Top SQL sampling snapshot (`N9` / `#116`) captured at statement begin
    /// so `observe_stmt_finished_for_top_sql` uses the exact same weight.
    // glue: N9/D14.3 per-statement Top SQL sampling snapshot and task-tag RAII guards
    topsql_sampled: bool,
    topsql_sample_weight: f64,
    topsql_proc_guard: Option<tidb_runtime::topsql_cpu::TopSqlTagGuard>,
    topsql_digest_guard: Option<tidb_runtime::topsql_cpu::TopSqlTagGuard>,
}

impl ExecStmt {
    /// A statement for a plan (the fields Go's `Compiler.Compile` sets).
    // glue: Go struct literal &ExecStmt{...}
    pub fn new(text: String, plan: Option<Plan>, info_schema: Option<InfoSchemaRef>) -> ExecStmt {
        ExecStmt {
            info_schema,
            plan,
            execute_plan: None,
            text,
            stmt_node: None,
            lower_priority: false,
            is_prepared_stmt: false,
            is_select_for_update: false,
            executor_opened: false,
            kv_exec_details: None,
            ru_details: None,
            topsql_sampled: false,
            topsql_sample_weight: 0.0,
            topsql_proc_guard: None,
            topsql_digest_guard: None,
            retry_count: 0,
            retry_start_time: None,
            phase_build_durations: [Duration::ZERO; 2],
            phase_open_durations: [Duration::ZERO; 2],
            phase_next_durations: [Duration::ZERO; 2],
            phase_lock_durations: [Duration::ZERO; 2],
            output_names: tidb_types::field_name::NameSlice::new(),
            ps_stmt: None,
            ti: Arc::new(TelemetryInfo::default()),
        }
    }

    /// GetStmtNode returns the stmtNode inside Statement
    // go: ExecStmt.GetStmtNode L1
    pub fn get_stmt_node(&self) -> Option<&Arc<ast::Stmt>> {
        self.stmt_node.as_ref()
    }

    /// The context the executors run with (N3): the statement context they share (N2),
    /// paired `SqlKiller`/`KillCancel`, and the session's `ExecPool`.
    // glue: N3 ExecCtx of the statement
    fn exec_ctx(&self, sctx: &dyn SessionContext) -> ExecCtx {
        let mut ctx = ExecCtx::with_killer(
            sctx.get_session_vars().stmt_ctx_arc(),
            sctx.sql_killer(),
            sctx.kill_cancel(),
        );
        ctx.pool = sctx.exec_pool();
        ctx.kv_exec_details = self
            .kv_exec_details
            .clone()
            .or_else(|| sctx.kv_exec_details_handle());
        ctx.ru_details = self.ru_details.clone().or_else(|| sctx.ru_details_handle());
        ctx.trace_span = sctx.trace_span();
        ctx.trace_info = sctx.command_trace_info().or_else(|| {
            let vars = sctx.get_session_vars();
            (vars.connection_id != 0 || !vars.session_alias.is_empty()).then(|| {
                tidb_kv::TraceInfo {
                    connection_id: vars.connection_id,
                    session_alias: vars.session_alias.clone(),
                }
            })
        });
        if matches!(self.stmt_node.as_deref(), Some(ast::Stmt::Show(_))) {
            ctx.enable_show_widened_flens();
        }
        ctx
    }

    /// The statement context for writing its plain fields: only while no executor shares it
    /// (Go writes through the pointer; N2).
    // glue: N2 field writes through s.StmtCtx
    fn stmt_ctx_mut(sctx: &mut dyn SessionContext) -> &mut StatementContext {
        sctx.get_session_vars_mut().stmt_ctx_mut()
    }

    /// PointGet short path for point exec directly from plan, keep only necessary steps
    // go: ExecStmt.PointGet L2 (executor type checks through Executor::as_point_get)
    pub async fn point_get(&mut self, sctx: &mut dyn SessionContext) -> Result<RecordSet, Error> {
        let mut trace_guard = crate::trace::SctxTraceSpanGuard::enter(sctx, "ExecStmt.PointGet");
        tidb_execdetails::tracing::util::log_kv(trace_guard.span(), "sql", self.origin_text());
        self.point_get_inner(trace_guard.sctx()).await
    }

    // go-part: ExecStmt.PointGet
    async fn point_get_inner(&mut self, sctx: &mut dyn SessionContext) -> Result<RecordSet, Error> {
        self.kv_exec_details = sctx.kv_exec_details_handle();
        self.ru_details = sctx.ru_details_handle();
        self.observe_stmt_begin_for_top_sql(sctx);
        // a.checkPlanReplayerCapture of FinishExecuteStmt, before anything runs (see the
        // function).
        self.check_plan_replayer_capture(sctx)?;
        // A slow log rule on a field the new stack does not collect: checked before anything
        // runs.
        check_slow_log_rules_boundary(sctx)?;
        let start_ts = sctx.get_stmt_read_ts().await?;
        Self::stmt_ctx_mut(sctx).priority = HighPriority;

        let mut executor: Option<Box<dyn Executor>> = None;
        let use_max_ts = start_ts == u64::MAX;
        let mut point_get_cache = None;

        // try to reuse point get executor
        // We should only use the cached the executor when the startTS is MaxUint64
        let ps_stmt = self
            .ps_stmt
            .clone()
            .expect("point plan short path has a prepared statement");
        let cached = if use_max_ts {
            crate::glue::take_cached_point_get_executor(&mut ps_stmt.lock())
        } else {
            None
        };
        if let Some(mut cached) = cached {
            match cached.as_point_get() {
                None => {
                    tidb_base::log_error!(
                        "invalid executor type, not PointGetExecutor for point get path"
                    );
                }
                Some(pg) => {
                    // CachedPlan type is already checked in last step
                    pg.init(sctx, self.plan.as_ref().expect("point get plan"))?;
                    executor = Some(cached);
                    point_get_cache = Some(Arc::clone(&ps_stmt));
                }
            }
        }

        let mut executor = match executor {
            Some(e) => e,
            None => {
                let mut b =
                    new_executor_builder(sctx, self.info_schema.clone(), Arc::clone(&self.ti));
                let e = b.build(sctx, self.plan.as_ref()).await;
                if let Some(err) = b.err {
                    return Err(err);
                }
                let mut e = e.expect("built");
                // Don't cache the executor for non point-get (table dual) or partitioned tables
                let cache = match e.as_point_get() {
                    Some(pg) => use_max_ts && !pg.is_partitioned(),
                    None => false,
                };
                if cache {
                    // Go keeps the executor in the cache and uses it for this execution too
                    // (one pointer); here the cache gets it back when the record set
                    // finishes.
                    point_get_cache = Some(Arc::clone(&ps_stmt));
                }
                e
            }
        };

        let ctx = self.exec_ctx(sctx);
        if let Err(err) = exec::open(&ctx, executor.as_mut()).await {
            tidb_base::terror::log(exec::close(executor.as_mut()).await.err().as_ref());
            return Err(err);
        }
        self.executor_opened = true;

        let cmd = sctx.get_session_vars().command_value as u8;
        let sql = self.origin_text().to_owned();
        let max_execution_time = sctx.get_session_vars().get_max_execution_time();
        // Update processinfo, ShowProcess() will use it. Reuse statement start time on fast
        // OLTP compiles (<= 1ms, no max_execution_time) to avoid an extra clock_gettime
        // (D16.1 Item 1, rs-native-opt).
        let process_time = if max_execution_time > 0
            || sctx.get_session_vars().duration_compile > tidb_base::gostd::time::MILLISECOND
            || sctx.get_session_vars().start_time.unix() <= 0
        {
            SystemTime::now()
        } else {
            sctx.get_session_vars().start_time.to_system_time()
        };
        sctx.set_process_info(&sql, process_time, cmd, max_execution_time);
        if sctx.get_session_vars().stmt_ctx().stmt_type().is_empty() {
            let label = self.stmt_label()?;
            sctx.get_session_vars().stmt_ctx().set_stmt_type(label);
        }

        let plan_cache_col_slot = self.eligible_plan_cache_col_slot(sctx, Some(&ctx));
        let schema = executor.schema();
        Ok(RecordSet {
            fields: None,
            executor: Some(executor),
            schema,
            last_errs: Vec::new(),
            txn_start_ts: start_ts,
            finished: false,
            exec_ctx: Some(ctx),
            point_get_cache,
            plan_cache_col_slot,
        })
    }

    /// Returns the statement's [`PlanCacheColSlot`] iff this execution is safe to share
    /// server-side column metadata and wire packets across executions of the same
    /// `PlanCacheValue`: no dynamic `ShowExec` flen widening, not `EXPLAIN`/`SHOW`, and
    /// `output_names` matches the `PlanCacheValue` that created the slot (`#658`).
    // glue: eligibility check before attaching PlanCacheColSlot to RecordSet
    fn eligible_plan_cache_col_slot(
        &self,
        sctx: &dyn SessionContext,
        exec_ctx: Option<&ExecCtx>,
    ) -> Option<Arc<tidb_sessionctx::stmtctx::PlanCacheColSlot>> {
        if exec_ctx.is_some_and(|c| c.show_widened_flens.is_some()) {
            return None;
        }
        if matches!(
            self.stmt_node.as_deref(),
            Some(ast::Stmt::Explain(_) | ast::Stmt::Show(_))
        ) {
            return None;
        }
        let slot = sctx.get_session_vars().stmt_ctx().plan_cache_col_slot()?;
        slot.matches_output_names(&self.output_names)
            .then_some(slot)
    }

    /// OriginText returns original statement as a string.
    // go: ExecStmt.OriginText L1
    pub fn origin_text(&self) -> &str {
        &self.text
    }

    /// IsPrepared returns true if stmt is a prepare statement.
    // go: ExecStmt.IsPrepared L1
    pub fn is_prepared(&self) -> bool {
        self.is_prepared_stmt
    }

    /// IsReadOnly returns true if a statement is read only.
    /// If current StmtNode is an ExecuteStmt, we can get its prepared stmt,
    /// then using ast.IsReadOnly function to determine a statement is read only or not.
    ///
    /// The planner's `IsReadOnly` returns an error for a statement kind it cannot decide yet
    /// (a boundary of the AST, D02.2); a statement without its node (not in Go) is not read
    /// only.
    // go: ExecStmt.IsReadOnly L1
    pub fn is_read_only(
        &self,
        vars: &tidb_sessionctx::variable::session::SessionVars,
    ) -> Result<bool, Error> {
        match &self.stmt_node {
            Some(node) => tidb_planner::optimize::is_read_only(node, vars),
            None => Ok(false),
        }
    }

    /// RebuildPlan rebuilds current execute statement plan.
    /// It returns the current information schema version that 'a' is using.
    ///
    /// Unique Go caller is `Session.retry` (`pkg/session/session.go:1097`, optimistic write-conflict
    /// transaction retry), which is unreachable on a read-only node (out of scope `X`).
    // go: ExecStmt.RebuildPlan L2 (boundary stub, blocked-by:X)
    pub fn rebuild_plan(&mut self) -> Result<i64, Error> {
        // glue: stub, blocked-by:X (Session.retry optimistic write-conflict retry only, pkg/session/session.go:1097)
        // log-skip: ExecStmt.RebuildPlan:464 boundary stub blocked-by:X
        Err(blocked(
            "X",
            "rebuilding the plan of a retried write transaction (Session.retry)",
        ))
    }

    /// Exec builds an Executor from a plan. If the Executor doesn't return result, like the
    /// INSERT, UPDATE statements, it executes in this function. If the Executor returns
    /// result, execution is done after this function returns, in the returned
    /// sqlexec.RecordSet Next method.
    ///
    /// `Ok(None)` is Go's nil record set (a statement without a result).
    // go: ExecStmt.Exec L2 (emits Go's execute sql panic warning on 1317/3024/8175/8176, N3 §3.4 & Decision 10)
    pub async fn exec(
        &mut self,
        sctx: &mut dyn SessionContext,
    ) -> Result<Option<RecordSet>, Error> {
        let mut res = self.exec_inner(sctx).await;
        if let Err(err) = &mut res {
            let _ = reset_cte_storage_map(sctx).await;
            if (tidb_base::dbterror::exeerrors::ErrMemoryExceedForQuery.equal(err)
                || tidb_base::dbterror::exeerrors::ErrMemoryExceedForInstance.equal(err))
                && let Err(kill_err) = sctx.sql_killer().handle_signal()
            {
                *err = kill_err;
            }
            if tidb_memory::sqlkiller::is_runtime_kill_or_oom_error(err) {
                let (conn, session_alias, sql, stack) = execute_sql_panic_fields(self, sctx);
                tidb_base::log_warn!(
                    "execute sql panic",
                    "conn" => conn,
                    "session_alias" => session_alias,
                    "sql" => sql.as_str(),
                    "stack" => stack.as_str(),
                );
            }
        }
        res
    }

    // go-part: ExecStmt.Exec
    async fn exec_inner(
        &mut self,
        sctx: &mut dyn SessionContext,
    ) -> Result<Option<RecordSet>, Error> {
        self.kv_exec_details = sctx.kv_exec_details_handle();
        self.ru_details = sctx.ru_details_handle();
        // The Analyze plan is delegated to Go TiDB (constitution §4.3); no plan of the new
        // stack is one.
        if sctx
            .get_session_vars()
            .stmt_ctx()
            .stmt_hints
            .has_mem_quota_hint
        {
            let limit = sctx
                .get_session_vars()
                .stmt_ctx()
                .stmt_hints
                .mem_quota_query;
            sctx.get_session_vars().mem_root.set_bytes_limit(limit);
        }

        // must set plan according to the `Execute` plan before getting planDigest
        self.inherit_context_from_execute_stmt(sctx);
        // Runaway query watch & rule check (`pkg/executor/adapter.go:595-608`, block D15.2).
        if tidb_sessionctx::variable::tidb_vars::EnableResourceControl.load(Ordering::SeqCst)
            && let Some(rm) = sctx.runaway_manager()
        {
            let (_, plan_digest) = get_plan_digest(sctx);
            let (rg_name, orig_sql, sql_digest, start_time) = {
                let vars = sctx.get_session_vars();
                let sc = vars.stmt_ctx();
                let (_, sql_digest) = sc.sql_digest();
                (
                    sc.resource_group_name.clone(),
                    sc.original_sql.clone(),
                    sql_digest.string().to_owned(),
                    vars.start_time.clone(),
                )
            };
            if let Some(checker) = rm
                .derive_checker(
                    &rg_name,
                    &orig_sql,
                    &sql_digest,
                    plan_digest.string(),
                    start_time,
                )
                .await
            {
                let switch_group = checker.before_executor()?;
                let sc = Self::stmt_ctx_mut(sctx);
                if !switch_group.is_empty() {
                    sc.resource_group_name = switch_group;
                }
                sc.set_runaway_checker(Some(checker));
            }
        }
        // Computes plan digest once, attaches Top SQL task tags / KvExecCounter, and registers
        // SQL/Plan metadata when Top SQL is enabled (before checkPlanReplayerCapture & build_executor).
        self.observe_stmt_begin_for_top_sql(sctx);
        // a.checkPlanReplayerCapture of FinishExecuteStmt, before anything runs (see the
        // function); it reads the plan digest computed above, as in Go.
        self.check_plan_replayer_capture(sctx)?;
        // A slow log rule on a field the new stack does not collect: checked before anything
        // runs.
        check_slow_log_rules_boundary(sctx)?;

        let mut e = self.build_executor(sctx).await?;

        let cmd = sctx.get_session_vars().command_value as u8;
        let sql = self.get_sql_for_process_info();
        let mut max_execution_time = sctx.get_session_vars().get_max_execution_time();
        if sctx.get_session_vars().stmt_ctx().stmt_type().is_empty() {
            let label = self.stmt_label()?;
            sctx.get_session_vars().stmt_ctx().set_stmt_type(label);
        }
        // Since maxExecutionTime is used only for SELECT statements, here we limit its scope.
        if !sctx.get_session_vars().stmt_ctx().in_select_stmt {
            max_execution_time = 0;
        }
        let process_time = if max_execution_time > 0
            || sctx.get_session_vars().duration_compile > tidb_base::gostd::time::MILLISECOND
            || sctx.get_session_vars().start_time.unix() <= 0
        {
            SystemTime::now()
        } else {
            sctx.get_session_vars().start_time.to_system_time()
        };
        sctx.set_process_info(&sql, process_time, cmd, max_execution_time);

        let mut ctx = Some(self.exec_ctx(sctx));
        if let Err(err) = self
            .open_executor(ctx.as_ref().expect("exec_ctx present"), e.as_mut())
            .await
        {
            tidb_base::terror::log(exec::close(e.as_mut()).await.err().as_ref());
            return Err(err);
        }
        self.executor_opened = true;

        let is_pessimistic = sctx.get_session_vars().state.txn_ctx.is_pessimistic;

        if self.is_select_for_update {
            if sctx.get_session_vars().use_low_resolution_tso() {
                tidb_base::terror::log(exec::close(e.as_mut()).await.err().as_ref());
                return Err(Error::plain(
                    "can not execute select for update statement when 'tidb_low_resolution_tso' is set",
                ));
            }
            // Special handle for "select for update statement" in pessimistic transaction.
            if is_pessimistic {
                // a.handlePessimisticSelectForUpdate(ctx, e): locks keys (the write path).
                tidb_base::terror::log(exec::close(e.as_mut()).await.err().as_ref());
                // glue: stub, blocked-by:X (pessimistic locks: the write path)
                return Err(blocked(
                    "X",
                    "SELECT ... FOR UPDATE in a pessimistic transaction",
                ));
            }
        }

        // a.prepareFKCascadeContext(e): foreign key cascades are the write path.
        let (handled, result) = self
            .handle_no_delay(sctx, &mut ctx, e.as_mut(), is_pessimistic)
            .await;
        match result {
            Err(err) => {
                // PrepareExec does zero I/O in `open`; inner SQL parsing and planning run in
                // `next`. If it stops before registering a statement (`id == 0`), clear
                // `executor_opened` so the router takes its clean pre-open Blocked path and
                // retry loops do not double-count executed statements.
                if let Some(prep) = e.as_prepare_mut()
                    && prep.id == 0
                {
                    self.executor_opened = false;
                }
                return Err(err);
            }
            Ok(()) if handled => return Ok(None),
            Ok(()) => {}
        }

        let txn_start_ts = match sctx.txn_start_ts() {
            Ok(ts) => ts.unwrap_or(0),
            Err(err) => {
                tidb_base::terror::log(exec::close(e.as_mut()).await.err().as_ref());
                return Err(err);
            }
        };

        let plan_cache_col_slot = self.eligible_plan_cache_col_slot(sctx, ctx.as_ref());
        let schema = e.schema();
        Ok(Some(RecordSet {
            fields: None,
            executor: Some(e),
            schema,
            last_errs: Vec::new(),
            txn_start_ts,
            finished: false,
            exec_ctx: ctx,
            point_get_cache: None,
            plan_cache_col_slot,
        }))
    }

    /// The statement text of the Execute plan (`executePlan.Stmt.Text()`) is the binary
    /// protocol's EXECUTE node, which has no text (Go's is empty too): the router sends no
    /// text-protocol EXECUTE to the new stack.
    // go: ExecStmt.inheritContextFromExecuteStmt L1
    fn inherit_context_from_execute_stmt(&mut self, sctx: &mut dyn SessionContext) {
        if let Some(execute_plan) = self.execute_plan.take() {
            sctx.set_query_string(execute_plan.stmt_text.clone());
            self.output_names = execute_plan.output_names.clone();
            self.is_prepared_stmt = true;
            self.plan = execute_plan.plan.clone();
            let plan = self
                .plan
                .as_ref()
                .map(|p| Arc::new(Arc::clone(p)) as Arc<dyn std::any::Any + Send + Sync>);
            Self::stmt_ctx_mut(sctx).set_plan(plan);
        }
    }

    /// `ast.SensitiveStmtNode.SecureText()` for sensitive statement variants that can reach the
    /// new stack (`Stmt::Set`, matching Go's `SetStmt.SecureText`, `pkg/parser/ast/misc.go:1142`).
    /// Other Go `SensitiveStmtNode` types (`CREATE/ALTER USER`, `SET PASSWORD`, `GRANT`,
    /// `IMPORT INTO`, `BACKUP/RESTORE`) are write/ACL/BRIE statements rejected before the new
    /// stack.
    // glue: ast.SensitiveStmtNode.SecureText dispatch for ExecStmt
    fn sensitive_secure_text(&self) -> Option<String> {
        match self.stmt_node.as_deref() {
            Some(ast::Stmt::Set(set_stmt)) => Some(set_stmt.secure_text()),
            _ => None,
        }
    }

    /// The text shown in the process list. Uses `SecureText` for sensitive statements
    /// (`Stmt::Set`, redacting `tidb_cloud_storage_uri` and returning restored SQL for `SET`,
    /// matching Go `ExecStmt.getSQLForProcessInfo`).
    // go: ExecStmt.getSQLForProcessInfo L2 (SimpleStmt holds no SensitiveStmtNode; SetStmt uses SecureText)
    fn get_sql_for_process_info(&self) -> String {
        if let Some(secure) = self.sensitive_secure_text() {
            return secure;
        }
        self.origin_text().to_owned()
    }

    /// `(handled, err)`: Go's `(handled, rs, err)` where `rs` is always nil on the read path
    /// (`handleNoDelayExecutor` returns no record set).
    // go: ExecStmt.handleNoDelay L2 (no EXPLAIN ANALYZE / pessimistic DML: D12.12, X)
    async fn handle_no_delay(
        &mut self,
        sctx: &mut dyn SessionContext,
        ctx: &mut Option<ExecCtx>,
        e: &mut dyn Executor,
        is_pessimistic: bool,
    ) -> (bool, Result<(), Error>) {
        let to_check = e;
        // ExplainExec with an analyze executor (EXPLAIN ANALYZE of DML) is D12.12.
        let is_explain_analyze = false;

        // If the executor doesn't return any result to the client, we execute it without
        // delay.
        if to_check.schema().is_empty() {
            let handled = !is_explain_analyze;
            let is_non_dml = to_check.as_simple_mut().is_some()
                || to_check.as_set_mut().is_some()
                || to_check.as_prepare_mut().is_some()
                || to_check.as_deallocate_mut().is_some()
                || to_check.as_ddl_mut().is_some()
                || to_check.is_sql_bind()
                || to_check.is_show()
                // `EXPLAIN FOR CONNECTION` of a connection without a plan has no columns.
                || to_check.is_explain();
            if is_pessimistic && !is_non_dml {
                // a.handlePessimisticDML(ctx, toCheck): the write path.
                return (
                    handled,
                    Err(blocked("X", "DML in a pessimistic transaction")),
                );
            }
            let mut r = self.handle_no_delay_executor(sctx, ctx, to_check).await;
            if handled {
                // Close any CTE storage leases (awaiting in-flight ReadOnly spills) BEFORE
                // detaching the statement trackers from the session root.
                if let Err(cte_err) = reset_cte_storage_map(sctx).await
                    && r.is_ok()
                {
                    r = Err(cte_err);
                }
                // Go adapter.go:864-866: explicitly detach from session root (`children` holds
                // strong `Arc<Tracker>` references, so dropping `StatementContext` does not detach).
                sctx.get_session_vars().stmt_ctx().detach_mem_disk_tracker();
            }
            return (handled, r);
        }
        if to_check
            .as_projection()
            .is_some_and(|proj| proj.calculate_no_delay)
        {
            // Currently this is only for the "DO" statement. Take "DO 1, @a=2;" as an example:
            // the Projection has two expressions and two columns in the schema, but we should
            // not return the result of the two expressions.
            let mut r = self.handle_no_delay_executor(sctx, ctx, to_check).await;
            if let Err(cte_err) = reset_cte_storage_map(sctx).await
                && r.is_ok()
            {
                r = Err(cte_err);
            }
            sctx.get_session_vars().stmt_ctx().detach_mem_disk_tracker();
            return (true, r);
        }

        (false, Ok(()))
    }

    // go: ExecStmt.handleNoDelayExecutor L2 (no write executors: the write path)
    async fn handle_no_delay_executor(
        &mut self,
        sctx: &mut dyn SessionContext,
        ctx: &mut Option<ExecCtx>,
        e: &mut dyn Executor,
    ) -> Result<(), Error> {
        let mut trace_guard =
            crate::trace::SctxTraceSpanGuard::enter(sctx, "executor.handleNoDelayExecutor");
        if let (Some(c), Some(span)) = (ctx.as_mut(), trace_guard.span_cloned()) {
            c.trace_span = Some(span);
        }
        let sctx = trace_guard.sctx();
        // The "tidb_snapshot" / low-resolution TSO check is for the write executors (Delete,
        // Insert, Update, Replace, LoadData, DDL, ImportInto): none exists on the read path.
        let mut chk = exec::try_new_cache_chunk(e);
        let err = if let Some(simple) = e.as_simple_mut() {
            let start = Instant::now();
            let r = simple
                .next_with_sctx(sctx, ctx.as_ref().expect("exec_ctx present"), &mut chk)
                .await;
            self.phase_next_durations[0] += start.elapsed();
            r
        } else if let Some(set_exec) = e.as_set_mut() {
            let start = Instant::now();
            let r = set_exec.next_with_sctx(sctx, &mut chk).await;
            self.phase_next_durations[0] += start.elapsed();
            r
        } else if let Some(prep_exec) = e.as_prepare_mut() {
            // PrepareExec runs inner preprocess/planning, which writes non-atomic fields on
            // `StatementContext` via `stmt_ctx_mut()`. Release both the outer `ExecCtx` clone
            // and `PrepareExec`'s `ExecutorStats` clone of `Arc<StatementContext>` first so
            // `stmt_ctx` has unique ownership.
            ctx.take();
            prep_exec.base_mut().stats.release_stmt_ctx();
            let start = Instant::now();
            let r = prep_exec.next(sctx).await;
            self.phase_next_durations[0] += start.elapsed();
            r
        } else if let Some(dealloc_exec) = e.as_deallocate_mut() {
            let start = Instant::now();
            let r = dealloc_exec.next_with_sctx(sctx, &mut chk);
            self.phase_next_durations[0] += start.elapsed();
            r
        } else if let Some(ddl_exec) = e.as_ddl_mut() {
            let start = Instant::now();
            let r = ddl_exec
                .next_with_sctx(sctx, ctx.as_ref().expect("exec_ctx present"), &mut chk)
                .await;
            self.phase_next_durations[0] += start.elapsed();
            r
        } else if let Some(bind_exec) = e.as_sql_bind_mut() {
            let start = Instant::now();
            let r = bind_exec.next_with_sctx(sctx, &mut chk).await;
            self.phase_next_durations[0] += start.elapsed();
            r
        } else {
            self.next(ctx.as_ref().expect("exec_ctx present"), e, &mut chk)
                .await
        };
        // defer: exec.Close(e), a.logAudit() (audit plugins are not ported).
        tidb_base::terror::log(exec::close(e).await.err().as_ref());
        drop(trace_guard);
        err?;
        // a.handleStmtForeignKeyTrigger(ctx, e): foreign keys are the write path.
        Ok(())
    }

    // go: ExecStmt.buildExecutor L2 (no Analyze plan: delegated; an Execute plan was replaced before, see the body)
    async fn build_executor(
        &mut self,
        sctx: &mut dyn SessionContext,
    ) -> Result<Box<dyn Executor>, Error> {
        let start = Instant::now();
        let r = async {
            // `Exec` replaced an Execute plan with the plan inside it
            // (`inheritContextFromExecuteStmt`), so the plan is never `*plannercore.Execute`
            // here and the priority is always lowered as Go does for a non-Execute plan.
            {
                let stmt_ctx = Self::stmt_ctx_mut(sctx);
                if stmt_ctx.priority == NoPriority && self.lower_priority {
                    stmt_ctx.priority = LowPriority;
                }
            }
            let mut b = new_executor_builder(sctx, self.info_schema.clone(), Arc::clone(&self.ti));
            let e = b.build(sctx, self.plan.as_ref()).await;
            if let Some(err) = b.err {
                return Err(err);
            }
            // `ExecuteExec` is built only for an Execute plan, which `Exec` has already
            // replaced (above): `executorExec.Build` is never reached from here.
            let stmt_ctx = sctx.get_session_vars().stmt_ctx();
            self.is_select_for_update = b.has_lock
                && (!stmt_ctx.in_delete_stmt
                    && !stmt_ctx.in_update_stmt
                    && !stmt_ctx.in_insert_stmt);
            e.ok_or_else(|| Error::plain("no executor was built"))
        }
        .await;
        self.phase_build_durations[0] += start.elapsed();
        r
    }

    // go: ExecStmt.openExecutor L2 (panics are caught at the task boundary, M-PANIC)
    async fn open_executor(&mut self, ctx: &ExecCtx, e: &mut dyn Executor) -> Result<(), Error> {
        let start = Instant::now();
        let err = exec::open(ctx, e).await;
        self.phase_open_durations[0] += start.elapsed();
        err
    }

    // go: ExecStmt.next L1
    async fn next(
        &mut self,
        ctx: &ExecCtx,
        e: &mut dyn Executor,
        req: &mut Chunk,
    ) -> Result<(), Error> {
        let start = Instant::now();
        let err = exec::next(ctx, e, req).await;
        self.phase_next_durations[0] += start.elapsed();
        err
    }

    // go: ExecStmt.resetPhaseDurations L1
    pub fn reset_phase_durations(&mut self) {
        self.phase_build_durations[1] += self.phase_build_durations[0];
        self.phase_build_durations[0] = Duration::ZERO;
        self.phase_open_durations[1] += self.phase_open_durations[0];
        self.phase_open_durations[0] = Duration::ZERO;
        self.phase_next_durations[1] += self.phase_next_durations[0];
        self.phase_next_durations[0] = Duration::ZERO;
        self.phase_lock_durations[1] += self.phase_lock_durations[0];
        self.phase_lock_durations[0] = Duration::ZERO;
    }

    /// `commit_details`: Go's `*util.CommitDetails`, durations of the commit phases (the write
    /// path; `None` on the read-only node). The write-response phase is the protocol layer's
    /// (`StmtExecDetails.WriteSQLRespDuration`, passed in).
    // go: ExecStmt.observePhaseDurations L2 (the GoCtx value is a parameter, M-GOCTX)
    fn observe_phase_durations(
        &self,
        internal: bool,
        commit_details: Option<&[(Duration, &'static str)]>,
        write_sql_resp: Duration,
    ) {
        for (duration, phase) in [
            (
                self.phase_build_durations[0],
                executor_metrics::PhaseBuildFinal,
            ),
            (
                self.phase_build_durations[1],
                executor_metrics::PhaseBuildLocking,
            ),
            (
                self.phase_open_durations[0],
                executor_metrics::PhaseOpenFinal,
            ),
            (
                self.phase_open_durations[1],
                executor_metrics::PhaseOpenLocking,
            ),
            (
                self.phase_next_durations[0],
                executor_metrics::PhaseNextFinal,
            ),
            (
                self.phase_next_durations[1],
                executor_metrics::PhaseNextLocking,
            ),
            (
                self.phase_lock_durations[0],
                executor_metrics::PhaseLockFinal,
            ),
            (
                self.phase_lock_durations[1],
                executor_metrics::PhaseLockLocking,
            ),
        ] {
            if duration > Duration::ZERO {
                get_phase_duration_observer(phase, internal).observe(duration.as_secs_f64());
            }
        }
        if let Some(commit) = commit_details {
            for (duration, phase) in commit {
                if *duration > Duration::ZERO {
                    get_phase_duration_observer(phase, internal).observe(duration.as_secs_f64());
                }
            }
        }
        if write_sql_resp > Duration::ZERO {
            get_phase_duration_observer(executor_metrics::PhaseWriteResponse, internal)
                .observe(write_sql_resp.as_secs_f64());
        }
    }

    /// Observes statement start for Top SQL: computes plan digest, attaches `TopSqlTaskTag`
    /// and `KvExecCounter`, and registers SQL/Plan metadata (Go `observeStmtBeginForTopSQL`).
    // go: ExecStmt.observeStmtBeginForTopSQL L2 (N9 D3 sampling & lazy non-fast-plan task tag; skips stmtstats when Top SQL is OFF per D14.3 §5.3)
    fn observe_stmt_begin_for_top_sql(&mut self, sctx: &mut dyn SessionContext) {
        // Clear any guards from an earlier inner-compile retry before attaching fresh ones.
        self.topsql_digest_guard = None;
        self.topsql_proc_guard = None;
        self.topsql_sampled = false;
        self.topsql_sample_weight = 0.0;

        let (normalized_plan, plan_digest) = get_plan_digest(sctx);
        let (normalized_sql, sql_digest) = sctx.get_session_vars().stmt_ctx().sql_digest();
        let sql_digest_bytes = if sql_digest.string().is_empty() {
            &[][..]
        } else {
            sql_digest.bytes()
        };
        let plan_digest_bytes = if plan_digest.string().is_empty() {
            &[][..]
        } else {
            plan_digest.bytes()
        };

        if !tidb_sessionctx::topsql_state::top_sql_enabled() {
            // To reduce the performance impact on fast plan (zero extra heap allocations on
            // prepared point select when Top SQL is OFF).
            if self.ps_stmt.is_some() || self.plan.as_ref().is_some_and(is_fast_plan) {
                return;
            }
            // Non-fast plan while Top SQL is OFF: lazily attach a task tag so that if Top SQL
            // is enabled mid-query, the running statement is attributed immediately.
            if tidb_runtime::topsql_cpu::current_task_tag().is_none() {
                let vars = sctx.get_session_vars();
                let sql_id = vars.sql_cpu_usages.alloc_new_sql_id();
                let sink = Arc::new(tidb_observe::topsql::WeakSqlCpuSink::new(
                    &vars.sql_cpu_usages,
                ));
                let (sampled, weight, account_stmt_cpu) =
                    tidb_observe::topsql::sample_top_sql_decision();
                self.topsql_proc_guard =
                    Some(tidb_observe::topsql::attach_and_register_process_info(
                        vars.connection_id,
                        sql_id,
                        Some(sink),
                        sampled,
                        weight,
                        account_stmt_cpu,
                    ));
            }
            self.topsql_digest_guard = Some(tidb_observe::topsql::attach_sql_and_plan_info(
                Some(sql_digest),
                Some(&plan_digest),
            ));
            return;
        }

        // Top SQL is ON: reuse the `ClientConn::dispatch` tag if present, or lazily attach one
        // (e.g. direct `Session::execute_stmt` callers outside `ClientConn::dispatch`).
        let (sampled, weight) = if let Some(tag) = tidb_runtime::topsql_cpu::current_task_tag() {
            (tag.sampled_for_topsql(), tag.sample_weight())
        } else {
            let (sampled, weight, account_stmt_cpu) =
                tidb_observe::topsql::sample_top_sql_decision();
            let vars = sctx.get_session_vars();
            let sql_id = vars.sql_cpu_usages.alloc_new_sql_id();
            let sink = Arc::new(tidb_observe::topsql::WeakSqlCpuSink::new(
                &vars.sql_cpu_usages,
            ));
            self.topsql_proc_guard = Some(tidb_observe::topsql::attach_and_register_process_info(
                vars.connection_id,
                sql_id,
                Some(sink),
                sampled,
                weight,
                account_stmt_cpu,
            ));
            (sampled, weight)
        };
        self.topsql_sampled = sampled;
        self.topsql_sample_weight = weight;

        let stats = sctx.get_stmt_stats();
        let vars = sctx.get_session_vars();
        let sc = vars.stmt_ctx();
        if sampled && let Some(stats) = stats {
            let in_bytes = vars.in_packet_bytes.load(Ordering::Relaxed);
            stats.on_execution_begin_weighted(
                sql_digest_bytes,
                plan_digest_bytes,
                in_bytes,
                weight,
            );
            let counter =
                stats.create_kv_exec_counter_weighted(sql_digest_bytes, plan_digest_bytes, weight);
            sc.set_kv_exec_counter(Some(counter.rpc_interceptor()));
        }

        // SQL & Plan metadata are ALWAYS registered when Top SQL is ON (never sampled, spec §4.2 #4),
        // because TiKV ResourceGroupTag is unsampled and Dashboard needs metadata to decode TiKV records.
        if !sc.is_sql_registered.load(Ordering::SeqCst) {
            tidb_observe::topsql::register_sql(
                normalized_sql,
                Some(sql_digest),
                vars.in_restricted_sql,
            );
        }
        sc.is_sql_and_plan_registered.store(true, Ordering::SeqCst);
        if normalized_plan.is_empty() {
            return;
        }
        tidb_observe::topsql::register_plan(&normalized_plan, Some(&plan_digest));
        self.topsql_digest_guard = Some(tidb_observe::topsql::attach_sql_and_plan_info(
            Some(sql_digest),
            Some(&plan_digest),
        ));
    }

    /// Returns raw SQL and plan digest bytes for Top SQL observation (Go `ExecStmt.getSQLPlanDigest`).
    // go: ExecStmt.getSQLPlanDigest L1
    pub(crate) fn get_sql_plan_digest(&self, sctx: &dyn SessionContext) -> (Vec<u8>, Vec<u8>) {
        let sc = sctx.get_session_vars().stmt_ctx();
        let (_, sql_digest) = sc.sql_digest();
        let sql_bytes = if sql_digest.string().is_empty() {
            Vec::new()
        } else {
            sql_digest.bytes().to_vec()
        };
        let (_, plan_digest) = sc.get_plan_digest();
        let plan_bytes = plan_digest
            .filter(|d| !d.string().is_empty())
            .map_or_else(Vec::new, |d| d.bytes().to_vec());
        (sql_bytes, plan_bytes)
    }

    /// Observes statement completion for Top SQL (Go `observeStmtFinishedForTopSQL`).
    // go: ExecStmt.observeStmtFinishedForTopSQL L2 (honors N9 D3 per-statement sampling snapshot)
    fn observe_stmt_finished_for_top_sql(&self, sctx: &dyn SessionContext) {
        if !self.topsql_sampled || !tidb_sessionctx::topsql_state::top_sql_enabled() {
            return;
        }
        let Some(stats) = sctx.get_stmt_stats() else {
            return;
        };
        let (sql_bytes, plan_bytes) = self.get_sql_plan_digest(sctx);
        let vars = sctx.get_session_vars();
        let exec_duration_ns = vars.get_total_cost_duration();
        let out_bytes = vars.out_packet_bytes.load(Ordering::Relaxed);
        stats.on_execution_finished_ns_weighted(
            &sql_bytes,
            &plan_bytes,
            exec_duration_ns,
            out_bytes,
            self.topsql_sample_weight,
        );
    }

    /// FinishExecuteStmt is used to record some information after `ExecStmt` execution
    /// finished:
    /// 1. record slow log if needed.
    /// 2. record summary statement.
    /// 3. record execute duration metric.
    /// 4. update the `PrevStmt` in session variable.
    /// 5. reset `DurationParse` in session variable.
    // go: ExecStmt.FinishExecuteStmt L2 (no Top SQL; the plan replayer capture runs before execution; no commit details: read-only)
    pub fn finish_execute_stmt(
        &mut self,
        sctx: &mut dyn SessionContext,
        txn_ts: u64,
        err: Option<&Error>,
        has_more_results: bool,
    ) {
        // a.checkPlanReplayerCapture(txnTS): run before the statement executes, in `Exec` /
        // `PointGet` (see check_plan_replayer_capture).
        // Commit / lock-keys runtime stats and the write-throughput SLI: the write path.
        if let Some(plan) = &self.plan {
            // If this statement has a Plan, the StmtCtx.plan should have been set when it
            // comes here, but we set it again in case we missed some code paths.
            let plan: Arc<dyn std::any::Any + Send + Sync> = Arc::new(Arc::clone(plan));
            Self::stmt_ctx_mut(sctx).set_plan(Some(plan));
        }
        // `LogSlowQuery` and `SummaryStmt` must be called before recording `PrevStmt`.
        // glue: a statement that stops at a boundary stub (`blocked`) is not finished on the
        // new stack: in fallback mode the prototype runs it again, so recording it here would
        // count a failure that never happened (or write its slow log twice), and keying the
        // next COMMIT to it (the PrevStmtDigest written by `summary_stmt`) would be wrong.
        let stopped_at_boundary = err.is_some_and(|e| tidb_base::blocked::blocked_by(e).is_some());
        if !stopped_at_boundary {
            // Zero-syscall tail-credit & seal before slow log / statement summary read
            // `sql_cpu_usages.get_cpu_usages()` (N9 D3 / D14.3 §3.2).
            tidb_runtime::topsql_cpu::credit_current_stmt_tail_and_seal();
            self.observe_stmt_finished_for_top_sql(sctx);
            let succ = err.is_none();
            self.log_slow_query(sctx, txn_ts, succ, has_more_results);
            self.summary_stmt(sctx, succ);
        }
        // Release statement-scoped Top SQL guards now that tail crediting & reporting are done.
        self.topsql_digest_guard = None;
        self.topsql_proc_guard = None;
        // TiFlash query counters: TiFlash is DEF.MPP.
        // glue: a statement stopped at a boundary does not become the previous statement
        // either, so `PrevStmt` stays paired with the `PrevStmtDigest` `summary_stmt` keeps.
        if !stopped_at_boundary {
            self.update_prev_stmt(sctx);
        }
        self.record_last_query_info(sctx, err);
        // a.recordAffectedRows2Metrics(): DML affected rows (write path).
        let internal = sctx.get_session_vars().in_restricted_sql;
        self.observe_phase_durations(internal, None, Duration::ZERO);
        // SessionExecuteRunDuration{Internal,General}.Observe(sessVars.GetExecuteDuration()):
        // GetExecuteDuration is D05.2's, not in tidb-sessionctx yet.
        let (vars, _) = &*METRICS;
        let _: &Observer = if internal {
            &vars.session_execute_run_duration_internal
        } else {
            &vars.session_execute_run_duration_general
        };
        let sess_vars = sctx.get_session_vars_mut();
        // Reset DurationParse due to the next statement may not need to be parsed (not a text
        // protocol query).
        sess_vars.duration_parse = 0;
        let sc = sess_vars.stmt_ctx_mut();
        // Clean the stale read flag when statement execution finish
        sc.is_staleness = false;
        // Clean the MPP query info
        sc.mpp_query_id.store(0, Ordering::SeqCst);
        sc.mpp_query_ts.store(0, Ordering::SeqCst);
        sc.mpp_allocated_task_id.store(0, Ordering::SeqCst);
        sc.mpp_allocated_gather_id.store(0, Ordering::SeqCst);
        if sc.read_from_table_cache.load(Ordering::Relaxed) {
            tidb_metrics::read_from_table_cache_inc();
        }
        // Fair locking counters: the write path. a.Ctx.ReportUsageStats(): telemetry.
    }

    /// CloseRecordSet will finish the execution of current statement and do some record work
    // go: ExecStmt.CloseRecordSet L2 (no audit plugins)
    pub fn close_record_set(
        &mut self,
        sctx: &mut dyn SessionContext,
        txn_start_ts: u64,
        last_err: Option<Error>,
    ) {
        self.finish_execute_stmt(sctx, txn_start_ts, last_err.as_ref(), false);
        // a.logAudit(): audit plugins are not ported.
        // Go adapter.go:1734: explicitly detach from session root (`children` holds strong
        // `Arc<Tracker>` references, so dropping `StatementContext` does not auto-detach).
        sctx.get_session_vars().stmt_ctx().detach_mem_disk_tracker();
    }

    // go: ExecStmt.recordLastQueryInfo L1
    fn record_last_query_info(&self, sctx: &mut dyn SessionContext, err: Option<&Error>) {
        // Record diagnostic information for DML statements
        let record_last_query = match self.stmt_node.as_deref() {
            Some(ast::Stmt::Select(_) | ast::Stmt::SetOpr(_)) => true,
            Some(ast::Stmt::Show(s)) if s.tp != ast::ShowStmtType::SessionStates => true,
            // ExecuteStmt and the DML nodes: not routed directly here.
            _ => false,
        };
        if record_last_query {
            let last_ru_consumption = self
                .ru_details
                .as_deref()
                .map(tidb_execdetails::clientgo::AtomicRUDetails::snapshot)
                .or_else(|| sctx.ru_details())
                .map_or(0.0, |ru| ru.rru() + ru.wru());
            let sess_vars = sctx.get_session_vars_mut();
            // Keep the previous queryInfo for `show session_states` because the statement
            // needs to encode it.
            sess_vars.last_query_info = QueryInfo {
                txn_scope: sess_vars.check_and_get_txn_scope(),
                start_ts: sess_vars.state.txn_ctx.start_ts,
                for_update_ts: sess_vars.state.txn_ctx.get_for_update_ts(),
                ru_consumption: last_ru_consumption,
                err_msg: String::new(),
            };
            if let Some(err) = err {
                sess_vars.last_query_info.err_msg = err.to_string();
            }
        }
    }

    /// checkPlanReplayerCapture: whether the plan replayer captures this statement.
    ///
    /// Go runs it in `FinishExecuteStmt`, after the statement ran, and sends a dump task when
    /// a capture task matches. Here `Exec` and `PointGet` run it before the executor is built
    /// or the start ts is read: a statement that would be captured then stops at the
    /// boundary of the capture while the router can still fall back (nothing has run, the
    /// session state is unchanged). Without a plan replayer handle (not ported: the new stack
    /// has none) or without a task it does nothing, so the decision is the same in both
    /// places. The internal source type check (`InternalTxnStats`) is not needed: internal
    /// statements are restricted SQL, which does not reach the new stack.
    // go: ExecStmt.checkPlanReplayerCapture L2 (run before execution so that its boundary can fall back; the dump task's start ts is not known there)
    fn check_plan_replayer_capture(&self, sctx: &mut dyn SessionContext) -> Result<(), Error> {
        let se = sctx;
        if !se.get_session_vars().in_restricted_sql
            && se.get_session_vars().is_plan_replayer_capture_enabled()
        {
            let stmt_node = self.get_stmt_node().map(|n| &**n);
            if se.get_session_vars().enable_plan_replayed_continues_capture {
                if check_plan_replayer_continues_capture_valid_stmt(stmt_node) {
                    check_plan_replayer_continues_capture(se)?;
                }
            } else {
                check_plan_replayer_capture_task(se)?;
            }
        }
        Ok(())
    }

    /// GetOriginalSQL returns the original SQL text (`getLazyStmtText().String()`).
    // go: ExecStmt.GetOriginalSQL L1
    pub fn get_original_sql(&self, sctx: &dyn SessionContext) -> Result<String, Error> {
        let mut stmt = self.get_lazy_stmt_text(sctx)?;
        let s = tidb_sessionctx::variable::lazy_text::LazyStmtText::string(Some(&mut stmt));
        Ok(String::from_utf8_lossy(&s).into_owned())
    }

    /// GetTextToLog return the query text to log.
    // go: ExecStmt.GetTextToLog L1
    pub fn get_text_to_log(&self, sctx: &dyn SessionContext, keep_hint: bool) -> String {
        let sess_vars = sctx.get_session_vars();
        let rmode = sess_vars.enable_redact_log.as_str();
        if rmode == tidb_base::errors::RedactLogEnable {
            if keep_hint {
                tidb_parser::normalize_keep_hint(&sess_vars.stmt_ctx().original_sql)
            } else {
                sess_vars.stmt_ctx().sql_digest().0.to_owned()
            }
        } else if let Some(secure) = self.sensitive_secure_text() {
            secure
        } else {
            let mut sql = sess_vars.stmt_ctx().original_sql.clone();
            sql.push_str(&String::from_utf8_lossy(
                &sess_vars.state.plan_cache_params.lock().string(),
            ));
            tidb_base::redact::string(rmode, &sql)
        }
    }

    /// getLazyText is equivalent to `a.GetTextToLog(false)`. Note that the s.Params is a
    /// shallow copy of `sessVars.PlanCacheParams`, so you can only use the lazy text within the
    /// current stmt context.
    // go: ExecStmt.getLazyStmtText L1
    fn get_lazy_stmt_text(
        &self,
        sctx: &dyn SessionContext,
    ) -> Result<tidb_sessionctx::variable::lazy_text::LazyStmtText, Error> {
        let sess_vars = sctx.get_session_vars();
        let rmode = sess_vars.enable_redact_log.clone();
        let mut s = tidb_sessionctx::variable::lazy_text::LazyStmtText::default();
        if rmode == tidb_base::errors::RedactLogEnable {
            let (sql, _) = sess_vars.stmt_ctx().sql_digest();
            s.set_text(sql.as_bytes());
        } else if let Some(secure) = self.sensitive_secure_text() {
            s.set_text(secure.as_bytes());
        } else {
            s.redact = rmode;
            s.sql = sess_vars.stmt_ctx().original_sql.as_bytes().to_vec();
            s.params = sess_vars.state.plan_cache_params.lock().clone();
        }
        Ok(s)
    }

    /// `stmtctx.GetStmtLabel(ctx, a.StmtNode)`; a statement without a node (only test
    /// doubles) has Go's label of a nil node, "other".
    // glue: the GetStmtLabel call of Exec / PointGet / SummaryStmt
    fn stmt_label(&self) -> Result<String, Error> {
        match &self.stmt_node {
            Some(node) => tidb_sessionctx::stmtctx::get_stmt_label(node),
            None => Ok("other".to_owned()),
        }
    }

    /// LogSlowQuery is used to print the slow query in the log files.
    // go: ExecStmt.LogSlowQuery L2 (no runtime/trace; the process-time histogram is the prototype's)
    pub fn log_slow_query(
        &self,
        sctx: &mut dyn SessionContext,
        txn_ts: u64,
        succ: bool,
        has_more_results: bool,
    ) {
        let cfg = tidb_base::config::get_global_config();
        let mut slow_items: Option<SlowQueryLogItems> = None;

        let retry_count = u64::from(self.retry_count);
        let sess_vars = sctx.get_session_vars_mut();
        let write_slow_log = sess_vars.stmt_ctx().stmt_hints.write_slow_log;
        let mut match_rules = write_slow_log;
        // The statement context is shared while a record set is open (a cursor fetch): the
        // two fields are then given to the items directly (below).
        let stmt_ctx_written = match sess_vars.try_stmt_ctx_mut() {
            Some(stmt_ctx) => {
                stmt_ctx.exec_success = succ;
                stmt_ctx.exec_retry_count = retry_count;
                true
            }
            None => false,
        };
        if !write_slow_log {
            // If the level is Debug, or trace is enabled, print slow logs anyway.
            let force = slow_log_forced();
            if !cfg.instance.enable_slow_log.load() && !force {
                return;
            }
            let global_rules = Arc::clone(&GlobalSlowLogRules.read());
            let ctx = slow_log_ctx(self, sctx);
            slow_items = prepare_slow_log_items_for_rules(&ctx, &global_rules, sctx);
            if !stmt_ctx_written && let Some(items) = &mut slow_items {
                // The values the Succ / Exec_retry_count setters read from the statement
                // context Go has just written.
                items.succ = succ;
                items.exec_retry_count = retry_count;
            }
            let sess_vars = sctx.get_session_vars();
            // EffectiveFields is not empty (unique fields for this session including global rules),
            // so we use these rules to decide whether to write the slow log.
            if !sess_vars.state.slow_log_rules.effective_fields.is_empty() {
                match_rules = should_write_slow_log(&global_rules, sess_vars, slow_items.as_ref());
            } else {
                let threshold =
                    Duration::from_millis(cfg.instance.slow_threshold).as_nanos() as i64;
                match_rules = sess_vars.get_total_cost_duration() >= threshold;
            }
            if !match_rules && !force {
                return;
            }
        }

        if !GlobalSlowLogRateLimiter.allow() {
            SAMPLE_LOGGER_FACTORY.get().emit(
                LogLevel::Info,
                file!(),
                line!(),
                "slow log skipped due to rate limiting",
                &[LogField::new(
                    "tidb_slow_log_max_per_sec",
                    tidb_base::gostd::conv::f64_to_i64(GlobalSlowLogRateLimiter.limit()),
                )],
            );
            return;
        }

        let mut slow_items = slow_items.unwrap_or_default();
        set_slow_log_items(self, sctx, txn_ts, has_more_results, &mut slow_items);
        slow_items.succ = succ;
        slow_items.exec_retry_count = retry_count;
        let slow_log = sctx.get_session_vars_mut().slow_log_format(&slow_items);
        if let Some(logger) = tidb_log::slow_query_logger() {
            logger.warn(&slow_log);
        }

        if !match_rules {
            return;
        }
        // The metrics (`adapter.go:1826-1839`):
        // - TotalQueryProcHistogram{General,Internal}: the statement's total time.
        // - CopMVCCRatioHistogramGeneral: observed for non-restricted slow queries when
        //   ScanDetail.ProcessedKeys > 0 (`adapter.go:1836-1838`).
        // - TotalCopProcHistogram / TotalCopWaitHistogram: the execution details' process and
        //   wait times (`SetSlowLogItems` always sets them).
        let in_restricted_sql = sctx.get_session_vars().in_restricted_sql;
        let time_detail = slow_items
            .exec_detail
            .as_ref()
            .map(|d| d.details_need_p90.time_detail)
            .unwrap_or_default();
        tidb_metrics::slow_query_process(
            tidb_base::gostd::time::duration_seconds(slow_items.time_total),
            in_restricted_sql,
        );
        tidb_metrics::slow_query_cop_wait(
            tidb_base::gostd::time::duration_seconds(time_detail.process_time),
            tidb_base::gostd::time::duration_seconds(time_detail.wait_time),
            in_restricted_sql,
        );
        if !in_restricted_sql
            && let Some(scan_detail) = slow_items
                .exec_detail
                .as_ref()
                .and_then(|d| d.scan_detail.as_ref())
            && scan_detail.processed_keys > 0
        {
            tidb_metrics::slow_query_cop_mvcc_ratio_observe(
                scan_detail.total_keys as f64 / scan_detail.processed_keys as f64,
            );
        }
        if let Some(dom) = sctx.domain_accessor() {
            let sess_vars = sctx.get_session_vars();
            let user_string = sess_vars
                .user
                .as_ref()
                .map(|u| u.to_string())
                .unwrap_or_default();
            let table_ids_vec = sess_vars.stmt_ctx().table_ids();
            let table_ids = if table_ids_vec.is_empty() {
                String::new()
            } else {
                let mut buf = String::from("[");
                for (i, id) in table_ids_vec.iter().enumerate() {
                    if i > 0 {
                        buf.push(',');
                    }
                    use std::fmt::Write as _;
                    let _ = write!(buf, "{id}");
                }
                buf.push(']');
                buf
            };
            dom.log_slow_query(tidb_sessionctx::context::SlowQueryInfo {
                sql: slow_items.sql,
                digest: slow_items.digest,
                start: sess_vars.start_time.clone(),
                duration: slow_items.time_total,
                detail: slow_items.exec_detail.unwrap_or_default(),
                succ,
                conn_id: sess_vars.connection_id,
                sess_alias: sess_vars.session_alias.clone(),
                txn_ts,
                user: user_string,
                db: sess_vars.current_db.clone(),
                table_ids,
                index_names: slow_items.index_names,
                internal: sess_vars.in_restricted_sql,
            });
        }
    }

    /// SummaryStmt collects statements for information_schema.statements_summary
    /// (D14.2 spec §3.2). The inputs the new stack does not collect are left out of
    /// `StmtExecInfo` (spec §3.4).
    // go: ExecStmt.SummaryStmt L2 (no RU/CPU inputs, spec §3.4; dispatches through stmtsummary::v2)
    pub fn summary_stmt(&mut self, sctx: &mut dyn SessionContext, succ: bool) {
        use tidb_observe::stmtsummary::{StmtExecInfo, v2 as stmtsummaryv2};
        let sess_vars = sctx.get_session_vars();
        let user_string = sess_vars
            .user
            .as_ref()
            .map(|u| u.username.clone())
            .unwrap_or_default();
        // Internal SQLs must also be recorded to keep the consistency of `PrevStmt` and `PrevStmtDigest`.
        if !stmtsummaryv2::enabled()
            || ((sess_vars.in_restricted_sql || user_string.is_empty())
                && !stmtsummaryv2::enabled_internal())
        {
            sctx.get_session_vars_mut().set_prev_stmt_digest("");
            return;
        }
        // Ignore `PREPARE` statements, but record `EXECUTE` statements.
        if matches!(self.stmt_node.as_deref(), Some(ast::Stmt::Prepare(_))) {
            return;
        }

        // Make sure StmtType is filled even if succ is false.
        if sctx.get_session_vars().stmt_ctx().stmt_type().is_empty() {
            match self.stmt_label() {
                Ok(label) => sctx.get_session_vars().stmt_ctx().set_stmt_type(label),
                // An unported statement fails before it executes on the new stack (Exec
                // labels it first): nothing of it ran here to summarize.
                Err(_) => return,
            }
        }
        let (normalized_sql, digest) = {
            let (n, d) = sctx.get_session_vars().stmt_ctx().sql_digest();
            (n.to_owned(), d.string().to_owned())
        };
        let sess_vars = sctx.get_session_vars();
        let cost_time = sess_vars.get_total_cost_duration();
        let (charset, collation) = sess_vars.get_charset_info();
        // `if _, ok := a.StmtNode.(*ast.CommitStmt)`: the prevSQL of a COMMIT.
        let (mut prev_sql, mut prev_sql_digest) = (String::new(), String::new());
        if matches!(self.stmt_node.as_deref(), Some(ast::Stmt::Commit(_))) {
            // If prevSQLDigest is not recorded, it means this `commit` is the first SQL once stmt summary is enabled,
            // so it's OK just to ignore it.
            prev_sql_digest = sess_vars.get_prev_stmt_digest().to_owned();
            if prev_sql_digest.is_empty() {
                return;
            }
            let prev_stmt = sctx.get_session_vars_mut().prev_stmt.as_mut();
            prev_sql = String::from_utf8_lossy(
                &tidb_sessionctx::variable::lazy_text::LazyStmtText::string(prev_stmt),
            )
            .into_owned();
        }
        sctx.get_session_vars_mut().set_prev_stmt_digest(&digest);
        // Generating plan digest is slow, only generate it once if it's 'Point_Get'.
        // If it's a point get, different SQLs leads to different plans, so SQL digest
        // is enough to distinguish different plans in this case.
        let mut plan_digest = String::new();
        let is_point_get = self
            .plan
            .as_ref()
            .is_some_and(|p| p.tp() == tidb_observe::plancodec::id::TypePointGet);
        if !is_point_get {
            let (_, tmp) = get_plan_digest(sctx);
            plan_digest = tmp.string().to_owned();
        }
        // The summary entry reads the statement context while the lazy information borrows
        // the session (see SummaryLazyInfo): the entry reads it through its shared handle.
        let stmt_ctx_arc = sctx.get_session_vars().stmt_ctx_arc();
        let stmt_ctx: &StatementContext = &stmt_ctx_arc;
        let sess_vars = sctx.get_session_vars();
        let mut exec_detail = stmt_ctx.get_exec_details();
        let cop_task_info = stmt_ctx.sync_exec_details.cop_tasks_summary();
        if stmt_ctx.wait_lock_lease_time > std::time::Duration::ZERO {
            let wait_lock_lease_time = stmt_ctx.wait_lock_lease_time.as_nanos() as i64;
            exec_detail.details_need_p90.backoff_sleep.insert(
                "waitLockLeaseForCacheTable".to_owned(),
                wait_lock_lease_time,
            );
            exec_detail.backoff_time += wait_lock_lease_time;
            exec_detail.details_need_p90.time_detail.wait_time += wait_lock_lease_time;
        }
        let result_rows = match &self.plan {
            Some(p) => get_result_rows_count(stmt_ctx, p),
            None => 0,
        };
        let exec_retry_time = if self.retry_count > 0 {
            cost_time
                - sess_vars.duration_parse
                - sess_vars.duration_compile
                - self
                    .retry_start_time
                    .map_or(0, |t| t.elapsed().as_nanos() as i64)
        } else {
            0
        };
        let sl_ctx = slow_log_ctx(self, sctx);
        let stmt_exec_details = sl_ctx.stmt_exec_details.unwrap_or_default();
        let tikv_exec_details = sl_ctx.kv_exec_details.unwrap_or_default();
        let ru_details = self
            .ru_details
            .as_deref()
            .map(tidb_execdetails::clientgo::AtomicRUDetails::snapshot)
            .or_else(|| sctx.ru_details());
        let cpu_usages = sess_vars.sql_cpu_usages.get_cpu_usages();
        let schema_name = sess_vars.current_db.to_lowercase();
        let parse_latency = sess_vars.duration_parse;
        let compile_latency = sess_vars.duration_compile;
        let mem_max = sess_vars.mem_root.max_consumed();
        let disk_max = sess_vars.disk_root.max_consumed();
        let start_time = sess_vars.start_time.clone();
        let is_internal = sess_vars.in_restricted_sql;
        let plan_in_cache = sess_vars.found_in_plan_cache;
        let plan_in_binding = sess_vars.found_in_binding;
        let lazy = SummaryLazyInfo {
            stmt: self,
            sctx: std::cell::RefCell::new(sctx),
            writes: std::cell::RefCell::new(EncodedPlanWrites::default()),
        };
        let stmt_exec_info = StmtExecInfo {
            schema_name,
            charset,
            collation,
            normalized_sql,
            digest,
            prev_sql,
            prev_sql_digest,
            plan_digest,
            user: user_string,
            total_latency: cost_time,
            parse_latency,
            compile_latency,
            stmt_ctx,
            cop_tasks: cop_task_info,
            exec_detail,
            mem_max,
            disk_max,
            start_time,
            is_internal,
            succeed: succ,
            plan_in_cache,
            plan_in_binding,
            exec_retry_count: u64::from(self.retry_count),
            exec_retry_time,
            stmt_exec_details,
            result_rows,
            tikv_exec_details,
            cpu_usages,
            prepared: self.is_prepared_stmt,
            resource_group_name: stmt_ctx.resource_group_name.clone(),
            ru_details,
            plan_cache_unqualified: stmt_ctx.plan_cache_tracker.plan_cache_unqualified(),
            lazy_info: &lazy,
        };
        stmtsummaryv2::add(&stmt_exec_info);
        let SummaryLazyInfo { sctx, writes, .. } = lazy;
        drop(stmt_ctx_arc);
        // The encoded plan is written back to the statement context only here, after the
        // summary has been added: the slow log writer must not rely on the encoded-plan
        // cache being filled by the summary before it runs.
        writes
            .into_inner()
            .apply(sctx.into_inner().get_session_vars_mut().stmt_ctx_mut());
    }

    /// updatePrevStmt is equivalent to `sessVars.PrevStmt = FormatSQL(a.GetTextToLog(false))`
    // go: ExecStmt.updatePrevStmt L1
    fn update_prev_stmt(&self, sctx: &mut dyn SessionContext) {
        use tidb_sessionctx::variable::lazy_text::LazyStmtText;
        let sess_vars = sctx.get_session_vars_mut();
        let rmode = sess_vars.enable_redact_log.clone();
        let stmt_ctx = sess_vars.stmt_ctx_arc();
        let prev_stmt = sess_vars.prev_stmt.get_or_insert_with(|| {
            let mut s = LazyStmtText::default();
            s.format = Some(Box::new(|text: Vec<u8>| {
                format_sql(&String::from_utf8_lossy(&text)).into_bytes()
            }));
            s
        });
        if rmode == tidb_base::errors::RedactLogEnable {
            let (sql, _) = stmt_ctx.sql_digest();
            prev_stmt.set_text(sql.as_bytes());
        } else if let Some(secure) = self.sensitive_secure_text() {
            prev_stmt.set_text(secure.as_bytes());
        } else {
            prev_stmt.update(
                &rmode,
                stmt_ctx.original_sql.as_bytes(),
                Some(&sess_vars.state.plan_cache_params.lock()),
            );
        }
    }
}

/// getFlatPlan: the flattened plan of the statement context's plan, flattened once and kept
/// in the statement context. The plan is the physical plan (`Arc<Plan>`) or, on the point
/// get short path of a prepared statement, the `Execute` plan (`Compile` stores it there).
// go: getFlatPlan L2 (the any-typed plan is a physical plan or an Execute plan, see flatten_execute_plan)
fn get_flat_plan(stmt_ctx: &mut StatementContext) -> Option<Arc<FlatPhysicalPlan>> {
    let (flat, is_new) = flat_plan_of(stmt_ctx);
    if is_new && let Some(flat) = &flat {
        stmt_ctx.set_flat_plan(Some(
            Arc::clone(flat) as Arc<dyn std::any::Any + Send + Sync>
        ));
    }
    flat
}

/// The reads of `getFlatPlan`: the kept flat plan, or a new one (`true`) the caller stores.
// go-part: getFlatPlan (without the SetFlatPlan write, for the statements summary's lazy information)
fn flat_plan_of(stmt_ctx: &StatementContext) -> (Option<Arc<FlatPhysicalPlan>>, bool) {
    let Some(pp) = stmt_ctx.get_plan() else {
        return (None, false);
    };
    if let Some(flat) = stmt_ctx.get_flat_plan()
        && let Ok(f) = flat.downcast::<FlatPhysicalPlan>()
    {
        return (Some(f), false);
    }
    let flat = match pp.downcast_ref::<Plan>() {
        Some(p) => flatten_physical_plan(Some(p), false),
        None => pp
            .downcast_ref::<Execute>()
            .map(|execute| flatten_execute_plan(execute.plan.as_ref(), false)),
    };
    match flat {
        Some(flat) => (Some(Arc::new(flat)), true),
        None => (None, false),
    }
}

/// getBinaryPlan: the binary plan the statement context keeps, or a new one from the flat
/// plan (kept in the statement context). An error is a boundary stub of the binary plan (see
/// [`binary_plan_str_from_flat_plan`]); nothing is written then.
///
/// The callers are the statements summary (through [`binary_plan_of`]) and the slow log
/// (`SetSlowLogItems`, with `tidb_generate_binary_plan` on).
// go: getBinaryPlan L1 [M-CTX]
pub fn get_binary_plan(sctx: &mut dyn SessionContext) -> Result<String, Error> {
    let mut writes = EncodedPlanWrites::default();
    let res = binary_plan_of(sctx, &mut writes);
    writes.apply_if_unshared(sctx);
    res
}

/// The body of `getBinaryPlan` with its statement context writes (`SetFlatPlan`,
/// `SetBinaryPlan`) kept in `writes`: the statements summary calls it while the summary entry
/// reads the (shared) statement context. A flat plan already in `writes` (the one
/// `getEncodedPlan` made just before) is the statement context's.
// go-part: getBinaryPlan (the SetFlatPlan / SetBinaryPlan writes are deferred)
fn binary_plan_of(
    sctx: &mut dyn SessionContext,
    writes: &mut EncodedPlanWrites,
) -> Result<String, Error> {
    let stmt_ctx = sctx.get_session_vars().stmt_ctx();
    let binary_plan = stmt_ctx.get_binary_plan();
    if !binary_plan.is_empty() {
        return Ok(binary_plan.to_owned());
    }
    let flat = match &writes.flat_plan {
        Some(flat) => Some(Arc::clone(flat)),
        None => {
            let (flat, is_new) = flat_plan_of(stmt_ctx);
            if is_new {
                writes.flat_plan = flat.as_ref().map(Arc::clone);
            }
            flat
        }
    };
    let parts = sctx.get_plan_ctx();
    let ctx = parts.into_plan_ctx(sctx.get_session_vars_mut());
    let binary_plan = binary_plan_str_from_flat_plan(&ctx, flat.as_deref())?;
    writes.binary_plan = Some(binary_plan.clone());
    Ok(binary_plan)
}

/// getPlanTree will try to get the select plan tree if the plan is select or the select plan
/// of delete/update/insert statement.
///
/// The caller is the slow log (`LogSlowQuery` through `SetSlowLogItems`).
// go: getPlanTree L1 [M-CTX]
pub fn get_plan_tree(sctx: &mut dyn SessionContext) -> String {
    let cfg = tidb_base::config::get_global_config();
    if cfg.instance.record_plan_in_slow_log == 0 {
        return String::new();
    }
    let (plan_tree, _) = get_encoded_plan(sctx, false);
    if plan_tree.is_empty() {
        return plan_tree;
    }
    format!("{SlowLogPlanPrefix}{plan_tree}{SlowLogPlanSuffix}")
}

/// getEncodedPlan gets the encoded plan, and generates the hint string if indicated.
// go: getEncodedPlan L1 [M-CTX]
fn get_encoded_plan(sctx: &mut dyn SessionContext, gen_hint: bool) -> (String, String) {
    let (encoded_plan, hint_str, writes) = encoded_plan_of(sctx, gen_hint);
    writes.apply_if_unshared(sctx);
    (encoded_plan, hint_str)
}

/// The statement context writes of `getEncodedPlan` and `getBinaryPlan` (`SetFlatPlan`,
/// `SetEncodedPlan`, `SetPlanHint`, `SetBinaryPlan`), applied when the statement context is
/// no longer shared.
#[derive(Default)]
struct EncodedPlanWrites {
    flat_plan: Option<Arc<FlatPhysicalPlan>>,
    encoded_plan: Option<String>,
    plan_hint: Option<String>,
    binary_plan: Option<String>,
}

impl EncodedPlanWrites {
    // glue: the deferred writes of getEncodedPlan / getBinaryPlan / getFlatPlan
    fn apply(self, stmt_ctx: &mut StatementContext) {
        if let Some(flat) = self.flat_plan {
            stmt_ctx.set_flat_plan(Some(flat as Arc<dyn std::any::Any + Send + Sync>));
        }
        if let Some(encoded_plan) = self.encoded_plan {
            stmt_ctx.set_encoded_plan(encoded_plan);
        }
        if let Some(plan_hint) = self.plan_hint {
            stmt_ctx.set_plan_hint(plan_hint);
        }
        if let Some(binary_plan) = self.binary_plan {
            stmt_ctx.set_binary_plan(binary_plan);
        }
    }

    /// [`Self::apply`] when the statement context is not shared. It is shared while a record
    /// set is open (the slow log of a cursor fetch, `recordSet.OnFetchReturned`): the values
    /// are then not kept and are made again when asked for.
    // glue: the deferred writes of getEncodedPlan / getBinaryPlan while a record set may be open
    fn apply_if_unshared(self, sctx: &mut dyn SessionContext) {
        if let Some(stmt_ctx) = sctx.get_session_vars_mut().try_stmt_ctx_mut() {
            self.apply(stmt_ctx);
        }
    }
}

/// The body of `getEncodedPlan` with its statement context writes returned: the statements
/// summary calls it while the summary entry reads the (shared) statement context.
// go-part: getEncodedPlan (the SetFlatPlan / SetEncodedPlan / SetPlanHint writes are returned)
fn encoded_plan_of(
    sctx: &mut dyn SessionContext,
    gen_hint: bool,
) -> (String, String, EncodedPlanWrites) {
    let mut writes = EncodedPlanWrites::default();
    let stmt_ctx = sctx.get_session_vars().stmt_ctx();
    let mut encoded_plan = stmt_ctx.get_encoded_plan().to_owned();
    let (hint, hint_set) = stmt_ctx.get_plan_hint();
    let mut hint_str = hint.to_owned();
    if !encoded_plan.is_empty() && (!gen_hint || hint_set) {
        return (encoded_plan, hint_str, writes);
    }
    let (flat, is_new) = flat_plan_of(stmt_ctx);
    if is_new {
        writes.flat_plan = flat.as_ref().map(Arc::clone);
    }
    if encoded_plan.is_empty() {
        let parts = sctx.get_plan_ctx();
        let ctx = parts.into_plan_ctx(sctx.get_session_vars_mut());
        encoded_plan = encode_flat_plan(&ctx, flat.as_deref());
        writes.encoded_plan = Some(encoded_plan.clone());
    }
    if gen_hint {
        let mut hints = match flat.as_deref() {
            Some(flat) => tidb_planner::core::hint_utils::gen_hints_from_flat_plan(
                sctx.get_session_vars(),
                flat,
            ),
            None => Vec::new(),
        };
        for table_hint in &sctx
            .get_session_vars()
            .stmt_ctx()
            .stmt_hints
            .original_table_hints
        {
            // some hints like 'memory_quota' cannot be extracted from the PhysicalPlan directly,
            // so we have to iterate all hints from the customer and keep some other necessary hints.
            match table_hint.hint_name.l.as_str() {
                tidb_planner::hint::hint::HintMemoryQuota
                | tidb_planner::hint::hint::HintUseToja
                | tidb_planner::hint::hint::HintNoIndexMerge
                | tidb_planner::hint::hint::HintMaxExecutionTime
                | tidb_planner::hint::hint::HintIgnoreIndex
                | tidb_planner::hint::hint::HintReadFromStorage
                | tidb_planner::hint::hint::HintMerge
                | tidb_planner::hint::hint::HintSemiJoinRewrite
                | tidb_planner::hint::hint::HintNoDecorrelate => {
                    hints.push(table_hint.clone());
                }
                _ => {}
            }
        }
        hint_str = tidb_planner::hint::restore_optimizer_hints(&hints);
        writes.plan_hint = Some(hint_str.clone());
    }
    (encoded_plan, hint_str, writes)
}

/// GetPlanDigest will try to get the select plan tree if the plan is select or the select
/// plan of delete/update/insert statement.
///
/// Go's result is never a nil digest here (`NormalizeFlatPlan` returns `NewDigest(nil)` when
/// there is no plan), so the digest is not optional.
// go: GetPlanDigest L2 (the session is passed for the planning context of ExplainNormalizedInfo, M-CTX)
pub fn get_plan_digest(sctx: &mut dyn SessionContext) -> (String, Digest) {
    {
        let (normalized, plan_digest) = sctx.get_session_vars().stmt_ctx().get_plan_digest();
        if !normalized.is_empty()
            && let Some(plan_digest) = plan_digest
        {
            return (normalized.to_owned(), plan_digest.clone());
        }
    }
    // The statement context is shared while a record set is open (the slow log of a cursor
    // fetch): the flat plan and the digest are then not kept.
    let flat = match sctx.get_session_vars_mut().try_stmt_ctx_mut() {
        Some(stmt_ctx) => get_flat_plan(stmt_ctx),
        None => flat_plan_of(sctx.get_session_vars().stmt_ctx()).0,
    };
    let (normalized, plan_digest) = {
        let parts = sctx.get_plan_ctx();
        let ctx = parts.into_plan_ctx(sctx.get_session_vars_mut());
        normalize_flat_plan(&ctx, flat.as_deref())
    };
    if let Some(stmt_ctx) = sctx.get_session_vars_mut().try_stmt_ctx_mut() {
        stmt_ctx.set_plan_digest(normalized.clone(), Some(plan_digest.clone()));
    }
    (normalized, plan_digest)
}

/// The `StmtExecLazyInfo` of a statement (Go passes the `*ExecStmt` itself). The session is
/// borrowed mutably for the planning context of the plan encoding (M-CTX); the statement
/// context writes of the encoding are kept in `writes` and applied after the summary
/// (`summary_stmt`), when the statement context is no longer shared with the summary entry.
struct SummaryLazyInfo<'a> {
    stmt: &'a ExecStmt,
    sctx: std::cell::RefCell<&'a mut dyn SessionContext>,
    writes: std::cell::RefCell<EncodedPlanWrites>,
}

impl tidb_observe::stmtsummary::StmtExecLazyInfo for SummaryLazyInfo<'_> {
    /// GetOriginalSQL implements StmtExecLazyInfo interface.
    // glue: dispatch to ExecStmt::get_original_sql (Go's interface method is that method)
    fn get_original_sql(&self) -> Result<String, Error> {
        let sctx = self.sctx.borrow();
        self.stmt.get_original_sql(&**sctx)
    }

    /// GetEncodedPlan implements StmtExecLazyInfo interface.
    ///
    /// A panic of the encoding is recovered and logged as Go's `defer recover()` does; the
    /// third result is its message (Go's `e`).
    // go: ExecStmt.GetEncodedPlan L1 [M-CTX, M-PANIC]
    fn get_encoded_plan(&self) -> (String, String, Option<String>) {
        let mut sctx = self.sctx.borrow_mut();
        let gen_hint = !sctx.get_session_vars().in_restricted_sql;
        let res =
            tidb_base::panic_guard::catch_unwind_capture(std::panic::AssertUnwindSafe(|| {
                encoded_plan_of(&mut **sctx, gen_hint)
            }));
        match res {
            Ok((p, h, writes)) => {
                *self.writes.borrow_mut() = writes;
                (p, h, None)
            }
            Err((payload, bt)) => {
                let stack = bt.unwrap_or_default();
                tidb_base::log_warn!(
                    "fail to generate plan info",
                    "backtrace" => stack.as_str(),
                    "error" => tidb_base::panic_guard::panic_payload_log_value(payload.as_ref())
                );
                let e = tidb_base::panic_guard::panic_payload_message(payload.as_ref());
                (String::new(), String::new(), Some(e))
            }
        }
    }

    /// GetBinaryPlan implements StmtExecLazyInfo interface. An error is a boundary stub of
    /// the binary plan (the statements summary keeps it for its `BINARY_PLAN` column).
    // go: ExecStmt.GetBinaryPlan L1 [M-CTX]
    fn get_binary_plan(&self) -> Result<String, Error> {
        if GenerateBinaryPlan.load(std::sync::atomic::Ordering::SeqCst) {
            let mut sctx = self.sctx.borrow_mut();
            let mut writes = self.writes.borrow_mut();
            return binary_plan_of(&mut **sctx, &mut writes);
        }
        Ok(String::new())
    }

    /// GetPlanDigest implements StmtExecLazyInfo interface: the digest the point get skipped
    /// (Go computes it with `GetPlanDigest`, which needs the session context mutably; the
    /// statement context keeps the digest once computed).
    // go: ExecStmt.GetPlanDigest L2 (reads the digest kept in the statement context, computed by the caller)
    fn get_plan_digest(&self) -> String {
        let sctx = self.sctx.borrow();
        let (_, d) = sctx.get_session_vars().stmt_ctx().get_plan_digest();
        d.map(|d| d.string().to_owned()).unwrap_or_default()
    }
}

/// IsFastPlan exports for testing.
///
/// Go's `*plannercore.Set` (SET statements) is also a fast plan; it is not a plan of the new
/// stack (SET runs on the PoC, VS1 plan §4.1).
// go: IsFastPlan L1
pub fn is_fast_plan(p: &Plan) -> bool {
    let mut p = p;
    if p.kind() == PhysicalKind::Projection {
        p = &p.children()[0];
    }
    match p.kind() {
        PhysicalKind::PointGet => true,
        // Plan of following SQL is PhysicalTableDual:
        // select 1;
        // select @@autocommit;
        PhysicalKind::TableDual => true,
        _ => false,
    }
}

/// `isNoResultPlan`. The plans here are physical: Go's `*logicalop.LogicalProjection` case
/// never matches one.
// go: isNoResultPlan L2 (physical plans only: no logical projection case)
pub fn is_no_result_plan(p: &Plan) -> bool {
    if p.schema().is_empty() {
        return true;
    }

    // Currently this is only for the "DO" statement. Take "DO 1, @a=2;" as an example:
    // the Projection has two expressions and two columns in the schema, but we should
    // not return the result of the two expressions.
    if let Some(raw) = p
        .as_any()
        .downcast_ref::<tidb_planner::core::physical_plans::PhysicalProjection>()
        && raw.calculate_no_delay
    {
        return true;
    }
    false
}

/// chunkRowRecordSet: rows already read, returned as a record set (SELECT FOR UPDATE in a
/// pessimistic transaction). Go keeps `[]chunk.Row`; here the rows are copied into one chunk
/// (`M-ROW`).
pub struct ChunkRowRecordSet {
    rows: Chunk,
    idx: usize,
    fields: Option<Vec<ResultField>>,
    e: Box<dyn Executor>,
}

impl ChunkRowRecordSet {
    // go: chunkRowRecordSet.Fields L2 (the statement and the session are passed in)
    pub fn fields(&mut self, stmt: &ExecStmt, sctx: &dyn SessionContext) -> &[ResultField] {
        if self.fields.is_none() {
            self.fields = Some(col_names2_result_fields(
                &self.e.schema(),
                &stmt.output_names,
                &sctx.get_session_vars().current_db,
            ));
        }
        self.fields.as_deref().expect("set")
    }

    // go: chunkRowRecordSet.Next L1 [M-ROW]
    pub fn next(&mut self, chk: &mut Chunk) -> Result<(), Error> {
        chk.reset();
        let len = self.rows.num_rows();
        if !chk.is_full() && self.idx < len {
            let num_to_append = (len - self.idx).min(chk.required_rows() - chk.num_rows());
            for i in self.idx..self.idx + num_to_append {
                chk.append_row(self.rows.get_row(i));
            }
            self.idx += num_to_append;
        }
        Ok(())
    }

    // go: chunkRowRecordSet.NewChunk L1
    pub fn new_chunk(&self, alloc: Option<&dyn Allocator>) -> Chunk {
        let Some(alloc) = alloc else {
            return exec::new_first_chunk(self.e.as_ref());
        };

        alloc.alloc(
            self.e.ret_field_types(),
            self.e.init_cap().max(0) as usize,
            self.e.max_chunk_size().max(0) as usize,
        )
    }

    // go: chunkRowRecordSet.Close L2 (the statement and the session are passed in)
    pub fn close(
        &mut self,
        stmt: &mut ExecStmt,
        sctx: &mut dyn SessionContext,
    ) -> Result<(), Error> {
        let start_ts = sctx.get_session_vars().state.txn_ctx.start_ts;
        stmt.close_record_set(sctx, start_ts, None);
        Ok(())
    }
}

/// FormatSQL is used to format the original SQL, e.g. truncating long SQL, appending prepared
/// arguments. Go returns a lazy `stringutil.StringerFunc`; this is the closure.
// go: FormatSQL L1
pub fn format_sql_lazy(sql: String) -> impl Fn() -> String {
    move || format_sql(&sql)
}

/// `QueryReplacer`: replaces new line and tab for grep result including query string.
// glue: strings.NewReplacer("\r", " ", "\n", " ", "\t", " ").Replace
pub fn query_replacer_replace(s: &str) -> String {
    s.chars()
        .map(|c| {
            if matches!(c, '\r' | '\n' | '\t') {
                ' '
            } else {
                c
            }
        })
        .collect()
}

// go: formatSQL L1 [M-BYTES]
pub fn format_sql(sql: &str) -> String {
    let length = sql.len();
    let max_query_len =
        tidb_sessionctx::variable::tidb_vars::QueryLogMaxLen.load(Ordering::SeqCst) as i64;
    if max_query_len <= 0 {
        return query_replacer_replace(sql); // no limit
    }
    if length as i64 > max_query_len {
        let mut result = String::with_capacity(max_query_len as usize);
        result.push_str(&truncate_bytes(sql, max_query_len as usize));
        result.push_str(&format!("(len:{length})"));
        return query_replacer_replace(&result);
    }
    query_replacer_replace(sql)
}

// go: getPhaseDurationObserver L1
fn get_phase_duration_observer(phase: &str, internal: bool) -> Observer {
    let (vars, maps) = &*METRICS;
    if internal {
        if let Some(ob) = maps.internal.get(phase) {
            return ob.clone();
        }
        return vars.exec_unknown_internal.clone();
    }
    if let Some(ob) = maps.general.get(phase) {
        return ob.clone();
    }
    vars.exec_unknown.clone()
}

/// GetResultRowsCount gets the count of the statement result rows.
// go: GetResultRowsCount L1
pub fn get_result_rows_count(stmt_ctx: &StatementContext, p: &Plan) -> i64 {
    let Some(runtime_stats_coll) = &stmt_ctx.runtime_stats_coll else {
        return 0;
    };
    runtime_stats_coll.get_plan_act_rows(p.id() as i64)
}

/// only allow select/delete/update/insert/execute stmt captured by continues capture
///
/// DELETE / UPDATE / INSERT are `Stmt::Unported`, which stops before `ExecStmt` (the
/// boundary of `ResetContextOfStmt`), so only SELECT and EXECUTE get here.
// go: checkPlanReplayerContinuesCaptureValidStmt L1
fn check_plan_replayer_continues_capture_valid_stmt(stmt_node: Option<&ast::Stmt>) -> bool {
    matches!(
        stmt_node,
        Some(ast::Stmt::Select(_) | ast::Stmt::Execute(_))
    )
}

/// checkPlanReplayerCaptureTask: sends a dump task when a capture task matches the
/// statement's SQL and plan digests. Without a handle (not ported) or a task it returns.
/// The digests are the statement context's: `Exec` and `PointGet` compute the plan digest
/// before this check, as Go's `observeStmtBeginForTopSQL` does before `FinishExecuteStmt`.
// go: checkPlanReplayerCaptureTask L2 (the dump task is a boundary; the start ts is the dump task's)
fn check_plan_replayer_capture_task(sctx: &mut dyn SessionContext) -> Result<(), Error> {
    // dom := domain.GetDomain(sctx); if dom == nil: the session always has its domain.
    let Some(handle) = sctx.get_plan_replayer_handle() else {
        return Ok(());
    };
    let tasks = handle.get_tasks();
    if tasks.is_empty() {
        return Ok(());
    }
    let key = {
        let stmt_ctx = sctx.get_session_vars().stmt_ctx();
        let (_, sql_digest) = stmt_ctx.sql_digest();
        let (_, plan_digest) = stmt_ctx.get_plan_digest();
        // sqlDigest == nil: SQLDigest never returns a nil digest.
        let Some(plan_digest) = plan_digest else {
            return Ok(());
        };
        PlanReplayerTaskKey {
            sql_digest: sql_digest.string().to_owned(),
            plan_digest: plan_digest.string().to_owned(),
        }
    };
    for task in &tasks {
        if task.sql_digest == key.sql_digest
            && (task.plan_digest == "*" || task.plan_digest == key.plan_digest)
        {
            return send_plan_replayer_dump_task(&key);
        }
    }
    Ok(())
}

/// checkPlanReplayerContinuesCapture: sends a dump task for every statement not captured
/// yet in this session. Without a handle (not ported) it returns.
///
/// Go calls `planDigest.String()` without a nil check (a nil digest would panic); `Exec` and
/// `PointGet` compute the plan digest before this check, so it is always set here.
// go: checkPlanReplayerContinuesCapture L2 (the dump task is a boundary; the start ts is the dump task's)
fn check_plan_replayer_continues_capture(sctx: &mut dyn SessionContext) -> Result<(), Error> {
    if sctx.get_plan_replayer_handle().is_none() {
        return Ok(());
    }
    let key = {
        let stmt_ctx = sctx.get_session_vars().stmt_ctx();
        let (_, sql_digest) = stmt_ctx.sql_digest();
        let (_, plan_digest) = stmt_ctx.get_plan_digest();
        PlanReplayerTaskKey {
            sql_digest: sql_digest.string().to_owned(),
            plan_digest: plan_digest
                .expect("the plan digest is computed before the plan replayer capture")
                .string()
                .to_owned(),
        }
    };
    let existed = sctx
        .get_session_vars_mut()
        .check_plan_replayer_finished_task_key(&key);
    if existed {
        return Ok(());
    }
    send_plan_replayer_dump_task(&key)?;
    sctx.get_session_vars_mut()
        .add_plan_replayer_finished_task_key(key);
    Ok(())
}

/// sendPlanReplayerDumpTask: the dump task (the session bindings, the encoded plan, the
/// handle's dump worker) is not ported. A statement with a matching task stops here, before
/// it executes.
// go: sendPlanReplayerDumpTask L2 (the dump task is not ported: a boundary)
fn send_plan_replayer_dump_task(key: &PlanReplayerTaskKey) -> Result<(), Error> {
    let _ = key;
    // glue: blocked-by:X (the plan replayer dump task: the handle's dump worker is not ported)
    // log-skip: sendPlanReplayerDumpTask:2373 plan replayer dump task is blocked-by:X
    Err(blocked("X", "the plan replayer dump task"))
}

#[cfg(test)]
pub(crate) mod tests;
