//! go-file: pkg/session/session.go
//!
//! The session (Go `session`): statement execution of tidb-rs (VS1-14 part 1; spec
//! `specs/D05.3-session/spec.md`). It takes statements as AST (ADR 0010 §4.2: parsing is
//! the protocol adapter's), runs them with the executor framework (D12.0) and the
//! transaction context providers (D05.4), and answers questions about its state.
//!
//! Layout (N2, spec §2.1): [`Session`] = [`SessionCore`] (what `ExecStmt` and the compiler
//! see: [`SessCtx`], the part the providers see, plus the transaction manager) + the
//! statement whose rows are being read ([`crate::exec_result`]).
//!
//! Prepared statements (part 2, VS1-14b, spec §6): `PrepareStmt` runs Go's transaction
//! steps and stops at the prepare executor; `ExecutePreparedStmt` stops after the lookup:
//! both need the plan-cache statement of prepared-statement planning (VS1-15).

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Instant, SystemTime};

use futures::FutureExt;
use futures::future::BoxFuture;
use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_base::dbterror::plannererrors::{ErrInternal, ErrStmtNotFound};
use tidb_executor::adapter::ExecStmt;
use tidb_executor::compiler::Compiler;
use tidb_executor::glue::{Plan, SessionContext};
use tidb_executor::prepared::new_prepare_exec_bytes;
use tidb_executor::select::reset_context_of_stmt;
use tidb_expression::param::BinaryParam;
use tidb_expression::util::exec_binary_param;
use tidb_kv::kv::{Client, Storage};
use tidb_memory::sqlkiller::SqlKiller;
use tidb_parser::ast;
use tidb_planner::core::plan_cache_utils::{
    PlanCacheStmt, PlanCacheStmtRef, get_prepared_stmt, session_plan_cache_key,
};
use tidb_runtime::cancel::KillCancel;
use tidb_sessionctx::exprstatic::evalctx::{with_param_list, with_warn_handler};
use tidb_sessionctx::exprstatic::exprctx::with_eval_ctx;
use tidb_sessionctx::session_mgr::{
    AtomicUnixTime, OOMAlarmVariablesInfo, PlanExplainRows, ProcessInfo, ProcessInfoSlot,
    SessionManager, TxnInfoProvider, TxnInfoSnapshot, assign_str,
};
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_sessionctx::variable::session_methods::prepare_dedup_cache_key;
use tidb_sessionctx::variable::session_state::TxnInfoSchema;
use tidb_sessiontxn::sctx::{
    ExternalReadTs, InfoSchemaRef, LazyTxn as SctxLazyTxn, Oracle, PlanInfo, ReadTsSource,
    SessionCtx, StaleReadCtx, TxnTsFuture,
};
use tidb_sessiontxn::{EnterNewTxnRequest, EnterNewTxnType};
use tidb_types::datum::Datum;

use crate::exec_result::{ExecStmtResult, RunningStmt};
use crate::external_read_ts::{
    ExternalReadClassification, ExternalReadConfig, ExternalReadReport, ExternalReadState,
    schema_missing_object_error_code,
};
use crate::glue::PhysicalPlanInfo;
#[cfg(test)]
use crate::glue::unwired::UnwiredStore;
use crate::start_ts_guards::StartTsGuards;
use crate::tidb::finish_stmt;
use crate::txn::{LazyTxn, TxnFuture};
use crate::txnmanager::{Optimistic, Pessimistic, TxnManager, new_txn_manager};

/// The SQL dialect of a connection (ADR 0010 §4.4): which syntax front end parses its
/// statements, part of the plan cache key. Set when the connection is opened, fixed for the
/// session's life; not a system variable.
// glue: ADR 0010 §4.4
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Dialect {
    /// MySQL syntax (`tidb-parser`), the only front end.
    #[default]
    MySQL,
}

/// What `PrepareStmt` returns (Go: `stmtID, paramCount, fields`).
#[derive(Clone, Debug, PartialEq)]
pub struct PreparedStmtInfo {
    /// The session's id of the statement (Go `SessionVars.GetNextPreparedStmtID`), not the
    /// protocol's: the adapter maps between them (ADR 0010 §4.1).
    pub stmt_id: u32,
    /// Number of `?` placeholders.
    pub param_count: usize,
    /// The result columns (`PrepareExec.Fields`).
    pub fields: Vec<tidb_executor::glue::ResultField>,
}

/// `sessionctx.QueryString`: the key of the current statement's text in the session values.
#[allow(non_upper_case_globals)] // M-GONAME
pub const QueryString: &str = "query_string";
/// `sessionctx.LastExecuteDDL`: whether the last statement was a DDL.
#[allow(non_upper_case_globals)] // M-GONAME
pub const LastExecuteDDL: &str = "last_execute_ddl";

/// What `SetProcessInfo` was last called with (`util.ProcessInfo` is not ported, spec §1.2).
#[derive(Clone, Debug, PartialEq)]
pub struct ProcessArgs {
    pub sql: String,
    pub time: SystemTime,
    pub command: u8,
    pub max_execution_time: u64,
}

/// Builds the `LogHook` invoked when a session exceeds its memory quota.
// glue: cached mem_exceed_log_hook builder for SessCtx (#685 / I1)
fn build_mem_exceed_log_hook(sm: Option<Arc<dyn SessionManager>>) -> tidb_memory::action::LogHook {
    Arc::new(move |conn_id| {
        crate::expensive_query::log_on_query_exceed_mem_quota_with_sm(sm.as_deref(), conn_id);
    })
}

/// The part of the session the transaction context providers see (sessiontxn's
/// `sessionctx.Context`): variables, the transaction, the store.
pub struct SessCtx {
    /// The session variables: the only source of truth for session state (VS1 plan §4.1).
    pub vars: SessionVars,
    pub(crate) txn: LazyTxn,
    /// Whether the store is a wired one (`with_store`).
    pub(crate) store_wired: bool,
    /// `SessionVars.SQLKiller`: the shared part of N2 (`SessionShared`).
    pub(crate) killer: Arc<SqlKiller>,
    /// Resettable session-level cancellation notifier paired with [`Self::killer`].
    pub(crate) kill_cancel: KillCancel,
    /// `SessionManager`: set by the server/connection layer for `KILL` and process list visibility.
    pub(crate) session_manager: Option<Arc<dyn SessionManager>>,
    /// Cached `LogHook` bound to `session_manager` so `ResetContextOfStmt` does not allocate a
    /// new closure `Arc` on every statement (#685 / I1).
    mem_exceed_log_hook: tidb_memory::action::LogHook,
    /// Per-connection `ProcessInfo` slot shared with `ServerSessionManager`.
    pub(crate) process_info: Arc<ProcessInfoSlot>,
    /// Per-session cursor tracker (`session.cursorTracker`) for detached lazy cursors.
    pub(crate) cursor_tracker: Arc<dyn tidb_sessionctx::cursor::Tracker>,
    store: Arc<dyn Storage>,
    /// Pre-built `KVStorePropProvider` for `self.store` (immutable for the session lifetime),
    /// reused across every `ExprContext` built by this session.
    kv_store_prop: tidb_sessionctx::exprctx::OptionalEvalPropProviderRef,
    /// Cached `Arc<str>` for `vars.current_db` so `SessionView` construction avoids cloning
    /// `current_db` on every statement.
    cached_current_db: parking_lot::Mutex<Arc<str>>,
    /// Most recently built `ExprContext` when `readonly_user_vars` is `None`; reused within a
    /// statement across `get_plan_ctx` / `get_expr_ctx` / `get_ranger_ctx` / `get_build_pb_ctx`
    /// whenever every snapshot field still matches live session state.
    cached_expr_ctx: parking_lot::Mutex<Option<Arc<crate::sessionexpr::ExprContext>>>,
    /// What [`SessCtx::expr_handles`] built last.
    expr_handles: parking_lot::Mutex<Option<Arc<crate::sessionexpr::SessionHandles>>>,
    /// Cached `RefreshExprCtxFn` keyed by `(info_schema_ptr, domain_info_schema_ptr, priv_mgr_ptr)`
    /// when `readonly_user_vars` is `None`, avoiding per-statement closure `Arc` allocation in
    /// `get_plan_ctx`.
    cached_refresh_expr_ctx:
        parking_lot::Mutex<Option<(usize, usize, usize, tidb_planner::planctx::RefreshExprCtxFn)>>,
    oracle: Arc<dyn Oracle>,
    /// `domain.GetDomain(s)`: the domain bound to this session (`None` in standalone unit tests).
    pub(crate) domain: Option<Arc<tidb_domain::Domain>>,
    /// Table IDs confirmed absent during an active SIEVE-miss compile retry (dropped between lookup and warm-up).
    pub(crate) nonexistent_domain_tables: std::collections::HashSet<i64>,
    /// Statement-local pinned table maps (`PreloadedInfoSchema`) active strictly during a single
    /// compile/prepare frame; cleared via [`ClearPinnedOnDrop`] on return, error, panic, or cancel
    /// (D06.3 Part 2 §2.3 non-retention invariant).
    pub(crate) stmt_pinned: Arc<parking_lot::Mutex<StmtPinnedTables>>,
    /// Reusable empty `local_temporary_tables` handle for `SessionExtendedLookup` (avoids per-stmt
    /// `Arc<RwLock<Option<SessionTables>>>` allocation on the read-only hot path).
    empty_local_temp_tables: tidb_infoschema::SharedSessionTables,
    /// Reusable stale-read pinned-table resolver closing over `stmt_pinned` (cleared by
    /// `ClearPinnedOnDrop` on scope exit; never retains any `Arc<PinnedTables>`).
    stale_pinned_lookup: tidb_planner::core::plan_cache_utils::StalePinnedLookupFn,
    /// Optional test observer invoked whenever a new `Arc<PinnedTables>` is created for a compile
    /// frame (always `None` in production).
    pub(crate) pinned_observer: Option<PinnedTablesObserver>,
    /// The isolation read engines in effect before a TiKV-only re-plan of the running
    /// statement (ruling R62, D05.3 spec §12); restored when `Compile` is done, or at the next
    /// statement if planning panicked.
    pub(crate) tiflash_replan_saved_engines:
        Option<std::collections::BTreeSet<tidb_base::kv::StoreType>>,
    /// `domain.GetDomain(s).InfoSchema()`: the domain's InfoSchema snapshot used by the session.
    domain_is: InfoSchemaRef,
    /// `mu.values`.
    values: HashMap<String, Box<dyn Any + Send>>,
    /// The transaction ended inside a provider call (`CommitBeforeEnterNewTxn`): the
    /// manager's `OnTxnEnd` is still to run (txnmanager.rs module doc).
    txn_end: bool,
    /// `GetPlanCtx().GetReadonlyUserVarMap()` (Go `PlanCtxExtended.readonlyUserVars`): the
    /// user variables the statement's preprocessor found read-only; `None` is Go's nil map.
    readonly_user_vars: Option<std::collections::HashSet<String>>,
    /// `currentPlan`.
    pub(crate) current_plan: Option<CurrentPlan>,
    /// Immutable snapshot of the most recently compiled physical plan, preserved across
    /// binary `COM_STMT_EXECUTE` where `current_plan` is cleared for `SHOW PROCESSLIST`
    /// performance (used by shadow-read plan-aware classification).
    pub(crate) last_executed_plan: Option<Plan>,
    /// `SetProcessInfo` (spec §1.2).
    pub(crate) process: Option<ProcessArgs>,
    /// `sessionVars.StartTime`.
    pub(crate) start_time: Option<Instant>,
    /// Internal request source label (`kv.InternalTxn*`) for internal SQL executed on this
    /// session (e.g. `getHintsForSQL`'s `EXPLAIN FORMAT='hint'`), mirroring Go's `kv.WithInternalSourceType`.
    pub(crate) internal_request_source: Option<&'static str>,
    /// `sessionVars.CommonGlobalLoaded`.
    common_global_loaded: bool,
    /// `sessionPlanCache`: built by the first `GetSessionPlanCache`.
    pub(crate) plan_cache: Option<SessionPlanCache>,
    /// `domain.GetDomain(s).GetInstancePlanCache()`: the instance-level plan cache shared by
    /// every session (the plan-cache exception A3); `None` without a domain.
    pub(crate) instance_plan_cache: Option<Arc<dyn tidb_sessionctx::context::InstancePlanCache>>,
    /// The `ExecPool` the connection runs on, which the statement's executors start their
    /// tasks on (N3-A1 §3.1 items 3 and 5); `None` until the server sets it.
    pub(crate) exec_pool: Option<tidb_runtime::pool::ExecPool>,
    /// `privilege.GetPrivilegeManager(s)` (D04.1); `None` when unbound.
    pub(crate) privilege_manager: Option<tidb_privilege::PrivilegeManagerRef>,
    /// Cached zero-blocking DDL owner lookup returning the owner's `server_id` (D06.5 Part 2b).
    pub(crate) ddl_owner_fn: Option<tidb_executor::table_reader::GetDDLOwnerFn>,
    /// Per-session external read-TS configuration and per-statement diagnostic state (N11 §4.4).
    pub(crate) external_read: ExternalReadState,
    /// `GoCtx.Value(execdetails.StmtExecDetailKey)` of the running statement (M-GOCTX): the
    /// server sets it when it starts a statement and updates it before closing the result
    /// set; the slow log reads it.
    pub(crate) stmt_exec_details: Option<tidb_execdetails::execdetails::StmtExecDetails>,
    /// `GoCtx.Value(util.ExecDetailsKey)` of the running statement (M-GOCTX): reset at
    /// statement entry (matching `pkg/server/conn.go:2113` / `conn_stmt.go:237`) and filled
    /// atomically by `tidb-store` across KV, PD, and backoff waits.
    pub(crate) kv_exec_details: Arc<tidb_execdetails::clientgo::AtomicExecDetails>,
    /// `GoCtx.Value(util.RUDetailsCtxKey)` of the running statement (M-GOCTX, block D15.2):
    /// reset at statement entry alongside `kv_exec_details` and filled atomically by `tidb-store`.
    pub(crate) ru_details: Arc<tidb_execdetails::clientgo::AtomicRUDetails>,
    /// Resolved `(stmt_read_ts, snapshot)` populated on demand during the compile loop when an
    /// uncorrelated subquery evaluated via `EvalSubqueryFirstRow` accesses TiKV, ensuring the
    /// subquery and outer statement share the same snapshot timestamp. Cleared after compile.
    pub(crate) subquery_read_ts: Option<SubqueryReadTsSnapshot>,
    /// The stale read processor inputs the session evaluated for the statement it compiles
    /// next (D05.4 stale read spec §2.7); `Compile`'s `Preprocess` takes them.
    pub(crate) stale_read_inputs: tidb_sessiontxn::staleread::StaleReadInputs,
    /// The plan cache's step 4 `Preprocess` of the `EXECUTE` being compiled and its stale read
    /// inputs (`PlanCacheStaleRead`, D05.4 stale read spec §2.7); `None` outside a compile.
    pub(crate) plan_cache_stale_read: Option<tidb_planner::core::plan_cache::PlanCacheStaleReadRef>,
    /// Per-compile async subquery evaluation trampoline (`#1270`). Active during the async
    /// compile/prepare loops in `Session` so uncorrelated subqueries execute natively via
    /// `.await` on both `steal` and `no-steal` topologies without blocking worker threads.
    pub(crate) subquery_eval_state: Option<Arc<parking_lot::Mutex<SubqueryEvalState>>>,
    /// Optional explicit `IP:StatusPort` override for `GetInstanceAddr` (used in tests and when
    /// running with `--schema-sync=false` without a global `InfoSyncer`).
    pub(crate) instance_addr: Option<String>,
    /// Per-session Top SQL execution statistics container (`session.stmtStats`, `D14.3`).
    pub(crate) stmt_stats: Arc<tidb_observe::topsql::stmtstats::StatementStats>,
    /// Active `TRACE` span handle (`None` outside `TRACE`, `D14.3`).
    pub(crate) active_trace_span: Option<tidb_execdetails::tracing::util::SpanHandle>,
    /// Per-command `TraceInfo` (`connection_id`, `session_alias`) snapshotted once at
    /// `ClientConn::dispatch` entry (matching Go `pkg/server/conn.go:1103-1112`, `#1454`).
    pub(crate) command_trace_info: Arc<parking_lot::Mutex<Option<tidb_kv::TraceInfo>>>,
    /// Statement-scoped SQL digest prefetch cache for `TIDB_DECODE_SQL_DIGESTS` (`#1526`).
    pub(crate) prefetched_sql_digests: Arc<tidb_sessionctx::expropt::PrefetchedSqlDigests>,
    /// Test-only override for `get_restricted_sql_executor()` (used by `#1526` timeout / KILL /
    /// error / `no-steal` tests).
    #[cfg(test)]
    pub(crate) test_restricted_sql_executor_override:
        Option<tidb_sessionctx::expropt::SQLExecutorRef>,
}

/// Cached `(stmt_read_ts, snapshot)` used by `EvalSubqueryFirstRow` during a single compile.
type SubqueryReadTsSnapshot = (u64, Result<Arc<dyn tidb_kv::kv::Snapshot>, Error>);

/// Kept outcome of one uncorrelated subquery evaluated during a statement's compile, replayed by
/// every later compile pass of the same statement so the body runs once, as in Go (#1270,
/// #1633).
struct SubqueryEvalCacheEntry {
    /// Deterministic structural fingerprint of the subquery's physical plan, checked on replay so
    /// a pass that visits other subqueries (another plan, an index shift) does not take this
    /// result.
    fingerprint: u64,
    /// The schema version the subquery was evaluated under: a pass planning against another
    /// version does not take this result (Go's single pass never mixes two versions).
    schema_version: i64,
    /// The side effect the evaluation ran (`SLEEP`, `@v := ...`), if any: a pass that cannot
    /// replay this result refuses the statement instead of running it again.
    side_effect: Option<String>,
    row: Option<Vec<tidb_types::datum::Datum>>,
    warnings: Vec<tidb_base::contextutil::SQLWarn>,
    extra_warnings: Vec<tidb_base::contextutil::SQLWarn>,
    elapsed_nanos: i64,
    user_vars_after: tidb_sessionctx::variable::uservars::UserVars,
}

/// Pending uncorrelated subquery captured by `build_eval_subquery_first_row` to be awaited
/// asynchronously by `Session`'s compile/prepare loop before retrying compilation.
struct PendingSubqueryEval {
    idx: usize,
    fingerprint: u64,
    plan: tidb_planner::PhysicalPlanRef,
    shared: SubquerySessionShared,
    set_var_overrides: Vec<(String, String)>,
}

/// Computes a deterministic FNV-1a fingerprint over a subquery physical plan subtree (`id`,
/// `tp`, `query_block_offset`, output schema column ids/types, and child subtrees) plus, for
/// every operator of the flattened plan (the readers' cop plans and CTEs included), its
/// non-redacted explain info (conditions, ranges, tables, indexes), to verify replay identity
/// across compile passes (`#1270`, `#1633`): two plans that differ only in a constant
/// (`id = 1` / `id = 2`) differ here.
// glue: replay identity fingerprint for EvalSubqueryFirstRow across compile passes (#1270, #1633)
fn subquery_plan_fingerprint(
    plan: &tidb_planner::PhysicalPlanRef,
    ctx: &tidb_planner::planctx::PlanCtx<'_>,
) -> u64 {
    fn feed_bytes(h: &mut u64, bytes: &[u8]) {
        for &b in bytes {
            *h ^= u64::from(b);
            *h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
    fn walk(h: &mut u64, p: &dyn tidb_planner::PhysicalPlan) {
        feed_bytes(h, &p.id().to_le_bytes());
        feed_bytes(h, p.tp().as_bytes());
        feed_bytes(h, &[0xff]);
        feed_bytes(h, &(p.query_block_offset() as i64).to_le_bytes());
        let cols = &p.schema().columns;
        feed_bytes(h, &(cols.len() as u64).to_le_bytes());
        for col in cols {
            feed_bytes(h, &col.unique_id.to_le_bytes());
            feed_bytes(h, &[col.ret_type.get_type()]);
            feed_bytes(h, &(col.ret_type.get_flen() as i64).to_le_bytes());
        }
        let children = p.base_physical().children();
        feed_bytes(h, &(children.len() as u64).to_le_bytes());
        for child in children {
            walk(h, child.as_ref());
        }
    }
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    walk(&mut h, plan.as_ref());
    if let Some(flat) = tidb_planner::core::flat_plan::flatten_physical_plan(Some(plan), false) {
        for tree in std::iter::once(&flat.main).chain(flat.ctes.iter()) {
            feed_bytes(&mut h, &[0xfe]);
            for op in &tree.0 {
                feed_bytes(&mut h, &op.depth.to_le_bytes());
                feed_bytes(&mut h, op.origin.tp().as_bytes());
                feed_bytes(&mut h, &[0xff]);
                let info = op.origin.explain_info(ctx);
                feed_bytes(&mut h, strip_stats_annotations(&info).as_bytes());
                feed_bytes(&mut h, &[0xff]);
            }
        }
    }
    h
}

/// `explain_info` without the stats-load annotations of the scans (`stats:pseudo`,
/// `stats:partial[...]`, `UsedStatsInfoForTable.FormatForExplain`) and the `, ` before them:
/// they follow the statistics loaded, not the plan's meaning, and a stats-load wait retry
/// changes them between passes. No other part of `explain_info` comes from estimates (the
/// estimated rows and costs are separate EXPLAIN columns; `TableDual`'s `rows:` is the plan's).
// glue: replay identity fingerprint for EvalSubqueryFirstRow across compile passes (#1633)
fn strip_stats_annotations(info: &str) -> std::borrow::Cow<'_, str> {
    if !info.contains("stats:") {
        return std::borrow::Cow::Borrowed(info);
    }
    let mut out = String::with_capacity(info.len());
    let mut rest = info;
    while let Some(pos) = rest.find("stats:") {
        let after = &rest[pos..];
        let len = if after.starts_with("stats:pseudo") {
            "stats:pseudo".len()
        } else if after.starts_with("stats:partial[") {
            // Up to the matching `]` (the list holds commas and a `(more: ...)` group).
            let mut depth = 0usize;
            let mut end = after.len();
            for (i, c) in after.char_indices() {
                match c {
                    '[' | '(' => depth += 1,
                    ']' | ')' => {
                        depth = depth.saturating_sub(1);
                        if depth == 0 && c == ']' {
                            end = i + 1;
                            break;
                        }
                    }
                    _ => {}
                }
            }
            end
        } else {
            out.push_str(&rest[..pos + "stats:".len()]);
            rest = &rest[pos + "stats:".len()..];
            continue;
        };
        let mut head = &rest[..pos];
        let mut tail = &after[len..];
        if let Some(h) = head.strip_suffix(", ") {
            head = h;
        } else if let Some(t) = tail.strip_prefix(", ") {
            tail = t;
        }
        out.push_str(head);
        rest = tail;
    }
    out.push_str(rest);
    std::borrow::Cow::Owned(out)
}

/// [`subquery_plan_fingerprint`] with redaction off, so the constants are in the explain info.
// glue: replay identity fingerprint for EvalSubqueryFirstRow across compile passes (#1633)
fn subquery_plan_fingerprint_in(
    plan: &tidb_planner::PhysicalPlanRef,
    base_plan_ctx: &tidb_planner::planctx::SessionPlanCtx,
    vars: &mut SessionVars,
) -> u64 {
    let redact = std::mem::replace(
        &mut vars.enable_redact_log,
        tidb_base::errors::RedactLogDisable.to_owned(),
    );
    let fp = {
        let ctx = base_plan_ctx.plan_ctx(vars);
        subquery_plan_fingerprint(plan, &ctx)
    };
    vars.enable_redact_log = redact;
    fp
}

/// Replays the kept result of subquery `idx` into `vars` (user variables, warnings, the
/// subquery counters), or returns `None` when the subquery must be evaluated. A kept result
/// that does not match this pass (another plan fingerprint or schema version) is dropped with
/// every result after it; if one of the dropped evaluations ran a side effect, the statement is
/// refused with 1235 instead of running it a second time (#1633).
// glue: compile-retry replay of uncorrelated subqueries (#1270, #1633)
fn replay_subquery_eval(
    st: &mut SubqueryEvalState,
    idx: usize,
    fingerprint: u64,
    schema_version: i64,
    vars: &mut SessionVars,
) -> Result<Option<Option<Vec<tidb_types::datum::Datum>>>, Error> {
    let Some(entry) = st.cache.get(idx) else {
        return Ok(None);
    };
    if entry.fingerprint != fingerprint || entry.schema_version != schema_version {
        let ran = st.cache[idx..].iter().find_map(|e| e.side_effect.clone());
        st.cache.truncate(idx);
        return match ran {
            Some(what) => Err(tidb_executor::retry_guard::side_effect_refusal(&what)),
            None => Ok(None),
        };
    }
    let row = entry.row.clone();
    vars.state.user_vars.copy_from(&entry.user_vars_after);
    let sc = vars.stmt_ctx();
    if !entry.warnings.is_empty() {
        sc.append_warnings(&entry.warnings);
    }
    if !entry.extra_warnings.is_empty() {
        sc.extra_warn_handler.append_warnings(&entry.extra_warnings);
    }
    sc.plan_cache_tracker
        .set_skip_plan_cache("query has uncorrelated sub-queries is un-cacheable");
    vars.preprocess_sub_queries += 1;
    vars.duration_preprocess_sub_query += entry.elapsed_nanos;
    Ok(Some(row))
}

/// The side effect one subquery evaluation ran: the statement's own (its AST has `SLEEP` or
/// `@v := ...` inside a subquery), or else a user variable written by the evaluation (an
/// assignment in a view's body, which the statement's AST does not show).
// glue: compile-retry replay of uncorrelated subqueries (#1633)
fn subquery_eval_side_effect(
    ast_side_effect: Option<String>,
    user_vars_before: &tidb_sessionctx::variable::uservars::UserVars,
    user_vars_after: &tidb_sessionctx::variable::uservars::UserVars,
) -> Option<String> {
    ast_side_effect.or_else(|| {
        (!user_vars_after.shares_snapshot_with(user_vars_before))
            .then(|| "a user variable assignment inside a subquery".to_owned())
    })
}

/// After the read-TS retry resolved the statement read TS for subquery `read_ts_idx`: hides
/// the transaction start TS it set from the re-plan until the re-plan reaches that subquery
/// (see [`SubqueryEvalState::masked_start_ts`]).
// glue: single-pass @@tidb_current_ts across the read-TS compile retry (#1633)
fn mask_start_ts_until_activation(
    core: &mut SessionCore,
    state: &parking_lot::Mutex<SubqueryEvalState>,
    start_ts_before: u64,
) {
    let mut st = state.lock();
    let Some(k) = st.read_ts_idx.take() else {
        return;
    };
    let ts = core.sctx.vars.state.txn_ctx.start_ts;
    if ts != start_ts_before {
        st.masked_start_ts = Some((k, ts, start_ts_before));
        core.sctx.vars.state.txn_ctx.start_ts = start_ts_before;
    }
}

/// Starts a compile pass of the statement: subquery indexes count from 0 again and, once the
/// read-TS retry resolved the start TS, it is hidden again until this pass reaches the
/// activating subquery (every pass plans what Go's single pass plans, however many retries of
/// any kind run after the activation).
// glue: single-pass @@tidb_current_ts across every compile retry (#1633)
pub(crate) fn begin_compile_pass(
    core: &mut SessionCore,
    state: &parking_lot::Mutex<SubqueryEvalState>,
) {
    let mut st = state.lock();
    st.next_idx = 0;
    if let Some((_, _, start_ts_before)) = st.masked_start_ts {
        core.sctx.vars.state.txn_ctx.start_ts = start_ts_before;
    }
}

/// Puts back a start TS still hidden when the compile loop ends (the re-plan failed or stopped
/// before the activating subquery).
// glue: single-pass @@tidb_current_ts across the read-TS compile retry (#1633)
pub(crate) fn unmask_start_ts(
    core: &mut SessionCore,
    state: &parking_lot::Mutex<SubqueryEvalState>,
) {
    if let Some((_, ts, _)) = state.lock().masked_start_ts.take() {
        core.sctx.vars.state.txn_ctx.start_ts = ts;
    }
}

/// Per-compile state backing the async `EvalSubqueryFirstRow` trampoline (`#1270`).
#[derive(Default)]
pub(crate) struct SubqueryEvalState {
    next_idx: usize,
    plan_id_before: i32,
    plan_column_id_before: i64,
    cache: Vec<SubqueryEvalCacheEntry>,
    pending: Option<PendingSubqueryEval>,
    /// The statement's first side effect inside a subquery
    /// (`tidb_executor::retry_guard::subquery_side_effect`), set by the hook builder.
    side_effect: Option<String>,
    /// The index of the subquery of the current pass that needed the statement read TS (it
    /// activates the transaction, so the compile is retried with the TS resolved).
    read_ts_idx: Option<usize>,
    /// `(k, start_ts, start_ts_before)`: the transaction start TS the read-TS retry resolved,
    /// hidden from `@@tidb_current_ts` / `TIDB_CURRENT_TSO()` (set back to `start_ts_before`)
    /// at the start of every later pass until the pass reaches subquery `k`, the one that
    /// activated the transaction (Go plans once: what is planned before it reads 0). Kept for
    /// the whole statement; the compile loop's end puts `start_ts` back.
    masked_start_ts: Option<(usize, u64, u64)>,
}

impl SubqueryEvalState {
    // glue: captures pre-compile PlanID / PlanColumnID counters so retries replay with identical IDs
    fn new_from_vars(vars: &SessionVars) -> Self {
        Self {
            next_idx: 0,
            plan_id_before: vars
                .state
                .plan_id
                .0
                .load(std::sync::atomic::Ordering::SeqCst),
            plan_column_id_before: vars
                .state
                .plan_column_id
                .0
                .load(std::sync::atomic::Ordering::SeqCst),
            cache: Vec::new(),
            pending: None,
            side_effect: None,
            read_ts_idx: None,
            masked_start_ts: None,
        }
    }
}

#[cfg(test)]
impl SubqueryEvalState {
    pub(crate) fn push_cache_entry_for_test(
        &mut self,
        fingerprint: u64,
        schema_version: i64,
        side_effect: Option<&str>,
        row: Option<Vec<tidb_types::datum::Datum>>,
    ) {
        self.cache.push(SubqueryEvalCacheEntry {
            fingerprint,
            schema_version,
            side_effect: side_effect.map(str::to_owned),
            row,
            warnings: Vec::new(),
            extra_warnings: Vec::new(),
            elapsed_nanos: 0,
            user_vars_after: tidb_sessionctx::variable::uservars::UserVars::default(),
        });
    }

    pub(crate) fn pending_fingerprint_for_test(&self) -> Option<u64> {
        self.pending.as_ref().map(|p| p.fingerprint)
    }

    pub(crate) fn set_masked_start_ts_for_test(&mut self, k: usize, ts: u64, before: u64) {
        self.masked_start_ts = Some((k, ts, before));
    }

    pub(crate) fn cache_len_for_test(&self) -> usize {
        self.cache.len()
    }

    pub(crate) fn replay_for_test(
        &mut self,
        idx: usize,
        fingerprint: u64,
        schema_version: i64,
        vars: &mut SessionVars,
    ) -> Result<Option<Option<Vec<tidb_types::datum::Datum>>>, Error> {
        replay_subquery_eval(self, idx, fingerprint, schema_version, vars)
    }
}

/// `sessionctx.SessionPlanCache` (`plannercore.NewLRUPlanCache`): the cache is the plan-cache
/// exception A3, whose spec is not confirmed, so this stand-in holds no plan (every lookup of
/// the miss path misses, D13.1 `core::plan_cache`). It keeps the keys `Delete` was called
/// with, so the deletions of `cleanRetryInfo` can be checked against Go's (spec §6).
#[derive(Debug, Default)]
pub struct SessionPlanCache {
    /// The keys passed to `Delete`, in order.
    pub deleted_keys: Vec<String>,
}

impl SessionPlanCache {
    /// `Delete(key)`: there is no plan to delete; the key is recorded.
    // glue: stub of pkg/planner/core/plan_cache_lru.go LRUPlanCache.Delete, blocked-by:EXC.A3 (the cache is the plan-cache exception A3: it holds no plans)
    pub fn delete(&mut self, key: &str) {
        self.deleted_keys.push(key.to_owned());
    }
}

/// The session as `ExecStmt`, the compiler and the transaction manager's helpers see it.
pub struct SessionCore {
    pub(crate) sctx: SessCtx,
    pub(crate) txn_manager: TxnManager,
}

/// One client session (N2 `Session`; Go `session`). Owned by the connection's task; `Send`.
pub struct Session {
    pub(crate) core: SessionCore,
    /// The statement whose rows are being read (spec §2.3).
    pub(crate) running: Option<RunningStmt>,
    /// The sequence number of the last statement that returned a result: a result only acts
    /// on its own statement (spec §2.3).
    next_seq: u64,
    /// Statements whose executors were built and opened (`ExecStmt.Exec` / `PointGet`
    /// called). A statement that is refused does not change it (VS1 plan §4.3).
    executed_stmts: u64,
    dialect: Dialect,
    /// The start timestamps the connection's reads are using (`/tidb/server/minstartts`).
    pub(crate) start_ts: StartTsGuards,
    /// Statements that took [`Session::compile_cached_point_get`].
    #[cfg(test)]
    pub(crate) short_compiles: u64,
    /// Makes every statement take [`Session::compile_stmt`].
    #[cfg(test)]
    pub(crate) general_compile_only: bool,
}

impl Drop for Session {
    // glue: ensure Top SQL StatementStats is always marked finished even if Session drops without close()
    fn drop(&mut self) {
        self.core.sctx.stmt_stats.set_finished();
    }
}

// N2 §5: the session moves with its connection task between worker threads (VS1-04).
const _: () = {
    // glue: compile-time check
    const fn send<T: Send>() {}
    send::<Session>();
    send::<SessionCore>();
    send::<ExecStmtResult>();
    send::<ast::Stmt>();
};

/// Maximum consecutive SIEVE-miss compile retries that fail to pin at least one new table
/// (D06.3 Part 2 §2.3 progress-based termination).
const MAX_NO_PROGRESS_RETRIES: usize = 2;

/// Hard per-statement anti-OOM ceiling on pinned tables during compile (D06.3 Part 2 §2.3).
const MAX_PINNED_TABLES_PER_STMT: usize = 4096;

/// Statement-local pinned table references keyed by schema version, active strictly within a
/// single compile/prepare stack frame (D06.3 Part 2 §2.3).
/// Test hook callback invoked when a compile frame allocates a new `Arc<PinnedTables>`.
pub type PinnedTablesObserver = Arc<dyn Fn(&Arc<tidb_infoschema::PinnedTables>) + Send + Sync>;

#[derive(Default)]
pub(crate) struct StmtPinnedTables {
    /// Inline fast-path slot for the primary txn/stale-read schema version (avoids `HashMap`
    /// allocation on the common single-version statement hot path).
    primary: Option<(i64, Arc<tidb_infoschema::PinnedTables>)>,
    /// Additional `schema_version -> Arc<PinnedTables>` entries when a statement spans multiple
    /// stale-read schema versions.
    pinned: HashMap<i64, Arc<tidb_infoschema::PinnedTables>>,
    /// `(schema_version, Arc<PinnedTables>)` for the live domain InfoSchema (at most one active
    /// version at a time so concurrent domain DDL reloads never appear as unbounded new-table
    /// progress).
    domain_pinned: Option<(i64, Arc<tidb_infoschema::PinnedTables>)>,
}

impl StmtPinnedTables {
    // glue: fast emptiness check to avoid InfoCache lookup in get_plan_ctx when no tables are pinned
    fn is_empty(&self) -> bool {
        self.primary.is_none() && self.pinned.is_empty() && self.domain_pinned.is_none()
    }

    // glue: lookup pinned tables for a txn or stale-read InfoSchema version
    pub(crate) fn for_version(&self, ver: i64) -> Option<Arc<tidb_infoschema::PinnedTables>> {
        if let Some((pv, p)) = &self.primary
            && *pv == ver
        {
            return Some(Arc::clone(p));
        }
        if let Some(p) = self.pinned.get(&ver) {
            return Some(Arc::clone(p));
        }
        if let Some((dv, p)) = &self.domain_pinned
            && *dv == ver
        {
            return Some(Arc::clone(p));
        }
        None
    }

    // glue: lookup pinned tables for the domain InfoSchema version
    fn for_domain_version(&self, ver: i64) -> Option<Arc<tidb_infoschema::PinnedTables>> {
        if let Some((dv, p)) = &self.domain_pinned
            && *dv == ver
        {
            return Some(Arc::clone(p));
        }
        if let Some((pv, p)) = &self.primary
            && *pv == ver
        {
            return Some(Arc::clone(p));
        }
        self.pinned.get(&ver).map(Arc::clone)
    }

    // glue: merge a preloaded PinnedTables batch for a txn/stale-read schema version; returns
    // the newly created Arc if a fresh entry was allocated so callers can notify observers
    // outside the lock.
    fn insert_txn_batch(
        &mut self,
        ver: i64,
        batch: tidb_infoschema::PinnedTables,
    ) -> Option<Arc<tidb_infoschema::PinnedTables>> {
        if batch.is_empty() {
            return None;
        }
        let remaining = MAX_PINNED_TABLES_PER_STMT.saturating_sub(self.total_pinned());
        if remaining == 0 {
            return None;
        }
        if let Some((pv, existing)) = &mut self.primary {
            if *pv == ver {
                let limit = existing.len() + remaining;
                Arc::make_mut(existing).extend_bounded(batch, limit);
                return None;
            }
        } else {
            let capped = if batch.len() <= remaining {
                batch
            } else {
                let mut c = tidb_infoschema::PinnedTables::default();
                c.extend_bounded(batch, remaining);
                c
            };
            if capped.is_empty() {
                return None;
            }
            let arc = Arc::new(capped);
            self.primary = Some((ver, Arc::clone(&arc)));
            return Some(arc);
        }
        match self.pinned.entry(ver) {
            std::collections::hash_map::Entry::Vacant(e) => {
                let capped = if batch.len() <= remaining {
                    batch
                } else {
                    let mut c = tidb_infoschema::PinnedTables::default();
                    c.extend_bounded(batch, remaining);
                    c
                };
                if capped.is_empty() {
                    return None;
                }
                let arc = Arc::new(capped);
                e.insert(Arc::clone(&arc));
                Some(arc)
            }
            std::collections::hash_map::Entry::Occupied(mut e) => {
                let limit = e.get().len() + remaining;
                Arc::make_mut(e.get_mut()).extend_bounded(batch, limit);
                None
            }
        }
    }

    // glue: merge a preloaded PinnedTables batch for the live domain schema version
    fn insert_domain_batch(
        &mut self,
        ver: i64,
        batch: tidb_infoschema::PinnedTables,
    ) -> Option<Arc<tidb_infoschema::PinnedTables>> {
        if batch.is_empty() {
            return None;
        }
        let remaining = MAX_PINNED_TABLES_PER_STMT.saturating_sub(self.total_pinned());
        if remaining == 0 {
            return None;
        }
        if let Some((dv, existing)) = &mut self.domain_pinned
            && *dv == ver
        {
            let limit = existing.len() + remaining;
            Arc::make_mut(existing).extend_bounded(batch, limit);
            return None;
        }
        let capped = if batch.len() <= remaining {
            batch
        } else {
            let mut c = tidb_infoschema::PinnedTables::default();
            c.extend_bounded(batch, remaining);
            c
        };
        if capped.is_empty() {
            return None;
        }
        let arc = Arc::new(capped);
        self.domain_pinned = Some((ver, Arc::clone(&arc)));
        Some(arc)
    }

    // glue: pin a single table via Arc::make_mut on retry (txn / stale-read InfoSchema)
    fn pin_txn_table(
        &mut self,
        ver: i64,
        schema_lower: Option<&str>,
        tbl: tidb_infoschema::table::TableRef,
    ) -> Option<Arc<tidb_infoschema::PinnedTables>> {
        if let Some((pv, existing)) = &mut self.primary {
            if *pv == ver {
                Arc::make_mut(existing).insert_by_id(schema_lower, tbl);
                return None;
            }
        } else {
            let mut p = tidb_infoschema::PinnedTables::default();
            p.insert_by_id(schema_lower, tbl);
            let arc = Arc::new(p);
            self.primary = Some((ver, Arc::clone(&arc)));
            return Some(arc);
        }
        match self.pinned.entry(ver) {
            std::collections::hash_map::Entry::Vacant(e) => {
                let mut p = tidb_infoschema::PinnedTables::default();
                p.insert_by_id(schema_lower, tbl);
                let arc = Arc::new(p);
                e.insert(Arc::clone(&arc));
                Some(arc)
            }
            std::collections::hash_map::Entry::Occupied(mut e) => {
                Arc::make_mut(e.get_mut()).insert_by_id(schema_lower, tbl);
                None
            }
        }
    }

    // glue: pin a single table via Arc::make_mut on retry (live domain InfoSchema)
    fn pin_domain_table(
        &mut self,
        ver: i64,
        schema_lower: Option<&str>,
        tbl: tidb_infoschema::table::TableRef,
    ) -> Option<Arc<tidb_infoschema::PinnedTables>> {
        if let Some((dv, existing)) = &mut self.domain_pinned
            && *dv == ver
        {
            Arc::make_mut(existing).insert_by_id(schema_lower, tbl);
            return None;
        }
        let mut p = tidb_infoschema::PinnedTables::default();
        p.insert_by_id(schema_lower, tbl);
        let arc = Arc::new(p);
        self.domain_pinned = Some((ver, Arc::clone(&arc)));
        Some(arc)
    }

    // glue: progress counts `(txn_pinned_count, domain_pinned_count)` for retry termination
    fn progress_counts(&self) -> (usize, usize) {
        let primary_cnt = self.primary.as_ref().map_or(0, |(_, p)| p.len());
        let txn_cnt: usize = primary_cnt + self.pinned.values().map(|p| p.len()).sum::<usize>();
        let dom_cnt = self.domain_pinned.as_ref().map_or(0, |(_, p)| p.len());
        (txn_cnt, dom_cnt)
    }

    // glue: total pinned tables across txn and domain overlays
    fn total_pinned(&self) -> usize {
        let (a, b) = self.progress_counts();
        a + b
    }

    // glue: drop all statement-local pinned table references
    pub(crate) fn clear(&mut self) {
        self.primary = None;
        if !self.pinned.is_empty() {
            self.pinned.clear();
        }
        self.domain_pinned = None;
    }
}

/// Snapshot of both `related_table_for_mdl` and `txn_manager.mdl_tables` table IDs taken before
/// compiling a statement so compile retries roll back speculative MDL attachments without
/// discarding earlier statements' `TempTableGlobal` attachments in the same transaction.
struct MdlRollbackSnapshot {
    related_ids: std::collections::HashSet<i64>,
    mdl_table_ids: std::collections::HashSet<i64>,
}

impl MdlRollbackSnapshot {
    // glue: capture pre-compile MDL lock & mdl_tables snapshot
    fn capture(core: &SessionCore) -> Self {
        let related_ids = core
            .sctx
            .vars
            .state
            .txn_ctx
            .related_table_for_mdl()
            .map_or_else(Default::default, |mdl| {
                mdl.0.lock().keys().copied().collect()
            });
        let mdl_table_ids = core
            .txn_manager
            .mdl_tables()
            .read()
            .as_ref()
            .map_or_else(Default::default, tidb_infoschema::SessionTables::table_ids);
        Self {
            related_ids,
            mdl_table_ids,
        }
    }

    // glue: roll back speculative MDL locks & mdl_tables attachments from a retried compile
    fn rollback(&self, core: &SessionCore) {
        if let Some(mdl) = core.sctx.vars.state.txn_ctx.related_table_for_mdl() {
            mdl.0.lock().retain(|tid, _| self.related_ids.contains(tid));
        }
        if let Some(st) = core.txn_manager.mdl_tables().write().as_mut() {
            st.retain_ids(&self.mdl_table_ids);
        }
    }
}

/// RAII guard clearing [`SessCtx::stmt_pinned`] on scope exit (normal return, error, panic, or
/// future cancellation), enforcing the D06.3 §2.3 non-retention invariant.
struct ClearPinnedOnDrop(Arc<parking_lot::Mutex<StmtPinnedTables>>);

impl Drop for ClearPinnedOnDrop {
    // glue: drop-time cleanup for statement-local PinnedTables
    fn drop(&mut self) {
        self.0.lock().clear();
    }
}

/// Loads the tables `stmt` names into the table cache of the session's InfoSchema
/// (`InfoSchema.TableByName`, which refills the cache) and pins the returned `TableRef`s in
/// `sctx.stmt_pinned` for the active compile frame, and also loads/pins into the live domain
/// InfoSchema when its version differs (D06.3 Part 2 §2.3, D06.5 Part 2c).
// glue: the table loads and pinning before planning (D06.3 Part 2 §2.3)
pub fn load_stmt_tables(
    sctx: &SessCtx,
    stmt: &ast::Stmt,
) -> impl std::future::Future<Output = Result<(), Error>> + Send + use<> {
    load_stmt_tables_into(sctx, stmt, Vec::new())
}

/// Synchronous single-table non-view resident pinning fast path for [`load_stmt_tables_into`]
/// (`rs-native-opt`): hits `InfoSchemaV2::table_by_name_resident_non_view_with_db_lower`
/// (preserving `keep_alive()`, `VersionHotCache`, and SIEVE `mark_visited()` / hit counters ONLY
/// when a non-view table is actually pinned) and pins the table without `schema_by_id`,
/// `ParseOptions`, `active_roles` clone, or async state capture.
///
/// Returns `Some(Ok(()))` when pinned (or nonexistent), `Some(Err(_))` on incompatible metadata,
/// and `None` when the target is a SQL view or evicted from SIEVE (with zero hit/miss or visited
/// side effects, so the fallback to async [`load_tables`] records exact `main` counts).
// glue: synchronous resident single-table pinning fast path (rs-native-opt)
fn try_pin_single_resident_non_view(
    sctx: &SessCtx,
    is: &InfoSchemaRef,
    schema_ci: &tidb_parser::model::CIStr,
    table_ci: &tidb_parser::model::CIStr,
) -> Option<Result<(), Error>> {
    match is.table_by_name_resident_non_view_with_db_lower(schema_ci, table_ci) {
        Ok(Some((db_l, tbl))) => {
            let ver = is.schema_meta_version();
            let mut batch = tidb_infoschema::PinnedTables::default();
            batch.insert_shared_lower(db_l, tbl);
            let created = sctx.stmt_pinned.lock().insert_txn_batch(ver, batch);
            if let (Some(obs), Some(arc)) = (sctx.pinned_observer.as_ref(), created) {
                obs(&arc);
            }
            Some(Ok(()))
        }
        Ok(None) => None,
        Err(err) if tidb_base::incompatible_metadata::is_incompatible_metadata(&err) => {
            Some(Err(err))
        }
        Err(_) => Some(Ok(())),
    }
}

// glue: shared table-name extraction for load_stmt_tables_into and load_stmt_tables_pinned
fn collect_stmt_table_targets(
    sctx: &SessCtx,
    stmt: &ast::Stmt,
    precomputed_raw: Option<Vec<(String, String)>>,
) -> (
    Vec<(String, String)>,
    String,
    tidb_parser::ParseOptions,
    bool,
) {
    let parse_opts = sctx.vars.parse_options(false);
    let is_show_stmt = |s: &ast::Stmt| match s {
        ast::Stmt::Show(_) => true,
        ast::Stmt::Explain(e) => matches!(e.stmt, ast::Stmt::Show(_)),
        _ => false,
    };
    let (raw_names, default_db, is_show): (Vec<(String, String)>, String, bool) = match stmt {
        ast::Stmt::Execute(exec_stmt) => {
            if let Ok(prep_stmt) = get_prepared_stmt(exec_stmt, &sctx.vars) {
                let guard = prep_stmt.lock();
                let db = if !guard.stmt_db.is_empty() {
                    guard.stmt_db.clone()
                } else {
                    sctx.vars.current_db.clone()
                };
                let is_show = is_show_stmt(&guard.prepared_ast.stmt);
                if let Some(preloaded) = &guard.preload_tables {
                    let raw = preloaded
                        .iter()
                        .map(|(s, t)| {
                            (
                                s.as_ref().map_or_else(String::new, |c| c.o.clone()),
                                t.o.clone(),
                            )
                        })
                        .collect();
                    (raw, db, is_show)
                } else {
                    (
                        tidb_planner::core::plan_cache_utils::statement_table_names(
                            &guard.prepared_ast.stmt,
                        ),
                        db,
                        is_show,
                    )
                }
            } else {
                (Vec::new(), sctx.vars.current_db.clone(), false)
            }
        }
        ast::Stmt::Prepare(prep) => {
            use tidb_sessionctx::exprctx::UserVarsReader as _;
            let sql_bytes: Option<Vec<u8>> = if let Some(sql_var) = &prep.sql_var {
                let key = tidb_base::gostd::to_lower(&sql_var.name);
                sctx.vars
                    .state
                    .user_vars
                    .get_user_var_val(&key)
                    .and_then(|v| v.to_string().ok())
            } else {
                Some(prep.sql_text.as_bytes().to_vec())
            };
            if let Some(bytes) = sql_bytes
                && let Ok(out) = tidb_parser::parse_bytes(&bytes, &parse_opts)
                && out.stmts.len() == 1
            {
                let inner = &out.stmts[0];
                (
                    tidb_planner::core::plan_cache_utils::statement_table_names(inner),
                    sctx.vars.current_db.clone(),
                    is_show_stmt(inner),
                )
            } else {
                (Vec::new(), sctx.vars.current_db.clone(), false)
            }
        }
        _ => (
            precomputed_raw.unwrap_or_else(|| {
                tidb_planner::core::plan_cache_utils::statement_table_names(stmt)
            }),
            sctx.vars.current_db.clone(),
            is_show_stmt(stmt),
        ),
    };
    let names: Vec<(String, String)> = raw_names
        .into_iter()
        .filter_map(|(schema, table)| {
            let schema = if schema.is_empty() {
                default_db.clone()
            } else {
                schema
            };
            (!schema.is_empty()).then_some((schema, table))
        })
        .collect();
    (names, default_db, parse_opts, is_show)
}

/// Async slow-path payload for [`load_stmt_tables_into`], boxed so the common synchronous
/// single-table resident fast path keeps a minimal future footprint (`rs-native-opt`).
struct AsyncLoadTablesWork {
    names: Vec<(String, String)>,
    default_db: String,
    parse_opts: tidb_parser::ParseOptions,
    is_show: bool,
    stale_targets: bool,
    targets: Vec<InfoSchemaRef>,
    inline_targets: [Option<(InfoSchemaRef, bool)>; 2],
    pm: Option<Arc<dyn tidb_privilege::PrivilegeManager>>,
    active_roles: Vec<tidb_parser::auth::RoleIdentity>,
    stmt_pinned: Arc<parking_lot::Mutex<StmtPinnedTables>>,
    observer: Option<PinnedTablesObserver>,
}

enum LoadTablesWork {
    Ready(Result<(), Error>),
    Async(Box<AsyncLoadTablesWork>),
}

/// [`load_stmt_tables`] into `targets` instead of the session's (and the live domain's)
/// InfoSchema when `targets` is not empty: the InfoSchemas at a stale read ts (D05.4 stale
/// read spec §2.7).
// glue: the table loads and pinning before planning (D06.3 Part 2 §2.3)
pub fn load_stmt_tables_into(
    sctx: &SessCtx,
    stmt: &ast::Stmt,
    targets: Vec<InfoSchemaRef>,
) -> impl std::future::Future<Output = Result<(), Error>> + Send + use<> {
    let stale_targets = !targets.is_empty();
    let is = sctx.get_info_schema();
    // For `ast::Stmt::Execute`, only warm `is` (including `CachedSnapshot` / post-reload schemas);
    // live-domain version skew on prepared statements is warmed lazily by `handle_sieve_miss_retry`.
    let live_domain_is = if stale_targets
        || sctx.external_read.used_cached_snapshot_schema
        || matches!(stmt, ast::Stmt::Execute(_))
    {
        None
    } else {
        sctx.domain
            .as_ref()
            .and_then(|d| {
                d.with_info_schema_uncounted(|live| {
                    (live.schema_meta_version() != is.schema_meta_version())
                        .then(|| Arc::clone(live))
                })
            })
            .flatten()
    };

    // Synchronous fast path for non-stale, same-version single-table (or zero-table) statements:
    // resolves resident non-view tables via `VersionHotCache` / SIEVE directly without
    // `ParseOptions`, `schema_by_id`, or `active_roles` / `privilege_manager` clones.
    let mut precomputed_raw: Option<Vec<(String, String)>> = None;
    let sync_result: Option<Result<(), Error>> = if sctx
        .domain
        .as_ref()
        .is_some_and(|d| d.sessions_intentionally_revoked())
        && !collect_stmt_table_targets(sctx, stmt, None).0.is_empty()
    {
        // This node gave up following the cluster's schema changes, so DDL no longer waits for
        // it and its InfoSchema may describe the tables wrongly.
        Some(Err(tidb_domain::ErrInfoSchemaExpired.clone()))
    } else if !stale_targets && live_domain_is.is_none() {
        match stmt {
            ast::Stmt::Execute(exec_stmt) => {
                if let Ok(prep_stmt) = get_prepared_stmt(exec_stmt, &sctx.vars) {
                    let preload_opt = prep_stmt.lock().preload_tables.clone();
                    match preload_opt {
                        Some(tables) if tables.is_empty() => Some(Ok(())),
                        Some(tables) if tables.len() == 1 => {
                            let (schema_opt, table_ci) = &tables[0];
                            match schema_opt {
                                Some(schema_ci) => {
                                    try_pin_single_resident_non_view(sctx, &is, schema_ci, table_ci)
                                }
                                None if sctx.vars.current_db.is_empty() => Some(Ok(())),
                                None => {
                                    let schema_ci =
                                        tidb_parser::model::CIStr::new(&sctx.vars.current_db);
                                    try_pin_single_resident_non_view(
                                        sctx, &is, &schema_ci, table_ci,
                                    )
                                }
                            }
                        }
                        _ => None,
                    }
                } else {
                    Some(Ok(()))
                }
            }
            ast::Stmt::Prepare(_) => None,
            _ => {
                let raw = tidb_planner::core::plan_cache_utils::statement_table_names(stmt);
                if raw.is_empty() {
                    Some(Ok(()))
                } else if let [(raw_schema, raw_table)] = raw.as_slice() {
                    let schema = if raw_schema.is_empty() {
                        sctx.vars.current_db.as_str()
                    } else {
                        raw_schema.as_str()
                    };
                    if schema.is_empty() {
                        Some(Ok(()))
                    } else {
                        let schema_ci = tidb_parser::model::CIStr::new(schema);
                        let table_ci = tidb_parser::model::CIStr::new(raw_table);
                        let res =
                            try_pin_single_resident_non_view(sctx, &is, &schema_ci, &table_ci);
                        if res.is_none() {
                            precomputed_raw = Some(raw);
                        }
                        res
                    }
                } else {
                    precomputed_raw = Some(raw);
                    None
                }
            }
        }
    } else {
        None
    };

    let work = match sync_result {
        Some(res) => LoadTablesWork::Ready(res),
        None => {
            let (names, default_db, parse_opts, is_show) =
                collect_stmt_table_targets(sctx, stmt, precomputed_raw);
            let inline_targets: [Option<(InfoSchemaRef, bool)>; 2] = if stale_targets {
                [None, None]
            } else {
                [Some((is, false)), live_domain_is.map(|live| (live, true))]
            };
            LoadTablesWork::Async(Box::new(AsyncLoadTablesWork {
                names,
                default_db,
                parse_opts,
                is_show,
                stale_targets,
                targets,
                inline_targets,
                pm: sctx.privilege_manager.clone(),
                active_roles: sctx.vars.active_roles.clone(),
                stmt_pinned: Arc::clone(&sctx.stmt_pinned),
                observer: sctx.pinned_observer.clone(),
            }))
        }
    };

    async move {
        let work = match work {
            LoadTablesWork::Ready(res) => return res,
            LoadTablesWork::Async(w) => w,
        };
        if work.stale_targets {
            for is in work.targets {
                let ver = is.schema_meta_version();
                let batch = load_tables(
                    is,
                    &work.names,
                    &work.default_db,
                    &work.parse_opts,
                    work.pm.as_deref(),
                    &work.active_roles,
                    work.is_show,
                )
                .await?;
                if !batch.is_empty() {
                    let created = work.stmt_pinned.lock().insert_txn_batch(ver, batch);
                    if let (Some(obs), Some(arc)) = (work.observer.as_ref(), created) {
                        obs(&arc);
                    }
                }
            }
        } else {
            for (is, is_domain) in work.inline_targets.into_iter().flatten() {
                let ver = is.schema_meta_version();
                let batch = load_tables(
                    is,
                    &work.names,
                    &work.default_db,
                    &work.parse_opts,
                    work.pm.as_deref(),
                    &work.active_roles,
                    work.is_show,
                )
                .await?;
                if !batch.is_empty() {
                    let created = {
                        let mut guard = work.stmt_pinned.lock();
                        if is_domain {
                            guard.insert_domain_batch(ver, batch)
                        } else {
                            guard.insert_txn_batch(ver, batch)
                        }
                    };
                    if let (Some(obs), Some(arc)) = (work.observer.as_ref(), created) {
                        obs(&arc);
                    }
                }
            }
        }
        Ok(())
    }
}

// glue: the table loads and pinning before planning (D06.3 Part 2 §2.3), recursively preloading view targets
async fn load_tables(
    is: InfoSchemaRef,
    names: &[(String, String)],
    default_db: &str,
    parse_opts: &tidb_parser::ParseOptions,
    pm: Option<&dyn tidb_privilege::PrivilegeManager>,
    active_roles: &[tidb_parser::auth::RoleIdentity],
    is_show: bool,
) -> Result<tidb_infoschema::PinnedTables, Error> {
    let mut pinned = tidb_infoschema::PinnedTables::default();
    if names.is_empty() {
        return Ok(pinned);
    }
    // Single-table non-view fast path: avoids `VecDeque`, `HashSet`, and schema/table `String`
    // allocations on the common OLTP point-select hot path.
    if let [(schema, table)] = names {
        match is
            .table_by_name(
                tidb_infoschema::infoschema_v2::Ctx::background(),
                &tidb_parser::model::CIStr::new(schema),
                &tidb_parser::model::CIStr::new(table),
            )
            .await
        {
            Ok(tbl) if tbl.meta().view.is_none() => {
                if let Some(db) = is.schema_by_id(tbl.meta().dbid) {
                    pinned.insert_with_db(db, tbl);
                } else {
                    pinned.insert_owned(schema.to_lowercase(), tbl);
                }
                return Ok(pinned);
            }
            Ok(_) => {
                // View: fall through to the recursive BFS below.
            }
            Err(err) if tidb_base::incompatible_metadata::is_incompatible_metadata(&err) => {
                return Err(err);
            }
            Err(_) => {
                return Ok(pinned);
            }
        }
    }
    let mut queue: std::collections::VecDeque<(String, String, bool)> = names
        .iter()
        .map(|(s, t)| (s.clone(), t.clone(), true))
        .collect();
    let mut seen: std::collections::HashSet<(String, String)> =
        std::collections::HashSet::with_capacity(names.len());
    while let Some((schema, table, is_top_level)) = queue.pop_front() {
        let key = (schema.to_lowercase(), table.to_lowercase());
        if !seen.insert(key.clone()) {
            continue;
        }
        match is
            .table_by_name(
                tidb_infoschema::infoschema_v2::Ctx::background(),
                &tidb_parser::model::CIStr::new(&schema),
                &tidb_parser::model::CIStr::new(&table),
            )
            .await
        {
            Ok(tbl) => {
                let view_select = tbl.meta().view.as_deref().map(|v| v.select_stmt.clone());
                if pinned.len() < MAX_PINNED_TABLES_PER_STMT {
                    pinned.insert(&key.0, tbl);
                }
                if let Some(select_stmt) = view_select {
                    // R29/R30: do not preload inner tables of a top-level view if the caller lacks
                    // privilege on the view itself, preventing inner-table metadata errors from
                    // preempting 1142.
                    if is_top_level && let Some(pm) = pm {
                        let allowed = pm.request_verification(
                            active_roles,
                            &key.0,
                            &key.1,
                            "*",
                            tidb_base::mysql::SelectPriv,
                        ) || (is_show
                            && pm.request_verification(
                                active_roles,
                                &key.0,
                                &key.1,
                                "",
                                tidb_base::mysql::ShowViewPriv,
                            ));
                        if !allowed {
                            continue;
                        }
                    }
                    if let Ok(out) = tidb_parser::parse(&select_stmt, parse_opts)
                        && let [view_stmt] = out.stmts.as_slice()
                    {
                        for (inner_schema, inner_table) in
                            tidb_planner::core::plan_cache_utils::statement_table_names(view_stmt)
                        {
                            let inner_schema = if inner_schema.is_empty() {
                                default_db.to_owned()
                            } else {
                                inner_schema
                            };
                            if !inner_schema.is_empty() {
                                queue.push_back((inner_schema, inner_table, false));
                            }
                        }
                    }
                }
            }
            Err(err) if tidb_base::incompatible_metadata::is_incompatible_metadata(&err) => {
                return Err(err);
            }
            Err(_) => {}
        }
    }
    Ok(pinned)
}

/// Loads `table_id` from the live domain InfoSchema's SIEVE table cache after a synchronous
/// `GetLatestIndexInfo` or MDL fallback cache miss, returning `(schema_version, schema_lower,
/// TableRef)` when found so the caller can pin it for the active compile frame.
// glue: async SIEVE warm-up returning TableRef for compile-frame pinning
fn warm_domain_table_ref(
    sctx: &SessCtx,
    table_id: i64,
) -> impl std::future::Future<
    Output = Result<Option<(i64, Option<String>, tidb_infoschema::table::TableRef)>, Error>,
> + Send
+ use<> {
    let live_is = if sctx.external_read.used_cached_snapshot_schema {
        sctx.external_read
            .cached_info_schema
            .as_ref()
            .map(Arc::clone)
    } else {
        sctx.domain.as_ref().and_then(|d| d.info_schema_uncounted())
    };
    let trace_span = sctx.active_trace_span.clone();
    async move {
        let Some(live_is) = live_is else {
            return Ok(None);
        };
        let ver = live_is.schema_meta_version();
        let ctx = tidb_infoschema::infoschema_v2::with_refill_option(
            tidb_infoschema::infoschema_v2::Ctx::background().with_trace_span(trace_span),
            true,
        );
        let Some(tbl) = live_is.table_by_id_checked(ctx, table_id).await? else {
            return Ok(None);
        };
        let schema_lower = live_is
            .schema_by_id(tbl.meta().dbid)
            .map(|db| db.name.l.clone());
        Ok(Some((ver, schema_lower, tbl)))
    }
}

/// Captures the main and extra warning counts on the active `StatementContext` before compile.
// glue: warning snapshot before SIEVE-miss retry loop
fn stmt_warn_counts(sctx: &SessCtx) -> (i64, i64) {
    let sc = sctx.vars.stmt_ctx();
    (
        sc.warn_handler().warning_count(),
        sc.extra_warn_handler.warning_count(),
    )
}

/// Handles a typed [`tidb_planner::planctx::is_stats_load_needs_async_wait`] sentinel returned
/// by `SyncWaitStatsLoadPoint`, awaiting pending [`tidb_sessionctx::stmtctx::StatsLoadWaiter`]s
/// natively via `.await` without blocking any Tokio worker thread (`#1270`, works identically on
/// both `steal` and `no-steal` topologies).
// glue: shared async SyncWaitStatsLoad retry handler for ExecuteStmt and PrepareStmt (#1270)
#[allow(clippy::too_many_arguments)]
async fn handle_stats_load_async_wait_retry(
    core: &mut SessionCore,
    err: &Error,
    mdl_before: Option<&MdlRollbackSnapshot>,
    warn_count_before: i64,
    extra_warn_count_before: i64,
    preprocess_sub_queries_before: i64,
    duration_preprocess_sub_query_before: i64,
    user_vars_before: &tidb_sessionctx::variable::uservars::UserVars,
    plan_id_before: i32,
    plan_column_id_before: i64,
) -> Option<Result<(), Error>> {
    if !tidb_planner::planctx::is_stats_load_needs_async_wait(err) {
        return None;
    }
    let Some(stats_handle) = core.get_domain().and_then(|d| d.stats_handle()) else {
        return Some(Err(err.clone()));
    };

    let needed: Vec<tidb_model::TableItemID> = core
        .sctx
        .vars
        .stmt_ctx()
        .stats_load_needed_items
        .iter()
        .map(|it| it.table_item_id.clone())
        .collect();
    let waited = core
        .sctx
        .vars
        .state
        .stats_load_waited_items
        .get_or_insert_with(std::collections::HashSet::new);
    let mut any_new = false;
    for id in needed {
        if waited.insert(id) {
            any_new = true;
        }
    }
    // Unreachable under normal invariants: `CollectPredicateColumnsPoint` strips every item
    // already in `stats_load_waited_items` before calling `request_load_stats`, and
    // `sync_wait_stats_load` only yields `ErrStatsLoadNeedsAsyncWait` while an incomplete waiter
    // from that request exists (after `sync_wait_stats_load_async` drained all prior waiters).
    // Assert loudly in debug/test builds so a regression cannot silently fall back to the
    // blocking `wait_without_starving_runtime` path under `no-steal`; retain the release-build
    // guard solely to guarantee loop termination.
    debug_assert!(
        any_new,
        "ErrStatsLoadNeedsAsyncWait returned with no new unwaited stats items"
    );
    if !any_new {
        core.sctx.vars.state.stats_load_async_wait = false;
    }

    let wait_res = {
        let stmt_ctx = core.sctx.vars.stmt_ctx_mut();
        stats_handle.sync_wait_stats_load_async(stmt_ctx).await
    };

    let mut pseudo_timeout_warn: Option<Error> = None;
    if let Err(wait_err) = wait_res {
        let stmt_ctx = core.sctx.vars.stmt_ctx_mut();
        stmt_ctx.is_sync_stats_failed = true;
        if tidb_sessionctx::variable::tidb_vars::StatsLoadPseudoTimeout
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            stmt_ctx
                .plan_cache_tracker
                .set_skip_plan_cache("sync load stats fallback");
            tidb_base::log_err_verbose!(
                tidb_base::structured_log::LogLevel::Warn,
                "SyncWaitStatsLoad failed",
                "error" => &wait_err,
            );
            pseudo_timeout_warn = Some(wait_err);
        } else {
            tidb_base::log_err_verbose!(
                tidb_base::structured_log::LogLevel::Error,
                "SyncWaitStatsLoad failed",
                "error" => &wait_err,
            );
            return Some(Err(wait_err));
        }
    }

    if let Some(mdl_before) = mdl_before {
        mdl_before.rollback(core);
    }
    {
        let sc = core.sctx.vars.stmt_ctx();
        let _ = sc.truncate_warnings(warn_count_before);
        let _ = sc
            .extra_warn_handler
            .truncate_warnings(extra_warn_count_before);
        if let Some(w) = pseudo_timeout_warn {
            sc.append_warning(w);
        }
    }
    core.sctx.vars.preprocess_sub_queries = preprocess_sub_queries_before;
    core.sctx.vars.duration_preprocess_sub_query = duration_preprocess_sub_query_before;
    core.sctx.vars.state.user_vars.copy_from(user_vars_before);
    core.sctx
        .vars
        .state
        .plan_id
        .0
        .store(plan_id_before, std::sync::atomic::Ordering::SeqCst);
    core.sctx
        .vars
        .state
        .plan_column_id
        .0
        .store(plan_column_id_before, std::sync::atomic::Ordering::SeqCst);
    core.sctx
        .vars
        .state
        .map_hash_code_to_unique_id_4_extended_col
        .clear();
    core.reset_plan_ctx();
    Some(Ok(()))
}

/// Handles a typed [`tidb_executor::select::is_subquery_needs_async_eval`] sentinel returned while
/// compiling or preparing a statement on a current-thread (`no-steal`) runtime, evaluating the
/// pending uncorrelated subquery natively via `.await` without `futures::executor::block_on`
/// (`#1270`). Multi-thread (`steal`) runtimes evaluate subqueries inline in a single pass via
/// `block_in_place` so multi-subquery planning stays linear.
// glue: shared async EvalSubqueryFirstRow trampoline handler for ExecuteStmt and PrepareStmt
#[allow(clippy::too_many_arguments)]
async fn handle_subquery_async_eval_retry(
    core: &mut SessionCore,
    state: &Arc<parking_lot::Mutex<SubqueryEvalState>>,
    err: &Error,
    subquery_read_ts_resolved: &mut bool,
    mdl_before: Option<&MdlRollbackSnapshot>,
    warn_count_before: i64,
    extra_warn_count_before: i64,
    preprocess_sub_queries_before: i64,
    duration_preprocess_sub_query_before: i64,
    user_vars_before: &tidb_sessionctx::variable::uservars::UserVars,
) -> Option<Result<(), Error>> {
    if !tidb_executor::select::is_subquery_needs_async_eval(err) {
        return None;
    }
    let mut pending = match state.lock().pending.take() {
        Some(p) => p,
        None => return Some(Err(err.clone())),
    };
    {
        let cache_len = state.lock().cache.len();
        if pending.idx != cache_len {
            return Some(Err(tidb_base::errors::new(format!(
                "async subquery replay invariant violated: pending index {} != cache len {cache_len}",
                pending.idx
            ))));
        }
    }

    // Re-apply any SET_VAR hint overrides that optimize_stmt reverted when propagating the sentinel.
    let mut saved_vars: Vec<(String, String)> = Vec::with_capacity(pending.set_var_overrides.len());
    for (name, val) in &pending.set_var_overrides {
        let (prev, ok) = core.sctx.vars.get_system_var(name);
        if ok {
            saved_vars.push((name.clone(), prev));
        }
        if let Err(e) = core.sctx.vars.set_system_var(name, val) {
            tidb_base::log_warn!(
                "failed to re-apply SET_VAR hint override for async subquery evaluation",
                "var" => name,
                "error" => &e,
            );
        }
    }

    let (w0, ew0) = stmt_warn_counts(&core.sctx);
    let user_vars_at_eval = core.sctx.vars.state.user_vars.deep_copy();
    let mut hide_start_ts: Option<u64> = None;
    let begin = Instant::now();
    let is_v2 = Arc::clone(&pending.shared.info_schema);
    let mut res = {
        let mut sub_sctx = SubquerySessionCtx {
            vars: &mut core.sctx.vars,
            shared: &pending.shared,
            trace_span: core.sctx.active_trace_span.clone(),
            command_trace_info: core.sctx.command_trace_info.lock().clone(),
        };
        tidb_executor::select::eval_subquery_first_row(
            &mut sub_sctx,
            &pending.plan,
            Arc::clone(&is_v2),
        )
        .await
    };
    if let Err(ref sub_err) = res
        && !*subquery_read_ts_resolved
        && tidb_executor::select::is_subquery_needs_read_ts(sub_err)
    {
        *subquery_read_ts_resolved = true;
        let start_ts_before = core.sctx.vars.state.txn_ctx.start_ts;
        match core.get_stmt_read_ts().await {
            Ok(ts) => {
                let snap = core.get_snapshot_with_stmt_read_ts().await;
                core.sctx.subquery_read_ts = Some((ts, snap.clone()));
                pending.shared.read_ts = Some((ts, snap));
                // Planning restarts after this evaluation: what it plans before this subquery
                // reads the start TS of before the activation, as in Go's single pass.
                let resolved_start_ts = core.sctx.vars.state.txn_ctx.start_ts;
                if resolved_start_ts != start_ts_before {
                    state.lock().masked_start_ts =
                        Some((pending.idx, resolved_start_ts, start_ts_before));
                    hide_start_ts = Some(start_ts_before);
                }
                {
                    let sc = core.sctx.vars.stmt_ctx();
                    let _ = sc.truncate_warnings(w0);
                    let _ = sc.extra_warn_handler.truncate_warnings(ew0);
                }
                let mut sub_sctx = SubquerySessionCtx {
                    vars: &mut core.sctx.vars,
                    shared: &pending.shared,
                    trace_span: core.sctx.active_trace_span.clone(),
                    command_trace_info: core.sctx.command_trace_info.lock().clone(),
                };
                res = tidb_executor::select::eval_subquery_first_row(
                    &mut sub_sctx,
                    &pending.plan,
                    is_v2,
                )
                .await;
            }
            Err(e) => {
                res = Err(e);
            }
        }
    }
    let elapsed_nanos = begin.elapsed().as_nanos() as i64;

    for (name, prev) in saved_vars {
        if let Err(e) = core.sctx.vars.set_system_var(&name, &prev) {
            tidb_base::log_warn!(
                "failed to restore SET_VAR hint override after async subquery evaluation",
                "var" => &name,
                "error" => &e,
            );
        }
    }

    let row = match res {
        Ok(row) => row,
        Err(e) => return Some(Err(e)),
    };
    let (warnings, extra_warnings) = {
        let sc = core.sctx.vars.stmt_ctx();
        (
            sc.truncate_warnings(w0),
            sc.extra_warn_handler.truncate_warnings(ew0),
        )
    };
    let user_vars_after = core.sctx.vars.state.user_vars.deep_copy();
    let ast_side_effect = state.lock().side_effect.clone();
    let side_effect =
        subquery_eval_side_effect(ast_side_effect, &user_vars_at_eval, &user_vars_after);
    let schema_version = pending.shared.info_schema.schema_meta_version();
    {
        let mut st = state.lock();
        if pending.idx != st.cache.len() {
            return Some(Err(tidb_base::errors::new(format!(
                "async subquery replay invariant violated: pending index {} != cache len {}",
                pending.idx,
                st.cache.len()
            ))));
        }
        st.cache.push(SubqueryEvalCacheEntry {
            fingerprint: pending.fingerprint,
            schema_version,
            side_effect,
            row,
            warnings,
            extra_warnings,
            elapsed_nanos,
            user_vars_after,
        });
    }

    if let Some(mdl_before) = mdl_before {
        mdl_before.rollback(core);
    }
    {
        let sc = core.sctx.vars.stmt_ctx();
        let _ = sc.truncate_warnings(warn_count_before);
        let _ = sc
            .extra_warn_handler
            .truncate_warnings(extra_warn_count_before);
    }
    core.sctx.vars.preprocess_sub_queries = preprocess_sub_queries_before;
    core.sctx.vars.duration_preprocess_sub_query = duration_preprocess_sub_query_before;
    core.sctx.vars.state.user_vars.copy_from(user_vars_before);
    if let Some(ts) = hide_start_ts {
        core.sctx.vars.state.txn_ctx.start_ts = ts;
    }
    let (plan_id_before, plan_column_id_before) = {
        let st = state.lock();
        (st.plan_id_before, st.plan_column_id_before)
    };
    core.sctx
        .vars
        .state
        .plan_id
        .0
        .store(plan_id_before, std::sync::atomic::Ordering::SeqCst);
    core.sctx
        .vars
        .state
        .plan_column_id
        .0
        .store(plan_column_id_before, std::sync::atomic::Ordering::SeqCst);
    core.sctx
        .vars
        .state
        .map_hash_code_to_unique_id_4_extended_col
        .clear();
    core.reset_plan_ctx();
    Some(Ok(()))
}

/// Handles a typed SIEVE-miss sentinel error returned while compiling or preparing a statement
/// (`ErrTableNotResident` from `InfoSchemaLookup` or `ErrLatestTableNotResident` from
/// `DomainAccessor`, D06.3 Part 2 §2.3).
///
/// Uses progress-based termination: as long as a round pins at least one new table (or records
/// a newly confirmed absent domain table), `no_progress_retries` resets to 0 so statements
/// touching >8 tables under tight SIEVE never fail. Only consecutive no-progress rounds are
/// bounded by [`MAX_NO_PROGRESS_RETRIES`] (and total pinned tables by
/// [`MAX_PINNED_TABLES_PER_STMT`]), returning [`tidb_domain::ErrInfoSchemaChanged`] (`8028`)
/// instead of `1235`.
// glue: shared progress-based SIEVE-miss retry & pinning handler for ExecuteStmt and PrepareStmt
async fn handle_sieve_miss_retry(
    core: &mut SessionCore,
    err: &Error,
    no_progress_retries: &mut usize,
    warn_count_before: i64,
    extra_warn_count_before: i64,
) -> Option<Result<(), Error>> {
    let is_lookup_miss = tidb_planner::core::plan_cache_utils::is_table_not_resident(err);
    let latest_tid = if is_lookup_miss.is_none() {
        tidb_planner::util::domainmisc::is_latest_table_not_resident(err)
    } else {
        None
    };
    if is_lookup_miss.is_none() && latest_tid.is_none() {
        return None;
    }

    let counts_before = core.sctx.stmt_pinned.lock().progress_counts();
    let nonexistent_before = core.sctx.nonexistent_domain_tables.len();

    if let Some(target) = is_lookup_miss {
        let txn_is = core.txn_manager.get_txn_info_schema(&mut core.sctx);
        let live_domain_is = if core.sctx.external_read.used_cached_snapshot_schema {
            core.sctx
                .external_read
                .cached_info_schema
                .as_ref()
                .map(Arc::clone)
        } else {
            core.sctx
                .domain
                .as_ref()
                .and_then(|d| d.info_schema_uncounted())
        };
        let target_ver = match &target {
            tidb_planner::core::plan_cache_utils::NotResidentTarget::ByName {
                schema_version,
                ..
            }
            | tidb_planner::core::plan_cache_utils::NotResidentTarget::ById {
                schema_version,
                ..
            } => *schema_version,
        };
        let mut chosen: Option<(InfoSchemaRef, bool)> = None;
        if let Some(ref is) = txn_is
            && is.schema_meta_version() == target_ver
        {
            chosen = Some((Arc::clone(is), false));
        }
        if chosen.is_none()
            && let Some(ref dom_is) = live_domain_is
            && dom_is.schema_meta_version() == target_ver
        {
            let is_domain_only = txn_is
                .as_ref()
                .is_none_or(|t| t.schema_meta_version() != dom_is.schema_meta_version());
            chosen = Some((Arc::clone(dom_is), is_domain_only));
        }
        if chosen.is_none() {
            if let Some(stale_is) = core
                .sctx
                .stale_read_inputs
                .info_schemas()
                .find(|is| is.schema_meta_version() == target_ver)
            {
                chosen = Some((Arc::clone(stale_is), false));
            } else if let Some(ref slot) = core.sctx.plan_cache_stale_read
                && let Some(stale_is) = slot
                    .lock()
                    .inputs
                    .as_ref()
                    .and_then(|inp| {
                        inp.info_schemas()
                            .find(|is| is.schema_meta_version() == target_ver)
                    })
                    .map(Arc::clone)
            {
                chosen = Some((stale_is, false));
            }
        }
        if let Some((target_is, is_domain)) = chosen {
            let load_ver = target_is.schema_meta_version();
            let ctx = tidb_infoschema::infoschema_v2::with_refill_option(
                tidb_infoschema::infoschema_v2::Ctx::background(),
                true,
            );
            let loaded: Option<(Option<String>, tidb_infoschema::table::TableRef)> = match target {
                tidb_planner::core::plan_cache_utils::NotResidentTarget::ByName {
                    schema,
                    table,
                    ..
                } => match target_is
                    .table_by_name(
                        ctx,
                        &tidb_parser::model::CIStr::new(&schema),
                        &tidb_parser::model::CIStr::new(&table),
                    )
                    .await
                {
                    Ok(tbl) => Some((Some(schema.to_lowercase()), tbl)),
                    Err(e)
                        if tidb_base::incompatible_metadata::is_incompatible_metadata(&e)
                            || tidb_infoschema::error::ErrTableNotExists.equal(&e) =>
                    {
                        return Some(Err(e));
                    }
                    Err(_) => None,
                },
                tidb_planner::core::plan_cache_utils::NotResidentTarget::ById {
                    table_id, ..
                } => match target_is.table_by_id_checked(ctx, table_id).await {
                    Ok(Some(tbl)) => {
                        let schema_lower = target_is
                            .schema_by_id(tbl.meta().dbid)
                            .map(|db| db.name.l.clone());
                        Some((schema_lower, tbl))
                    }
                    Ok(None) => None,
                    Err(e) => return Some(Err(e)),
                },
            };
            if let Some((schema_lower, tbl)) = loaded {
                let created = {
                    let mut guard = core.sctx.stmt_pinned.lock();
                    if is_domain {
                        guard.pin_domain_table(load_ver, schema_lower.as_deref(), tbl)
                    } else {
                        guard.pin_txn_table(load_ver, schema_lower.as_deref(), tbl)
                    }
                };
                if let (Some(obs), Some(arc)) = (core.sctx.pinned_observer.as_ref(), created) {
                    obs(&arc);
                }
            }
        }
    } else if let Some(tid) = latest_tid {
        match warm_domain_table_ref(&core.sctx, tid).await {
            Ok(Some((ver, schema_lower, tbl))) => {
                let created = core.sctx.stmt_pinned.lock().pin_domain_table(
                    ver,
                    schema_lower.as_deref(),
                    tbl,
                );
                if let (Some(obs), Some(arc)) = (core.sctx.pinned_observer.as_ref(), created) {
                    obs(&arc);
                }
            }
            Ok(None) => {
                let has_live_is = core
                    .sctx
                    .domain
                    .as_ref()
                    .and_then(|d| d.with_info_schema_uncounted(|_| ()))
                    .is_some();
                if !has_live_is || !core.sctx.nonexistent_domain_tables.insert(tid) {
                    tidb_base::log_warn!(
                        "SIEVE table cache warm-up failed without live domain InfoSchema",
                        "table_id" => tid,
                        "no_progress_retries" => *no_progress_retries,
                        "error" => err,
                    );
                    return Some(Err(tidb_domain::ErrInfoSchemaChanged.clone()));
                }
            }
            Err(e) => return Some(Err(e)),
        }
    }

    let (counts_after, total_pinned) = {
        let guard = core.sctx.stmt_pinned.lock();
        (guard.progress_counts(), guard.total_pinned())
    };
    if total_pinned > MAX_PINNED_TABLES_PER_STMT {
        tidb_base::log_warn!(
            "per-statement pinned table limit exceeded during compile",
            "total_pinned" => total_pinned,
            "limit" => MAX_PINNED_TABLES_PER_STMT,
            "error" => err,
        );
        return Some(Err(tidb_domain::ErrInfoSchemaChanged.clone()));
    }
    let nonexistent_after = core.sctx.nonexistent_domain_tables.len();
    let made_progress = (counts_after.0 + counts_after.1 > counts_before.0 + counts_before.1)
        || (nonexistent_after > nonexistent_before);
    if made_progress {
        *no_progress_retries = 0;
    } else {
        *no_progress_retries += 1;
        if *no_progress_retries >= MAX_NO_PROGRESS_RETRIES {
            tidb_base::log_warn!(
                "SIEVE table cache miss no-progress retries exhausted during compile",
                "no_progress_retries" => *no_progress_retries,
                "error" => err,
            );
            return Some(Err(tidb_domain::ErrInfoSchemaChanged.clone()));
        }
    }

    {
        let sc = core.sctx.vars.stmt_ctx();
        let _ = sc.truncate_warnings(warn_count_before);
        let _ = sc
            .extra_warn_handler
            .truncate_warnings(extra_warn_count_before);
    }
    core.reset_plan_ctx();
    Some(Ok(()))
}

/// Handles a missing-object compile error (`1054`/`1146`/`1049`) under
/// `ExternalReadTs::Pinned(external_ts)` when `external_ts > domain.synced_ts()`.
// glue: external read-TS schema-lag bounded reload & classification handler (no Go counterpart)
async fn handle_external_schema_lag_retry(
    core: &mut SessionCore,
    stmt: &ast::Stmt,
    err: &Error,
    warn_count_before: i64,
    extra_warn_count_before: i64,
    mdl_before: &MdlRollbackSnapshot,
) -> Option<Result<(), Error>> {
    let cfg = core.sctx.external_read.config?;
    let ExternalReadTs::Pinned(external_ts) = cfg.mode else {
        return None;
    };
    let err_code = schema_missing_object_error_code(err)?;
    let dom = core.sctx.domain.as_ref().map(Arc::clone)?;
    let synced_ts = dom.synced_ts();
    if external_ts <= synced_ts {
        return None;
    }
    if core.sctx.external_read.schema_reload_attempted || cfg.schema_wait_timeout.is_zero() {
        core.sctx.external_read.record_classification(
            ExternalReadClassification::SkippedSchemaLag {
                external_ts,
                synced_ts,
                err_code,
            },
        );
        return None;
    }

    core.sctx.external_read.schema_reload_attempted = true;
    let _ = dom
        .wait_or_reload_for_external_ts(external_ts, cfg.schema_wait_timeout)
        .await;

    match dom.resolve_schema_for_external_ts(external_ts) {
        tidb_infoschema::ExternalTsSchema::Drifted {
            latest_schema_ts,
            latest_version,
        } => {
            core.sctx.external_read.record_classification(
                ExternalReadClassification::SkippedSchemaDrift {
                    external_ts,
                    latest_schema_ts,
                    latest_version,
                },
            );
            return Some(Err(tidb_domain::ErrInfoSchemaChanged.clone()));
        }
        tidb_infoschema::ExternalTsSchema::CachedSnapshot(is) => {
            core.sctx.external_read.cached_info_schema = Some(Arc::clone(&is));
            core.sctx.external_read.used_cached_snapshot_schema = true;
            core.sctx.vars.state.txn_ctx.info_schema = Some(TxnInfoSchema(Arc::clone(&is) as _));
            core.txn_manager.set_txn_info_schema(is);
        }
        tidb_infoschema::ExternalTsSchema::Latest(is) => {
            core.sctx.domain_is = Arc::clone(&is);
            core.sctx.external_read.cached_info_schema = Some(Arc::clone(&is));
            core.sctx.external_read.used_cached_snapshot_schema = false;
            core.sctx.vars.state.txn_ctx.info_schema = Some(TxnInfoSchema(Arc::clone(&is) as _));
            core.txn_manager.set_txn_info_schema(is);
        }
        tidb_infoschema::ExternalTsSchema::Empty => {
            if let Some(is) = dom.info_schema() {
                core.sctx.domain_is = Arc::clone(&is);
                core.sctx.external_read.cached_info_schema = Some(Arc::clone(&is));
                core.sctx.vars.state.txn_ctx.info_schema =
                    Some(TxnInfoSchema(Arc::clone(&is) as _));
                core.txn_manager.set_txn_info_schema(is);
            }
        }
    }

    // Remove any stale MDL table-version entries inserted during failed Attempt 1 so Attempt 2
    // re-locks against the reloaded schema.
    mdl_before.rollback(core);

    if let Err(e) = load_stmt_tables(&core.sctx, stmt).await {
        return Some(Err(e));
    }
    {
        let sc = core.sctx.vars.stmt_ctx();
        let _ = sc.truncate_warnings(warn_count_before);
        let _ = sc
            .extra_warn_handler
            .truncate_warnings(extra_warn_count_before);
    }
    core.reset_plan_ctx();
    Some(Ok(()))
}

/// The boundaries where planning stops when a TiFlash access path is considered: the MPP
/// tasks, TiFlash readers and TiFlash table scans (`DEF.MPP`), and the index merge
/// paths that the extra TiFlash path opens (`generateIndexMergePath` with more than one path,
/// `D10.7`).
const TIFLASH_REPLAN_BLOCKS: [&str; 2] = ["DEF.MPP", "D10.7"];

/// Whether a statement whose `Compile` failed with `err` is planned again with TiKV-only access
/// paths (D05.3 spec §12, ruling R62; temporary until MPP execution is ported). All of: the
/// error is a TiFlash / MPP boundary; a TiFlash access path was kept by the isolation read
/// filter while planning; the effective isolation read engines contain both TiKV and TiFlash
/// (a TiFlash-only setting keeps today's behaviour); MPP is not enforced
/// (`tidb_enforce_mpp`); the statement was not re-planned already.
// glue: TiFlash / MPP boundary re-plan guard (ruling R62, no Go counterpart)
pub(crate) fn should_replan_without_tiflash(
    vars: &SessionVars,
    err: &Error,
    already_replanned: bool,
) -> bool {
    if already_replanned {
        return false;
    }
    let Some(block) = tidb_base::blocked::blocked_by(err) else {
        return false;
    };
    if !TIFLASH_REPLAN_BLOCKS.contains(&block) {
        return false;
    }
    if !vars
        .stmt_ctx()
        .tiflash_access_path_kept
        .load(Ordering::SeqCst)
    {
        return false;
    }
    let engines = vars.get_isolation_read_engines();
    if !engines.contains(&tidb_base::kv::TiKV) || !engines.contains(&tidb_base::kv::TiFlash) {
        return false;
    }
    !vars.is_mpp_enforced()
}

/// Prepares the TiKV-only re-plan: drops the warnings the first planning appended, takes TiFlash
/// out of the effective isolation read engines (as `tidb_isolation_read_engines = 'tikv,tidb'`
/// would; the system variable's value is not changed) and keeps the old set for
/// [`restore_tiflash_replan_engines`].
// glue: TiFlash / MPP boundary re-plan (ruling R62, no Go counterpart)
fn begin_replan_without_tiflash(
    core: &mut SessionCore,
    warn_count_before: i64,
    extra_warn_count_before: i64,
) {
    {
        let sc = core.sctx.vars.stmt_ctx();
        let _ = sc.truncate_warnings(warn_count_before);
        let _ = sc
            .extra_warn_handler
            .truncate_warnings(extra_warn_count_before);
    }
    let engines = &mut core.sctx.vars.state.isolation_read_engines;
    let saved = engines.clone();
    engines.remove(&tidb_base::kv::TiFlash);
    core.sctx.tiflash_replan_saved_engines.get_or_insert(saved);
    core.sctx
        .vars
        .stmt_ctx()
        .tiflash_replanned
        .store(true, Ordering::SeqCst);
    core.reset_plan_ctx();
}

/// Decides the TiKV-only re-plan for a PREPARE or TRACE PLAN whose planning failed with `err`
/// ([`should_replan_without_tiflash`]) and prepares it: `true` when the caller must plan again.
/// Everything the failed pass wrote is put back first, as the other compile retries do.
// glue: TiFlash / MPP boundary re-plan (ruling R62, no Go counterpart)
#[allow(clippy::too_many_arguments)]
fn handle_tiflash_replan_in_prepare(
    core: &mut SessionCore,
    err: &Error,
    already_replanned: &mut bool,
    mdl_before: &MdlRollbackSnapshot,
    warn_count_before: i64,
    extra_warn_count_before: i64,
    preprocess_sub_queries_before: i64,
    duration_preprocess_sub_query_before: i64,
    user_vars_before: &tidb_sessionctx::variable::uservars::UserVars,
    plan_id_before: i32,
    plan_column_id_before: i64,
) -> bool {
    if !should_replan_without_tiflash(&core.sctx.vars, err, *already_replanned) {
        return false;
    }
    *already_replanned = true;
    mdl_before.rollback(core);
    let vars = &mut core.sctx.vars;
    vars.preprocess_sub_queries = preprocess_sub_queries_before;
    vars.duration_preprocess_sub_query = duration_preprocess_sub_query_before;
    vars.state.user_vars.copy_from(user_vars_before);
    vars.state.plan_id.0.store(plan_id_before, Ordering::SeqCst);
    vars.state
        .plan_column_id
        .0
        .store(plan_column_id_before, Ordering::SeqCst);
    vars.state.map_hash_code_to_unique_id_4_extended_col.clear();
    begin_replan_without_tiflash(core, warn_count_before, extra_warn_count_before);
    true
}

/// Puts back the isolation read engines a TiKV-only re-plan replaced (no-op otherwise).
// glue: TiFlash / MPP boundary re-plan (ruling R62, no Go counterpart)
fn restore_tiflash_replan_engines(sctx: &mut SessCtx) {
    if let Some(saved) = sctx.tiflash_replan_saved_engines.take() {
        sctx.vars.state.isolation_read_engines = saved;
    }
}

/// [`DomainAccessor`] wrapper that consults statement-local pinned domain tables first and maps
/// table IDs confirmed absent during an active SIEVE-miss retry to [`LatestTableLookup::NotFound`]
/// (Go's `latestTblExist == false` path).
// glue: adapter for pinned domain tables and dropped-table handling during compile
struct CheckedDomainAccessor {
    inner: Arc<tidb_domain::Domain>,
    nonexistent_tables: std::collections::HashSet<i64>,
    pinned: Option<(i64, Arc<tidb_infoschema::PinnedTables>)>,
}

impl tidb_sessionctx::context::DomainAccessor for CheckedDomainAccessor {
    // glue: delegates to Domain.latest_schema_version
    fn latest_schema_version(&self) -> Option<i64> {
        self.inner.latest_schema_version()
    }

    // glue: checks pinned tables (matching current version), then nonexistent_tables, then Domain
    fn latest_table_by_id_resident(
        &self,
        table_id: i64,
    ) -> tidb_sessionctx::context::LatestTableLookup {
        if let Some((ver, pinned)) = &self.pinned
            && self.inner.latest_schema_version() == Some(*ver)
            && let Some(tbl) = pinned.get_by_id(table_id)
        {
            return tidb_sessionctx::context::LatestTableLookup::Found(Arc::clone(tbl.meta()));
        }
        if self.nonexistent_tables.contains(&table_id) {
            return tidb_sessionctx::context::LatestTableLookup::NotFound;
        }
        self.inner.latest_table_by_id_resident(table_id)
    }

    // glue: checks pinned tables (matching current version), then delegates to Domain
    fn latest_table_by_name_resident(
        &self,
        schema: &tidb_parser::model::CIStr,
        table: &tidb_parser::model::CIStr,
    ) -> tidb_sessionctx::context::LatestTableByNameLookup {
        if let Some((ver, pinned)) = &self.pinned
            && self.inner.latest_schema_version() == Some(*ver)
            && let Some(tbl) = pinned.get_by_name(&schema.l, &table.l)
        {
            return tidb_sessionctx::context::LatestTableByNameLookup::Found(Arc::clone(
                tbl.meta(),
            ));
        }
        self.inner.latest_table_by_name_resident(schema, table)
    }

    // glue: delegates to Domain.latest_schema_by_id
    fn latest_schema_by_id(&self, id: i64) -> Option<Arc<tidb_model::DBInfo>> {
        self.inner.latest_schema_by_id(id)
    }

    // glue: delegates to DomainAccessor::check_admission
    fn check_admission(&self) -> Result<(), Error> {
        tidb_sessionctx::context::DomainAccessor::check_admission(self.inner.as_ref())
    }

    // glue: delegates to DomainAccessor::incompatible_table_error_by_id
    fn incompatible_table_error_by_id(&self, table_id: i64) -> Option<Error> {
        tidb_sessionctx::context::DomainAccessor::incompatible_table_error_by_id(
            self.inner.as_ref(),
            table_id,
        )
    }

    // glue: delegates to DomainAccessor::has_any_enabled_sql_binding
    fn has_any_enabled_sql_binding(&self) -> bool {
        tidb_sessionctx::context::DomainAccessor::has_any_enabled_sql_binding(self.inner.as_ref())
    }

    // glue: delegates to DomainAccessor::sql_binding_candidates
    fn sql_binding_candidates(
        &self,
        exact_digest: Option<&str>,
        fuzzy_digest: Option<&str>,
    ) -> tidb_sessionctx::context::SqlBindingLookup {
        tidb_sessionctx::context::DomainAccessor::sql_binding_candidates(
            self.inner.as_ref(),
            exact_digest,
            fuzzy_digest,
        )
    }

    // glue: delegates to DomainAccessor::record_binding_cache_hit
    fn record_binding_cache_hit(&self) {
        tidb_sessionctx::context::DomainAccessor::record_binding_cache_hit(self.inner.as_ref());
    }

    // glue: delegates to DomainAccessor::note_domain_info_schema_access
    fn note_domain_info_schema_access(&self) {
        tidb_sessionctx::context::DomainAccessor::note_domain_info_schema_access(
            self.inner.as_ref(),
        );
    }

    // glue: delegates to DomainAccessor::log_slow_query
    fn log_slow_query(&self, query: tidb_sessionctx::context::SlowQueryInfo) {
        tidb_sessionctx::context::DomainAccessor::log_slow_query(self.inner.as_ref(), query);
    }

    // glue: delegates to DomainAccessor::show_slow_query
    fn show_slow_query(
        &self,
        show_slow: &tidb_parser::ast::ShowSlow,
    ) -> Vec<tidb_sessionctx::context::SlowQueryInfo> {
        tidb_sessionctx::context::DomainAccessor::show_slow_query(self.inner.as_ref(), show_slow)
    }
}

/// [`DomainAccessor`] wrapper pinned to an immutable cached historical [`InfoSchemaV2`]
/// when `ExternalReadTs::Pinned(ts)` resolves a `CachedSnapshot` from `InfoCache`, ensuring
/// neither MDL checks nor RC `get_latest_index_info` consult a post-`ts` schema.
// glue: historical snapshot DomainAccessor for external read-TS CachedSnapshot compilation
struct SnapshotDomainAccessor {
    snapshot_is: InfoSchemaRef,
    pinned: Option<Arc<tidb_infoschema::PinnedTables>>,
    inner: Arc<tidb_domain::Domain>,
}

impl tidb_sessionctx::context::DomainAccessor for SnapshotDomainAccessor {
    // glue: returns the pinned historical InfoSchema version
    fn latest_schema_version(&self) -> Option<i64> {
        Some(self.snapshot_is.schema_meta_version())
    }

    // glue: resident table-by-id lookup scoped to the pinned historical InfoSchema
    fn latest_table_by_id_resident(
        &self,
        table_id: i64,
    ) -> tidb_sessionctx::context::LatestTableLookup {
        if let Some(pinned) = &self.pinned
            && let Some(tbl) = pinned.get_by_id(table_id)
        {
            return tidb_sessionctx::context::LatestTableLookup::Found(Arc::clone(tbl.meta()));
        }
        let schema_version = self.snapshot_is.schema_meta_version();
        match self.snapshot_is.table_by_id_resident_checked(table_id) {
            Ok(Some(tbl)) => {
                tidb_sessionctx::context::LatestTableLookup::Found(Arc::clone(tbl.meta()))
            }
            Ok(None) => tidb_sessionctx::context::LatestTableLookup::NotFound,
            Err(tidb_infoschema::infoschema_v2::ResidentTableByIdError::NotResident) => {
                tidb_sessionctx::context::LatestTableLookup::NotResident {
                    table_id,
                    schema_version,
                }
            }
            Err(tidb_infoschema::infoschema_v2::ResidentTableByIdError::Incompatible(err)) => {
                tidb_sessionctx::context::LatestTableLookup::Incompatible(err)
            }
        }
    }

    // glue: resident table-by-name lookup scoped to the pinned historical InfoSchema
    fn latest_table_by_name_resident(
        &self,
        schema: &tidb_parser::model::CIStr,
        table: &tidb_parser::model::CIStr,
    ) -> tidb_sessionctx::context::LatestTableByNameLookup {
        if let Some(pinned) = &self.pinned
            && let Some(tbl) = pinned.get_by_name(&schema.l, &table.l)
        {
            return tidb_sessionctx::context::LatestTableByNameLookup::Found(Arc::clone(
                tbl.meta(),
            ));
        }
        let schema_version = self.snapshot_is.schema_meta_version();
        match self.snapshot_is.table_by_name_resident(schema, table) {
            Ok(Some(tbl)) => {
                tidb_sessionctx::context::LatestTableByNameLookup::Found(Arc::clone(tbl.meta()))
            }
            Ok(None) => {
                tidb_sessionctx::context::LatestTableByNameLookup::NotResident { schema_version }
            }
            Err(err) if tidb_base::incompatible_metadata::is_incompatible_metadata(&err) => {
                tidb_sessionctx::context::LatestTableByNameLookup::Incompatible(err)
            }
            Err(_) => tidb_sessionctx::context::LatestTableByNameLookup::NotFound,
        }
    }

    // glue: returns database by ID from the pinned historical InfoSchema
    fn latest_schema_by_id(&self, id: i64) -> Option<Arc<tidb_model::DBInfo>> {
        self.snapshot_is.schema_by_id(id)
    }

    // glue: delegates to DomainAccessor::check_admission
    fn check_admission(&self) -> Result<(), Error> {
        tidb_sessionctx::context::DomainAccessor::check_admission(self.inner.as_ref())
    }

    // glue: delegates to DomainAccessor::incompatible_table_error_by_id
    fn incompatible_table_error_by_id(&self, table_id: i64) -> Option<Error> {
        tidb_sessionctx::context::DomainAccessor::incompatible_table_error_by_id(
            self.inner.as_ref(),
            table_id,
        )
    }

    // glue: delegates to DomainAccessor::has_any_enabled_sql_binding
    fn has_any_enabled_sql_binding(&self) -> bool {
        tidb_sessionctx::context::DomainAccessor::has_any_enabled_sql_binding(self.inner.as_ref())
    }

    // glue: delegates to DomainAccessor::sql_binding_candidates
    fn sql_binding_candidates(
        &self,
        exact_digest: Option<&str>,
        fuzzy_digest: Option<&str>,
    ) -> tidb_sessionctx::context::SqlBindingLookup {
        tidb_sessionctx::context::DomainAccessor::sql_binding_candidates(
            self.inner.as_ref(),
            exact_digest,
            fuzzy_digest,
        )
    }

    // glue: delegates to DomainAccessor::record_binding_cache_hit
    fn record_binding_cache_hit(&self) {
        tidb_sessionctx::context::DomainAccessor::record_binding_cache_hit(self.inner.as_ref());
    }

    // glue: delegates to DomainAccessor::note_domain_info_schema_access
    fn note_domain_info_schema_access(&self) {
        tidb_sessionctx::context::DomainAccessor::note_domain_info_schema_access(
            self.inner.as_ref(),
        );
    }

    // glue: delegates to DomainAccessor::log_slow_query
    fn log_slow_query(&self, query: tidb_sessionctx::context::SlowQueryInfo) {
        tidb_sessionctx::context::DomainAccessor::log_slow_query(self.inner.as_ref(), query);
    }

    // glue: delegates to DomainAccessor::show_slow_query
    fn show_slow_query(
        &self,
        show_slow: &tidb_parser::ast::ShowSlow,
    ) -> Vec<tidb_sessionctx::context::SlowQueryInfo> {
        tidb_sessionctx::context::DomainAccessor::show_slow_query(self.inner.as_ref(), show_slow)
    }
}

// glue: formats ColumnInfo::get_default_value() identically to Go fmt.Sprintf("%v", v) for COM_FIELD_LIST
fn format_column_default_value(val: tidb_model::DefaultValueRef<'_>) -> Option<Vec<u8>> {
    use tidb_base::gostd::json::Value;
    use tidb_model::{AnyValue, DefaultValueRef};
    match val {
        DefaultValueRef::Bytes(b) => Some(b.to_vec()),
        DefaultValueRef::Value(AnyValue::GoString(b)) => Some(b.clone()),
        DefaultValueRef::Value(AnyValue::Value(v)) => match v {
            Value::Null => None,
            Value::Bool(b) => Some(if *b {
                b"true".to_vec()
            } else {
                b"false".to_vec()
            }),
            Value::Int(i) => Some(i.to_string().into_bytes()),
            Value::Number(f) => {
                let mut buf = Vec::new();
                tidb_base::gostd::strconv::append_float(&mut buf, *f, b'g', -1, 64);
                Some(buf)
            }
            Value::String(s) => Some(s.as_bytes().to_vec()),
            other => Some(format!("{other:?}").into_bytes()),
        },
    }
}

impl SessCtx {
    // go: session.GetSessionVars L1
    pub fn get_session_vars(&self) -> &SessionVars {
        &self.vars
    }

    // go: session.GetStore L1
    pub fn get_store(&self) -> Arc<dyn Storage> {
        Arc::clone(&self.store)
    }

    // go: session.GetClient L1
    pub fn get_client(&self) -> Arc<dyn Client> {
        self.store.get_client()
    }

    /// `GetDomainInfoSchema()`: Go wraps it in a `SessionExtendedInfoSchema` with the local
    /// temporary tables (D06.3 T9, D06.4).
    // go: session.GetDomainInfoSchema L2 (no SessionExtendedInfoSchema / temporary tables: D06.3 T9)
    pub fn get_domain_info_schema(&self) -> InfoSchemaRef {
        Arc::clone(&self.domain_is)
    }

    /// `GetInfoSchema()`: the external snapshot schema (when pinned to a cached historical
    /// snapshot), else `SnapshotInfoschema` (`tidb_snapshot` / `tx_read_ts`), else the
    /// transaction's, else the domain's.
    // go: session.GetInfoSchema L2 (no local temporary tables: D06.4)
    pub fn get_info_schema(&self) -> InfoSchemaRef {
        if let Some(is) = &self.external_read.cached_info_schema {
            return Arc::clone(is);
        }
        if let Some(is) = &self.vars.state.snapshot_infoschema
            && let Ok(is) = Arc::clone(&is.0).downcast::<tidb_infoschema::InfoSchemaV2>()
        {
            return is;
        }
        if let Some(is) = &self.vars.state.txn_ctx.info_schema
            && let Ok(is) = Arc::clone(&is.0).downcast::<tidb_infoschema::InfoSchemaV2>()
        {
            return is;
        }
        self.get_domain_info_schema()
    }

    /// Updates external read-TS classification when a streaming row read encounters `9006`.
    // glue: external read-TS streaming runtime error hook (no Go counterpart)
    pub(crate) fn record_external_read_runtime_error(&mut self, err: &Error) {
        self.external_read.record_runtime_error(err);
    }

    /// Returns a shared `Arc<str>` matching `self.vars.current_db` without allocating when
    /// unchanged since the previous statement.
    // glue: zero-alloc current_db interning for SessionView
    fn shared_current_db(&self) -> Arc<str> {
        let mut guard = self.cached_current_db.lock();
        if guard.as_ref() != self.vars.current_db {
            *guard = Arc::from(self.vars.current_db.as_str());
        }
        Arc::clone(&guard)
    }

    /// `GetExplainRowsForPlan(plan)` for the process info, rendered when `EXPLAIN FOR CONNECTION`
    /// first reads it. The reader is another session and may come while or after later statements
    /// run here, so the state of this session that the rows depend on is taken now: the
    /// expression context with the values of the plan cache parameters, and the session variables
    /// that rendering reads. Global variables read through `global_vars_accessor` are not: the
    /// rows show their values at the time of rendering.
    // glue: not a Go port (rs-native-opt: Go renders the rows of every statement, session.go:1441)
    fn explain_rows_for_process_info(&mut self, plan: &CurrentPlan) -> PlanExplainRows {
        use tidb_planner::core::common_plans as cp;
        let expr_ctx = self.expr_ctx();
        let ctx_ref = Arc::clone(&expr_ctx) as tidb_sessionctx::exprctx::ExprContextRef;
        let plan_ctx = tidb_planner::planctx::PlanCtx::new(&mut self.vars, ctx_ref);
        let (plan, is_execute) = match plan {
            CurrentPlan::Physical(plan) if cp::root_has_explain_row(plan) => {
                (Arc::clone(plan), false)
            }
            CurrentPlan::Physical(plan) => {
                let rows = cp::get_explain_rows_for_plan(&plan_ctx, Some(Arc::clone(plan)));
                return PlanExplainRows::rendered(rows);
            }
            CurrentPlan::Execute(execute) => match &execute.plan {
                Some(plan) => (Arc::clone(plan), true),
                None => {
                    let rows = cp::get_explain_rows_for_execute(&plan_ctx, execute);
                    return PlanExplainRows::rendered(rows);
                }
            },
        };
        cp::init_plan_cost_for_explain(&plan_ctx, &plan);
        drop(plan_ctx);

        let vars = &self.vars;
        let sc = vars.stmt_ctx();
        let params = vars.state.plan_cache_params.lock().clone();
        let scalar_sub_queries = vars.state.map_scalar_sub_q.clone();
        let globals = vars.global_vars_accessor.clone();
        let redact = vars.enable_redact_log.clone();
        let late_materialization = vars.enable_late_materialization;
        let mpp_version = vars.mpp_version;
        let cost_model_version = vars.cost_model_version;
        let dynamic_prune = sc.use_dynamic_prune_mode;
        let ignore_id_suffix = sc.ignore_explain_id_suffix;
        PlanExplainRows::deferred(move || {
            let mut vars = SessionVars::new(Box::new(globals.clone()));
            vars.enable_redact_log = redact.clone();
            vars.enable_late_materialization = late_materialization;
            vars.mpp_version = mpp_version;
            vars.cost_model_version = cost_model_version;
            vars.state.map_scalar_sub_q = scalar_sub_queries.clone();
            let sc = vars.stmt_ctx_mut();
            sc.use_dynamic_prune_mode = dynamic_prune;
            sc.ignore_explain_id_suffix = ignore_id_suffix;
            let frozen = expr_ctx.into_static();
            let eval = frozen.get_static_eval_ctx().apply(vec![
                with_param_list(params.all_param_values()),
                with_warn_handler(None),
            ]);
            let frozen = frozen.apply(vec![with_eval_ctx(eval)]);
            let plan_ctx = tidb_planner::planctx::PlanCtx::new(&mut vars, frozen);
            if is_execute {
                let execute = cp::ProcessExecute {
                    plan: Some(Arc::clone(&plan)),
                    params: Arc::new(parking_lot::Mutex::new(params.clone())),
                };
                return cp::get_explain_rows_for_execute(&plan_ctx, &execute);
            }
            cp::get_explain_rows_for_plan(&plan_ctx, Some(Arc::clone(&plan)))
        })
    }

    /// The handles every view of the session shares, built once while the variables keep their
    /// cells.
    // glue: N2 (the session's own handles as sessionexpr reads them)
    fn expr_handles(&self) -> Arc<crate::sessionexpr::SessionHandles> {
        let mut kept = self.expr_handles.lock();
        match kept.as_ref() {
            Some(handles) if handles.are_of(&self.vars) => Arc::clone(handles),
            _ => Arc::clone(kept.insert(crate::sessionexpr::SessionHandles::new(
                &self.vars,
                Arc::clone(&self.store),
                Arc::clone(&self.killer),
                Arc::clone(&self.prefetched_sql_digests),
            ))),
        }
    }

    /// The session's expression context (`sessionexpr.NewExprContext(s)`) over a view of the
    /// session as it is now (spec §8).
    // glue: N2 (sessionexpr over a view of the session, cached across identical snapshots)
    pub fn expr_ctx(&self) -> Arc<crate::sessionexpr::ExprContext> {
        let info_schema = self.get_info_schema();
        let domain_info_schema = self.get_domain_info_schema();
        if self.readonly_user_vars.is_none()
            && let Some(cached) = self.cached_expr_ctx.lock().as_ref()
            && cached.sctx().matches_session(
                &self.vars,
                &info_schema,
                &domain_info_schema,
                self.privilege_manager.as_ref(),
            )
        {
            cached.sctx().follow_current_ts(&self.vars);
            return Arc::clone(cached);
        }
        let readonly = self
            .readonly_user_vars
            .as_ref()
            .filter(|set| !set.is_empty())
            .map(|set| Arc::new(set.clone()));
        let current_db = self.shared_current_db();
        let ctx = crate::sessionexpr::new_expr_context_with_kv_store_prop(
            crate::sessionexpr::SessionView::new_shared(
                &self.vars,
                current_db,
                readonly,
                self.expr_handles(),
                info_schema,
                domain_info_schema,
                self.privilege_manager.clone(),
            ),
            Arc::clone(&self.kv_store_prop),
        );
        if self.readonly_user_vars.is_none() {
            *self.cached_expr_ctx.lock() = Some(Arc::clone(&ctx));
        }
        ctx
    }

    /// Returns the readonly user variable set recorded by the preprocessor
    /// (`pkg/planner/plannersession/context.go:65` `PlanCtxExtended.GetReadonlyUserVarMap`).
    // go: pkg/planner/plannersession/context.go PlanCtxExtended.GetReadonlyUserVarMap L1
    pub fn get_readonly_user_var_map(&self) -> std::collections::HashSet<String> {
        self.readonly_user_vars.clone().unwrap_or_default()
    }

    // go: session.isInternal L1
    pub fn is_internal(&self) -> bool {
        self.vars.in_restricted_sql
    }

    // go: session.GetSQLLabel L1
    pub fn get_sql_label(&self) -> &'static str {
        if self.vars.in_restricted_sql {
            return "internal"; // metrics.LblInternal
        }
        "general" // metrics.LblGeneral
    }

    // go: session.AffectedRows L1
    pub fn affected_rows(&self) -> u64 {
        self.vars.stmt_ctx().affected_rows()
    }

    // go: session.LastMessage L1
    pub fn last_message(&self) -> String {
        self.vars.stmt_ctx().get_message()
    }

    // go: session.Status L1
    pub fn status(&self) -> u16 {
        self.vars.status()
    }

    // go: session.SetValue L1
    pub fn set_value(&mut self, key: &str, value: Box<dyn Any + Send>) {
        self.values.insert(key.to_owned(), value);
    }

    // go: session.Value L1
    pub fn value(&self, key: &str) -> Option<&(dyn Any + Send)> {
        self.values.get(key).map(|v| &**v)
    }

    // go: session.ClearValue L1
    pub fn clear_value(&mut self, key: &str) {
        self.values.remove(key);
    }

    // go: session.SetConnectionID L1
    pub fn set_connection_id(&mut self, conn_id: u64) {
        self.vars.connection_id = conn_id;
        self.killer.conn_id.store(conn_id, Ordering::SeqCst);
    }

    // go: session.SetClientCapability L1
    pub fn set_client_capability(&mut self, capability: u32) {
        self.vars.client_capability = capability;
    }

    // go: session.SetCommandValue L1
    pub fn set_command_value(&mut self, command: u8) {
        self.vars.command_value = command as u32;
    }

    /// The transaction (`Txn(false)`).
    // glue: accessor (Go &s.txn)
    pub fn lazy_txn(&self) -> &LazyTxn {
        &self.txn
    }

    /// `GetPreparedTxnFuture() != nil`.
    // go: session.GetPreparedTxnFuture L1
    pub fn get_prepared_txn_future(&self) -> bool {
        self.txn.valid_or_pending()
    }

    /// PrepareTSFuture uses to try to get ts future.
    ///
    /// `usePipelinedDmlOrWarn` (pipelined DML) is the write path: false.
    // go: session.PrepareTSFuture L1
    pub fn prepare_ts_future(&mut self, future: TxnTsFuture, scope: &str) -> Result<(), Error> {
        if self.txn.valid() {
            return Err(tidb_base::errors::new(
                "cannot prepare ts future when txn is valid",
            ));
        }

        // failpoints assertTSONotRequest / mockGetTSFail: not ported.

        self.txn.change_to_pending(TxnFuture::new(
            future,
            Arc::clone(&self.store),
            scope.to_owned(),
            false,
        ));
        Ok(())
    }

    /// `doCommit`: a read-only transaction (the only kind on this node) is just invalidated.
    // go: session.doCommit L2 (the commit of writes is the write path, blocked-by:X)
    async fn do_commit(&mut self) -> Result<(), Error> {
        if !self.txn.valid() {
            return Ok(());
        }

        let r = if self.txn.is_read_only() {
            // check if the transaction is read-only
            Ok(())
        } else {
            // The read-only / placement checks, cached-table leases, SetOptionsBeforeCommit
            // and the commit with temporary data: the write path (N11 D8).
            // glue: stub, blocked-by:X (committing writes)
            Err(blocked("X", "committing a transaction with writes"))
        };
        self.txn.change_to_invalid();
        self.vars.set_in_txn(false);
        // ClearDiskFullOpt: the disk-full option is a write option.
        r
    }

    /// `doCommitWithRetry` without the manager's `OnTxnEnd` (the caller runs it). A
    /// read-only commit does not fail, so nothing is retried (`CouldRetry` is always false,
    /// D05.4 spec §4).
    // go: session.doCommitWithRetry L2 (no retry: read-only; OnTxnEnd is the caller's)
    async fn do_commit_with_retry(&mut self) -> Result<(), Error> {
        let mut trace_guard = ActiveTraceSpanGuard::enter(self, "session.doCommitWithRetry");
        let se = trace_guard.inner_mut();
        let r = if !se.txn.valid() {
            // If the transaction is invalid, maybe it has already been rolled back by the
            // client.
            Ok(())
        } else {
            let is_pessimistic = se.vars.state.txn_ctx.is_pessimistic;
            let create_time = se.vars.state.txn_ctx.create_time;
            let is_internal = se
                .txn
                .get_option(tidb_kv::option::RequestSourceInternal)
                .and_then(|v| v.downcast_ref::<bool>().copied())
                .unwrap_or(false);
            let err = se.do_commit().await;
            // tryReplaceWriteConflictError / retry: write conflicts (write path).
            // log-skip: session.doCommitWithRetry:819 write-conflict retry is write path
            if let Err(e) = &err
                && !err_is_noisy(e)
            {
                let is_batch_insert = tidb_sessionctx::variable::varsutil::tidb_opt_on(
                    &se.vars.get_system_var("tidb_batch_insert").0,
                );
                let retry_limit = se
                    .vars
                    .get_system_var("tidb_retry_limit")
                    .0
                    .parse::<i64>()
                    .unwrap_or(10);
                let disable_txn_auto_retry = tidb_sessionctx::variable::varsutil::tidb_opt_on(
                    &se.vars.get_system_var("tidb_disable_txn_auto_retry").0,
                );
                tidb_base::log_warn!(
                    "can not retry txn",
                    "label" => se.get_sql_label(),
                    "error" => e,
                    "IsBatchInsert" => is_batch_insert,
                    "IsPessimistic" => se.vars.state.txn_ctx.is_pessimistic,
                    "InRestrictedSQL" => se.vars.in_restricted_sql,
                    "tidb_retry_limit" => retry_limit,
                    "tidb_disable_txn_auto_retry" => disable_txn_auto_retry,
                );
            }
            // recordOnTransactionExecution (`session.go:839-841`, `:4369-4403`): the
            // transaction's duration and its statement count.
            let counter = se.vars.state.txn_ctx.statement_count;
            let dur = create_time
                .and_then(|ct| SystemTime::now().duration_since(ct).ok())
                .unwrap_or_default();
            Self::record_on_transaction_execution(
                err.as_ref().err(),
                counter,
                dur,
                is_pessimistic,
                is_internal,
            );
            if let Err(e) = &err
                && !err_is_noisy(e)
            {
                let finished_txn = se.txn.go_string();
                tidb_base::log_warn!(
                    "commit failed",
                    "finished txn" => finished_txn.as_str(),
                    "error" => e,
                );
            }
            // updateStatsDeltaToCollector: table deltas (write path).
            err
        };
        se.vars
            .set_txn_isolation_level_one_shot_state_for_next_txn();
        se.txn.change_to_invalid();
        se.clean_retry_info();
        drop(trace_guard);
        r
    }

    /// Records transaction execution duration and statement-count metrics on commit/abort
    /// (Go `session.recordOnTransactionExecution`, `pkg/session/session.go:4369-4403`).
    // go: session.recordOnTransactionExecution L2 (duration as std::time::Duration; metric handles via tidb_metrics helpers)
    fn record_on_transaction_execution(
        err: Option<&Error>,
        counter: i32,
        dur: std::time::Duration,
        is_pessimistic: bool,
        is_internal: bool,
    ) {
        tidb_metrics::transaction_ended_scoped(
            dur,
            is_pessimistic,
            if err.is_none() {
                tidb_metrics::TxnEnd::Commit
            } else {
                tidb_metrics::TxnEnd::Abort
            },
            is_internal,
        );
        tidb_metrics::transaction_statement_num(
            counter,
            is_pessimistic,
            err.is_none(),
            is_internal,
        );
    }

    /// `CommitTxn` without the manager's `OnTxnEnd`.
    // go-part: session.CommitTxn
    async fn commit_txn_state(&mut self) -> Result<(), Error> {
        let err = self.do_commit_with_retry().await;
        // commit details / TTL metrics: the write path.
        self.vars.cleanup_txn_ctx();
        self.vars.cleanup_txn_read_ts_if_used();
        err
    }

    /// `RollbackTxn` without the manager's `OnTxnEnd`.
    // go-part: session.RollbackTxn
    pub(crate) fn rollback_txn_state(&mut self) {
        self.rollback_txn_state_in(false);
    }

    /// `RollbackTxn`; `in_close_session`: Go's `ctx.Value(inCloseSession{}) != nil` (from
    /// `Close`), where the closed prepared statements are not cleaned (`Close` withdraws all
    /// of them).
    // go-part: session.RollbackTxn
    fn rollback_txn_state_in(&mut self, in_close_session: bool) {
        if self.txn.valid() {
            tidb_base::terror::log(self.txn.rollback().err().as_ref());
        }
        if !in_close_session {
            self.clean_retry_info();
        }
        self.txn.change_to_invalid();
        self.vars.cleanup_txn_ctx();
        self.vars.cleanup_txn_read_ts_if_used();
        self.vars.set_in_txn(false);
        // metrics.DDLRollbackTempIndexWrite: DDL (delegated).
    }

    /// cleanRetryInfo: removes the prepared statements closed in the transaction (Go keeps
    /// them executable until the transaction ends, `DropPreparedStmt`), and their plans from
    /// the session plan cache when `tidb_enable_prepared_plan_cache` is on. Called from
    /// `doCommitWithRetry` (commit, and the end of an autocommit statement through
    /// `finishStmt` → `CommitTxn`) and `RollbackTxn` (not when the session closes), as Go.
    ///
    /// As Go v8.5.8 (D13.1 tasks, possibly an upstream bug): the cache key is computed from
    /// the first closed statement only, and that same statement is used again for every
    /// later one, so closing several statements in one transaction deletes the first one's
    /// plan each time. The cache holds no plans (`SessionPlanCache`), the keys are recorded.
    // go: session.cleanRetryInfo L1
    pub(crate) fn clean_retry_info(&mut self) {
        if self.vars.state.retry_info.retrying {
            return;
        }

        // defer retryInfo.Clean()
        let dropped = std::mem::take(&mut self.vars.state.retry_info.dropped_prepared_stmt_ids);
        self.vars.state.retry_info.clean();
        if dropped.is_empty() {
            return;
        }

        let plan_cache_enabled = self.vars.enable_prepared_plan_cache;
        let mut cache_key = String::new();
        let mut prepared_obj: Option<PlanCacheStmtRef> = None;
        if plan_cache_enabled {
            let first_stmt_id = dropped[0];
            if let Some(prepared_pointer) = self.vars.state.prepared_stmts.get(&first_stmt_id) {
                prepared_obj = Arc::clone(prepared_pointer)
                    .downcast::<parking_lot::Mutex<PlanCacheStmt>>()
                    .ok();
                if let Some(obj) = &prepared_obj {
                    match session_plan_cache_key(&obj.lock()) {
                        Ok((key, ..)) => cache_key = key,
                        Err(e) => {
                            tidb_base::log_warn!("clean cached plan failed", "error" => &e);
                            return;
                        }
                    }
                }
            }
        }
        for (i, stmt_id) in dropped.into_iter().enumerate() {
            if plan_cache_enabled {
                if i > 0
                    && let Some(obj) = &prepared_obj
                {
                    match session_plan_cache_key(&obj.lock()) {
                        Ok((key, ..)) => cache_key = key,
                        Err(e) => {
                            tidb_base::log_warn!("clean cached plan failed", "error" => &e);
                            return;
                        }
                    }
                }
                if !self.vars.ignore_prepared_cache_close_stmt {
                    // keep the plan in cache
                    self.get_session_plan_cache().delete(&cache_key);
                }
            }
            self.vars.remove_prepared_stmt(stmt_id);
        }
    }

    /// `GetSessionPlanCache()` for a caller that has checked a plan cache is on: the cache,
    /// built by the first call (`plannercore.NewLRUPlanCache`, a stand-in, see
    /// [`SessionPlanCache`]).
    // glue: the lazily built cache of session.GetSessionPlanCache
    pub(crate) fn get_session_plan_cache(&mut self) -> &mut SessionPlanCache {
        self.plan_cache
            .get_or_insert_with(SessionPlanCache::default)
    }

    /// Whether a transaction ended inside a provider call, and clears it.
    // glue: txnmanager.rs module doc
    pub(crate) fn take_txn_end(&mut self) -> Option<()> {
        std::mem::take(&mut self.txn_end).then_some(())
    }

    /// `loadCommonGlobalVariablesIfNeeded`: copies the global values of the session
    /// variables into a session that has not set them, running each variable's SetSession
    /// hook (so e.g. `tidb_enable_prepared_plan_cache` is on as in Go). The bootstrap
    /// branch (`sessionctx.Initing`) does not apply: the new session never bootstraps.
    /// The session cache is the domain's (`GetSessionCache`), handed over by the session's
    /// `GlobalVarAccessor` (the server's reads the loader's sysvar cache of
    /// `mysql.global_variables`, D06.5 spec §8); an accessor without one gets
    /// [`session_cache`]'s stand-in. An error (the cache was never built) leaves the session
    /// unloaded, and the statement fails.
    // go: session.loadCommonGlobalVariablesIfNeeded L2 (domain.GetSessionCache through the accessor, D06.5 spec §8.2)
    #[allow(clippy::collapsible_if)] // Go's nested ifs
    fn load_common_global_variables_if_needed(&mut self) -> Result<(), Error> {
        if self.common_global_loaded {
            return Ok(());
        }
        // log-skip: session.loadCommonGlobalVariablesIfNeeded:4154 bootstrap/upgrade Initing branch does not apply to new session
        self.common_global_loaded = true;
        load_common_global_variables(&mut self.vars)
    }

    /// The coprocessor client's per-session values (`tikv.Variables`, Go's
    /// `SessionVars.KVVars` = `NewVariables(&SQLKiller.Signal)`): the worker's `finished()`
    /// reads the kill signal (spec §2.5).
    // glue: SessionVars.KVVars (tikvstore.NewVariables(&vars.SQLKiller.Signal))
    pub fn copr_vars(&self) -> tidb_store::copr::tikv::Variables {
        tidb_store::copr::tikv::Variables {
            backoff_weight: self.vars.state.kv_vars.back_off_weight as i64,
            killed: Some(self.killer.signal_handle()),
            kill_cancel: Some(self.kill_cancel.clone()),
            exec_details: Some(Arc::clone(&self.kv_exec_details)),
            ru_details: Some(Arc::clone(&self.ru_details)),
        }
    }

    /// Replaces the per-statement `util.ExecDetails` and `util.RUDetails` accumulators with
    /// fresh zeroed instances.
    // glue: fresh util.ExecDetails + util.RUDetails per statement (pkg/server/conn.go:2113, conn_stmt.go:237)
    pub(crate) fn reset_kv_exec_details(&mut self) {
        self.kv_exec_details = Arc::new(tidb_execdetails::clientgo::AtomicExecDetails::default());
        self.ru_details = Arc::new(tidb_execdetails::clientgo::AtomicRUDetails::default());
    }
}

/// Copies the global values of the session variables from `vars.global_vars_accessor` into
/// `vars`, running each variable's `SetSession` hook (used by `Session`).
// glue: shared core of Session::load_common_global_variables_if_needed
#[allow(clippy::collapsible_if)] // Go's nested ifs
pub fn load_common_global_variables(vars: &mut SessionVars) -> Result<(), Error> {
    // Deep copy sessionvar cache
    let session_cache = match vars.global_vars_accessor.session_cache() {
        Some(cache) => cache?,
        None => session_cache(vars)?,
    };
    for (var_name, var_val) in &session_cache {
        if !vars.get_system_var(var_name).1 {
            if let Err(err) = vars.set_system_var_with_relaxed_validation(var_name, var_val) {
                if tidb_sessionctx::variable::error::ErrUnknownSystemVar.equal(&err) {
                    continue; // sessionCache is stale; sysvar has likely been unregistered
                }
                return Err(err);
            }
        }
    }
    // when client set Capability Flags CLIENT_INTERACTIVE, init wait_timeout with interactive_timeout
    if vars.client_capability & tidb_base::mysql::ClientInteractive > 0 {
        // variable.InteractiveTimeout / variable.WaitTimeout
        let (var_val, ok) = vars.get_system_var("interactive_timeout");
        if ok {
            vars.set_system_var("wait_timeout", &var_val)?;
        }
    }
    // `tidb_redact_log` is registered as ScopeGlobal-only (so `session_cache` does not include
    // it); hydrate `SessionVars.enable_redact_log` from the global sysvar at session init so
    // session logs and shadow diagnostics respect global `ON`/`MARKER` settings.
    if let Ok(redact) = vars
        .global_vars_accessor
        .get_global_sys_var("tidb_redact_log")
        && !redact.is_empty()
    {
        vars.enable_redact_log = redact;
    }
    Ok(())
}

/// `domain.GetDomain(s).GetSessionCache()` for an accessor that has no sysvar cache (the
/// unit tests' accessors): the session values of every variable that is not skipped at
/// init, as the domain's `rebuildSysVarCache` builds them from `mysql.global_variables` (a
/// variable without a row keeps its default); a global variable's value comes from the
/// session's `GlobalVarAccessor`, and a session-only variable has its default. The
/// server's accessor hands over the real cache ([`GlobalVarAccessor::session_cache`]).
// glue: stand-in for Domain.GetSessionCache (accessors without the domain's sysvar cache, D06.5 spec §8.2)
fn session_cache(vars: &SessionVars) -> Result<HashMap<String, String>, Error> {
    let mut cache = HashMap::new();
    for sv in tidb_sessionctx::variable::variable::get_sys_vars() {
        if sv.skip_init() {
            continue;
        }
        let val = if sv.has_global_scope() {
            vars.global_vars_accessor.get_global_sys_var(sv.name)?
        } else {
            sv.value.clone()
        };
        cache.insert(sv.name.to_owned(), val);
    }
    Ok(cache)
}

impl SessionCtx for SessCtx {
    // glue: interface method sessionctx.Context.GetSessionVars
    fn get_session_vars(&self) -> &SessionVars {
        &self.vars
    }
    // glue: interface method sessionctx.Context.GetSessionVars (written through the pointer)
    fn get_session_vars_mut(&mut self) -> &mut SessionVars {
        &mut self.vars
    }
    // glue: interface method sessionctx.Context.Txn(false)
    fn txn(&mut self) -> &mut dyn SctxLazyTxn {
        &mut self.txn
    }
    // glue: interface method sessionctx.Context.GetPreparedTxnFuture
    fn has_prepared_txn_future(&self) -> bool {
        self.get_prepared_txn_future()
    }
    // glue: interface method sessionctx.TxnFuture.Wait (LazyTxn.Wait)
    fn wait_prepared_txn_future(&mut self) -> BoxFuture<'_, Result<(), Error>> {
        async move { self.txn.wait(&mut self.vars).await }.boxed()
    }
    // glue: interface method sessionctx.Context.PrepareTSFuture
    fn prepare_ts_future(&mut self, future: TxnTsFuture, scope: &str) -> Result<(), Error> {
        SessCtx::prepare_ts_future(self, future, scope)
    }
    /// The manager's `OnTxnEnd` runs when the provider returns (txnmanager.rs module doc).
    // glue: interface method sessionctx.Context.CommitTxn
    fn commit_txn(&mut self) -> BoxFuture<'_, Result<(), Error>> {
        async move {
            let r = self.commit_txn_state().await;
            self.txn_end = true;
            r
        }
        .boxed()
    }
    // glue: D14.3 TRACE span accessor for isolation.newOracleFuture
    fn trace_span(&self) -> Option<tidb_execdetails::tracing::util::SpanHandle> {
        self.active_trace_span.clone()
    }
    // glue: interface method sessionctx.Context.GetDomainInfoSchema
    // Keeps the statement-start `self.domain_is` snapshot so the transaction, planner,
    // table preloader, and MDL stay on a single consistent schema version even if a DDL
    // advances `Domain` mid-statement, while recording the Go-parity `InfoCache.GetLatest` count.
    fn get_domain_info_schema(&self) -> InfoSchemaRef {
        if let Some(d) = &self.domain {
            d.count_info_schema_read();
        }
        SessCtx::get_domain_info_schema(self)
    }
    // glue: interface method sessionctx.Context.GetStore
    fn get_store(&self) -> Arc<dyn Storage> {
        SessCtx::get_store(self)
    }
    // glue: interface method kv.Storage.GetOracle (D07.1, binding statement ExecDetails via CtxOracle)
    fn get_oracle(&self) -> Arc<dyn Oracle> {
        let ctx = tidb_kv::Context::background()
            .with_kill_cancel(self.kill_cancel.clone())
            .with_exec_details(Arc::clone(&self.kv_exec_details))
            .with_ru_details(Arc::clone(&self.ru_details));
        Arc::new(crate::glue::CtxOracle::new(Arc::clone(&self.oracle), ctx))
    }
    // glue: domain.GetDomain(sctx).GetSnapshotInfoSchema (D06.5)
    fn get_domain_snapshot_info_schema(
        &self,
        snapshot_ts: u64,
    ) -> BoxFuture<'_, Result<InfoSchemaRef, Error>> {
        let domain = self.domain.as_ref().map(Arc::clone);
        async move {
            let Some(domain) = domain else {
                return Err(ErrInternal.gen_with_stack("the session has no domain", vec![]));
            };
            domain.get_snapshot_info_schema(snapshot_ts).await
        }
        .boxed()
    }
    // glue: external read-TS override (no Go counterpart)
    fn external_read_ts(&self) -> Option<ExternalReadTs> {
        self.external_read.config.map(|c| c.mode)
    }
    // glue: cached historical InfoSchema override for external read-TS (no Go counterpart)
    fn external_info_schema(&self) -> Option<InfoSchemaRef> {
        self.external_read
            .cached_info_schema
            .as_ref()
            .map(Arc::clone)
    }
    // glue: record KV plan divergence under ExternalReadTs::ZeroNonKv (no Go counterpart)
    fn note_zero_ts_kv_plan(&mut self) {
        self.external_read
            .record_classification(ExternalReadClassification::MismatchPlanKvUnderZeroTs);
    }
}

impl StaleReadCtx for SessCtx {
    // glue: plannerutil.EvalAstExprWithPlanCtx(sctx.GetPlanCtx(), expr) over the session's expression context
    fn eval_ast_expr_with_plan_ctx(
        &mut self,
        expr: &tidb_parser::ast::Expr,
    ) -> Result<Datum, Error> {
        let ctx = self.expr_ctx();
        tidb_planner::core::expression_rewriter::eval_ast_expr_with_plan_ctx(
            &*ctx,
            Some(&mut self.vars),
            expr,
        )
    }
    // glue: interface method sessionctx.Context.GetExprCtx
    fn get_expr_ctx(&self) -> tidb_sessionctx::exprctx::ExprContextRef {
        self.expr_ctx() as tidb_sessionctx::exprctx::ExprContextRef
    }
}

/// The AST of a prepared statement, taken out of its shared cache entry while the session
/// evaluates the stale read inputs over it (the entry's lock cannot be held across the
/// evaluation's awaits). The nodes stay where they are (the statement is boxed): the
/// processor checks the prefetched values by node address. Put back when dropped, also when
/// the evaluation is cancelled. Nothing else reads the entry meanwhile: the prepared
/// statements are the session's, and the session runs one statement at a time.
// glue: D05.4 stale read spec §2.7 (the prefetch over a prepared statement's AST)
pub(crate) struct TakenPreparedAst {
    prepared: tidb_planner::core::plan_cache_utils::PlanCacheStmtRef,
    stmt: Option<Box<ast::Stmt>>,
}

impl TakenPreparedAst {
    // glue: take the prepared AST out of the cache entry
    pub(crate) fn take(prepared: &tidb_planner::core::plan_cache_utils::PlanCacheStmtRef) -> Self {
        let placeholder = Box::new(ast::Stmt::Commit(Box::default()));
        let stmt = std::mem::replace(&mut prepared.lock().prepared_ast.stmt, placeholder);
        TakenPreparedAst {
            prepared: Arc::clone(prepared),
            stmt: Some(stmt),
        }
    }

    // glue: the taken AST
    pub(crate) fn stmt(&self) -> &ast::Stmt {
        self.stmt
            .as_deref()
            .expect("taken prepared AST present until dropped")
    }
}

impl Drop for TakenPreparedAst {
    // glue: put the prepared AST back
    fn drop(&mut self) {
        if let Some(stmt) = self.stmt.take() {
            self.prepared.lock().prepared_ast.stmt = stmt;
        }
    }
}

impl SessionCore {
    /// The session variables.
    // glue: accessor (Go session.GetSessionVars)
    pub fn vars(&self) -> &SessionVars {
        &self.sctx.vars
    }

    /// The context of the stale read processor's PD / TiKV reads: the oracle's
    /// ([`SessionCtx::get_oracle`]), which the kill signal cancels and whose waits the
    /// statement's execution details count.
    // glue: Go's ctx of the processor's calls (M-GOCTX)
    fn stale_read_kv_ctx(&self) -> tidb_kv::Context {
        let mut ctx = tidb_kv::Context::background()
            .with_kill_cancel(self.sctx.kill_cancel.clone())
            .with_exec_details(Arc::clone(&self.sctx.kv_exec_details))
            .with_ru_details(Arc::clone(&self.sctx.ru_details));
        let trace_info = self.sctx.command_trace_info.lock().clone().or_else(|| {
            (self.sctx.vars.connection_id != 0 || !self.sctx.vars.session_alias.is_empty()).then(
                || tidb_kv::TraceInfo {
                    connection_id: self.sctx.vars.connection_id,
                    session_alias: self.sctx.vars.session_alias.clone(),
                },
            )
        });
        if let Some(info) = trace_info {
            ctx = ctx.with_trace_info(Some(info));
        }
        ctx
    }

    /// The stale read processor inputs of the `Preprocess` run over `stmt` (D05.4 stale read
    /// spec §2.7): the processor calls the walk makes
    /// ([`tidb_planner::core::preprocess::stale_read_call_sites`], on `stmt`'s own nodes),
    /// evaluated where Go evaluates them
    /// ([`tidb_sessiontxn::staleread::prefetch_stale_read_inputs`]); an `EXECUTE`'s prepared
    /// evaluator that refers to an `AS OF` reads it in the prepared AST. The statement's
    /// tables are then loaded into each InfoSchema at a stale read ts, which the planner reads
    /// synchronously (D06.3 spec §11.2).
    // glue: D05.4 stale read prefetch for BeginStmt (top-level and prepared EXECUTE)
    async fn prefetch_begin_stale_read(&mut self, raw: &ast::BeginStmt) {
        use tidb_sessiontxn::staleread::{calculate_as_of_ts_expr, get_external_timestamp};
        let ctx = self.stale_read_kv_ctx();
        let peak_read_ts = self
            .sctx
            .vars
            .state
            .txn_read_ts
            .as_ref()
            .map_or(0, |t| t.peak_txn_read_ts());
        let prefetched = if let Some(as_of) = &raw.as_of {
            match calculate_as_of_ts_expr(&mut self.sctx, &as_of.ts_expr) {
                Ok(start_ts) => {
                    let store = self.sctx.get_store();
                    match tidb_sessionctx::context::validate_snapshot_read_ts(
                        &ctx,
                        store.as_ref(),
                        start_ts,
                        true,
                    )
                    .await
                    {
                        Ok(()) => Some(Ok(start_ts)),
                        Err(err) => Some(Err(err)),
                    }
                }
                Err(err) => Some(Err(err)),
            }
        } else if peak_read_ts == 0
            && self.sctx.vars.enable_external_ts_read
            && !self.sctx.vars.in_restricted_sql
        {
            match get_external_timestamp(self.sctx.vars.stmt_ctx()) {
                Ok(start_ts) => {
                    let store = self.sctx.get_store();
                    match tidb_sessionctx::context::validate_snapshot_read_ts(
                        &ctx,
                        store.as_ref(),
                        start_ts,
                        true,
                    )
                    .await
                    {
                        Ok(()) => Some(Ok(start_ts)),
                        Err(err) => Some(Err(err)),
                    }
                }
                Err(err) => Some(Err(err)),
            }
        } else {
            None
        };
        self.sctx.vars.state.prefetched_begin_stale_ts = prefetched;
    }

    // glue: D05.4 stale read spec §2.7 (the session's prefetch before a Preprocess run)
    pub(crate) async fn prefetch_stale_read_for_preprocess(
        &mut self,
        stmt: &ast::Stmt,
    ) -> Result<tidb_sessiontxn::staleread::StaleReadInputs, Error> {
        use tidb_planner::core::preprocess::{
            StaleReadCallSites, prepared_stale_read_as_of, stale_read_call_sites,
        };
        use tidb_sessiontxn::staleread::{
            ProcessorCalls, StalenessTSEvaluator, prefetch_stale_read_inputs,
        };
        let ctx = self.stale_read_kv_ctx();
        self.sctx.vars.state.prefetched_begin_stale_ts = None;
        if let ast::Stmt::Begin(raw) = stmt {
            self.prefetch_begin_stale_read(raw).await;
            return Ok(Default::default());
        }
        let inputs = match stale_read_call_sites(&self.sctx.vars, stmt) {
            StaleReadCallSites::SelectTables(tables) => {
                if tables.is_empty() {
                    return Ok(Default::default());
                }
                prefetch_stale_read_inputs(
                    &ctx,
                    &mut self.sctx,
                    ProcessorCalls::SelectTables(tables),
                )
                .await
            }
            StaleReadCallSites::ExecutePrepared(prepared) => {
                let evaluator = prepared.lock().snapshot_ts_evaluator.clone();
                if let Some(StalenessTSEvaluator::AsOf { table_ordinal }) = evaluator {
                    let taken = TakenPreparedAst::take(&prepared);
                    let as_of =
                        prepared_stale_read_as_of(&self.sctx.vars, taken.stmt(), table_ordinal);
                    prefetch_stale_read_inputs(
                        &ctx,
                        &mut self.sctx,
                        ProcessorCalls::ExecutePrepared { evaluator, as_of },
                    )
                    .await
                } else {
                    prefetch_stale_read_inputs(
                        &ctx,
                        &mut self.sctx,
                        ProcessorCalls::ExecutePrepared {
                            evaluator,
                            as_of: None,
                        },
                    )
                    .await
                }
            }
        };
        if let Some(load) = self.load_stale_read_tables(stmt, &inputs) {
            load.await?;
        }
        Ok(inputs)
    }

    /// The plan cache's step 4 asked for its stale read inputs
    /// ([`tidb_planner::core::plan_cache::is_plan_cache_needs_stale_read_inputs`]): they are
    /// evaluated over the prepared AST of `execute` (the nodes that `Preprocess` walks) and
    /// handed to the statement's [`tidb_planner::core::plan_cache::PlanCacheStaleRead`].
    // glue: D05.4 stale read spec §2.7 (the prefetch of the plan cache's Preprocess)
    async fn prefetch_plan_cache_stale_read(&mut self, execute: &ast::Stmt) -> Result<(), Error> {
        use tidb_planner::core::preprocess::{StaleReadCallSites, stale_read_call_sites};
        use tidb_sessiontxn::staleread::{ProcessorCalls, prefetch_stale_read_inputs};
        let internal = |msg: &'static str| ErrInternal.gen_with_stack(msg, vec![]);
        let (ast::Stmt::Execute(exec_stmt), Some(slot)) =
            (execute, self.sctx.plan_cache_stale_read.clone())
        else {
            return Err(internal(
                "stale read: the plan cache asked for inputs outside an EXECUTE compile",
            ));
        };
        let prepared = get_prepared_stmt(exec_stmt, &self.sctx.vars)?;
        let ctx = self.stale_read_kv_ctx();
        let inputs = {
            let taken = TakenPreparedAst::take(&prepared);
            if let ast::Stmt::Begin(raw) = taken.stmt() {
                self.prefetch_begin_stale_read(raw).await;
                slot.lock().begin_prefetched = true;
                return Ok(());
            }
            let StaleReadCallSites::SelectTables(tables) =
                stale_read_call_sites(&self.sctx.vars, taken.stmt())
            else {
                return Err(internal("stale read: a prepared statement is an EXECUTE"));
            };
            prefetch_stale_read_inputs(&ctx, &mut self.sctx, ProcessorCalls::SelectTables(tables))
                .await
        };
        if let Some(load) = self.load_stale_read_tables(execute, &inputs) {
            load.await?;
        }
        slot.lock().inputs = Some(inputs);
        Ok(())
    }

    /// Loads the tables of `stmt` into each InfoSchema of `inputs` (the InfoSchemas at the
    /// stale read ts the processor may select), as [`load_stmt_tables`] does for the
    /// session's InfoSchema.
    // glue: the table loads before planning (D06.3 spec §11.2) for a stale read's InfoSchema
    fn load_stale_read_tables(
        &self,
        stmt: &ast::Stmt,
        inputs: &tidb_sessiontxn::staleread::StaleReadInputs,
    ) -> Option<impl std::future::Future<Output = Result<(), Error>> + Send + use<>> {
        let targets: Vec<InfoSchemaRef> = inputs.info_schemas().map(Arc::clone).collect();
        (!targets.is_empty()).then(|| load_stmt_tables_into(&self.sctx, stmt, targets))
    }

    /// The provider switch of `updateStateFromStaleReadProcessor` (Go, preprocess.go):
    /// `txnManager.EnterNewTxn(EnterNewTxnWithReplaceProvider,
    /// NewStalenessTxnContextProvider(sctx, ts, is))` then
    /// `txnManager.OnStmtStart(GetCurrentStmt())`. With the InfoSchema given, the provider's
    /// `OnInitialize` reads nothing, so the call completes at once; a pending call would be a
    /// defect (an internal error), never a wait.
    // go-part: pkg/planner/core/preprocess.go preprocessor.updateStateFromStaleReadProcessor (the transaction manager calls; the processor state is the planner's)
    pub(crate) fn enter_new_txn_with_stale_read_provider_sync(
        &mut self,
        ts: u64,
        is: InfoSchemaRef,
        current_stmt: &ast::Stmt,
    ) -> Result<(), Error> {
        let new_txn_request = EnterNewTxnRequest {
            tp: EnterNewTxnType::EnterNewTxnWithReplaceProvider,
            provider: Some(Box::new(
                tidb_sessiontxn::staleread::new_staleness_txn_context_provider(ts, Some(is)),
            )),
            txn_mode: String::new(),
            causal_consistency_only: false,
            stale_read_ts: 0,
        };
        match self
            .txn_manager
            .enter_new_txn(&mut self.sctx, new_txn_request)
            .now_or_never()
        {
            Some(res) => res?,
            None => {
                return Err(ErrInternal.gen_with_stack(
                    "stale read: the staleness provider's OnInitialize did not complete",
                    vec![],
                ));
            }
        }
        self.txn_manager
            .on_stmt_start(&mut self.sctx, Some(current_stmt))
    }

    /// `Txn(true)`: activates the transaction through the manager.
    // go: session.Txn L2 (returns the session's LazyTxn after activation; no memory footprint hook)
    pub async fn txn(&mut self, active: bool) -> Result<&LazyTxn, Error> {
        if !active {
            return Ok(&self.sctx.txn);
        }
        self.txn_manager.activate_txn(&mut self.sctx).await?;
        // SetMemoryFootprintChangeHook: the memory of writes (write path).
        Ok(&self.sctx.txn)
    }

    // go: session.CommitTxn L2 (the manager's OnTxnEnd after the cleanup; no commit details: read-only)
    pub async fn commit_txn(&mut self) -> Result<(), Error> {
        let mut trace_guard = ActiveTraceSpanGuard::enter(self, "session.CommitTxn");
        let core = trace_guard.inner_mut();
        core.snapshot_external_read_provider_metrics();
        let r = core.sctx.commit_txn_state().await;
        core.txn_manager.on_txn_end(&core.sctx);
        drop(trace_guard);
        r
    }

    // go: session.RollbackTxn L1
    pub fn rollback_txn(&mut self) {
        let _trace_region = tidb_execdetails::tracing::util::start_region(
            self.sctx.active_trace_span.as_ref(),
            "session.RollbackTxn",
        );
        self.snapshot_external_read_provider_metrics();
        self.sctx.rollback_txn_state();
        self.txn_manager.on_txn_end(&self.sctx);
    }

    /// Captures the current provider's `ReadTsSource` and TSO request count before
    /// `on_txn_end` clears the provider.
    // glue: external read-TS provider metric capture (no Go counterpart)
    pub(crate) fn snapshot_external_read_provider_metrics(&mut self) {
        if self.sctx.external_read.config.is_none() {
            return;
        }
        let src = self.txn_manager.read_ts_source(&self.sctx);
        let tso = self.txn_manager.stmt_tso_requests();
        self.sctx.external_read.capture_provider_metrics(src, tso);
    }

    /// Finalizes `last_external_read_report` for the current statement if external read-TS
    /// mode is enabled.
    // glue: external read-TS report finalization (no Go counterpart)
    pub(crate) fn finalize_external_read_report(&mut self, err: Option<&Error>) {
        if self.sctx.external_read.config.is_none() {
            return;
        }
        let src = self.txn_manager.read_ts_source(&self.sctx);
        let tso = self.txn_manager.stmt_tso_requests();
        let synced_ts = self.sctx.domain.as_ref().map(|d| d.synced_ts());
        self.sctx
            .external_read
            .finalize_report(src, tso, err, synced_ts);
    }

    /// Resolves schema alignment in memory (`InfoCache`, zero TiKV reads) before starting a
    /// statement pinned to `ExternalReadTs::Pinned(ts)`.
    // glue: external read-TS pre-statement schema drift check (no Go counterpart)
    pub(crate) fn resolve_external_schema_before_stmt(&mut self) -> Result<(), Error> {
        let Some(cfg) = self.sctx.external_read.config else {
            return Ok(());
        };
        let ExternalReadTs::Pinned(external_ts) = cfg.mode else {
            return Ok(());
        };
        let Some(dom) = self.sctx.domain.as_ref().map(Arc::clone) else {
            return Ok(());
        };
        match dom.resolve_schema_for_external_ts(external_ts) {
            tidb_infoschema::ExternalTsSchema::Empty => Ok(()),
            tidb_infoschema::ExternalTsSchema::Latest(is) => {
                self.sctx.domain_is = Arc::clone(&is);
                self.sctx.external_read.cached_info_schema = Some(Arc::clone(&is));
                self.sctx.vars.state.txn_ctx.info_schema =
                    Some(TxnInfoSchema(Arc::clone(&is) as _));
                self.txn_manager.set_txn_info_schema(is);
                Ok(())
            }
            tidb_infoschema::ExternalTsSchema::CachedSnapshot(is) => {
                self.sctx.external_read.cached_info_schema = Some(is);
                self.sctx.external_read.used_cached_snapshot_schema = true;
                Ok(())
            }
            tidb_infoschema::ExternalTsSchema::Drifted {
                latest_schema_ts,
                latest_version,
            } => {
                self.sctx.external_read.record_classification(
                    ExternalReadClassification::SkippedSchemaDrift {
                        external_ts,
                        latest_schema_ts,
                        latest_version,
                    },
                );
                self.sctx.external_read.finalize_report(
                    Some(ReadTsSource::External(external_ts)),
                    0,
                    None,
                    Some(dom.synced_ts()),
                );
                Err(tidb_domain::ErrInfoSchemaChanged.clone())
            }
        }
    }

    /// RefreshTxnCtx implements context.RefreshTxnCtx interface.
    // go: session.RefreshTxnCtx L2 (no commit details / stats delta: read-only)
    pub async fn refresh_txn_ctx(&mut self) -> Result<(), Error> {
        self.sctx.do_commit().await?;

        // updateStatsDeltaToCollector: the write path.

        tidb_sessiontxn::new_txn(self).await
    }

    /// rollbackOnError makes sure the next statement starts a new transaction with the latest
    /// InfoSchema.
    // go: session.rollbackOnError L1
    pub fn rollback_on_error(&mut self) {
        if !self.sctx.vars.in_txn() {
            self.rollback_txn();
        }
    }

    /// PrepareTxnCtx begins a transaction, and creates a new transaction context.
    // go: session.PrepareTxnCtx L2 (omits BulkDMLEnabled: write path)
    pub async fn prepare_txn_ctx(&mut self) -> Result<(), Error> {
        if self.sctx.txn.valid_or_pending() {
            return Ok(());
        }

        let vars = &self.sctx.vars;
        let mut txn_mode = Optimistic;
        let pessimistic_auto_commit = tidb_base::config::get_global_config()
            .pessimistic_txn
            .pessimistic_auto_commit
            .load();
        if (!vars.is_autocommit() || pessimistic_auto_commit) && vars.txn_mode == Pessimistic {
            // (... && !BulkDMLEnabled: pipelined DML is the write path, never enabled.)
            txn_mode = Pessimistic;
        }

        if vars.state.retry_info.retrying {
            txn_mode = Pessimistic;
        }

        self.txn_manager
            .enter_new_txn(
                &mut self.sctx,
                EnterNewTxnRequest {
                    tp: EnterNewTxnType::EnterNewTxnBeforeStmt,
                    provider: None,
                    txn_mode: txn_mode.to_owned(),
                    causal_consistency_only: false,
                    stale_read_ts: 0,
                },
            )
            .await
    }

    // go: session.onTxnManagerStmtStartOrRetry L1
    pub(crate) fn on_txn_manager_stmt_start_or_retry(
        &mut self,
        node: &ast::Stmt,
    ) -> Result<(), Error> {
        if self.sctx.vars.state.retry_info.retrying {
            return self.txn_manager.on_stmt_retry(&mut self.sctx);
        }
        self.txn_manager.on_stmt_start(&mut self.sctx, Some(node))
    }

    /// Internal statements read the request source from `internal_request_source` (mirroring Go
    /// `kv.WithInternalSourceType` / `kv.RequestSourceKey`).
    // go: session.setRequestSource L2 (internal source carried on SessCtx instead of context.Context)
    fn set_request_source(&mut self, stmt_label: &str, stmt_text: &str) {
        if !self.sctx.is_internal() {
            let mut label = stmt_label.to_owned();
            if self.sctx.txn.valid() {
                if SctxLazyTxn::is_pipelined(&self.sctx.txn) {
                    label = "pdml".to_owned();
                }
                SctxLazyTxn::set_option(
                    &mut self.sctx.txn,
                    tidb_kv::option::RequestSourceType,
                    Box::new(label.clone()),
                );
            }
            self.sctx.vars.request_source_type = label;
            return;
        }
        if let Some(src) = self.sctx.internal_request_source {
            let label = src.to_owned();
            if self.sctx.txn.valid() {
                SctxLazyTxn::set_option(
                    &mut self.sctx.txn,
                    tidb_kv::option::RequestSourceType,
                    Box::new(label.clone()),
                );
            }
            self.sctx.vars.request_source_type = label;
            return;
        }
        tidb_base::log_warn!(
            "unexpected no source type context, if you see this warning, the `RequestSourceTypeKey` is missing in the context",
            "internal" => self.sctx.is_internal(),
            "sql" => stmt_text,
        );
    }

    /// SetProcessInfo sets the process info of the session (SHOW PROCESSLIST, KILL,
    /// `EXPLAIN FOR CONNECTION`, and the expensive query checker).
    // go: session.SetProcessInfo L2 (omits RunawayChecker field not yet on ProcessInfo)
    pub fn set_process_info(
        &mut self,
        sql: &str,
        t: SystemTime,
        command: u8,
        max_execution_time: u64,
    ) {
        if let Some(args) = self.sctx.process.as_mut() {
            assign_str(&mut args.sql, sql);
            args.time = t;
            args.command = command;
            args.max_execution_time = max_execution_time;
        } else {
            self.sctx.process = Some(ProcessArgs {
                sql: sql.to_owned(),
                time: t,
                command,
                max_execution_time,
            });
        }

        let current_plan = self.sctx.current_plan.clone().map(|plan| match plan {
            CurrentPlan::Physical(plan) => match plan
                .as_any()
                .downcast_ref::<tidb_planner::core::common_plans::Explain>(
            ) {
                Some(ex) if ex.analyze && ex.target_plan.is_some() => {
                    CurrentPlan::Physical(ex.target_plan.clone().expect("checked above"))
                }
                _ => CurrentPlan::Physical(plan),
            },
            execute => execute,
        });
        let plan_explain_rows = current_plan
            .as_ref()
            .map(|plan| Arc::new(self.sctx.explain_rows_for_process_info(plan)));
        let plan_any: Option<Arc<dyn std::any::Any + Send + Sync>> =
            current_plan.map(|plan| match plan {
                CurrentPlan::Physical(plan) => Arc::new(plan) as _,
                CurrentPlan::Execute(execute) => execute as _,
            });

        let vars = &self.sctx.vars;
        let sc = vars.stmt_ctx();
        let mut cur_txn_start_ts = 0;
        let mut cur_txn_create_time = None;
        if command != tidb_base::mysql::ComSleep || vars.in_txn() {
            cur_txn_start_ts = vars.state.txn_ctx.start_ts;
            cur_txn_create_time = vars.state.txn_ctx.create_time;
        }
        if vars.snapshot_ts != 0 {
            cur_txn_start_ts = vars.snapshot_ts;
        }
        if let Some(ext_ts) = self
            .sctx
            .external_read
            .config
            .and_then(|c| c.mode.pinned_ts())
            && (cur_txn_start_ts == 0 || ext_ts < cur_txn_start_ts)
        {
            cur_txn_start_ts = ext_ts;
        }
        let oom_alarm_variables_info = self.get_oom_alarm_variables_info();
        let state = vars.status();
        let affected_rows = sc.affected_rows();
        let (_, digest_obj) = sc.sql_digest();
        let digest_str = digest_obj.string();
        // GetStatsInfo: an Execute plan is not a physical plan and gives none.
        let current_plan = match &self.sctx.current_plan {
            Some(CurrentPlan::Physical(plan)) => Some(plan),
            _ => None,
        };
        let cursor_tracker = &self.sctx.cursor_tracker;

        self.sctx.process_info.update_in_place_or_cow(
            |pi| {
                // Rule (c): preserve `time` ONLY when both `info` and `command` match.
                if pi.info != sql || pi.command != command {
                    pi.time = t;
                }
                // Rule (a): ALWAYS reset `expensive_log_time` per statement.
                pi.expensive_log_time.store(None);
                // Rule (b): carry `expensive_txn_log_time` ONLY across same non-zero txn.
                if !(pi.cur_txn_start_ts != 0 && pi.cur_txn_start_ts == cur_txn_start_ts) {
                    pi.expensive_txn_log_time.store(None);
                }

                pi.id = vars.connection_id;
                if let Some(u) = &vars.user {
                    assign_str(&mut pi.user, &u.username);
                    assign_str(&mut pi.host, &u.hostname);
                }
                if !vars.port.is_empty() {
                    assign_str(&mut pi.port, &vars.port);
                }
                assign_str(&mut pi.db, &vars.current_db);
                pi.command = command;
                pi.state = state;
                assign_str(&mut pi.info, sql);
                assign_str(&mut pi.digest, digest_str);
                pi.max_execution_time = max_execution_time;
                assign_str(&mut pi.redact_sql, &vars.enable_redact_log);
                assign_str(&mut pi.session_alias, &vars.session_alias);
                assign_str(&mut pi.resource_group_name, &sc.resource_group_name);
                pi.cur_txn_start_ts = cur_txn_start_ts;
                pi.cur_txn_create_time = cur_txn_create_time;
                if !pi
                    .cursor_tracker
                    .as_ref()
                    .is_some_and(|p| Arc::ptr_eq(p, cursor_tracker))
                {
                    pi.cursor_tracker = Some(Arc::clone(cursor_tracker));
                }
                pi.stmt_ctx = None;
                pi.has_stmt_ctx = true;
                if !pi
                    .mem_tracker
                    .as_ref()
                    .is_some_and(|p| Arc::ptr_eq(p, &vars.mem_root))
                {
                    pi.mem_tracker = Some(Arc::clone(&vars.mem_root));
                }
                if !pi
                    .disk_tracker
                    .as_ref()
                    .is_some_and(|p| Arc::ptr_eq(p, &vars.disk_root))
                {
                    pi.disk_tracker = Some(Arc::clone(&vars.disk_root));
                }
                if command == tidb_base::mysql::ComSleep {
                    pi.sql_cpu_usage = None;
                } else if !pi
                    .sql_cpu_usage
                    .as_ref()
                    .is_some_and(|p| Arc::ptr_eq(p, &vars.sql_cpu_usages))
                {
                    pi.sql_cpu_usage = Some(Arc::clone(&vars.sql_cpu_usages));
                }
                // Store the last valid plan when `plan_any` is None so `EXPLAIN FOR CONNECTION`
                // can inspect the last completed query's plan and runtime stats (Go session.go:1465).
                if let Some(p_any) = plan_any.as_ref() {
                    pi.plan = Some(Arc::clone(p_any));
                    pi.plan_explain_rows = plan_explain_rows.clone();
                    match (&mut pi.runtime_stats_coll, &sc.runtime_stats_coll) {
                        (Some(cur), Some(next)) if Arc::ptr_eq(cur, next) => {}
                        (dst, src) => *dst = src.clone(),
                    }
                } else if !(pi.plan.is_some()
                    && pi.plan_explain_rows.as_ref().is_some_and(|r| !r.is_empty()))
                {
                    pi.plan = None;
                    pi.plan_explain_rows = None;
                    match (&mut pi.runtime_stats_coll, &sc.runtime_stats_coll) {
                        (Some(cur), Some(next)) if Arc::ptr_eq(cur, next) => {}
                        (dst, src) => *dst = src.clone(),
                    }
                }
                if !pi
                    .sync_exec_details
                    .as_ref()
                    .is_some_and(|p| Arc::ptr_eq(p, &sc.sync_exec_details))
                {
                    pi.sync_exec_details = Some(Arc::clone(&sc.sync_exec_details));
                }
                pi.in_restricted_sql = sc.in_restricted_sql;
                pi.affected_rows = affected_rows;
                sc.copy_table_ids_into(&mut pi.table_ids);
                sc.copy_index_names_into(&mut pi.index_names);
                write_stats_info_into(current_plan, &mut pi.stats_info);
                pi.oom_alarm_variables_info = oom_alarm_variables_info.clone();
                pi.runaway_checker = sc.runaway_checker.clone();
            },
            |old_pi| {
                let sql_cpu_usage = if command == tidb_base::mysql::ComSleep {
                    None
                } else {
                    Some(Arc::clone(&vars.sql_cpu_usages))
                };
                let time = match old_pi {
                    Some(old) if old.info == sql && old.command == command => old.time,
                    _ => t,
                };
                let (user, host) = match &vars.user {
                    Some(u) => (u.username.clone(), u.hostname.clone()),
                    None => match old_pi {
                        Some(old) => (old.user.clone(), old.host.clone()),
                        None => (String::new(), String::new()),
                    },
                };
                let port = if !vars.port.is_empty() {
                    vars.port.clone()
                } else {
                    old_pi.map(|old| old.port.clone()).unwrap_or_default()
                };
                let (plan, explain_rows, runtime_stats_coll) = if plan_any.is_some() {
                    (
                        plan_any.clone(),
                        plan_explain_rows.clone(),
                        sc.runtime_stats_coll.clone(),
                    )
                } else if let Some(old) = old_pi
                    && old.plan.is_some()
                    && old
                        .plan_explain_rows
                        .as_ref()
                        .is_some_and(|r| !r.is_empty())
                {
                    (
                        old.plan.clone(),
                        old.plan_explain_rows.clone(),
                        old.runtime_stats_coll.clone(),
                    )
                } else {
                    (None, None, sc.runtime_stats_coll.clone())
                };
                let mut stats_info = String::new();
                write_stats_info_into(current_plan, &mut stats_info);
                ProcessInfo {
                    id: vars.connection_id,
                    user,
                    host,
                    port,
                    db: vars.current_db.clone(),
                    command,
                    plan,
                    plan_explain_rows: explain_rows,
                    time,
                    state,
                    info: sql.to_owned(),
                    digest: digest_str.to_owned(),
                    max_execution_time,
                    redact_sql: vars.enable_redact_log.clone(),
                    session_alias: vars.session_alias.clone(),
                    resource_group_name: sc.resource_group_name.clone(),
                    cur_txn_start_ts,
                    cur_txn_create_time,
                    cursor_tracker: Some(Arc::clone(cursor_tracker)),
                    expensive_log_time: AtomicUnixTime::none(),
                    expensive_txn_log_time: AtomicUnixTime::from_option(
                        old_pi
                            .filter(|old| {
                                old.cur_txn_start_ts != 0
                                    && old.cur_txn_start_ts == cur_txn_start_ts
                            })
                            .and_then(|old| old.expensive_txn_log_time.load()),
                    ),
                    // Keep vars.stmt_ctx unshared (strong_count == 1) so Compiler/PlanBuilder/ExecStmt
                    // can continue calling vars.stmt_ctx_mut().
                    stmt_ctx: None,
                    has_stmt_ctx: true,
                    mem_tracker: Some(Arc::clone(&vars.mem_root)),
                    disk_tracker: Some(Arc::clone(&vars.disk_root)),
                    sql_cpu_usage,
                    runtime_stats_coll,
                    sync_exec_details: Some(Arc::clone(&sc.sync_exec_details)),
                    in_restricted_sql: sc.in_restricted_sql,
                    affected_rows,
                    table_ids: sc.table_ids(),
                    index_names: sc.index_names(),
                    stats_info,
                    oom_alarm_variables_info: oom_alarm_variables_info.clone(),
                    runaway_checker: sc.runaway_checker.clone(),
                }
            },
        );
        if command == tidb_base::mysql::ComSleep {
            self.sctx.current_plan = None;
        }
    }
}

/// `session.currentPlan`: Go's `base.Plan` is a physical plan or the `Execute` plan of an
/// `EXECUTE` statement, which is not a physical plan here.
#[derive(Clone)]
pub(crate) enum CurrentPlan {
    Physical(Plan),
    Execute(Arc<tidb_planner::core::common_plans::ProcessExecute>),
}

/// Formats `plannercore.GetStatsInfo(plan)` into `dst` (`table:pseudo` when version == 0,
/// else `table:<version>`, comma-separated), reusing `dst`'s buffer.
// go-part: pkg/planner/core/util.go GetStatsInfo + pkg/util/util.go GenLogFields
fn write_stats_info_into(plan: Option<&Plan>, dst: &mut String) {
    dst.clear();
    let Some(plan) = plan else {
        return;
    };
    let Ok(stats_infos) =
        tidb_base::panic_guard::catch_unwind_silent(std::panic::AssertUnwindSafe(|| {
            tidb_planner::core::util::get_stats_info(Some(plan.as_ref()))
        }))
    else {
        return;
    };
    if stats_infos.is_empty() {
        return;
    }
    let mut entries: Vec<(&String, &u64)> = stats_infos.iter().collect();
    entries.sort_unstable_by_key(|(a, _)| *a);
    for (i, (k, v)) in entries.into_iter().enumerate() {
        if i > 0 {
            dst.push(',');
        }
        dst.push_str(k);
        dst.push(':');
        if *v == 0 {
            dst.push_str("pseudo");
        } else {
            use std::fmt::Write as _;
            let _ = write!(dst, "{v}");
        }
    }
}

/// The getters of the session's contexts and of the server's objects that blocks not ported
/// yet provide (spec §1.2). The planning context is not among them: the planner gets a
/// `PlanCtx` (N2) built from `SessionContext::get_plan_ctx`.
impl SessionCore {
    /// `GetDistSQLCtx()`: the `DistSQLContext` of the coprocessor reads (its KV variables are
    /// [`SessCtx::copr_vars`]).
    // go: session.GetDistSQLCtx L2 (omits Top SQL KvExecCounter and DEF.MPP TiFlash fields; passes stmt mem_tracker until A1 session tracker lands, D07.3 spec §7 item 18)
    pub fn get_dist_sql_ctx(&self) -> Arc<tidb_sessionctx::distsql_ctx::DistSQLContext> {
        let vars = &self.sctx.vars;
        let sc = vars.stmt_ctx();
        sc.get_or_init_dist_sql_from_cache(|| {
            let client = self.sctx.store_wired.then(|| self.sctx.get_client());
            let warn_handler: tidb_base::contextutil::WarnAppenderRef = sc.warn_handler();
            Arc::new(tidb_sessionctx::distsql_ctx::DistSQLContext {
                warn_handler: Some(warn_handler),
                in_restricted_sql: sc.in_restricted_sql,
                client,
                enabled_rate_limit_action: vars.enabled_rate_limit_action,
                enable_chunk_rpc: vars.enable_chunk_rpc,
                original_sql: sc.original_sql.clone(),
                kv_vars: self.sctx.copr_vars(),
                session_mem_tracker: Some(Arc::clone(&vars.mem_root)),
                location: sc.time_zone(),
                runtime_stats_coll: sc.runtime_stats_coll.clone(),
                sql_killer: Some(Arc::clone(&self.sctx.killer)),
                kill_cancel: Some(self.sctx.kill_cancel.clone()),
                cpu_usage: Arc::clone(&vars.sql_cpu_usages),
                err_ctx: sc.err_ctx(),
                dist_sql_concurrency: vars.dist_sql_scan_concurrency() as isize,
                replica_read_type: vars.get_replica_read(),
                weak_consistency: sc.weak_consistency,
                rc_check_ts: sc.rc_check_ts,
                not_fill_cache: sc.not_fill_cache,
                task_id: sc.task_id,
                priority: sc.priority,
                resource_group_tagger: Some(sc.get_resource_group_tagger()),
                enable_paging: vars.enable_paging,
                min_paging_size: vars.min_paging_size as isize,
                max_paging_size: vars.max_paging_size as isize,
                request_source_type: vars.request_source_type.clone(),
                explicit_request_source_type: vars.explicit_request_source_type.clone(),
                store_batch_size: vars.store_batch_size as isize,
                resource_group_name: sc.resource_group_name.clone(),
                load_based_replica_read_threshold: std::time::Duration::from_nanos(
                    vars.load_based_replica_read_threshold.max(0) as u64,
                ),
                runaway_checker: sc.runaway_checker.clone(),
                tikv_client_read_timeout: vars.get_tikv_client_read_timeout(),
                replica_closest_read_threshold: vars.replica_closest_read_threshold,
                connection_id: vars.connection_id,
                session_alias: vars.session_alias.clone(),
                exec_details: Arc::clone(&sc.sync_exec_details),
                kv_exec_details: Some(Arc::clone(&self.sctx.kv_exec_details)),
                ru_details: Some(Arc::clone(&self.sctx.ru_details)),
                kv_exec_counter: sc.kv_exec_counter(),
                try_cop_lite_worker: Arc::new(std::sync::atomic::AtomicU32::new(0)),
            })
        })
    }

    /// `GetBuildPBCtx()` returns the context used in `PhysicalPlan.ToPB`.
    // go: session.GetBuildPBCtx L1
    pub fn get_build_pb_ctx(&self) -> Arc<tidb_sessionctx::planctx::BuildPBContext> {
        let vars = &self.sctx.vars;
        let sc = vars.stmt_ctx();
        let cached = sc.get_or_init_build_pb_ctx_from_cache(|| {
            Arc::new(tidb_sessionctx::planctx::BuildPBContext {
                expr_ctx: self.sctx.expr_ctx() as tidb_sessionctx::exprctx::BuildContextRef,
                client: self.sctx.get_client(),
                tiflash_fast_scan: vars.tiflash_fast_scan,
                tiflash_fine_grained_shuffle_batch_size: vars
                    .tiflash_fine_grained_shuffle_batch_size,
                group_concat_max_len: vars.group_concat_max_len,
                in_explain_stmt: sc.in_explain_stmt,
                warn_handler: Some(sc.warn_handler() as tidb_base::contextutil::WarnAppenderRef),
                extra_warnghandler: Some(
                    Arc::clone(&sc.extra_warn_handler) as tidb_base::contextutil::WarnAppenderRef
                ),
                corr_values: None,
            })
        });
        cached
            .downcast::<tidb_sessionctx::planctx::BuildPBContext>()
            .expect("StatementContext build_pb_ctx_cache holds BuildPBContext")
    }

    /// `getOomAlarmVariablesInfo` snapshots the session variables reported in OOM alarms
    /// (Go `session.getOomAlarmVariablesInfo`, `pkg/session/session.go:1510-1516`).
    // go: session.getOomAlarmVariablesInfo L1
    fn get_oom_alarm_variables_info(&self) -> OOMAlarmVariablesInfo {
        let vars = &self.sctx.vars;
        OOMAlarmVariablesInfo {
            session_analyze_version: vars.analyze_version as isize,
            session_enabled_rate_limit_action: vars.enabled_rate_limit_action,
            session_mem_quota_query: vars.mem_quota_query,
        }
    }

    /// `HasDirtyContent`: Go looks for the table's keys in the transaction's membuffer; a
    /// read-only (or no, or pipelined) transaction has none, so the answer is false for every
    /// table. No transaction here writes (the node is read-only) and
    /// the Rust transaction has no membuffer yet, so the check is then unknown (`None`, a
    /// boundary of the plan builder).
    // go: pkg/session/txn.go session.HasDirtyContent L2 (only the no-write answer: the membuffer is not in the Rust transaction)
    fn has_dirty_content(&self) -> Option<tidb_planner::planctx::HasDirtyContentFn> {
        let txn = &self.sctx.txn;
        let no_dirty_content =
            !txn.valid() || tidb_sessiontxn::sctx::LazyTxn::is_pipelined(txn) || txn.is_read_only();
        static NO_DIRTY_CONTENT: std::sync::LazyLock<tidb_planner::planctx::HasDirtyContentFn> =
            std::sync::LazyLock::new(|| Arc::new(|_tid: i64| false));
        no_dirty_content.then(|| Arc::clone(&*NO_DIRTY_CONTENT))
    }

    /// Stateless read-only `IsDDLOwner` answer used by `FIXED_PROPS.ddl_owner`: tidb-rs never
    /// takes part in the DDL owner election (DDL runs on Go TiDB).
    // glue: stateless helper backing SessionCore::is_ddl_owner and FIXED_PROPS.ddl_owner
    pub(crate) fn is_ddl_owner_readonly() -> bool {
        false
    }

    /// `IsDDLOwner` returns whether this TiDB instance is the DDL owner
    /// (Go `session.IsDDLOwner`, `pkg/session/session.go:302`).
    // go: session.IsDDLOwner L2 (read-only tidb-rs never takes part in DDL owner election)
    pub fn is_ddl_owner(&self) -> bool {
        Self::is_ddl_owner_readonly()
    }

    /// Stateless read-only `ReleaseAdvisoryLock` answer used by `ReadOnlyAdvisoryLockCtx`.
    // glue: stateless helper backing SessionCore::release_advisory_lock and ReadOnlyAdvisoryLockCtx
    pub(crate) fn release_advisory_lock_readonly(_lock_name: &str) -> bool {
        false
    }

    /// `ReleaseAdvisoryLock` releases an advisory lock held by the session
    /// (Go `session.ReleaseAdvisoryLock`, `pkg/session/session.go:1717`).
    // go: session.ReleaseAdvisoryLock L2 (always-empty advisory lock map: GET_LOCK is write-path X, so this session never holds a lock)
    pub fn release_advisory_lock(&self, lock_name: &str) -> bool {
        Self::release_advisory_lock_readonly(lock_name)
    }

    /// Stateless read-only `ReleaseAllAdvisoryLocks` answer used by `ReadOnlyAdvisoryLockCtx`.
    // glue: stateless helper backing SessionCore::release_all_advisory_locks and ReadOnlyAdvisoryLockCtx
    pub(crate) fn release_all_advisory_locks_readonly() -> i64 {
        0
    }

    /// `ReleaseAllAdvisoryLocks` releases all advisory locks held by the session and returns the
    /// count released (Go `session.ReleaseAllAdvisoryLocks`, `pkg/session/session.go:1734`).
    // go: session.ReleaseAllAdvisoryLocks L2 (always-empty advisory lock map: GET_LOCK is write-path X, so this session never holds a lock)
    pub fn release_all_advisory_locks(&self) -> i64 {
        Self::release_all_advisory_locks_readonly()
    }

    /// `GetRangerCtx()` returns the ranger context of the current statement.
    // go: session.GetRangerCtx L2 (N2)
    pub fn get_ranger_ctx(&self) -> Arc<tidb_sessionctx::ranger::context::RangerContext> {
        let vars = &self.sctx.vars;
        let sc = vars.stmt_ctx();
        Arc::new(tidb_sessionctx::ranger::context::RangerContext {
            type_ctx: sc.type_ctx(),
            err_ctx: sc.err_ctx(),
            expr_ctx: self.sctx.expr_ctx() as tidb_sessionctx::exprctx::BuildContextRef,
            range_fallback_handler: Arc::clone(&sc.range_fallback_handler),
            plan_cache_tracker: Arc::clone(&sc.plan_cache_tracker),
            optimizer_fix_control: vars.get_optimizer_fix_control_map().clone(),
            use_cache: false,
            in_prepared_plan_building: sc.in_prepared_plan_building,
            regard_null_as_point: vars.regard_null_as_point,
            opt_prefix_index_single_scan: vars.opt_prefix_index_single_scan,
        })
    }

    /// `GetTableCtx()`.
    // glue: stub of session.GetTableCtx, blocked-by:X (tblctx.MutateContext: write-path table context; read-path Table::allocators needs no AllocatorContext)
    pub fn get_table_ctx(&self) -> Result<(), Error> {
        Err(blocked("X", "the session's write-path table context"))
    }

    /// `domain.GetDomain(sctx)` as the planner's accessor: over the pinned historical snapshot
    /// when one is active, else over the domain with the tables pinned for this statement.
    // glue: N0 DomainAccessor of the statement
    fn domain_accessor(&self) -> Option<Arc<dyn tidb_sessionctx::context::DomainAccessor>> {
        let domain = self.get_domain()?;
        if self.sctx.external_read.used_cached_snapshot_schema
            && let Some(snap_is) = &self.sctx.external_read.cached_info_schema
        {
            let pinned = self
                .sctx
                .stmt_pinned
                .lock()
                .for_domain_version(snap_is.schema_meta_version());
            return Some(Arc::new(SnapshotDomainAccessor {
                snapshot_is: Arc::clone(snap_is),
                pinned,
                inner: domain,
            }));
        }
        let pinned = {
            let pinned_guard = self.sctx.stmt_pinned.lock();
            if pinned_guard.is_empty() {
                None
            } else {
                domain
                    .with_info_schema_uncounted(|is| is.schema_meta_version())
                    .and_then(|ver| pinned_guard.for_domain_version(ver).map(|p| (ver, p)))
            }
        };
        if self.sctx.nonexistent_domain_tables.is_empty() && pinned.is_none() {
            return Some(domain);
        }
        Some(Arc::new(CheckedDomainAccessor {
            inner: domain,
            nonexistent_tables: self.sctx.nonexistent_domain_tables.clone(),
            pinned,
        }))
    }

    /// `GetDomain()`.
    // go: session.GetDomain L1
    pub fn get_domain(&self) -> Option<Arc<tidb_domain::Domain>> {
        self.sctx.domain.as_ref().map(Arc::clone)
    }

    /// `GetSessionManager()`.
    // go: session.GetSessionManager L1
    pub fn get_session_manager(&self) -> Option<Arc<dyn SessionManager>> {
        self.sctx.session_manager.clone()
    }

    /// `SetSessionManager(sm)`.
    // go: session.SetSessionManager L1
    pub fn set_session_manager(&mut self, sm: Option<Arc<dyn SessionManager>>) {
        self.sctx.mem_exceed_log_hook = build_mem_exceed_log_hook(sm.clone());
        self.sctx.session_manager = sm;
    }

    /// `SetCollation(coID)`: sets the connection's charset and collation variables.
    // go: session.SetCollation L1
    pub fn set_collation(&mut self, co_id: i32) -> Result<(), Error> {
        let (cs, co, err) = tidb_parser::gocharset::get_charset_info_by_id(co_id as isize);
        err?;
        // If new collations are enabled, switch to the default
        // collation if this one is not supported.
        let co = tidb_types::collate::substitute_missing_collation_to_default(&co);
        for v in [
            tidb_sessionctx::variable::names::CharacterSetClient,
            tidb_sessionctx::variable::names::CharacterSetConnection,
            tidb_sessionctx::variable::names::CharacterSetResults,
        ] {
            let res = self.sctx.vars.set_system_var_without_validation(v, &cs);
            tidb_base::terror::log(res.err().as_ref());
        }
        self.sctx.vars.set_system_var_without_validation(
            tidb_sessionctx::variable::names::CollationConnection,
            &co,
        )
    }

    /// Legacy recorded `SetProcessInfo` args for unit tests.
    // glue: ProcessArgs test accessor (Session::show_process is the live ProcessInfo accessor)
    pub fn show_process(&self) -> Option<&ProcessArgs> {
        self.sctx.process.as_ref()
    }

    /// Returns the live lock-free `ProcessInfo` snapshot.
    // glue: N0 ProcessInfo accessor
    pub fn show_process_info(&self) -> Option<Arc<ProcessInfo>> {
        self.sctx.process_info.load_full()
    }
}

/// `UpdateProcessInfo()`: the start timestamp of the transaction, if the process info was set
/// before the transaction had one. `ext_pinned_ts` is the timestamp that external reads are
/// pinned to: more than Go does, a read timestamp set by `tidb_snapshot` or by that pin replaces the
/// transaction's, as in `set_process_info`, since GC must keep the data it reads.
// go: session.UpdateProcessInfo L2 (also applies the snapshot and pinned read timestamps; omits TableIDs/IndexNames until D05.2 collects them on StmtCtx)
fn update_process_info(slot: &ProcessInfoSlot, vars: &SessionVars, ext_pinned_ts: Option<u64>) {
    slot.mutate_if_present(
        |old| {
            let needs_lower_ext_ts = ext_pinned_ts
                .is_some_and(|ext_ts| old.cur_txn_start_ts == 0 || ext_ts < old.cur_txn_start_ts);
            old.cur_txn_start_ts == 0 || needs_lower_ext_ts
        },
        |updated| {
            updated.cur_txn_start_ts = vars.state.txn_ctx.start_ts;
            updated.cur_txn_create_time = vars.state.txn_ctx.create_time;
            if vars.snapshot_ts != 0 {
                updated.cur_txn_start_ts = vars.snapshot_ts;
            }
            if let Some(ext_ts) = ext_pinned_ts
                && (updated.cur_txn_start_ts == 0 || ext_ts < updated.cur_txn_start_ts)
            {
                updated.cur_txn_start_ts = ext_ts;
            }
        },
    );
}

/// `getSnapshotInfoSchema(s, snapshotTS)`: the InfoSchema at `tidb_snapshot` (internal SQL
/// with `ExecOptionWithSnapshot`; `SET tidb_snapshot` comes with the D05.4 stale read spec
/// SR6). Go's session always has a domain: without one it is an internal error.
// go: getSnapshotInfoSchema L2 (AttachLocalTemporaryTableInfoSchema is the identity: no local temporary tables, D06.4)
pub async fn get_snapshot_info_schema(
    s: &SessionCore,
    snapshot_ts: u64,
) -> Result<InfoSchemaRef, Error> {
    let is = s.sctx.get_domain_snapshot_info_schema(snapshot_ts).await?;
    // Set snapshot does not affect the witness of the local temporary table.
    // The session always see the latest temporary tables.
    Ok(is)
}

impl SessionContext for SessionCore {
    // glue: interface method sessionctx.Context.GetSessionVars
    fn get_session_vars(&self) -> &SessionVars {
        &self.sctx.vars
    }
    // glue: interface method sessionctx.Context.GetSessionVars
    fn get_session_vars_mut(&mut self) -> &mut SessionVars {
        &mut self.sctx.vars
    }
    // glue: SessionVars.SQLKiller (N2 SessionShared)
    fn sql_killer(&self) -> Arc<SqlKiller> {
        Arc::clone(&self.sctx.killer)
    }
    // glue: N3 §3.3 KillCancel paired with SqlKiller
    fn kill_cancel(&self) -> KillCancel {
        self.sctx.kill_cancel.clone()
    }
    // glue: SessionManager accessor for KILL execution (N0 inversion)
    fn session_manager(&self) -> Option<Arc<dyn SessionManager>> {
        self.sctx.session_manager.clone()
    }
    // glue: the GoCtx value StmtExecDetailKey (M-GOCTX)
    fn stmt_exec_details(&self) -> Option<tidb_execdetails::execdetails::StmtExecDetails> {
        self.sctx.stmt_exec_details
    }
    // glue: the GoCtx value util.ExecDetailsKey handle (M-GOCTX)
    fn kv_exec_details_handle(&self) -> Option<Arc<tidb_execdetails::clientgo::AtomicExecDetails>> {
        Some(Arc::clone(&self.sctx.kv_exec_details))
    }
    // glue: the GoCtx value util.RUDetailsCtxKey handle (M-GOCTX, block D15.2)
    fn ru_details_handle(&self) -> Option<Arc<tidb_execdetails::clientgo::AtomicRUDetails>> {
        Some(Arc::clone(&self.sctx.ru_details))
    }
    // glue: domain.GetDomain(sctx).RunawayManager() (block D15.2)
    fn runaway_manager(&self) -> Option<Arc<tidb_domain::runaway::Manager>> {
        self.sctx.domain.as_ref().and_then(|d| d.runaway_manager())
    }
    // glue: ExpensiveQueryHandle.LogOnQueryExceedMemQuota hook on SessionContext (N0 rank 14)
    fn mem_exceed_log_hook(&self) -> Option<tidb_memory::action::LogHook> {
        Some(Arc::clone(&self.sctx.mem_exceed_log_hook))
    }
    // glue: interface method sessiontxn.TxnManager.GetStmtReadTS
    fn get_stmt_read_ts(&mut self) -> BoxFuture<'_, Result<u64, Error>> {
        async move { self.txn_manager.get_stmt_read_ts(&mut self.sctx).await }.boxed()
    }
    // glue: interface method sessiontxn.TxnManager.GetTxnInfoSchema
    fn get_txn_info_schema(&mut self) -> Option<InfoSchemaRef> {
        self.txn_manager.get_txn_info_schema(&mut self.sctx)
    }
    // glue: synchronous planner InfoSchemaLookup overlay (SessionExtendedLookup -> PreloadedInfoSchema -> InfoSchemaV2)
    fn get_txn_info_schema_lookup(
        &mut self,
    ) -> Option<Arc<dyn tidb_planner::core::plan_cache_utils::InfoSchemaLookup>> {
        let base = self.txn_manager.get_txn_info_schema(&mut self.sctx)?;
        let ver = base.schema_meta_version();
        let pinned = self.sctx.stmt_pinned.lock().for_version(ver);
        Some(Arc::new(
            tidb_planner::core::plan_cache_utils::SessionExtendedLookup::new(
                base as Arc<dyn tidb_planner::core::plan_cache_utils::InfoSchemaLookup>,
                Arc::clone(&self.sctx.empty_local_temp_tables),
                Arc::clone(self.txn_manager.mdl_tables()),
            )
            .with_pinned(pinned)
            .with_stale_pinned_lookup(Arc::clone(&self.sctx.stale_pinned_lookup)),
        ))
    }
    // glue: domain.GetDomain(sctx).InfoSchema() (scoped to pinned historical snapshot when active)
    fn get_domain_info_schema(&self) -> Option<InfoSchemaRef> {
        if self.sctx.external_read.used_cached_snapshot_schema
            && let Some(is) = &self.sctx.external_read.cached_info_schema
        {
            return Some(Arc::clone(is));
        }
        Some(self.sctx.get_domain_info_schema())
    }
    // glue: synchronous planner domain InfoSchemaLookup overlay (PreloadedInfoSchema -> InfoSchemaV2)
    fn get_domain_info_schema_lookup(
        &self,
    ) -> Option<Arc<dyn tidb_planner::core::plan_cache_utils::InfoSchemaLookup>> {
        let base = self.get_domain_info_schema()?;
        let ver = base.schema_meta_version();
        let pinned = self.sctx.stmt_pinned.lock().for_domain_version(ver);
        let lookup: Arc<dyn tidb_planner::core::plan_cache_utils::InfoSchemaLookup> = match pinned {
            Some(p) => Arc::new(
                tidb_planner::core::plan_cache_utils::PreloadedInfoSchema::new(
                    base as Arc<dyn tidb_planner::core::plan_cache_utils::InfoSchemaLookup>,
                    p,
                ),
            ),
            None => base as Arc<dyn tidb_planner::core::plan_cache_utils::InfoSchemaLookup>,
        };
        Some(lookup)
    }
    // glue: domain.GetDomain(sctx) accessor on SessionContext
    fn domain_accessor(&self) -> Option<Arc<dyn tidb_sessionctx::context::DomainAccessor>> {
        self.get_domain()
            .map(|d| d as Arc<dyn tidb_sessionctx::context::DomainAccessor>)
    }
    // glue: interface method sessiontxn.TxnManager.GetTxnScope
    fn get_txn_scope(&self) -> String {
        self.txn_manager.get_txn_scope(&self.sctx)
    }
    // glue: interface method sessiontxn.TxnManager.GetReadReplicaScope
    fn get_read_replica_scope(&self) -> String {
        self.txn_manager.get_read_replica_scope(&self.sctx)
    }
    // glue: sessiontxn/staleread.IsStmtStaleness (D05.4)
    fn is_stmt_staleness(&self) -> bool {
        tidb_sessiontxn::staleread::is_stmt_staleness(&self.sctx)
    }
    // glue: D05.4 stale read spec §2.7 (the session's prefetch before a Preprocess run)
    fn prefetch_stale_read_inputs<'a>(
        &'a mut self,
        stmt: &'a ast::Stmt,
    ) -> BoxFuture<'a, Result<tidb_sessiontxn::staleread::StaleReadInputs, Error>> {
        async move { self.prefetch_stale_read_for_preprocess(stmt).await }.boxed()
    }
    // glue: D05.4 stale read spec §2.7 (the prefetched inputs of Compile's Preprocess)
    fn take_stale_read_inputs(&mut self) -> tidb_sessiontxn::staleread::StaleReadInputs {
        std::mem::take(&mut self.sctx.stale_read_inputs)
    }
    // glue: the transaction manager calls of preprocessor.updateStateFromStaleReadProcessor (D05.4 stale read spec §2.7 item 3)
    fn enter_new_txn_with_stale_read_provider(
        &mut self,
        ts: u64,
        is: InfoSchemaRef,
        current_stmt: &ast::Stmt,
    ) -> Result<(), Error> {
        self.enter_new_txn_with_stale_read_provider_sync(ts, is, current_stmt)
    }
    // glue: interface method sessionctx.Context.Txn (Txn(false).StartTS() when valid)
    fn txn_start_ts(&mut self) -> Result<Option<u64>, Error> {
        if self.sctx.txn.valid() {
            return Ok(Some(SctxLazyTxn::start_ts(&self.sctx.txn)));
        }
        Ok(None)
    }
    // glue: interface method sessionctx.Context.Txn(true)
    fn activate_txn(&mut self) -> BoxFuture<'_, Result<(), Error>> {
        if !self.sctx.store_wired {
            return Box::pin(async { Ok(()) });
        }
        async move { self.txn(true).await.map(|_| ()) }.boxed()
    }
    // glue: interface method processinfoSetter.SetProcessInfo (D05.3)
    fn set_process_info(&mut self, sql: &str, t: SystemTime, command: u8, max_execution_time: u64) {
        SessionCore::set_process_info(self, sql, t, command, max_execution_time);
    }
    // glue: interface method sessionctx.Context.SetValue with the key sessionctx.QueryString
    fn set_query_string(&mut self, text: String) {
        self.sctx.set_value(QueryString, Box::new(text));
    }
    // glue: sessiontxn.AdviseOptimizeWithPlanAndThenWarmUp (D05.4)
    fn advise_optimize_with_plan_and_then_warm_up(&mut self, plan: &Plan) -> Result<(), Error> {
        let info = PhysicalPlanInfo::new(plan.as_dyn());
        tidb_sessiontxn::advise_optimize_with_plan_and_then_warm_up(self, Some(&info))
    }
    // glue: PlanCtxExtended.AdviseTxnWarmup (the hook: starts the request; adopt_txn_warmup prepares the transaction with it)
    fn txn_warmup(&self) -> Option<tidb_executor::glue::TxnWarmup> {
        let scope = self.txn_manager.warmup_ts_scope(&self.sctx)?;
        let oracle = tidb_sessiontxn::sctx::SessionCtx::get_oracle(&self.sctx);
        let started = Arc::new(parking_lot::Mutex::new(None));
        let slot = Arc::clone(&started);
        let trace_span = self.sctx.active_trace_span.clone();
        Some(tidb_executor::glue::TxnWarmup {
            advise: Arc::new(move || {
                let _trace_region = tidb_execdetails::tracing::util::start_region(
                    trace_span.as_ref(),
                    "isolation.newOracleFuture",
                );
                *slot.lock() = Some(start_ts_future(oracle.get_timestamp_async(&scope)));
                Ok(())
            }),
            started,
        })
    }
    // glue: PlanCtxExtended.AdviseTxnWarmup (second half)
    fn adopt_txn_warmup(&mut self, started: tidb_kv::kv::TsFuture) -> Result<(), Error> {
        self.txn_manager.advise_warmup_with(&mut self.sctx, started)
    }
    /// `GetExprCtx()`: the session's `sessionexpr.ExprContext`, over a view of the session
    /// taken now (spec §8: Go keeps one context that reads the session on every call).
    // go: session.GetExprCtx L2 (a context over a view of the session per call, N2)
    fn get_expr_ctx(&self) -> tidb_sessionctx::exprctx::ExprContextRef {
        self.sctx.expr_ctx() as tidb_sessionctx::exprctx::ExprContextRef
    }
    // glue: interface method sessionctx.Context.GetDistSQLCtx
    fn get_dist_sql_ctx(&self) -> Arc<tidb_sessionctx::distsql_ctx::DistSQLContext> {
        SessionCore::get_dist_sql_ctx(self)
    }
    // go: session.GetStmtStats L1
    fn get_stmt_stats(&self) -> Option<Arc<tidb_observe::topsql::stmtstats::StatementStats>> {
        Some(Arc::clone(&self.sctx.stmt_stats))
    }
    // glue: D14.3 TRACE span accessor on SessionContext
    fn trace_span(&self) -> Option<tidb_execdetails::tracing::util::SpanHandle> {
        self.sctx.active_trace_span.clone()
    }
    // glue: D14.3 TRACE span scoped swap on SessionContext
    fn set_trace_span(
        &mut self,
        span: Option<tidb_execdetails::tracing::util::SpanHandle>,
    ) -> Option<tidb_execdetails::tracing::util::SpanHandle> {
        std::mem::replace(&mut self.sctx.active_trace_span, span)
    }
    // glue: Go conn.go:1103-1112 per-command TraceInfo snapshot on SessionContext (#1454)
    fn command_trace_info(&self) -> Option<tidb_kv::TraceInfo> {
        self.sctx.command_trace_info.lock().clone()
    }
    // glue: interface method sessionctx.Context.GetBuildPBCtx
    fn get_build_pb_ctx(&self) -> Result<Arc<tidb_sessionctx::planctx::BuildPBContext>, Error> {
        Ok(SessionCore::get_build_pb_ctx(self))
    }
    // glue: interface method planctx.PlanContext.GetRangerCtx
    fn get_ranger_ctx(&self) -> Arc<tidb_sessionctx::ranger::context::RangerContext> {
        SessionCore::get_ranger_ctx(self)
    }
    // glue: the part of GetPlanCtx Preprocess needs
    fn preprocess_services(
        &self,
    ) -> (
        Option<Arc<dyn tidb_sessionctx::context::DomainAccessor>>,
        Option<tidb_privilege::PrivilegeManagerRef>,
    ) {
        (self.domain_accessor(), self.sctx.privilege_manager.clone())
    }
    // glue: interface method planctx.PlanContext.GetInfoSchema
    fn get_info_schema(&self) -> Option<InfoSchemaRef> {
        Some(self.sctx.get_info_schema())
    }
    // go: pkg/planner/plannersession/context.go PlanCtxExtended.SetReadonlyUserVarMap L1
    fn set_readonly_user_var_map(&mut self, readonly_user_vars: std::collections::HashSet<String>) {
        // An empty set means the same as no set, and only the latter lets `SessCtx::expr_ctx`
        // reuse the expression context of the statement.
        self.sctx.readonly_user_vars =
            (!readonly_user_vars.is_empty()).then_some(readonly_user_vars);
    }
    // go: pkg/planner/plannersession/context.go PlanCtxExtended.Reset L1
    fn reset_plan_ctx(&mut self) {
        self.sctx.readonly_user_vars = None;
    }
    /// `GetPlanCtx()`: the expression context ([`SessionContext::get_expr_ctx`]), the
    /// store client when the session runs over a wired store (`None` over the stand-in
    /// store: the push down checks are then a boundary of the store driver, D07.1) and
    /// `HasDirtyContent`.
    // go: session.GetPlanCtx L2 (N2)
    fn get_plan_ctx(&self) -> tidb_planner::planctx::SessionPlanCtx {
        let has_dirty_content = self.has_dirty_content();
        let domain_info_schema = self.get_domain_info_schema_lookup();
        let domain_accessor = self.domain_accessor();
        let info_schema = self.sctx.get_info_schema();
        let dom_is = self.sctx.get_domain_info_schema();
        let refresh_expr_ctx: tidb_planner::planctx::RefreshExprCtxFn =
            if self.sctx.readonly_user_vars.is_none() {
                let is_ptr = Arc::as_ptr(&info_schema) as usize;
                let dom_ptr = Arc::as_ptr(&dom_is) as usize;
                let pm_ptr = self
                    .sctx
                    .privilege_manager
                    .as_ref()
                    .map_or(0, |pm| Arc::as_ptr(pm) as *const () as usize);
                let mut cache = self.sctx.cached_refresh_expr_ctx.lock();
                if let Some((c_is, c_dom, c_pm, c_fn)) = cache.as_ref()
                    && *c_is == is_ptr
                    && *c_dom == dom_ptr
                    && *c_pm == pm_ptr
                {
                    Arc::clone(c_fn)
                } else {
                    let store = Arc::clone(&self.sctx.store);
                    let kv_store_prop = Arc::clone(&self.sctx.kv_store_prop);
                    let killer = Arc::clone(&self.sctx.killer);
                    let privilege_manager = self.sctx.privilege_manager.clone();
                    let prefetched_sql_digests = Arc::clone(&self.sctx.prefetched_sql_digests);
                    let info_schema = Arc::clone(&info_schema);
                    let dom_is = Arc::clone(&dom_is);
                    let f: tidb_planner::planctx::RefreshExprCtxFn = Arc::new(
                        move |vars: &tidb_sessionctx::variable::session::SessionVars| {
                            crate::sessionexpr::new_expr_context_with_kv_store_prop(
                                crate::sessionexpr::SessionView::new_shared(
                                    vars,
                                    Arc::from(vars.current_db.as_str()),
                                    None,
                                    crate::sessionexpr::SessionHandles::new(
                                        vars,
                                        Arc::clone(&store),
                                        Arc::clone(&killer),
                                        Arc::clone(&prefetched_sql_digests),
                                    ),
                                    Arc::clone(&info_schema),
                                    Arc::clone(&dom_is),
                                    privilege_manager.clone(),
                                ),
                                Arc::clone(&kv_store_prop),
                            )
                                as tidb_sessionctx::exprctx::ExprContextRef
                        },
                    );
                    *cache = Some((is_ptr, dom_ptr, pm_ptr, Arc::clone(&f)));
                    f
                }
            } else {
                let readonly = self
                    .sctx
                    .readonly_user_vars
                    .as_ref()
                    .filter(|s| !s.is_empty())
                    .map(|s| Arc::new(s.clone()));
                let store = Arc::clone(&self.sctx.store);
                let kv_store_prop = Arc::clone(&self.sctx.kv_store_prop);
                let killer = Arc::clone(&self.sctx.killer);
                let privilege_manager = self.sctx.privilege_manager.clone();
                let prefetched_sql_digests = Arc::clone(&self.sctx.prefetched_sql_digests);
                Arc::new(
                    move |vars: &tidb_sessionctx::variable::session::SessionVars| {
                        crate::sessionexpr::new_expr_context_with_kv_store_prop(
                            crate::sessionexpr::SessionView::new_shared(
                                vars,
                                Arc::from(vars.current_db.as_str()),
                                readonly.clone(),
                                crate::sessionexpr::SessionHandles::new(
                                    vars,
                                    Arc::clone(&store),
                                    Arc::clone(&killer),
                                    Arc::clone(&prefetched_sql_digests),
                                ),
                                Arc::clone(&info_schema),
                                Arc::clone(&dom_is),
                                privilege_manager.clone(),
                            ),
                            Arc::clone(&kv_store_prop),
                        ) as tidb_sessionctx::exprctx::ExprContextRef
                    },
                )
            };
        tidb_planner::planctx::SessionPlanCtx {
            expr_ctx: self.sctx.expr_ctx() as tidb_sessionctx::exprctx::ExprContextRef,
            refresh_expr_ctx: Some(refresh_expr_ctx),
            client: self.sctx.store_wired.then(|| self.sctx.store.get_client()),
            has_dirty_content,
            advise_txn_warmup: None,
            domain_info_schema,
            instance_plan_cache: self.sctx.instance_plan_cache.clone(),
            privilege_manager: self.sctx.privilege_manager.clone(),
            session_manager: self.sctx.session_manager.clone(),
            domain_accessor,
            stats_handle: self.get_domain().and_then(|d| d.stats_handle()),
            eval_subquery_first_row: None,
            plan_cache_stale_read: self.sctx.plan_cache_stale_read.clone(),
        }
    }
    #[allow(
        clippy::disallowed_methods,
        reason = "KNOWN HAZARD: Handle::block_on runs only on multi-thread (steal) runtimes and inside block_in_place; current-thread (no-steal) runtimes take the async trampoline instead (tidb-rs#1270)"
    )]
    // glue: N2 lazy EvalSubqueryFirstRow hook builder (async trampoline, #1270)
    fn build_eval_subquery_first_row(
        &self,
        base_plan_ctx: &tidb_planner::planctx::SessionPlanCtx,
        subquery_side_effect: Option<String>,
    ) -> Option<tidb_planner::planctx::EvalSubqueryFirstRowFn> {
        let refresh_expr_ctx = base_plan_ctx.refresh_expr_ctx.clone()?;
        let eval_state = self.sctx.subquery_eval_state.as_ref().map(Arc::clone);
        let compile_trace_span = self.sctx.active_trace_span.clone();
        let compile_command_trace_info = self.sctx.command_trace_info.lock().clone();
        let sub_shared = SubquerySessionShared {
            store: Arc::clone(&self.sctx.store),
            store_wired: self.sctx.store_wired,
            copr_vars: self.sctx.copr_vars(),
            killer: Arc::clone(&self.sctx.killer),
            kill_cancel: self.sctx.kill_cancel.clone(),
            session_manager: self.sctx.session_manager.clone(),
            stmt_exec_details: self.sctx.stmt_exec_details,
            kv_exec_details: Arc::clone(&self.sctx.kv_exec_details),
            ru_details: Arc::clone(&self.sctx.ru_details),
            mem_exceed_log_hook: Arc::clone(&self.sctx.mem_exceed_log_hook),
            info_schema: self.sctx.get_info_schema(),
            domain: self.get_domain(),
            domain_info_schema: self
                .get_domain_info_schema()
                .unwrap_or_else(|| self.sctx.get_domain_info_schema()),
            txn_scope: self.get_txn_scope(),
            read_replica_scope: self.get_read_replica_scope(),
            is_stmt_staleness: self.is_stmt_staleness(),
            exec_pool: self.sctx.exec_pool.clone(),
            ddl_owner_fn: self.sctx.ddl_owner_fn.clone(),
            refresh_expr_ctx,
            plan_ctx: base_plan_ctx.clone(),
            read_ts: self.sctx.subquery_read_ts.clone(),
            process_info: Arc::clone(&self.sctx.process_info),
            ext_pinned_ts: self
                .sctx
                .external_read
                .config
                .and_then(|c| c.mode.pinned_ts()),
            instance_addr: self.sctx.instance_addr.clone(),
        };
        if let Some(state) = &eval_state {
            state.lock().side_effect = subquery_side_effect;
        }
        Some(Arc::new(
            move |vars: &mut SessionVars,
                  plan: &tidb_planner::PhysicalPlanRef,
                  _is: Option<&tidb_planner::core::preprocess::InfoSchemaHandle>| {
                // On multi-thread (`steal`) runtimes, evaluate inline in a single pass via
                // `block_in_place` so planning stays O(N) instead of replanning N+1 times.
                // On current-thread (`no-steal`) runtimes where `block_in_place` is unavailable,
                // hand the subquery to the async compile trampoline so async I/O (memtables and
                // TiKV) runs natively via `.await` without deadlocking the worker (#1270).
                let steal = tokio::runtime::Handle::try_current()
                    .ok()
                    .filter(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread);
                let eval_inline = |vars: &mut SessionVars, handle: tokio::runtime::Handle| {
                    let is_v2 = Arc::clone(&sub_shared.info_schema);
                    let mut sub_sctx = SubquerySessionCtx {
                        vars,
                        shared: &sub_shared,
                        trace_span: compile_trace_span.clone(),
                        command_trace_info: compile_command_trace_info.clone(),
                    };
                    let fut =
                        tidb_executor::select::eval_subquery_first_row(&mut sub_sctx, plan, is_v2);
                    tidb_runtime::block_in_place("subquery_eval", || handle.block_on(fut))
                };
                let Some(state) = &eval_state else {
                    return match steal {
                        Some(handle) => eval_inline(vars, handle),
                        None => Err(tidb_executor::select::err_subquery_needs_async_eval()),
                    };
                };
                // Every compile pass of the statement shares one memo of the subqueries it
                // evaluated, on both runtimes: a retry (lazy read TS, SIEVE miss, stats wait,
                // schema lag, TiFlash re-plan) replays the kept results instead of running the
                // bodies again (#1633).
                let fp = subquery_plan_fingerprint_in(plan, &sub_shared.plan_ctx, vars);
                let schema_version = sub_shared.info_schema.schema_meta_version();
                let mut st = state.lock();
                let idx = st.next_idx;
                st.next_idx += 1;
                if let Some((k, ts, _)) = st.masked_start_ts
                    && idx >= k
                {
                    // This pass reached the subquery that activated the transaction.
                    vars.state.txn_ctx.start_ts = ts;
                }
                if let Some(row) = replay_subquery_eval(&mut st, idx, fp, schema_version, vars)? {
                    return Ok(row);
                }
                let Some(handle) = steal else {
                    let set_var_overrides = vars
                        .stmt_ctx()
                        .set_var_hint_restore
                        .as_ref()
                        .map(|m| {
                            m.keys()
                                .filter_map(|k| {
                                    let (val, ok) = vars.get_system_var(k);
                                    ok.then(|| (k.clone(), val))
                                })
                                .collect()
                        })
                        .unwrap_or_default();
                    st.pending = Some(PendingSubqueryEval {
                        idx,
                        fingerprint: fp,
                        plan: Arc::clone(plan),
                        shared: sub_shared.clone(),
                        set_var_overrides,
                    });
                    return Err(tidb_executor::select::err_subquery_needs_async_eval());
                };
                let ast_side_effect = st.side_effect.clone();
                drop(st);
                let (w0, ew0) = {
                    let sc = vars.stmt_ctx();
                    (
                        sc.warn_handler().warning_count(),
                        sc.extra_warn_handler.warning_count(),
                    )
                };
                let user_vars_before = vars.state.user_vars.deep_copy();
                let begin = Instant::now();
                let res = eval_inline(vars, handle);
                let elapsed_nanos = begin.elapsed().as_nanos() as i64;
                let row = match res {
                    Ok(row) => row,
                    Err(err) => {
                        if tidb_executor::select::is_subquery_needs_read_ts(&err) {
                            state.lock().read_ts_idx = Some(idx);
                        }
                        return Err(err);
                    }
                };
                let (warnings, extra_warnings) = {
                    let sc = vars.stmt_ctx();
                    let warnings = sc.truncate_warnings(w0);
                    sc.append_warnings(&warnings);
                    let extra_warnings = sc.extra_warn_handler.truncate_warnings(ew0);
                    sc.extra_warn_handler.append_warnings(&extra_warnings);
                    (warnings, extra_warnings)
                };
                let user_vars_after = vars.state.user_vars.deep_copy();
                let side_effect =
                    subquery_eval_side_effect(ast_side_effect, &user_vars_before, &user_vars_after);
                let mut st = state.lock();
                if st.cache.len() == idx {
                    st.cache.push(SubqueryEvalCacheEntry {
                        fingerprint: fp,
                        schema_version,
                        side_effect,
                        row: row.clone(),
                        warnings,
                        extra_warnings,
                        elapsed_nanos,
                        user_vars_after,
                    });
                }
                Ok(row)
            },
        ))
    }
    // glue: interface method sessiontxn.TxnManager.GetSnapshotWithStmtReadTS
    fn get_snapshot_with_stmt_read_ts(
        &mut self,
    ) -> BoxFuture<'_, Result<Arc<dyn tidb_kv::kv::Snapshot>, Error>> {
        async move {
            self.txn_manager
                .get_snapshot_with_stmt_read_ts(&mut self.sctx)
                .await
        }
        .boxed()
    }
    // glue: N3 ExecPool handle of the session (N3-A1 §3.1)
    fn exec_pool(&self) -> Option<tidb_runtime::pool::ExecPool> {
        self.sctx.exec_pool.clone()
    }
    // glue: cached non-blocking DDLOwner lookup into TableReaderExecutor (D06.5 Part 2b)
    fn get_ddl_owner_fn(&self) -> Option<tidb_executor::table_reader::GetDDLOwnerFn> {
        self.sctx.ddl_owner_fn.as_ref().map(Arc::clone)
    }
    // glue: interface method sessiontxn.TxnManager.EnterNewTxn for SimpleExec.executeBegin
    fn enter_new_txn_with_begin_stmt(
        &mut self,
        txn_mode: String,
        causal_consistency_only: bool,
        stale_read_ts: u64,
    ) -> BoxFuture<'_, Result<(), Error>> {
        async move {
            self.txn_manager
                .enter_new_txn(
                    &mut self.sctx,
                    EnterNewTxnRequest {
                        tp: EnterNewTxnType::EnterNewTxnWithBeginStmt,
                        provider: None,
                        txn_mode,
                        causal_consistency_only,
                        stale_read_ts,
                    },
                )
                .await
        }
        .boxed()
    }
    // glue: interface method sessiontxn.NewTxnInStmt for DDLExec.Next
    fn new_txn_in_stmt(&mut self) -> BoxFuture<'_, Result<(), Error>> {
        async move { tidb_sessiontxn::new_txn_in_stmt(self).await }.boxed()
    }
    // glue: interface method sessionctx.Context.Txn(false) valid & RequestSourceInternal check
    fn txn_valid_and_internal(&self) -> (bool, bool) {
        let valid = self.sctx.txn.valid();
        let is_internal = self
            .sctx
            .txn
            .get_option(tidb_kv::option::RequestSourceInternal)
            .and_then(|v| v.downcast_ref::<bool>().copied())
            .unwrap_or(false);
        (valid, is_internal)
    }
    // glue: interface method kv.Transaction.Rollback for SimpleExec.executeRollback
    fn rollback_active_txn(&mut self) -> Result<(), Error> {
        self.sctx.txn.rollback()
    }
    // glue: interface method privilege.Manager.DBIsVisible for SimpleExec.executeUse
    fn db_is_visible(&self, db: &str) -> bool {
        match &self.sctx.privilege_manager {
            Some(pm) => pm.db_is_visible(&self.sctx.vars.active_roles, db),
            None => true,
        }
    }
    // glue: privilege.GetPrivilegeManager accessor for CoprocessorDAGHandler
    fn get_privilege_manager(&self) -> Option<tidb_privilege::PrivilegeManagerRef> {
        self.sctx.privilege_manager.clone()
    }
    // glue: privilege manager setter for CoprocessorDAGHandler
    fn set_privilege_manager(&mut self, pm: Option<tidb_privilege::PrivilegeManagerRef>) {
        self.sctx.privilege_manager = pm;
        *self.sctx.cached_expr_ctx.lock() = None;
        *self.sctx.cached_refresh_expr_ctx.lock() = None;
    }
    // glue: infoschema.GetInstanceAddr
    fn get_instance_addr(&self) -> Result<String, Error> {
        get_instance_addr(
            self.sctx.instance_addr.as_deref(),
            self.sctx.privilege_manager.as_deref(),
            &self.sctx.vars.active_roles,
        )
    }
    // glue: interface method BindHandle.GetAllGlobalBindings for ShowExec.fetchShowBind (reads cache, zero KV scan)
    fn get_all_global_bindings(
        &mut self,
    ) -> BoxFuture<'_, Result<Vec<Arc<tidb_sessionctx::context::SqlBindingEntry>>, Error>> {
        let domain = self.get_domain();
        async move {
            match domain {
                Some(d) => Ok(d.list_global_bindings()),
                None => Ok(Vec::new()),
            }
        }
        .boxed()
    }
    // glue: domain.GetDomain(sctx) accessor for SQLBindExec
    fn get_domain(&self) -> Option<Arc<tidb_domain::Domain>> {
        SessionCore::get_domain(self)
    }
    // glue: D12.13 SM4 Domain::fetch_user_attributes hook for INFORMATION_SCHEMA.USER_ATTRIBUTES
    fn fetch_user_attributes(
        &mut self,
    ) -> BoxFuture<'_, Result<Vec<tidb_executor::glue::UserAttributeEntry>, Error>> {
        let domain = self.get_domain();
        async move {
            match domain {
                Some(d) => {
                    let rows = d.fetch_user_attributes().await?;
                    Ok(rows
                        .into_iter()
                        .map(|r| (r.user, r.host, r.attribute))
                        .collect())
                }
                None => Ok(Vec::new()),
            }
        }
        .boxed()
    }
    // glue: D12.13 RL1 servermemorylimit globals hook for INFORMATION_SCHEMA.MEMORY_USAGE
    fn memory_usage_snapshot(&self) -> tidb_executor::glue::MemoryUsageSnapshot {
        use std::sync::atomic::Ordering;
        tidb_executor::glue::MemoryUsageSnapshot {
            memory_max_used: crate::server_memory_limit::MEMORY_MAX_USED.load(Ordering::Relaxed),
            session_kill_last: crate::server_memory_limit::SESSION_KILL_LAST
                .load_full()
                .map(|t| *t),
            session_kill_total: crate::server_memory_limit::SESSION_KILL_TOTAL
                .load(Ordering::Relaxed),
            is_killing: crate::server_memory_limit::IS_KILLING.load(Ordering::Relaxed),
        }
    }
    // glue: D12.13 RL1 servermemorylimit.GlobalMemoryOpsHistoryManager.GetRows hook
    fn memory_usage_ops_history(&self) -> Vec<tidb_executor::glue::MemoryUsageOpsHistoryEntry> {
        crate::server_memory_limit::GLOBAL_MEMORY_OPS_HISTORY_MANAGER
            .get_rows()
            .into_iter()
            .map(|r| tidb_executor::glue::MemoryUsageOpsHistoryEntry {
                time: r.time,
                ops: r.ops,
                memory_limit: r.memory_limit,
                memory_current: r.memory_current,
                process_id: r.process_id,
                mem: r.mem,
                disk: r.disk,
                client: r.client,
                db: r.db,
                user: r.user,
                sql_digest: r.sql_digest,
                sql_text: r.sql_text,
            })
            .collect()
    }
    // glue: interface method sessionctx.Context.GetStore (D12.13 RL5)
    fn get_store(&self) -> Option<Arc<dyn Storage>> {
        Some(Arc::clone(&self.sctx.store))
    }
    // glue: D12.13 RL6 Domain::fetch_runaway_watches hook for INFORMATION_SCHEMA.RUNAWAY_WATCHES
    fn fetch_runaway_watches(
        &mut self,
    ) -> BoxFuture<'_, Result<Vec<tidb_executor::glue::RunawayWatchEntry>, Error>> {
        fetch_runaway_watches_from_domain(self.get_domain()).boxed()
    }
    // glue: D15.2 Option 1B node-local QUERY WATCH REMOVE hook
    fn remove_local_runaway_watch(&mut self, id: i64) -> Result<(), Error> {
        match self.get_domain() {
            Some(d) => d.remove_local_runaway_watch(id),
            None => Err(tidb_base::errors::new(
                "no runaway watch with the specific ID",
            )),
        }
    }
    // glue: D12.13 CSD3 Domain::fetch_analyze_jobs hook for INFORMATION_SCHEMA.ANALYZE_STATUS
    fn fetch_analyze_jobs(
        &mut self,
    ) -> BoxFuture<'_, Result<Vec<tidb_executor::glue::AnalyzeJobEntry>, Error>> {
        let domain = self.get_domain();
        async move {
            match domain {
                Some(d) => {
                    let rows = d.fetch_analyze_jobs().await?;
                    Ok(rows
                        .into_iter()
                        .map(|r| tidb_executor::glue::AnalyzeJobEntry {
                            table_schema: r.table_schema,
                            table_name: r.table_name,
                            partition_name: r.partition_name,
                            job_info: r.job_info,
                            processed_rows: r.processed_rows,
                            start_time_utc: r.start_time_utc,
                            end_time_utc: r.end_time_utc,
                            state: r.state,
                            fail_reason: r.fail_reason,
                            instance: r.instance,
                            process_id: r.process_id,
                        })
                        .collect())
                }
                None => Ok(Vec::new()),
            }
        }
        .boxed()
    }
    // glue: D12.12 SHOW6b Domain::fetch_column_stats_usage hook for SHOW COLUMN_STATS_USAGE
    fn fetch_column_stats_usage(
        &mut self,
    ) -> BoxFuture<'_, Result<Vec<tidb_executor::glue::ColumnStatsUsageEntry>, Error>> {
        let domain = self.get_domain();
        async move {
            match domain {
                Some(d) => {
                    let rows = d.fetch_column_stats_usage().await?;
                    Ok(rows
                        .into_iter()
                        .map(|r| tidb_executor::glue::ColumnStatsUsageEntry {
                            table_id: r.table_id,
                            column_id: r.column_id,
                            last_used_at_utc: r.last_used_at_utc,
                            last_analyzed_at_utc: r.last_analyzed_at_utc,
                        })
                        .collect())
                }
                None => Ok(Vec::new()),
            }
        }
        .boxed()
    }
    // glue: D12.12 SHOW6b Domain::fetch_show_create_user hook for SHOW CREATE USER
    fn fetch_show_create_user<'a>(
        &'a mut self,
        user: &'a str,
        host: &'a str,
    ) -> BoxFuture<'a, Result<Option<tidb_executor::glue::ShowCreateUserEntry>, Error>> {
        let domain = self.get_domain();
        async move {
            match domain {
                Some(d) => {
                    let row = d.fetch_show_create_user(user, host).await?;
                    Ok(row.map(|r| tidb_executor::glue::ShowCreateUserEntry {
                        plugin: r.plugin,
                        account_locked: r.account_locked,
                        user_attributes_metadata: r.user_attributes_metadata,
                        token_issuer: r.token_issuer,
                        password_reuse_history: r.password_reuse_history,
                        password_reuse_time: r.password_reuse_time,
                        password_expired: r.password_expired,
                        password_lifetime: r.password_lifetime,
                        failed_login_attempts: r.failed_login_attempts,
                        password_lock_time_days: r.password_lock_time_days,
                        authentication_string: r.authentication_string,
                        max_user_connections: r.max_user_connections,
                        global_priv_json: r.global_priv_json,
                    }))
                }
                None => Ok(None),
            }
        }
        .boxed()
    }
    // glue: D12.12 SHOW6b / D13.2 S1 Domain::fetch_binding_cache_status hook for SHOW BINDING_CACHE STATUS
    fn fetch_binding_cache_status(&mut self) -> BoxFuture<'_, Result<(i64, i64, i64, i64), Error>> {
        let domain = self.get_domain();
        async move {
            match domain {
                Some(d) => d.fetch_binding_cache_status().await,
                None => {
                    let cap = tidb_sessionctx::variable::tidb_vars::MemQuotaBindingCache
                        .load(std::sync::atomic::Ordering::SeqCst);
                    Ok((0, 0, 0, cap))
                }
            }
        }
        .boxed()
    }
    // glue: D12.12 SHOW6b / D05.4 Domain::get_snapshot_info_schema hook
    fn get_snapshot_info_schema(
        &mut self,
        snapshot_ts: u64,
    ) -> BoxFuture<'_, Result<Option<InfoSchemaRef>, Error>> {
        let domain = self.get_domain();
        async move {
            match domain {
                Some(d) => d.get_snapshot_info_schema(snapshot_ts).await.map(Some),
                None => Ok(None),
            }
        }
        .boxed()
    }
    // glue: D05.4 sessionctx.ValidateSnapshotReadTS hook for SetExecutor.setSysVariable
    fn validate_snapshot_read_ts(
        &mut self,
        read_ts: u64,
        is_stale_read: bool,
        for_tidb_snapshot: bool,
    ) -> BoxFuture<'_, Result<(), Error>> {
        let store = self.sctx.get_store();
        let ctx = tidb_kv::Context::background()
            .with_validate_read_ts_for_tidb_snapshot(for_tidb_snapshot);
        async move {
            tidb_sessionctx::context::validate_snapshot_read_ts(
                &ctx,
                store.as_ref(),
                read_ts,
                is_stale_read,
            )
            .await
        }
        .boxed()
    }
    // glue: D12.13 CSD1 infosync.GetAllServerInfo hook for INFORMATION_SCHEMA.TIDB_SERVERS_INFO
    fn fetch_all_server_info(
        &mut self,
    ) -> BoxFuture<'_, Result<Vec<tidb_executor::glue::ServerInfoEntry>, Error>> {
        fetch_all_server_info_from_domain(self.get_domain()).boxed()
    }
    // glue: D12.13 CSD6 infosync.GetTiProxyServerInfo hook for GetClusterServerInfo
    fn fetch_tiproxy_server_info(
        &mut self,
    ) -> BoxFuture<'_, Result<Vec<tidb_executor::glue::TiProxyServerInfoEntry>, Error>> {
        fetch_tiproxy_server_info_from_domain(self.get_domain()).boxed()
    }
    // glue: D12.13 CSD6 infosync.GetTiCDCServerInfo hook for GetClusterServerInfo
    fn fetch_ticdc_server_info(
        &mut self,
    ) -> BoxFuture<'_, Result<Vec<tidb_executor::glue::TiCDCServerInfoEntry>, Error>> {
        fetch_ticdc_server_info_from_domain(self.get_domain()).boxed()
    }
    // glue: D12.12 ADMIN SHOW DDL Domain::fetch_ddl_owner_info hook
    fn fetch_ddl_owner_info(&mut self) -> BoxFuture<'_, Result<(String, String, String), Error>> {
        let domain = self.get_domain();
        async move {
            match domain {
                Some(d) => d.fetch_ddl_owner_info().await,
                None => match tidb_domain::infosync::get_global_info_syncer() {
                    Ok(info) => info.fetch_ddl_owner_info().await,
                    Err(_) => Ok((String::new(), String::new(), String::new())),
                },
            }
        }
        .boxed()
    }
    /// Encodes the session-layer `SessionStates` fields for `SHOW SESSION_STATES`
    /// (Go `session.EncodeSessionStates`, `pkg/session/session.go:4665-4743`).
    // go: session.EncodeSessionStates L2 (read-only node: no temporary tables, advisory locks or LOCK TABLES; prepared_stmts/token encoded in executor show.rs)
    fn encode_session_states(
        &mut self,
        states: &mut tidb_sessionctx::sessionstates::SessionStates,
    ) -> Result<(), Error> {
        use std::collections::HashMap;
        use tidb_base::go_args;
        use tidb_privilege::ErrCannotMigrateSession;
        use tidb_sessionctx::variable::variable::get_sys_vars;

        // Active transactions cannot be migrated (Go session.go:4668-4673).
        if self.txn_valid_and_internal().0 {
            return Err(ErrCannotMigrateSession
                .gen_with_stack_by_args(go_args!("session has an active transaction")));
        }
        let vars = &mut self.sctx.vars;
        vars.encode_session_states(states)?;
        if let Some(handle) = &vars.state.session_binding_handle {
            handle.encode_session_states(states)?;
        }
        // Encode session system variables (Go session.go:4705-4743).
        let has_restrict_var_priv = self.sctx.privilege_manager.as_ref().is_none_or(|c| {
            c.request_dynamic_verification(&vars.active_roles, "RESTRICTED_VARIABLES_ADMIN", false)
        });
        let mut sys_vars = HashMap::new();
        for sv in get_sys_vars() {
            if sv.has_none_scope() || !sv.has_session_scope() || sv.read_only {
                continue;
            }
            let (val, keep) = vars.get_session_states_system_var(sv.name)?;
            if !keep {
                continue;
            }
            if !has_restrict_var_priv
                && tidb_base::sem::is_enabled()
                && tidb_base::sem::is_invisible_sys_var(sv.name)
            {
                // If the variable has a global scope, it should be the same with the global one.
                // Otherwise, it should be the same with the default value.
                let default_val = if sv.has_global_scope() {
                    vars.get_global_system_var(sv.name)?
                } else {
                    sv.value.clone()
                };
                if val != default_val {
                    // Case 1: the RESTRICTED_VARIABLES_ADMIN is revoked after setting the session variable.
                    // Case 2: the global variable is updated after the session is created.
                    // In any case, the variable can't be set in the new session, so give up.
                    return Err(
                        ErrCannotMigrateSession.gen_with_stack_by_args(go_args!(format!(
                            "session has set invisible variable '{}'",
                            sv.name
                        ))),
                    );
                }
                continue;
            }
            sys_vars.insert(sv.name.to_owned(), val);
        }
        states.system_vars = Some(sys_vars);
        Ok(())
    }

    /// Sets a global system variable on the session (Go `session.SetGlobalSysVar`,
    /// `pkg/session/session.go:1336-1353`).
    // go: session.SetGlobalSysVar L2 (INSTANCE scope; persisting to mysql.global_variables is write path, owner #58(a))
    fn set_global_sys_var(&mut self, name: &str, value: &str) -> Result<(), Error> {
        self.sctx.vars.set_global_sys_var(name, value)
    }

    // glue: interface method sessionctx.Context.GetRestrictedSQLExecutor (D12.15 P0)
    fn get_restricted_sql_executor(&self) -> Option<tidb_sessionctx::expropt::SQLExecutorRef> {
        #[cfg(test)]
        if let Some(ov) = &self.sctx.test_restricted_sql_executor_override {
            return Some(Arc::clone(ov));
        }
        Some(Arc::new(InternalSessionSqlExecutor {
            global: self.sctx.vars.global_vars_accessor.clone(),
            store: Arc::clone(&self.sctx.store),
            oracle: Arc::clone(&self.sctx.oracle),
            store_wired: self.sctx.store_wired,
            domain: self.sctx.domain.clone(),
            domain_is: Arc::clone(&self.sctx.domain_is),
            session_manager: self.sctx.session_manager.clone(),
            exec_pool: self.sctx.exec_pool.clone(),
            instance_addr: self.sctx.instance_addr.clone(),
            ddl_owner_fn: self.sctx.ddl_owner_fn.clone(),
            instance_plan_cache: self.sctx.instance_plan_cache.clone(),
            inspection_table_cache: self.sctx.vars.inspection_table_cache.clone(),
            optimizer_use_invisible_indexes: self.sctx.vars.optimizer_use_invisible_indexes,
            skip_missing_partition_stats: self.sctx.vars.skip_missing_partition_stats,
            caller_stmt_ctx: self.sctx.vars.stmt_ctx_arc(),
        }))
    }

    // glue: statement-scoped SQL digest prefetch cache accessor (#1526)
    fn prefetched_sql_digests(
        &self,
    ) -> Option<Arc<tidb_sessionctx::expropt::PrefetchedSqlDigests>> {
        Some(Arc::clone(&self.sctx.prefetched_sql_digests))
    }
}

/// Isolated internal-session restricted SQL executor implementing
/// [`tidb_sessionctx::expropt::SQLExecutor`] (Go `pkg/session/session.go:1880-1943`
/// `getInternalSession`, `D12.15 P0`).
// glue: isolated internal-session SQLExecutor bridge (D12.15 P0)
struct InternalSessionSqlExecutor {
    global: tidb_sessionctx::variable::session::SharedGlobalVarAccessor,
    store: Arc<dyn Storage>,
    oracle: Arc<dyn Oracle>,
    store_wired: bool,
    domain: Option<Arc<tidb_domain::Domain>>,
    domain_is: InfoSchemaRef,
    session_manager: Option<Arc<dyn SessionManager>>,
    exec_pool: Option<tidb_runtime::pool::ExecPool>,
    instance_addr: Option<String>,
    ddl_owner_fn: Option<tidb_executor::table_reader::GetDDLOwnerFn>,
    instance_plan_cache: Option<Arc<dyn tidb_sessionctx::context::InstancePlanCache>>,
    inspection_table_cache: Option<tidb_sessionctx::variable::session::InspectionTableCache>,
    optimizer_use_invisible_indexes: bool,
    skip_missing_partition_stats: bool,
    caller_stmt_ctx: Arc<tidb_sessionctx::stmtctx::StatementContext>,
}

/// RAII scope owning the isolated internal [`Session`] so cancellation, errors, or panics
/// always clear `inspection_table_cache` and propagate non-ignored warnings back to the caller.
// glue: RAII cleanup guard for internal-session restricted SQL (D12.15 P0)
struct InternalSessionScope {
    inner: Session,
    caller_stmt_ctx: Arc<tidb_sessionctx::stmtctx::StatementContext>,
    ignore_warning: bool,
    warnings_flushed: bool,
}

impl InternalSessionScope {
    fn flush_warnings(&mut self) -> Vec<tidb_base::contextutil::SQLWarn> {
        if self.warnings_flushed {
            return Vec::new();
        }
        self.warnings_flushed = true;
        if self.ignore_warning {
            return Vec::new();
        }
        let warns = self.inner.core.sctx.vars.stmt_ctx().get_warnings();
        if !warns.is_empty() {
            self.caller_stmt_ctx.append_warnings(&warns);
        }
        warns
    }
}

impl Drop for InternalSessionScope {
    fn drop(&mut self) {
        self.inner.core.sctx.vars.inspection_table_cache = None;
        let _ = self.flush_warnings();
    }
}

impl tidb_sessionctx::expropt::SQLExecutor for InternalSessionSqlExecutor {
    // go: session.ExecRestrictedSQL L2 (N2 isolated internal session via InternalSessionSqlExecutor; pkg/session/session.go:1970)
    fn exec_restricted_sql_async<'a>(
        &'a self,
        sql: &'a str,
        args: &'a [tidb_sessionctx::expropt::RestrictedSqlArg<'a>],
        opts: tidb_sessionctx::expropt::RestrictedSqlOptions,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<tidb_sessionctx::expropt::RestrictedSqlResult, Error>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            tidb_metrics::session_restricted_sql_inc();
            let formatted_sql = tidb_sessionctx::expropt::format_restricted_sql(sql, args)?;
            let mut inner = Session::build(
                Dialect::MySQL,
                Box::new(self.global.clone()),
                Arc::clone(&self.store),
                Arc::clone(&self.oracle),
                self.store_wired,
            );
            inner.core.sctx.domain = self.domain.clone();
            inner.core.sctx.domain_is = Arc::clone(&self.domain_is);
            inner.core.sctx.session_manager = self.session_manager.clone();
            inner.core.sctx.exec_pool = self.exec_pool.clone();
            inner.core.sctx.instance_addr = self.instance_addr.clone();
            inner.core.sctx.ddl_owner_fn = self.ddl_owner_fn.clone();
            inner.core.sctx.instance_plan_cache = self.instance_plan_cache.clone();
            // Go `createSessionFunc` + `getInternalSession` (`pkg/session/session.go:1185-1208`,
            // `1880-1943`): internal sys-pool sessions run with `User == nil`, `InRestrictedSQL = true`,
            // `CommonGlobalLoaded = true`, and default `NewSessionVars` `SQLMode = 0` (`ModeNone`,
            // without `ONLY_FULL_GROUP_BY` — required by internal SQL such as
            // `checkRegionHealth.genSQL`).
            inner.core.sctx.privilege_manager = None;
            inner.core.sctx.vars.user = None;
            inner.core.sctx.vars.in_restricted_sql = true;
            inner.core.sctx.vars.use_plan_baselines = false;
            inner.core.sctx.common_global_loaded = true;
            inner.core.sctx.vars.sql_mode = 0;
            let _ = inner.core.sctx.vars.set_system_var("autocommit", "1");
            let _ = inner
                .core
                .sctx
                .vars
                .set_system_var("max_execution_time", "0");
            let _ = inner
                .core
                .sctx
                .vars
                .set_system_var("tidb_constraint_check_in_place_pessimistic", "ON");
            inner.core.sctx.vars.inspection_table_cache = opts
                .inspection_table_cache
                .or_else(|| self.inspection_table_cache.clone());
            let _ = inner.core.sctx.vars.set_system_var(
                "tidb_opt_use_invisible_indexes",
                if self.optimizer_use_invisible_indexes {
                    "ON"
                } else {
                    "OFF"
                },
            );
            let _ = inner.core.sctx.vars.set_system_var(
                "tidb_skip_missing_partition_stats",
                if self.skip_missing_partition_stats {
                    "ON"
                } else {
                    "OFF"
                },
            );
            inner.core.sctx.internal_request_source = opts
                .internal_request_source
                .or(Some(tidb_kv::option::InternalTxnOthers));

            let mut scope = InternalSessionScope {
                inner,
                caller_stmt_ctx: Arc::clone(&self.caller_stmt_ctx),
                ignore_warning: opts.ignore_warning,
                warnings_flushed: false,
            };

            let parse_opts = tidb_parser::ParseOptions {
                sql_mode: tidb_parser::SQLMode(scope.inner.core.sctx.vars.sql_mode),
                ..Default::default()
            };
            let parsed = tidb_parser::parse(&formatted_sql, &parse_opts)
                .map_err(|pe| tidb_parser::format_parse_error(&formatted_sql, &pe))?;
            if parsed.stmts.len() != 1 {
                return Err(tidb_base::terror::ClassParser.new_std(tidb_base::errno::ErrSyntax));
            }
            let stmt = parsed.stmts.into_iter().next().expect("1 stmt");

            let rs_opt = scope.inner.execute_stmt(stmt, &formatted_sql).await?;
            let Some(mut rs) = rs_opt else {
                let warnings = scope.flush_warnings();
                return Ok(tidb_sessionctx::expropt::RestrictedSqlResult {
                    columns: Vec::new(),
                    rows: Vec::new(),
                    warnings,
                });
            };

            let fields = rs.fields(&scope.inner)?;
            let columns: Vec<String> = fields
                .iter()
                .map(|f| {
                    if !f.column_as_name.o.is_empty() {
                        f.column_as_name.o.clone()
                    } else {
                        f.column_name.o.clone()
                    }
                })
                .collect();
            let field_types: Vec<_> = fields.iter().map(|f| f.column_type.clone()).collect();

            let mut rows = Vec::new();
            let mut chk = rs.new_chunk()?;
            loop {
                if let Err(err) = rs.next(&mut scope.inner, &mut chk).await {
                    let _ = rs.close(&mut scope.inner).await;
                    return Err(err);
                }
                if chk.num_rows() == 0 {
                    break;
                }
                for r in 0..chk.num_rows() {
                    rows.push(chk.get_row(r).get_datum_row(&field_types));
                }
            }
            let close_res = rs.close(&mut scope.inner).await;
            let warnings = scope.flush_warnings();
            close_res?;
            Ok(tidb_sessionctx::expropt::RestrictedSqlResult {
                columns,
                rows,
                warnings,
            })
        })
    }
}

// glue: shared Domain::fetch_runaway_watches helper for SessionCore and SubquerySessionCtx
async fn fetch_runaway_watches_from_domain(
    domain: Option<Arc<tidb_domain::Domain>>,
) -> Result<Vec<tidb_executor::glue::RunawayWatchEntry>, Error> {
    match domain {
        Some(d) => {
            let rows = d.fetch_runaway_watches().await?;
            Ok(rows
                .into_iter()
                .map(|r| tidb_executor::glue::RunawayWatchEntry {
                    id: r.id,
                    resource_group_name: r.resource_group_name,
                    start_time: r.start_time,
                    end_time: r.end_time,
                    watch: r.watch,
                    watch_text: r.watch_text,
                    source: r.source,
                    action: r.action,
                    rule: r.rule,
                })
                .collect())
        }
        None => Ok(Vec::new()),
    }
}

// glue: shared infosync.GetAllServerInfo helper for SessionCore and SubquerySessionCtx
async fn fetch_all_server_info_from_domain(
    domain: Option<Arc<tidb_domain::Domain>>,
) -> Result<Vec<tidb_executor::glue::ServerInfoEntry>, Error> {
    let syncer = domain
        .as_ref()
        .and_then(|d| d.info_syncer())
        .or_else(|| tidb_domain::infosync::get_global_info_syncer().ok());
    let mut entries: Vec<tidb_executor::glue::ServerInfoEntry> = match syncer {
        Some(info) => info
            .get_all_server_info()
            .await?
            .into_values()
            .map(|s| {
                let server_id = s
                    .server_id_getter
                    .as_ref()
                    .map_or(s.server_id, |getter| getter());
                tidb_executor::glue::ServerInfoEntry {
                    ddl_id: s.ddl_id,
                    ip: s.ip,
                    port: s.listening_port,
                    status_port: s.status_port,
                    lease: s.lease,
                    version: s.version,
                    git_hash: s.git_hash,
                    labels: s.labels,
                    start_timestamp: s.start_timestamp,
                    server_id,
                }
            })
            .collect(),
        None => {
            // `--schema-sync=false` / local-only startup has no InfoSyncer: synthesize
            // the local node's ServerInfo matching `InfoSyncer::get_all_server_info`
            // without etcd (`specs/D12.13-infoschema-reader/cluster-storage-diag-spec.md`).
            let s = tidb_domain::infosync::get_server_info("local", None);
            let server_id = s
                .server_id_getter
                .as_ref()
                .map_or(s.server_id, |getter| getter());
            vec![tidb_executor::glue::ServerInfoEntry {
                ddl_id: s.ddl_id,
                ip: s.ip,
                port: s.listening_port,
                status_port: s.status_port,
                lease: s.lease,
                version: s.version,
                git_hash: s.git_hash,
                labels: s.labels,
                start_timestamp: s.start_timestamp,
                server_id,
            }]
        }
    };
    entries.sort_by(|a, b| a.ddl_id.cmp(&b.ddl_id));
    Ok(entries)
}

// glue: shared infosync.GetTiProxyServerInfo helper for SessionCore and SubquerySessionCtx
async fn fetch_tiproxy_server_info_from_domain(
    domain: Option<Arc<tidb_domain::Domain>>,
) -> Result<Vec<tidb_executor::glue::TiProxyServerInfoEntry>, Error> {
    let syncer = domain
        .as_ref()
        .and_then(|d| d.info_syncer())
        .or_else(|| tidb_domain::infosync::get_global_info_syncer().ok());
    let Some(info) = syncer else {
        return Ok(Vec::new());
    };
    let mut entries: Vec<tidb_executor::glue::TiProxyServerInfoEntry> = info
        .get_tiproxy_server_info()
        .await?
        .into_values()
        .map(|s| tidb_executor::glue::TiProxyServerInfoEntry {
            ip: s.ip,
            port: s.port,
            status_port: s.status_port,
            version: s.version,
            git_hash: s.git_hash,
            start_timestamp: s.start_timestamp,
        })
        .collect();
    entries.sort_by(|a, b| (&a.ip, &a.port).cmp(&(&b.ip, &b.port)));
    Ok(entries)
}

// glue: shared infosync.GetTiCDCServerInfo helper for SessionCore and SubquerySessionCtx
async fn fetch_ticdc_server_info_from_domain(
    domain: Option<Arc<tidb_domain::Domain>>,
) -> Result<Vec<tidb_executor::glue::TiCDCServerInfoEntry>, Error> {
    let syncer = domain
        .as_ref()
        .and_then(|d| d.info_syncer())
        .or_else(|| tidb_domain::infosync::get_global_info_syncer().ok());
    let Some(info) = syncer else {
        return Ok(Vec::new());
    };
    let mut entries: Vec<tidb_executor::glue::TiCDCServerInfoEntry> = info
        .get_ticdc_server_info()
        .await?
        .into_iter()
        .map(|s| tidb_executor::glue::TiCDCServerInfoEntry {
            address: s.address,
            version: s.version,
            git_hash: s.git_hash,
            start_timestamp: s.start_timestamp,
        })
        .collect();
    entries.sort_by(|a, b| a.address.cmp(&b.address));
    Ok(entries)
}

/// `infoschema.GetInstanceAddr` (`pkg/infoschema/cluster.go:151-164`), for `SessionCore` and
/// [`SubquerySessionCtx`]. `addr` is an explicit address that replaces the global InfoSyncer's.
// go: pkg/infoschema/cluster.go GetInstanceAddr L2 (supports explicit override or global InfoSyncer)
fn get_instance_addr(
    addr: Option<&str>,
    checker: Option<&dyn tidb_privilege::PrivilegeManager>,
    active_roles: &[tidb_parser::auth::RoleIdentity],
) -> Result<String, Error> {
    if tidb_executor::glue::hides_instance_details(checker, active_roles) {
        return Ok(tidb_domain::infosync::get_server_info_global()?
            .ddl_id
            .clone());
    }
    if let Some(addr) = addr {
        return Ok(addr.to_owned());
    }
    let info = tidb_domain::infosync::get_server_info_global()?;
    Ok(tidb_infoschema::cluster::join_host_port(
        &info.ip,
        info.status_port as u64,
    ))
}

/// Cloned session handles shared by [`SubquerySessionCtx`] when executing an uncorrelated
/// subquery during planning (`EvalSubqueryFirstRow`).
// glue: N2 subquery evaluation context parts without cyclic Arc or &mut SessionCore alias
#[derive(Clone)]
struct SubquerySessionShared {
    store: Arc<dyn Storage>,
    store_wired: bool,
    copr_vars: tidb_kv::copr::Variables,
    killer: Arc<SqlKiller>,
    kill_cancel: KillCancel,
    session_manager: Option<Arc<dyn SessionManager>>,
    stmt_exec_details: Option<tidb_execdetails::execdetails::StmtExecDetails>,
    kv_exec_details: Arc<tidb_execdetails::clientgo::AtomicExecDetails>,
    ru_details: Arc<tidb_execdetails::clientgo::AtomicRUDetails>,
    mem_exceed_log_hook: tidb_memory::action::LogHook,
    info_schema: InfoSchemaRef,
    domain: Option<Arc<tidb_domain::Domain>>,
    domain_info_schema: InfoSchemaRef,
    txn_scope: String,
    read_replica_scope: String,
    is_stmt_staleness: bool,
    exec_pool: Option<tidb_runtime::pool::ExecPool>,
    ddl_owner_fn: Option<tidb_executor::table_reader::GetDDLOwnerFn>,
    refresh_expr_ctx: tidb_planner::planctx::RefreshExprCtxFn,
    plan_ctx: tidb_planner::planctx::SessionPlanCtx,
    read_ts: Option<SubqueryReadTsSnapshot>,
    process_info: Arc<ProcessInfoSlot>,
    ext_pinned_ts: Option<u64>,
    instance_addr: Option<String>,
}

/// Starts a timestamp request without waiting for it, so that PD answers while this thread
/// plans. A Rust future does nothing until it is polled, while Go's `GetTimestampAsync` returns
/// with the request already on its way.
///
/// The poll queues the request and wakes the client's sending task. Tokio puts a task woken by a
/// worker thread into that worker's LIFO slot, which other workers do not steal from, so it would
/// only run once planning is over. Spawning any other task moves it to the worker's run queue and
/// wakes an idle worker, which sends the request now. (If tokio ever changes this, the request
/// is only sent later: nothing depends on it.)
// glue: oracle.GetTimestampAsync (the request part)
fn start_ts_future(mut fut: tidb_kv::kv::TsFuture) -> tidb_kv::kv::TsFuture {
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    match fut.as_mut().poll(&mut cx) {
        std::task::Poll::Ready(ts) => Box::pin(std::future::ready(ts)),
        std::task::Poll::Pending => {
            if let Ok(rt) = tokio::runtime::Handle::try_current() {
                rt.spawn(async {});
            }
            fut
        }
    }
}

/// Lightweight [`SessionContext`] borrowing the active statement's `&mut SessionVars` alongside
/// [`SubquerySessionShared`] so `tidb_executor::select::eval_subquery_first_row` can build and
/// execute an uncorrelated subquery's physical plan during `Compiler::compile`.
// glue: N2 SessionContext adapter for EvalSubqueryFirstRow
struct SubquerySessionCtx<'a> {
    vars: &'a mut SessionVars,
    shared: &'a SubquerySessionShared,
    trace_span: Option<tidb_execdetails::tracing::util::SpanHandle>,
    command_trace_info: Option<tidb_kv::TraceInfo>,
}

impl SessionContext for SubquerySessionCtx<'_> {
    // The default of these two is "none", which Security Enhanced Mode would take for a session
    // that may see everything.
    fn get_privilege_manager(&self) -> Option<tidb_privilege::PrivilegeManagerRef> {
        self.shared.plan_ctx.privilege_manager.clone()
    }
    fn get_instance_addr(&self) -> Result<String, Error> {
        get_instance_addr(
            self.shared.instance_addr.as_deref(),
            self.shared.plan_ctx.privilege_manager.as_deref(),
            &self.vars.active_roles,
        )
    }
    fn trace_span(&self) -> Option<tidb_execdetails::tracing::util::SpanHandle> {
        self.trace_span.clone()
    }
    fn set_trace_span(
        &mut self,
        span: Option<tidb_execdetails::tracing::util::SpanHandle>,
    ) -> Option<tidb_execdetails::tracing::util::SpanHandle> {
        std::mem::replace(&mut self.trace_span, span)
    }
    fn command_trace_info(&self) -> Option<tidb_kv::TraceInfo> {
        self.command_trace_info.clone()
    }
    fn get_session_vars(&self) -> &SessionVars {
        self.vars
    }
    fn get_session_vars_mut(&mut self) -> &mut SessionVars {
        self.vars
    }
    fn sql_killer(&self) -> Arc<SqlKiller> {
        Arc::clone(&self.shared.killer)
    }
    fn kill_cancel(&self) -> KillCancel {
        self.shared.kill_cancel.clone()
    }
    fn stmt_exec_details(&self) -> Option<tidb_execdetails::execdetails::StmtExecDetails> {
        self.shared.stmt_exec_details
    }
    fn kv_exec_details_handle(&self) -> Option<Arc<tidb_execdetails::clientgo::AtomicExecDetails>> {
        Some(Arc::clone(&self.shared.kv_exec_details))
    }
    fn ru_details_handle(&self) -> Option<Arc<tidb_execdetails::clientgo::AtomicRUDetails>> {
        Some(Arc::clone(&self.shared.ru_details))
    }
    fn runaway_manager(&self) -> Option<Arc<tidb_domain::runaway::Manager>> {
        self.shared
            .domain
            .as_ref()
            .and_then(|d| d.runaway_manager())
    }
    fn session_manager(&self) -> Option<Arc<dyn SessionManager>> {
        self.shared.session_manager.clone()
    }
    fn mem_exceed_log_hook(&self) -> Option<tidb_memory::action::LogHook> {
        Some(Arc::clone(&self.shared.mem_exceed_log_hook))
    }
    fn get_stmt_read_ts(&mut self) -> BoxFuture<'_, Result<u64, Error>> {
        let res = self
            .shared
            .read_ts
            .as_ref()
            .map(|(ts, _)| *ts)
            .ok_or_else(tidb_executor::select::err_subquery_needs_read_ts);
        async move { res }.boxed()
    }
    fn get_txn_info_schema(&mut self) -> Option<InfoSchemaRef> {
        Some(Arc::clone(&self.shared.info_schema))
    }
    fn get_domain_info_schema(&self) -> Option<InfoSchemaRef> {
        Some(Arc::clone(&self.shared.domain_info_schema))
    }
    fn get_txn_scope(&self) -> String {
        self.shared.txn_scope.clone()
    }
    fn get_read_replica_scope(&self) -> String {
        self.shared.read_replica_scope.clone()
    }
    fn is_stmt_staleness(&self) -> bool {
        self.shared.is_stmt_staleness
    }
    fn txn_start_ts(&mut self) -> Result<Option<u64>, Error> {
        Ok(self.shared.read_ts.as_ref().map(|(ts, _)| *ts))
    }
    fn set_process_info(
        &mut self,
        _sql: &str,
        _t: SystemTime,
        _command: u8,
        _max_execution_time: u64,
    ) {
    }
    fn update_process_info(&mut self) {
        update_process_info(
            &self.shared.process_info,
            self.vars,
            self.shared.ext_pinned_ts,
        );
    }
    fn advise_optimize_with_plan_and_then_warm_up(&mut self, _plan: &Plan) -> Result<(), Error> {
        Ok(())
    }
    fn get_expr_ctx(&self) -> tidb_sessionctx::exprctx::ExprContextRef {
        (self.shared.refresh_expr_ctx)(self.vars)
    }
    fn get_dist_sql_ctx(&self) -> Arc<tidb_sessionctx::distsql_ctx::DistSQLContext> {
        let vars = &*self.vars;
        let sc = vars.stmt_ctx();
        sc.get_or_init_dist_sql_from_cache(|| {
            let client = self
                .shared
                .store_wired
                .then(|| self.shared.store.get_client());
            let warn_handler: tidb_base::contextutil::WarnAppenderRef = sc.warn_handler();
            Arc::new(tidb_sessionctx::distsql_ctx::DistSQLContext {
                warn_handler: Some(warn_handler),
                in_restricted_sql: sc.in_restricted_sql,
                client,
                enabled_rate_limit_action: vars.enabled_rate_limit_action,
                enable_chunk_rpc: vars.enable_chunk_rpc,
                original_sql: sc.original_sql.clone(),
                kv_vars: self.shared.copr_vars.clone(),
                session_mem_tracker: Some(Arc::clone(&vars.mem_root)),
                location: sc.time_zone(),
                runtime_stats_coll: sc.runtime_stats_coll.clone(),
                sql_killer: Some(Arc::clone(&self.shared.killer)),
                kill_cancel: Some(self.shared.kill_cancel.clone()),
                cpu_usage: Arc::clone(&vars.sql_cpu_usages),
                err_ctx: sc.err_ctx(),
                dist_sql_concurrency: vars.dist_sql_scan_concurrency() as isize,
                replica_read_type: vars.get_replica_read(),
                weak_consistency: sc.weak_consistency,
                rc_check_ts: sc.rc_check_ts,
                not_fill_cache: sc.not_fill_cache,
                task_id: sc.task_id,
                priority: sc.priority,
                resource_group_tagger: Some(sc.get_resource_group_tagger()),
                enable_paging: vars.enable_paging,
                min_paging_size: vars.min_paging_size as isize,
                max_paging_size: vars.max_paging_size as isize,
                request_source_type: vars.request_source_type.clone(),
                explicit_request_source_type: vars.explicit_request_source_type.clone(),
                store_batch_size: vars.store_batch_size as isize,
                resource_group_name: sc.resource_group_name.clone(),
                load_based_replica_read_threshold: std::time::Duration::from_nanos(
                    vars.load_based_replica_read_threshold.max(0) as u64,
                ),
                runaway_checker: sc.runaway_checker.clone(),
                tikv_client_read_timeout: vars.get_tikv_client_read_timeout(),
                replica_closest_read_threshold: vars.replica_closest_read_threshold,
                connection_id: vars.connection_id,
                session_alias: vars.session_alias.clone(),
                exec_details: Arc::clone(&sc.sync_exec_details),
                kv_exec_details: Some(Arc::clone(&self.shared.kv_exec_details)),
                ru_details: Some(Arc::clone(&self.shared.ru_details)),
                kv_exec_counter: sc.kv_exec_counter(),
                try_cop_lite_worker: Arc::new(std::sync::atomic::AtomicU32::new(0)),
            })
        })
    }
    fn get_build_pb_ctx(&self) -> Result<Arc<tidb_sessionctx::planctx::BuildPBContext>, Error> {
        let vars = &*self.vars;
        let sc = vars.stmt_ctx();
        let cached = sc.get_or_init_build_pb_ctx_from_cache(|| {
            Arc::new(tidb_sessionctx::planctx::BuildPBContext {
                expr_ctx: (self.shared.refresh_expr_ctx)(vars)
                    as tidb_sessionctx::exprctx::BuildContextRef,
                client: self.shared.store.get_client(),
                tiflash_fast_scan: vars.tiflash_fast_scan,
                tiflash_fine_grained_shuffle_batch_size: vars
                    .tiflash_fine_grained_shuffle_batch_size,
                group_concat_max_len: vars.group_concat_max_len,
                in_explain_stmt: sc.in_explain_stmt,
                warn_handler: Some(sc.warn_handler() as tidb_base::contextutil::WarnAppenderRef),
                extra_warnghandler: Some(
                    Arc::clone(&sc.extra_warn_handler) as tidb_base::contextutil::WarnAppenderRef
                ),
                corr_values: None,
            })
        });
        Ok(cached
            .downcast::<tidb_sessionctx::planctx::BuildPBContext>()
            .expect("StatementContext build_pb_ctx_cache holds BuildPBContext"))
    }
    fn get_ranger_ctx(&self) -> Arc<tidb_sessionctx::ranger::context::RangerContext> {
        let vars = &*self.vars;
        let sc = vars.stmt_ctx();
        Arc::new(tidb_sessionctx::ranger::context::RangerContext {
            type_ctx: sc.type_ctx(),
            err_ctx: sc.err_ctx(),
            expr_ctx: (self.shared.refresh_expr_ctx)(vars)
                as tidb_sessionctx::exprctx::BuildContextRef,
            range_fallback_handler: Arc::clone(&sc.range_fallback_handler),
            plan_cache_tracker: Arc::clone(&sc.plan_cache_tracker),
            optimizer_fix_control: vars.get_optimizer_fix_control_map().clone(),
            use_cache: false,
            in_prepared_plan_building: sc.in_prepared_plan_building,
            regard_null_as_point: vars.regard_null_as_point,
            opt_prefix_index_single_scan: vars.opt_prefix_index_single_scan,
        })
    }
    fn get_info_schema(&self) -> Option<InfoSchemaRef> {
        Some(Arc::clone(&self.shared.info_schema))
    }
    fn get_store(&self) -> Option<Arc<dyn Storage>> {
        self.shared
            .store_wired
            .then(|| Arc::clone(&self.shared.store))
    }
    fn get_plan_ctx(&self) -> tidb_planner::planctx::SessionPlanCtx {
        self.shared.plan_ctx.clone()
    }
    fn get_snapshot_with_stmt_read_ts(
        &mut self,
    ) -> BoxFuture<'_, Result<Arc<dyn tidb_kv::kv::Snapshot>, Error>> {
        let res = match &self.shared.read_ts {
            Some((_, Ok(snap))) => Ok(Arc::clone(snap)),
            Some((_, Err(err))) => Err(err.clone()),
            None => Err(tidb_executor::select::err_subquery_needs_read_ts()),
        };
        async move { res }.boxed()
    }
    fn exec_pool(&self) -> Option<tidb_runtime::pool::ExecPool> {
        self.shared.exec_pool.clone()
    }
    fn get_ddl_owner_fn(&self) -> Option<tidb_executor::table_reader::GetDDLOwnerFn> {
        self.shared.ddl_owner_fn.as_ref().map(Arc::clone)
    }
    fn fetch_runaway_watches(
        &mut self,
    ) -> BoxFuture<'_, Result<Vec<tidb_executor::glue::RunawayWatchEntry>, Error>> {
        fetch_runaway_watches_from_domain(self.shared.domain.clone()).boxed()
    }
    fn fetch_all_server_info(
        &mut self,
    ) -> BoxFuture<'_, Result<Vec<tidb_executor::glue::ServerInfoEntry>, Error>> {
        fetch_all_server_info_from_domain(self.shared.domain.clone()).boxed()
    }
    fn fetch_tiproxy_server_info(
        &mut self,
    ) -> BoxFuture<'_, Result<Vec<tidb_executor::glue::TiProxyServerInfoEntry>, Error>> {
        fetch_tiproxy_server_info_from_domain(self.shared.domain.clone()).boxed()
    }
    fn fetch_ticdc_server_info(
        &mut self,
    ) -> BoxFuture<'_, Result<Vec<tidb_executor::glue::TiCDCServerInfoEntry>, Error>> {
        fetch_ticdc_server_info_from_domain(self.shared.domain.clone()).boxed()
    }
}

impl tidb_sessiontxn::TxnManager for SessionCore {
    // glue: interface method TxnManager.AdviseWarmup
    fn advise_warmup(&mut self) -> Result<(), Error> {
        self.txn_manager.advise_warmup(&mut self.sctx)
    }
    // glue: interface method TxnManager.AdviseOptimizeWithPlan
    fn advise_optimize_with_plan(&mut self, plan: Option<&dyn PlanInfo>) -> Result<(), Error> {
        self.txn_manager
            .advise_optimize_with_plan(&mut self.sctx, plan)
    }
    // glue: interface method TxnManager.EnterNewTxn
    fn enter_new_txn(&mut self, req: EnterNewTxnRequest) -> BoxFuture<'_, Result<(), Error>> {
        async move { self.txn_manager.enter_new_txn(&mut self.sctx, req).await }.boxed()
    }
    // glue: interface methods TxnManager.OnStmtStart and TxnManager.GetCurrentStmt
    fn on_stmt_start_with_current_stmt(&mut self) -> Result<(), Error> {
        let node = self.txn_manager.get_current_stmt().map(Arc::clone);
        let r = self
            .txn_manager
            .on_stmt_start(&mut self.sctx, node.as_deref());
        // The statement stays the current one (Go passes the node it already holds).
        self.txn_manager.set_current_stmt(node);
        r
    }
}

/// `errIsNoisy`: errors not worth a warning log.
// go: errIsNoisy L1
pub fn err_is_noisy(err: &Error) -> bool {
    if tidb_kv::error::ErrKeyExists.equal(err) {
        return true;
    }
    if tidb_store::driver::error::ErrLockAcquireFailAndNoWaitSet.equal(err) {
        return true;
    }
    false
}

// go: isEndTxnStmt L1 [M-ERRVAL]
pub fn is_end_txn_stmt(stmt: &ast::Stmt, vars: &SessionVars) -> Result<bool, Error> {
    match stmt {
        ast::Stmt::Rollback(_) | ast::Stmt::Commit(_) => Ok(true),
        ast::Stmt::Execute(n) => {
            let ps = get_prepared_stmt(n, vars)?;
            let ps = ps.lock();
            is_end_txn_stmt(&ps.prepared_ast.stmt, vars)
        }
        _ => Ok(false),
    }
}

/// The crucial operations Go logs (DDL, user and privilege statements) are not in the Rust
/// AST: every statement is a general query.
// go: logStmt L2 (the crucial statements are not in the Rust AST)
fn log_stmt(exec_stmt: &ExecStmt, s: &mut SessionCore) {
    // log-skip: logStmt:4322 crucial DDL/user/privilege statements are not in the Rust AST
    // log-skip: logStmt:4328 crucial DDL/user/privilege statements are not in the Rust AST
    log_general_query(exec_stmt, s, false);
}

// go: logGeneralQuery L2 (the user's login string comes with D04.1)
fn log_general_query(exec_stmt: &ExecStmt, s: &mut SessionCore, is_prepared: bool) {
    if tidb_sessionctx::variable::tidb_vars::ProcessGeneralLog
        .load(std::sync::atomic::Ordering::SeqCst)
        && !s.sctx.vars.in_restricted_sql
    {
        let mut query = if is_prepared {
            exec_stmt.origin_text().to_owned()
        } else {
            exec_stmt.get_text_to_log(s, false)
        };

        query = tidb_executor::adapter::query_replacer_replace(&query);
        let schema_version = tidb_sessionctx::expropt::MetaOnlyInfoSchema::schema_meta_version(
            &*s.sctx.get_info_schema(),
        );
        let is_read_consistency = s.sctx.vars.is_isolation("READ-COMMITTED");
        let vars = &s.sctx.vars;
        if vars.enable_redact_log != tidb_base::errors::RedactLogEnable {
            query.push_str(&tidb_base::redact::string(
                &vars.enable_redact_log,
                &String::from_utf8_lossy(&vars.state.plan_cache_params.lock().string()),
            ));
        }
        let txn_mode = vars.get_readable_txn_mode();
        tidb_base::log_general!(
            "GENERAL_LOG",
            "conn" => vars.connection_id,
            "session_alias" => vars.session_alias.as_str(),
            "user" => "", // vars.User.LoginString(): the user comes with D04.1
            "schemaVersion" => schema_version,
            "txnStartTS" => vars.state.txn_ctx.start_ts,
            "forUpdateTS" => vars.state.txn_ctx.get_for_update_ts(),
            "isReadConsistency" => is_read_consistency,
            "currentDB" => vars.current_db.as_str(),
            "isPessimistic" => vars.state.txn_ctx.is_pessimistic,
            "sessionTxnMode" => txn_mode.as_str(),
            "sql" => query.as_str(),
        );
    }
}

/// `sqlLogMaxLen`: the longest SQL text in a log line.
const SQL_LOG_MAX_LEN: usize = 1024;

// go: sqlForLog L1
pub fn sql_for_log(sql: &str) -> String {
    let mut sql = sql.to_owned();
    if sql.len() > SQL_LOG_MAX_LEN {
        let mut cut = SQL_LOG_MAX_LEN;
        while !sql.is_char_boundary(cut) {
            cut -= 1;
        }
        let len = sql.len();
        sql.truncate(cut);
        sql.push_str(&format!("(len:{len})"));
    }
    tidb_executor::adapter::format_sql(&sql)
}

impl Session {
    /// A test session with Go's default variables over an unwired test store.
    // glue: test-only stand-in for createSession / CreateSession4Test (D05.3)
    #[cfg(test)]
    pub fn new(dialect: Dialect, global: Box<dyn GlobalVarAccessor>) -> Session {
        let store = Arc::new(UnwiredStore);
        Session::build(
            dialect,
            global,
            Arc::<UnwiredStore>::clone(&store),
            store,
            false,
        )
    }

    /// A session over `store` and its TSO.
    // glue: stand-in for createSession (D05.3)
    pub fn with_store(
        dialect: Dialect,
        global: Box<dyn GlobalVarAccessor>,
        store: Arc<dyn Storage>,
        oracle: Arc<dyn Oracle>,
    ) -> Session {
        Session::build(dialect, global, store, oracle, true)
    }

    /// Marks whether this session exposes a wired KV/coprocessor client (for downstream test mocks).
    // glue: test-only helper for downstream crate tests simulating an unwired store
    #[doc(hidden)]
    pub fn set_store_wired_for_test(&mut self, wired: bool) {
        self.core.sctx.store_wired = wired;
    }

    /// The session over `store` / `oracle`; `store_wired` tells whether the store has a client.
    // glue: stand-in for createSession (D05.3)
    fn build(
        dialect: Dialect,
        global: Box<dyn GlobalVarAccessor>,
        store: Arc<dyn Storage>,
        oracle: Arc<dyn Oracle>,
        store_wired: bool,
    ) -> Session {
        tidb_planner::register_expression_hooks();
        tidb_planner::bindinfo::register_binding_hint_preparer();
        let mut vars = SessionVars::new(global);
        let killer = SqlKiller::new();
        killer.conn_id.store(vars.connection_id, Ordering::SeqCst);
        vars.mem_root.set_killer(Some(Arc::clone(&killer)));
        let kill_cancel = KillCancel::with_conn_id(killer.signal_handle(), killer.conn_id_handle());
        {
            let notify_kill = kill_cancel.clone();
            killer.set_on_kill(Some(Box::new(move || notify_kill.notify())));
        }
        let txn = LazyTxn::with_kill(killer.signal_handle(), kill_cancel.clone());
        vars.set_status_flag(tidb_base::mysql::ServerStatusAutocommit, true);
        vars.state.session_binding_handle = Some(Arc::new(
            tidb_planner::session_binding::new_session_binding_handle(),
        ));
        let initial_db: Arc<str> = Arc::from(vars.current_db.as_str());
        let stmt_pinned = Arc::new(parking_lot::Mutex::new(StmtPinnedTables::default()));
        let stale_pinned_lookup: tidb_planner::core::plan_cache_utils::StalePinnedLookupFn = {
            let sp = Arc::clone(&stmt_pinned);
            Arc::new(move |v: i64| sp.lock().for_version(v))
        };
        Session {
            core: SessionCore {
                sctx: SessCtx {
                    vars,
                    txn,
                    store_wired,
                    killer,
                    kill_cancel,
                    session_manager: None,
                    mem_exceed_log_hook: build_mem_exceed_log_hook(None),
                    process_info: Arc::new(ProcessInfoSlot::empty()),
                    cursor_tracker: Arc::new(tidb_sessionctx::cursor::new_tracker()),
                    kv_store_prop: crate::sessionexpr::new_kv_store_prop(Arc::clone(&store)),
                    cached_current_db: parking_lot::Mutex::new(initial_db),
                    cached_expr_ctx: parking_lot::Mutex::new(None),
                    expr_handles: parking_lot::Mutex::new(None),
                    cached_refresh_expr_ctx: parking_lot::Mutex::new(None),
                    store,
                    oracle,
                    domain: None,
                    nonexistent_domain_tables: std::collections::HashSet::new(),
                    stmt_pinned,
                    empty_local_temp_tables: tidb_infoschema::new_shared_session_tables(),
                    stale_pinned_lookup,
                    pinned_observer: None,
                    tiflash_replan_saved_engines: None,
                    domain_is: Arc::new(tidb_infoschema::infoschema_v2::new_info_schema_v2(
                        None,
                        None,
                        tidb_infoschema::new_data(),
                    )),
                    values: HashMap::new(),
                    txn_end: false,
                    readonly_user_vars: None,
                    current_plan: None,
                    last_executed_plan: None,
                    process: None,
                    start_time: None,
                    internal_request_source: None,
                    common_global_loaded: false,
                    plan_cache: None,
                    instance_plan_cache: None,
                    exec_pool: None,
                    privilege_manager: None,
                    ddl_owner_fn: None,
                    external_read: ExternalReadState::default(),
                    stmt_exec_details: None,
                    kv_exec_details: Arc::new(
                        tidb_execdetails::clientgo::AtomicExecDetails::default(),
                    ),
                    ru_details: Arc::new(tidb_execdetails::clientgo::AtomicRUDetails::default()),
                    subquery_read_ts: None,
                    stale_read_inputs: Default::default(),
                    plan_cache_stale_read: None,
                    subquery_eval_state: None,
                    instance_addr: None,
                    stmt_stats: tidb_observe::topsql::stmtstats::create_statement_stats(),
                    active_trace_span: None,
                    command_trace_info: Arc::new(parking_lot::Mutex::new(None)),
                    prefetched_sql_digests: Arc::new(
                        tidb_sessionctx::expropt::PrefetchedSqlDigests::new_compile_only(),
                    ),
                    #[cfg(test)]
                    test_restricted_sql_executor_override: None,
                },
                txn_manager: new_txn_manager(),
            },
            running: None,
            next_seq: 0,
            executed_stmts: 0,
            dialect,
            start_ts: StartTsGuards::default(),
            #[cfg(test)]
            short_compiles: 0,
            #[cfg(test)]
            general_compile_only: false,
        }
    }

    /// Snapshots `(connection_id, session_alias)` once at command dispatch entry (matching Go
    /// `pkg/server/conn.go:1103-1112`), so multi-statement packets that run
    /// `SET @@tidb_session_alias` keep the command-entry `Context.source_stmt.session_alias`
    /// for the remainder of that packet while subsequent commands pick up the updated alias.
    // glue: Go conn.go:1103-1112 per-command TraceInfo snapshot (#1454)
    pub fn enter_command_trace_info(&self) -> CommandTraceInfoGuard {
        let info = Some(tidb_kv::TraceInfo {
            connection_id: self.core.sctx.vars.connection_id,
            session_alias: self.core.sctx.vars.session_alias.clone(),
        });
        let slot = Arc::clone(&self.core.sctx.command_trace_info);
        let prev = std::mem::replace(&mut *slot.lock(), info);
        CommandTraceInfoGuard { slot, prev }
    }

    /// Sets the `ExecPool` the connection runs on (N3-A1 §3.1 items 3 and 5): the
    /// statement's executors start their tasks on it (`ExecCtx.pool`), so that their
    /// time-sliced checkpoints yield and their stalls are detected. `None`: the tasks go to
    /// the current tokio runtime, uninstrumented.
    // glue: N3 ExecPool handle of the session (N3-A1 §3.1)
    pub fn set_exec_pool(&mut self, pool: Option<tidb_runtime::pool::ExecPool>) {
        self.core.sctx.exec_pool = pool;
    }

    /// Sets the statement's `StmtExecDetails` context value (Go: `context.WithValue(ctx,
    /// execdetails.StmtExecDetailKey, &execdetails.StmtExecDetails{})` in `conn.handleStmt`
    /// and `conn.executePlanCacheStmt`; M-GOCTX). The server calls it again with the
    /// accumulated write time before the result set is closed, which is when the slow log
    /// reads it.
    // glue: the GoCtx value StmtExecDetailKey (M-GOCTX)
    pub fn set_stmt_exec_details(
        &mut self,
        details: Option<tidb_execdetails::execdetails::StmtExecDetails>,
    ) {
        self.core.sctx.stmt_exec_details = details;
    }

    /// Sets the cached zero-blocking DDL owner lookup passed into `TableReaderExecutor`
    /// (`SessionContext::get_ddl_owner_fn`, D06.5 Part 2b).
    // glue: live DDL owner cache hook wired from SchemaSync/InfoSyncer
    pub fn set_ddl_owner_fn(&mut self, f: Option<tidb_executor::table_reader::GetDDLOwnerFn>) {
        self.core.sctx.ddl_owner_fn = f;
    }

    /// Binds the privilege manager (`privilege.BindPrivilegeManager(s, pm)`, D04.1).
    // go-part: BindPrivilegeManager L1
    pub fn set_privilege_manager(&mut self, pm: Option<tidb_privilege::PrivilegeManagerRef>) {
        self.core.sctx.privilege_manager = pm;
        *self.core.sctx.cached_expr_ctx.lock() = None;
        *self.core.sctx.cached_refresh_expr_ctx.lock() = None;
    }

    /// Returns the bound privilege manager (`privilege.GetPrivilegeManager(s)`, D04.1).
    // go-part: GetPrivilegeManager L1
    pub fn privilege_manager(&self) -> Option<&tidb_privilege::PrivilegeManagerRef> {
        self.core.sctx.privilege_manager.as_ref()
    }

    /// Sets an explicit `IP:StatusPort` override for `GetInstanceAddr` (tests / `--schema-sync=false`).
    // glue: optional instance_addr override for GetInstanceAddr
    pub fn set_instance_addr(&mut self, addr: Option<String>) {
        self.core.sctx.instance_addr = addr;
    }

    /// Installs external read-TS execution configuration for subsequent statements on this
    /// session (N11 §4.4).
    // glue: external read-TS session API (no Go counterpart)
    pub fn set_external_read_config(&mut self, config: ExternalReadConfig) {
        self.core.sctx.last_executed_plan = None;
        self.core.sctx.external_read.set_config(config);
    }

    /// Clears the active external read-TS configuration while keeping the last statement's
    /// [`ExternalReadReport`] readable.
    // glue: external read-TS session API (no Go counterpart)
    pub fn clear_external_read_config(&mut self) {
        self.core.sctx.external_read.clear_config();
    }

    /// Returns the currently active external read-TS configuration, if any.
    // glue: external read-TS session API (no Go counterpart)
    pub fn external_read_config(&self) -> Option<ExternalReadConfig> {
        self.core.sctx.external_read.config
    }

    /// Returns the diagnostic report recorded for the most recent statement executed while
    /// [`ExternalReadConfig`] was active.
    // glue: external read-TS session API (no Go counterpart)
    pub fn last_external_read_report(&self) -> Option<ExternalReadReport> {
        self.core.sctx.external_read.last_report
    }

    /// Returns the immutable [`Plan`] (`PhysicalPlanRef`) compiled for the most recent
    /// statement execution, including binary `COM_STMT_EXECUTE` (where `current_plan` is
    /// cleared for `SHOW PROCESSLIST`). Returns `None` if compilation did not complete.
    // glue: immutable last-executed physical plan accessor (no Go counterpart)
    pub fn last_executed_plan(&self) -> Option<&Plan> {
        self.core.sctx.last_executed_plan.as_ref()
    }

    /// Takes the immutable [`Plan`] (`PhysicalPlanRef`) compiled for the most recent
    /// statement execution, clearing the stored handle.
    // glue: immutable last-executed physical plan taker (no Go counterpart)
    pub fn take_last_executed_plan(&mut self) -> Option<Plan> {
        self.core.sctx.last_executed_plan.take()
    }

    /// Installs a [`Plan`] for integration tests exercising streaming shadow sinks.
    // glue: test-only last_executed_plan setter
    #[doc(hidden)]
    pub fn set_last_executed_plan_for_test(&mut self, plan: Option<Plan>) {
        self.core.sctx.last_executed_plan = plan;
    }

    /// The connection's dialect (ADR 0010 §4.4).
    // glue: ADR 0010 §4.4
    pub fn dialect(&self) -> Dialect {
        self.dialect
    }

    /// `GetSessionVars()`.
    // glue: accessor (Go session.GetSessionVars)
    pub fn vars(&self) -> &SessionVars {
        &self.core.sctx.vars
    }

    /// `GetSessionVars()`, for writing.
    // glue: accessor (Go session.GetSessionVars)
    pub fn vars_mut(&mut self) -> &mut SessionVars {
        &mut self.core.sctx.vars
    }

    /// `loadCommonGlobalVariablesIfNeeded` for a caller that opens the session (the
    /// connection loads the global values when it opens).
    // glue: session.loadCommonGlobalVariablesIfNeeded for the connection
    pub fn load_common_global_variables_if_needed(&mut self) -> Result<(), Error> {
        self.core.sctx.load_common_global_variables_if_needed()
    }

    /// The session as the executor framework and the transaction manager see it.
    // glue: accessor
    pub fn core(&self) -> &SessionCore {
        &self.core
    }

    /// The session as the executor framework and the transaction manager see it.
    // glue: accessor
    pub fn core_mut(&mut self) -> &mut SessionCore {
        &mut self.core
    }

    /// The part of the session the providers see.
    // glue: accessor
    pub fn sctx(&self) -> &SessCtx {
        &self.core.sctx
    }

    /// The SQL killer (KILL and `max_execution_time` signal it from other tasks).
    // glue: accessor (SessionVars.SQLKiller, N2 SessionShared)
    pub fn sql_killer(&self) -> &Arc<SqlKiller> {
        &self.core.sctx.killer
    }

    /// Resettable session-level cancellation notifier paired with [`Self::sql_killer`].
    // glue: N3 §3.3 KillCancel paired with SqlKiller
    pub fn kill_cancel(&self) -> KillCancel {
        self.core.sctx.kill_cancel.clone()
    }

    /// Advises the connection loop on the next action after a statement error
    /// (`sessiontxn.GetTxnManager(sctx).OnStmtErrorForNextAction`).
    // go-part: txnManager.OnStmtErrorForNextAction (exposed on Session for ClientConn::handle_query)
    pub fn on_stmt_error_for_next_action(
        &mut self,
        point: tidb_sessiontxn::StmtErrorHandlePoint,
        err: Error,
    ) -> (tidb_sessiontxn::StmtErrorAction, Result<(), Error>) {
        let core = &mut self.core;
        core.txn_manager
            .on_stmt_error_for_next_action(&mut core.sctx, point, err)
    }

    /// Sets the session's charset and collation from a MySQL collation ID.
    // glue: delegator to SessionCore::set_collation
    pub fn set_collation(&mut self, co_id: i32) -> Result<(), Error> {
        self.core.set_collation(co_id)
    }

    /// `LastInsertID` returns `StmtCtx.LastInsertID` when non-zero, falling back to
    /// `StmtCtx.InsertID` (Go `session.LastInsertID`, `pkg/session/session.go:355-360`).
    // go: session.LastInsertID L1
    pub fn last_insert_id(&self) -> u64 {
        let sc = self.core.sctx.vars.stmt_ctx();
        let last = sc.last_insert_id();
        if last > 0 { last } else { sc.insert_id }
    }

    /// `SetTLSState` records the connection's TLS state on `SessionVars`
    /// (Go `session.SetTLSState`, `pkg/session/session.go:378`).
    // go: session.SetTLSState L1
    pub fn set_tls_state(&mut self, tls_state: Option<Arc<tidb_base::tls::TlsConnectionState>>) {
        self.core.sctx.vars.tls_connection_state = tls_state;
    }

    /// `SetCompressionAlgorithm` records the MySQL wire compression algorithm on `SessionVars`
    /// (Go `session.SetCompressionAlgorithm`, `pkg/session/session.go:385`).
    // go: session.SetCompressionAlgorithm L1
    pub fn set_compression_algorithm(&mut self, alg: isize) {
        self.core.sctx.vars.compression_algorithm = alg as i64;
    }

    /// `SetCompressionLevel` records the MySQL wire compression level on `SessionVars`
    /// (Go `session.SetCompressionLevel`, `pkg/session/session.go:389`).
    // go: session.SetCompressionLevel L1
    pub fn set_compression_level(&mut self, level: i32) {
        self.core.sctx.vars.compression_level = i64::from(level);
    }

    /// `SetPort` records the client TCP port on `SessionVars`
    /// (Go `session.SetPort`, `pkg/session/session.go:4478`).
    // go: session.SetPort L1
    pub fn set_port(&mut self, port: &str) {
        self.core.sctx.vars.port = port.to_owned();
    }

    /// `MatchIdentity` resolves `(user, host)` against the privilege table into `(auth_user, auth_host)`
    /// (Go `session.MatchIdentity`, `pkg/session/session.go:3241`).
    // go: session.MatchIdentity L2 (explicit privilege Handle)
    pub fn match_identity(
        &self,
        priv_handle: Option<&Arc<tidb_privilege::Handle>>,
        user: &str,
        host: &str,
    ) -> Result<(String, String), Error> {
        let Some(handle) = priv_handle else {
            return Ok((user.to_owned(), host.to_owned()));
        };
        let up = tidb_privilege::UserPrivileges::new("", "", Arc::clone(handle));
        up.match_identity(user, host, true)
            .ok_or_else(|| tidb_base::errors::new("user not found"))
    }

    /// `AuthPluginForUser` returns the configured authentication plugin for `(auth_user, auth_host)`
    /// (Go `session.AuthPluginForUser`, `pkg/session/session.go:2902`).
    // go: session.AuthPluginForUser L2 (explicit privilege Handle)
    pub fn auth_plugin_for_user(
        &self,
        priv_handle: Option<&Arc<tidb_privilege::Handle>>,
        auth_user: &str,
        auth_host: &str,
    ) -> Result<String, Error> {
        let Some(handle) = priv_handle else {
            return Ok(tidb_base::mysql::AuthNativePassword.to_owned());
        };
        let up = tidb_privilege::UserPrivileges::new("", "", Arc::clone(handle));
        up.get_auth_plugin_for_connection(auth_user, auth_host)
    }

    /// `Auth` authenticates a client connection, attaches the session's `PrivilegeManager`, and
    /// populates `SessionVars.user`, `active_roles`, and `resource_group_name`
    /// (Go `session.Auth`, `pkg/session/session.go:2914`).
    // go: session.Auth L2 (explicit privilege Handle; no failedLoginTracking/passwordLocking write path or sandbox mode per D03.1-D1(a)/D04.1)
    pub async fn auth(
        &mut self,
        priv_handle: Option<&Arc<tidb_privilege::Handle>>,
        user: &tidb_parser::auth::UserIdentity,
        auth_data: &[u8],
        salt: &[u8],
        is_unix_socket: bool,
    ) -> Result<(), Error> {
        let has_pwd = if auth_data.is_empty() { "NO" } else { "YES" };
        let Some(handle) = priv_handle.map(Arc::clone) else {
            // Fail closed when no privilege handle is attached.
            return Err(
                tidb_privilege::ErrAccessDenied.fast_gen_by_args(tidb_base::go_args!(
                    user.username.clone(),
                    user.hostname.clone(),
                    has_pwd
                )),
            );
        };

        let mut up = tidb_privilege::UserPrivileges::new("", "", Arc::clone(&handle));
        up.is_metric_table = Some(Arc::new(|t: &str| {
            tidb_infoschema::metrics_schema::is_metric_table(&t.to_ascii_lowercase())
        }));
        let Some((auth_user, auth_host)) = up.match_identity(&user.username, &user.hostname, true)
        else {
            return Err(
                tidb_privilege::ErrAccessDenied.fast_gen_by_args(tidb_base::go_args!(
                    user.username.clone(),
                    user.hostname.clone(),
                    has_pwd
                )),
            );
        };

        let tls_state = self
            .core
            .sctx
            .vars
            .tls_connection_state
            .as_ref()
            .map(Arc::clone);
        let info = up
            .connection_verification_async(
                user,
                &auth_user,
                &auth_host,
                auth_data,
                salt,
                tls_state.as_deref(),
                is_unix_socket,
                None,
            )
            .await?;
        up.auth_success(&auth_user, &auth_host);
        let default_roles = handle.get().get_default_roles(&auth_user, &auth_host);
        self.set_privilege_manager(Some(Arc::new(up)));
        let vars = self.vars_mut();
        vars.user = Some(tidb_parser::auth::UserIdentity {
            username: user.username.clone(),
            hostname: user.hostname.clone(),
            current_user: false,
            auth_username: auth_user,
            auth_hostname: auth_host,
            auth_plugin: user.auth_plugin.clone(),
        });
        vars.active_roles = default_roles;
        if tidb_sessionctx::variable::tidb_vars::EnableResourceControl
            .load(std::sync::atomic::Ordering::SeqCst)
            && !info.resource_group_name.is_empty()
        {
            vars.resource_group_name = info.resource_group_name;
        }
        Ok(())
    }

    /// `AuthWithoutVerification` attaches user identity and default roles without password
    /// verification (Go `session.AuthWithoutVerification`, `pkg/session/session.go:3259`).
    // go: session.AuthWithoutVerification L2 (explicit privilege Handle)
    pub fn auth_without_verification(
        &mut self,
        priv_handle: Option<&Arc<tidb_privilege::Handle>>,
        user: &tidb_parser::auth::UserIdentity,
    ) -> bool {
        let Some(handle) = priv_handle.map(Arc::clone) else {
            self.vars_mut().user = Some(user.clone());
            return true;
        };
        let mut up = tidb_privilege::UserPrivileges::new("", "", Arc::clone(&handle));
        up.is_metric_table = Some(Arc::new(|t: &str| {
            tidb_infoschema::metrics_schema::is_metric_table(&t.to_ascii_lowercase())
        }));
        let auth_user = if user.auth_username.is_empty() {
            user.username.as_str()
        } else {
            user.auth_username.as_str()
        };
        let auth_host = if user.auth_hostname.is_empty() {
            user.hostname.as_str()
        } else {
            user.auth_hostname.as_str()
        };
        if !up.get_auth_without_verification(auth_user, auth_host) {
            return false;
        }
        let default_roles = handle.get().get_default_roles(&up.user, &up.host);
        self.set_privilege_manager(Some(Arc::new(up)));
        let vars = self.vars_mut();
        vars.user = Some(user.clone());
        vars.active_roles = default_roles;
        true
    }

    /// Returns whether this TiDB instance is the DDL owner (`SessionCore::is_ddl_owner`).
    // glue: delegator to SessionCore::is_ddl_owner
    pub fn is_ddl_owner(&self) -> bool {
        self.core.is_ddl_owner()
    }

    /// Sets a global system variable (`SessionCore::set_global_sys_var`).
    // glue: delegator to SessionCore::set_global_sys_var
    pub fn set_global_sys_var(&mut self, name: &str, value: &str) -> Result<(), Error> {
        self.core.set_global_sys_var(name, value)
    }

    /// Releases an advisory lock held by the session (`SessionCore::release_advisory_lock`).
    // glue: delegator to SessionCore::release_advisory_lock
    pub fn release_advisory_lock(&self, lock_name: &str) -> bool {
        self.core.release_advisory_lock(lock_name)
    }

    /// Releases all advisory locks held by the session (`SessionCore::release_all_advisory_locks`).
    // glue: delegator to SessionCore::release_all_advisory_locks
    pub fn release_all_advisory_locks(&self) -> i64 {
        self.core.release_all_advisory_locks()
    }

    /// Parses raw wire SQL bytes with explicit [`tidb_parser::ParseOptions`]
    /// (Go `session.ParseSQL`, `pkg/session/session.go:1387-1408`).
    ///
    /// Clears `ModeNoBackslashEscapes` for internal sessions to match Go `session.go:1394-1396`.
    // go: session.ParseSQL L2 (raw wire bytes with ParseOptions; no parser pool)
    pub fn parse_sql(
        &mut self,
        sql: &[u8],
        mut opts: tidb_parser::ParseOptions,
    ) -> Result<tidb_parser::ParseOutput, Error> {
        if self.core.sctx.is_internal() {
            opts.sql_mode = tidb_base::mysql::del_sql_mode(
                opts.sql_mode,
                tidb_base::mysql::ModeNoBackslashEscapes,
            );
        }
        tidb_parser::parse_bytes(sql, &opts)
            .map_err(|e| tidb_parser::format_parse_error_bytes(sql, &e))
    }

    /// Parses raw wire SQL bytes for the session (Go `session.Parse`,
    /// `pkg/session/session.go:1572-1608`):
    /// 1. Loads common global variables (including cluster `@@global.sql_mode`) before parsing;
    ///    any load error is returned immediately with no rollback (`session.go:1578-1580`).
    /// 2. Calls [`Self::parse_sql`]; on parse error calls `rollback_on_error()`, logs redacted
    ///    `WARN "parse SQL failed"` when `!in_restricted_sql`, and appends the error to `StmtCtx`.
    /// 3. Records `SessionVars.duration_parse` and observes `tidb_session_parse_duration_seconds`.
    ///
    /// Parser warnings are returned in [`ParsedWireBytes::output`] rather than appended to
    /// `StmtCtx` here because `ResetContextOfStmt` clears warnings at statement start; callers
    /// append them after `execute_stmt` (matching `conn.rs:2968-2971`).
    // go: session.Parse L2 (raw wire bytes with ParseOptions, #582; returns parser warnings for caller to append after ResetContextOfStmt)
    pub fn parse_bytes(&mut self, sql: &[u8]) -> Result<ParsedWireBytes, Error> {
        let parse_start = std::time::Instant::now();
        // Load the session variables to the context before parsing so the parser sees the
        // cluster's current `sql_mode` (Go session.go:1576-1580). A load error returns
        // immediately without rolling back.
        self.load_common_global_variables_if_needed()?;

        let opts = self.core.sctx.vars.parse_options(true);
        let client_enc = tidb_parser::resolve_parse_encoding(opts.charset_client);
        let output = match self.parse_sql(sql, opts) {
            Ok(out) => out,
            Err(err) => {
                self.core.rollback_on_error();
                let vars = &self.core.sctx.vars;
                if !vars.in_restricted_sql {
                    let sql_text = String::from_utf8_lossy(sql);
                    let mode = tidb_parser::failed_stmt_redact_mode(sql, &vars.enable_redact_log);
                    let redacted = tidb_base::redact::string(mode, &sql_text);
                    if mode == vars.enable_redact_log {
                        tidb_base::log_warn!(
                            "parse SQL failed",
                            "error" => &err,
                            "SQL" => redacted.as_str(),
                        );
                    } else {
                        // The error quotes the statement, which can carry a credential (R119).
                        tidb_base::log_warn!(
                            "parse SQL failed",
                            "error" => "fail to parse SQL, the error is hidden because the statement can carry a credential",
                            "SQL" => redacted.as_str(),
                        );
                    }
                    vars.stmt_ctx().append_error(err.clone());
                }
                return Err(err);
            }
        };

        let elapsed = parse_start.elapsed();
        self.core.sctx.vars.duration_parse = i64::try_from(elapsed.as_nanos()).unwrap_or(i64::MAX);
        tidb_metrics::parse_duration_scoped(elapsed, self.core.sctx.is_internal());
        Ok(ParsedWireBytes {
            output,
            opts,
            client_enc,
        })
    }

    /// Sets the session's connection ID and syncs `SqlKiller::conn_id`.
    // glue: delegator to SessCtx::set_connection_id
    pub fn set_connection_id(&mut self, conn_id: u64) {
        self.core.sctx.set_connection_id(conn_id);
    }

    /// Sets the client's MySQL capability flags on the session.
    // glue: delegator to SessCtx::set_client_capability
    pub fn set_client_capability(&mut self, capability: u32) {
        self.core.sctx.set_client_capability(capability);
    }

    /// Sets the active MySQL command byte (`SessionVars.command_value`).
    // glue: delegator to SessCtx::set_command_value
    pub fn set_command_value(&mut self, command: u8) {
        self.core.sctx.set_command_value(command);
    }

    /// Updates the session's `ProcessInfo` snapshot for `SHOW PROCESSLIST`.
    // glue: delegator to SessionCore::set_process_info
    pub fn set_process_info(
        &mut self,
        sql: &str,
        t: SystemTime,
        command: u8,
        max_execution_time: u64,
    ) {
        self.core
            .set_process_info(sql, t, command, max_execution_time);
    }

    /// Reads an arbitrary session value attached via `SetValue`.
    // glue: delegator to SessCtx::value
    pub fn value(&self, key: &str) -> Option<&(dyn Any + Send)> {
        self.core.sctx.value(key)
    }

    /// Returns the column field list for `table_name` in the session's current database
    /// (Go `session.FieldList`, `pkg/session/session.go:440-469`), enforcing `AllPrivMask`
    /// (`1142` `ErrTableaccessDenied`) and populating each column's formatted default value.
    // go: session.FieldList L1
    pub async fn field_list(
        &mut self,
        table_name: &str,
    ) -> Result<Vec<tidb_executor::glue::ResultField>, Error> {
        if let Some(dom) = &self.core.sctx.domain {
            tidb_sessionctx::context::DomainAccessor::check_admission(dom.as_ref())?;
        }
        let is = self.core.sctx.get_info_schema();
        let db_name = tidb_parser::model::CIStr::new(&self.vars().current_db);
        let t_name = tidb_parser::model::CIStr::new(table_name);
        if let Some(pm) = self.privilege_manager()
            && let Some(user) = self.vars().user.as_ref()
            && !pm.request_verification(
                &self.vars().active_roles,
                &db_name.o,
                &t_name.o,
                "",
                tidb_base::mysql::AllPrivMask,
            )
        {
            let (u, h) = if !user.auth_username.is_empty() && !user.auth_hostname.is_empty() {
                (user.auth_username.as_str(), user.auth_hostname.as_str())
            } else {
                (user.username.as_str(), user.hostname.as_str())
            };
            return Err(tidb_base::dbterror::plannererrors::ErrTableaccessDenied
                .gen_with_stack_by_args(tidb_base::go_args!(
                    "SELECT",
                    u.to_owned(),
                    h.to_owned(),
                    table_name.to_owned()
                )));
        }
        let table = is
            .table_by_name(
                tidb_infoschema::infoschema_v2::Ctx::background(),
                &db_name,
                &t_name,
            )
            .await?;
        let cols = table.cols();
        let table_meta = table.meta();
        let mut fields = Vec::with_capacity(cols.len());
        for col in cols {
            fields.push(tidb_executor::glue::ResultField {
                column_type: col.info.field_type.clone(),
                column_name: col.info.name.clone(),
                column_as_name: col.info.name.clone(),
                raw_col_name: None,
                empty_org_name: false,
                table_name: table_meta.name.clone(),
                table_as_name: t_name.clone(),
                db_name: db_name.clone(),
                default_value: format_column_default_value(col.info.get_default_value()),
            });
        }
        Ok(fields)
    }

    /// Attaches the server's [`SessionManager`] for `KILL` execution and process list tracking.
    // glue: server SessionManager binding (N0)
    pub fn set_session_manager(&mut self, sm: Option<Arc<dyn SessionManager>>) {
        self.core.set_session_manager(sm);
    }

    /// Returns the bound [`SessionManager`].
    // glue: accessor
    pub fn session_manager(&self) -> Option<&Arc<dyn SessionManager>> {
        self.core.sctx.session_manager.as_ref()
    }

    /// Returns the session's shared `ProcessInfo` slot.
    // glue: accessor
    pub fn process_info_slot(&self) -> Arc<ProcessInfoSlot> {
        Arc::clone(&self.core.sctx.process_info)
    }

    /// Returns a lazy copy-on-read provider for [`TxnInfoSnapshot`] (`INFORMATION_SCHEMA.TIDB_TRX`).
    ///
    /// Reading `LazyTxn`'s `TxnInfo` on demand avoids per-statement allocations on the hot path
    /// while observing live transaction state, digests, and MDL table IDs during `ShowTxnList`.
    // glue: copy-on-read provider for ServerSessionManager::ShowTxnList
    pub fn txn_info_provider(&self) -> TxnInfoProvider {
        let txn_mu = self.core.sctx.txn.txn_info_handle();
        let process_info = Arc::clone(&self.core.sctx.process_info);
        let live_mdl = self.core.sctx.vars.live_mdl_slot();
        let fallback_conn_id = self.core.sctx.vars.connection_id;
        Arc::new(move || {
            let txn_info = {
                let guard = txn_mu.lock();
                if guard.start_ts == 0 {
                    return None;
                }
                guard.clone()
            };
            let pi = process_info.load_full();
            let (connection_id, username, current_db) = match pi.as_deref() {
                Some(p) => (p.id, p.user.clone(), p.db.clone()),
                None => (fallback_conn_id, String::new(), String::new()),
            };
            let mut related_table_ids = std::collections::BTreeSet::new();
            if let Some(mdl) = live_mdl.lock().related_table_for_mdl.as_ref() {
                for &key in mdl.0.lock().keys() {
                    related_table_ids.insert(key);
                }
            }
            let block_start_time = txn_info
                .block_start_time
                .and_then(|inst| SystemTime::now().checked_sub(inst.elapsed()));
            Some(TxnInfoSnapshot {
                connection_id,
                username,
                current_db,
                start_ts: txn_info.start_ts,
                state: txn_info.state.as_str().to_owned(),
                running_state: txn_info.state.to_code(),
                current_sql_digest: txn_info.current_sql_digest,
                all_sql_digests: txn_info.all_sql_digests,
                related_table_ids,
                entries_count: txn_info.entries_count,
                block_start_time,
                process_info: pi,
            })
        })
    }

    /// Returns a live [`TxnInfoSnapshot`] for `ServerSessionManager::ShowTxnList`.
    // glue: live TxnInfoSnapshot snapshot accessor
    pub fn txn_info_snapshot(&self) -> Option<TxnInfoSnapshot> {
        let txn_info = self.core.sctx.txn.txn_info();
        if txn_info.start_ts == 0 {
            return None;
        }
        let pi = self.show_process();
        let (connection_id, username, current_db) = match pi.as_deref() {
            Some(p) => (p.id, p.user.clone(), p.db.clone()),
            None => (
                self.core.sctx.vars.connection_id,
                self.core
                    .sctx
                    .vars
                    .user
                    .as_ref()
                    .map(|u| u.username.clone())
                    .unwrap_or_default(),
                self.core.sctx.vars.current_db.clone(),
            ),
        };
        let mut related_table_ids = std::collections::BTreeSet::new();
        if let Some(mdl) = self.core.sctx.vars.state.txn_ctx.related_table_for_mdl() {
            for &key in mdl.0.lock().keys() {
                related_table_ids.insert(key);
            }
        }
        let block_start_time = txn_info
            .block_start_time
            .and_then(|inst| SystemTime::now().checked_sub(inst.elapsed()));
        Some(TxnInfoSnapshot {
            connection_id,
            username,
            current_db,
            start_ts: txn_info.start_ts,
            state: txn_info.state.as_str().to_owned(),
            running_state: txn_info.state.to_code(),
            current_sql_digest: txn_info.current_sql_digest,
            all_sql_digests: txn_info.all_sql_digests,
            related_table_ids,
            entries_count: txn_info.entries_count,
            block_start_time,
            process_info: pi,
        })
    }

    /// Returns the live `ProcessInfo` snapshot.
    // go: session.ShowProcess L1
    pub fn show_process(&self) -> Option<Arc<ProcessInfo>> {
        self.core.show_process_info()
    }

    /// GetCursorTracker returns the internal `cursor.Tracker`.
    // go: session.GetCursorTracker L1
    pub fn get_cursor_tracker(&self) -> Arc<dyn tidb_sessionctx::cursor::Tracker> {
        Arc::clone(&self.core.sctx.cursor_tracker)
    }

    /// `session.TxnInfo` (`pkg/session/session.go:473`): returns a read-only copy of the active
    /// transaction's `TxnInfo` populated with `ProcessInfo` and `RelatedTableForMDL`.
    // go: session.TxnInfo L1
    pub fn txn_info(&self) -> Option<crate::txn::TxnInfo> {
        let mut txn_info = self.core.sctx.txn.txn_info();
        if txn_info.start_ts == 0 {
            return None;
        }
        let Some(process_info) = self.show_process() else {
            return Some(txn_info);
        };
        let mut related_table_ids = std::collections::HashSet::new();
        if let Some(mdl) = self.core.sctx.vars.state.txn_ctx.related_table_for_mdl() {
            for &key in mdl.0.lock().keys() {
                related_table_ids.insert(key);
            }
        }
        txn_info.process_info = Some(crate::txn::TxnProcessInfo {
            connection_id: process_info.id,
            username: process_info.user.clone(),
            current_db: process_info.db.clone(),
            related_table_ids,
        });
        Some(txn_info)
    }

    /// `session.checkTxnAborted` (`pkg/session/session.go:1043`): rejects statements after a
    /// transaction's lock has expired, except `COMMIT` and `ROLLBACK` (including prepared).
    // go: session.checkTxnAborted L1
    pub fn check_txn_aborted(&self, stmt: &ExecStmt) -> Result<(), Error> {
        if self.core.sctx.vars.state.txn_ctx.lock_expire == 0 {
            return Ok(());
        }
        // If the transaction is aborted, the following statements do not need to execute,
        // except `commit` and `rollback`, because they are used to finish the aborted
        // transaction.
        if let Some(node) = stmt.stmt_node.as_deref()
            && is_end_txn_stmt(node, &self.core.sctx.vars)?
        {
            return Ok(());
        }
        Err(tidb_kv::error::ErrLockExpire.clone())
    }

    /// The domain's InfoSchema (its sync loop feeds it).
    // glue: stand-in for the domain's InfoSchema (D06.5, VS1-17)
    pub fn set_domain_info_schema(&mut self, is: InfoSchemaRef) {
        self.core.sctx.domain_is = is;
    }

    /// Takes over the domain's newest InfoSchema when it changed. The session keeps its own copy
    /// (`InfoSchemaV2` is a handful of handles): a statement passes the InfoSchema around some
    /// thirty times, and all sessions would otherwise write the same reference count.
    // glue: per-session copy of the domain's InfoSchema (rs-native-opt)
    pub fn refresh_domain_info_schema(&mut self, domain: &tidb_domain::Domain) {
        let sctx = &mut self.core.sctx;
        let newer = domain
            .with_info_schema_uncounted(|latest| {
                (!latest.is_same_snapshot(&sctx.domain_is)).then(|| (**latest).clone())
            })
            .flatten();
        if let Some(is) = newer {
            sctx.domain_is = Arc::new(is);
        }
    }

    /// Go's `GetDomainInfoSchema` reads the domain's newest InfoSchema. The driver calls this at
    /// the start of each command; the transaction and the planner of the command then keep that
    /// version even when a schema change arrives while it runs.
    // glue: session.GetDomainInfoSchema (domain.GetDomain(s).InfoSchema())
    pub fn follow_domain_info_schema(&mut self) {
        if let Some(domain) = self.core.sctx.domain.clone() {
            self.refresh_domain_info_schema(&domain);
        }
    }

    /// Registers the session's start timestamps in `start_ts`; the session's oracle must be a
    /// [`crate::start_ts_guards::TrackedOracle`] over the same guards.
    // glue: per-connection registrations of MinStartTsTracker
    pub fn set_start_ts_guards(&mut self, start_ts: StartTsGuards) {
        self.start_ts = start_ts;
    }

    /// Installs or clears an optional observer notified whenever a new `Arc<PinnedTables>` is
    /// created for a compile frame (for non-retention tests enforcing `Weak::upgrade().is_none()`).
    // glue: test hook observing compile-frame Arc<PinnedTables> lifetimes (D06.3 §2.3)
    pub fn set_pinned_observer(&mut self, observer: Option<PinnedTablesObserver>) {
        self.core.sctx.pinned_observer = observer;
    }

    /// Binds the [`tidb_domain::Domain`] to this session (`domain.GetDomain(s)`).
    // glue: session Domain binding (D06.5 Part 2c)
    pub fn set_domain(&mut self, domain: Option<Arc<tidb_domain::Domain>>) {
        self.core.sctx.domain = domain;
    }

    /// Returns an isolated internal-session [`tidb_sessionctx::expropt::SQLExecutorRef`] backed
    /// by this session's store, oracle, InfoSchema, domain, and global variables (`D03.2` S4b).
    // glue: exposes SessionCore's InternalSessionSqlExecutor for HTTP /metrics/profile
    pub fn restricted_sql_executor(&self) -> tidb_sessionctx::expropt::SQLExecutorRef {
        SessionContext::get_restricted_sql_executor(&self.core)
            .expect("SessionCore always provides InternalSessionSqlExecutor")
    }

    /// Hands the session the domain's instance plan cache (`domain.GetDomain(s)`'s, the
    /// plan-cache exception A3), shared by every session of the process.
    // glue: domain.GetDomain(s).GetInstancePlanCache() (the session holds no domain)
    pub fn set_instance_plan_cache(
        &mut self,
        cache: Option<Arc<dyn tidb_sessionctx::context::InstancePlanCache>>,
    ) {
        self.core.sctx.instance_plan_cache = cache;
    }

    /// `ADMIN FLUSH <scope> PLAN_CACHE` (Go: a `SimpleExec` statement): the statement context
    /// is reset as for every statement (`ResetContextOfStmt`), then
    /// `executeAdminFlushPlanCache` runs on the session's variables and the instance plan
    /// cache (the plan-cache exception A3, decision 8). `ADMIN FLUSH ... PLAN_CACHE` is not
    /// yet typed in `Stmt::Admin`, so the caller passes the scope it read from the statement.
    // glue: the SimpleExec of ADMIN FLUSH ... PLAN_CACHE (untyped AdminStmt alternative)
    pub fn admin_flush_plan_cache(
        &mut self,
        stmt: &ast::Stmt,
        sql: &str,
        scope: tidb_executor::simple::StatementScope,
    ) -> Result<(), Error> {
        tidb_executor::select::reset_context_of_stmt(&mut self.core, stmt, sql)?;
        let _guard = StmtTrackerGuard::new(self.core.sctx.vars.stmt_ctx_arc());
        let cache = self.core.sctx.instance_plan_cache.clone();
        tidb_executor::simple::execute_admin_flush_plan_cache(
            &mut self.core.sctx.vars,
            scope,
            cache.as_deref(),
        )
    }

    /// Whether the session is inside a transaction (ADR 0010 §4.1: state as a query; the
    /// MySQL adapter turns it into `SERVER_STATUS_IN_TRANS`).
    // glue: ADR 0010 §4.1 (reads SessionVars.InTxn)
    pub fn in_txn(&self) -> bool {
        self.core.sctx.vars.in_txn()
    }

    /// Whether autocommit is on.
    // glue: ADR 0010 §4.1 (reads SessionVars.IsAutocommit)
    pub fn is_autocommit(&self) -> bool {
        self.core.sctx.vars.is_autocommit()
    }

    /// The current database (`""` if none).
    // glue: ADR 0010 §4.1 (reads SessionVars.CurrentDB)
    pub fn current_db(&self) -> &str {
        &self.core.sctx.vars.current_db
    }

    /// `String()`: the session as JSON (Go marshals a map: keys in sorted order).
    // go: session.String L2 (the user's string comes with D04.1)
    pub fn string(&self) -> String {
        let vars = &self.core.sctx.vars;
        let mut data: Vec<(&str, String)> = vec![
            ("currDBName", format!("{:?}", vars.current_db)),
            ("id", vars.connection_id.to_string()),
            ("status", vars.status().to_string()),
            (
                "strictMode",
                tidb_base::mysql::SQLMode(vars.sql_mode)
                    .has_strict_mode()
                    .to_string(),
            ),
            ("user", "null".to_owned()),
        ];
        if self.core.sctx.txn.valid() {
            // if txn is committed or rolled back, txn is nil.
            data.push(("txn", format!("{:?}", self.core.sctx.txn.string())));
        }
        if vars.snapshot_ts != 0 {
            data.push(("snapshotTS", vars.snapshot_ts.to_string()));
        }
        if vars.stmt_ctx().last_insert_id() > 0 {
            data.push(("lastInsertID", vars.stmt_ctx().last_insert_id().to_string()));
        }
        if !vars.state.prepared_stmts.is_empty() {
            data.push((
                "preparedStmtCount",
                vars.state.prepared_stmts.len().to_string(),
            ));
        }
        data.sort_by(|a, b| a.0.cmp(b.0));
        let body: Vec<String> = data.iter().map(|(k, v)| format!("  {k:?}: {v}")).collect();
        format!("{{\n{}\n}}", body.join(",\n"))
    }

    /// `Close()`: the read-only node holds no table locks, no stats collector and no session
    /// plan cache yet; advisory locks are released (no-op on the empty lock map) and the
    /// transaction is rolled back.
    // go: session.Close L2 (table locks, stats and index usage collectors, plan cache: not on the read-only node or not ported)
    pub fn close(&mut self) {
        self.running = None;
        // log-skip: session.Close:2724 table locks are not held on the read-only node
        let _ = self.release_all_advisory_locks();
        // RollbackTxn(context.WithValue(ctx, inCloseSession{}, struct{}{})).
        self.core.sctx.rollback_txn_state_in(true);
        self.core.txn_manager.on_txn_end(&self.core.sctx);
        self.core.sctx.vars.withdraw_all_prepared_stmt();
        if let Some(h) = self.core.sctx.vars.state.session_binding_handle.take() {
            h.close();
        }
        self.core.sctx.prefetched_sql_digests.clear();
        self.core.sctx.vars.stmt_ctx().detach_mem_disk_tracker();
        let _ = self.core.sctx.vars.mem_root.detach();
        let _ = self.core.sctx.vars.disk_root.detach();
        self.core.sctx.process_info.store(None);
        self.start_ts.clear();
        self.core.sctx.stmt_stats.set_finished();
        // ClearDiskFullOpt: write option.
    }

    /// ExecuteStmt executes a statement (Go `session.ExecuteStmt`, `session.go:2019`).
    ///
    /// `text` is `stmtNode.Text()` (the AST does not keep it). The statement is handed over:
    /// the steps before `Compile` borrow it, `Compile` takes it and freezes it into an `Arc`
    /// after planning (spec §9.2). `Ok(None)` is Go's nil record set. A statement whose rows were not read to the end and closed is finished first
    /// (spec §2.3).
    // go: session.ExecuteStmt L2 (no Top SQL / plan replayer / optimizer debug trace / resource group hint check: D14.2, D13.x, N10; see spec §4)
    pub async fn execute_stmt(
        &mut self,
        stmt_node: ast::Stmt,
        text: &str,
    ) -> Result<Option<ExecStmtResult>, Error> {
        self.execute_stmt_with_span_sql(stmt_node, text, text).await
    }

    /// Executes `stmt_node` like [`Self::execute_stmt`], using `span_sql` to resolve AST `Span`
    /// offsets (which index into the full query text passed to `tidb_parser::parse`) while
    /// keeping `text` as the per-statement SQL text for `original_sql`, `ProcessInfo`, and logs.
    // go-part: session.ExecuteStmt
    pub async fn execute_stmt_with_span_sql(
        &mut self,
        stmt_node: ast::Stmt,
        text: &str,
        span_sql: &str,
    ) -> Result<Option<ExecStmtResult>, Error> {
        self.execute_stmt_with_raw_span(
            stmt_node,
            text,
            span_sql.as_bytes(),
            tidb_parser::gocharset::encoding::Encoding::UTF8,
        )
        .await
    }

    /// Executes `stmt_node` like [`Self::execute_stmt_with_span_sql`], resolving AST `Span`
    /// offsets against the original wire bytes `raw_span_bytes` decoded with parse-time
    /// `client_enc` (`#582`).
    // go-part: session.ExecuteStmt
    pub async fn execute_stmt_with_raw_span(
        &mut self,
        stmt_node: ast::Stmt,
        text: &str,
        raw_span_bytes: &[u8],
        client_enc: tidb_parser::gocharset::encoding::Encoding,
    ) -> Result<Option<ExecStmtResult>, Error> {
        let mut trace_guard = ActiveTraceSpanGuard::enter(self, "session.ExecuteStmt");
        let se = trace_guard.inner_mut();
        se.core.sctx.external_read.begin_stmt();
        se.core.sctx.last_executed_plan = None;
        let clear_start_ts = se.start_ts.clear_on_drop();
        let mut res = se
            .execute_stmt_with_raw_span_inner(stmt_node, text, raw_span_bytes, client_enc)
            .await;
        match &mut res {
            // The rows are still read at the statement's timestamp.
            Ok(Some(rs)) => rs.hold_start_ts(clear_start_ts),
            _ => se.start_ts.sync(&se.core.sctx.vars),
        }
        if se.core.sctx.external_read.last_report.is_none() {
            se.core.finalize_external_read_report(res.as_ref().err());
        }
        drop(trace_guard);
        res
    }

    // glue: D13.2 Decision 4A async pre-resolution for LRU-evicted global SQL bindings
    async fn preload_evicted_sql_bindings(&mut self, stmt_node: &ast::Stmt) {
        self.core.sctx.vars.binding_preloaded_from_storage = false;
        if !self.core.sctx.vars.use_plan_baselines {
            return;
        }
        let Some(domain) = self.core.get_domain() else {
            return;
        };
        if !domain.bind_info_cache().has_evicted() {
            return;
        }
        let fuzzy_digest = match stmt_node {
            ast::Stmt::Execute(exec_stmt) => {
                if let Ok(prep_stmt) = get_prepared_stmt(exec_stmt, &self.core.sctx.vars) {
                    let guard = prep_stmt.lock();
                    if !guard.binding_info.fuzzy_digest.is_empty() {
                        Some(guard.binding_info.fuzzy_digest.clone())
                    } else {
                        tidb_parser::normalize_stmt_for_binding(&guard.prepared_ast.stmt, "", true)
                            .map(|(_, fd)| fd)
                    }
                } else {
                    None
                }
            }
            ast::Stmt::Select(_) | ast::Stmt::SetOpr(_) | ast::Stmt::Explain(_) => {
                tidb_parser::normalize_stmt_for_binding(stmt_node, "", true).map(|(_, fd)| fd)
            }
            _ => None,
        };
        let Some(fd) = fuzzy_digest else {
            return;
        };
        let timeout_ms = self.core.sctx.vars.load_binding_timeout;
        if let Some(warn_msg) = domain.preload_evicted_bindings(&fd, timeout_ms).await {
            self.core.sctx.vars.binding_preloaded_from_storage = true;
            self.core
                .sctx
                .vars
                .stmt_ctx()
                .append_warning(tidb_base::errors::new(warn_msg));
        }
    }

    // go-part: session.ExecuteStmt
    async fn execute_stmt_with_raw_span_inner(
        &mut self,
        mut stmt_node: ast::Stmt,
        text: &str,
        raw_span_bytes: &[u8],
        client_enc: tidb_parser::gocharset::encoding::Encoding,
    ) -> Result<Option<ExecStmtResult>, Error> {
        if let Some(dom) = &self.core.sctx.domain {
            tidb_sessionctx::context::DomainAccessor::check_admission(dom.as_ref())?;
        }
        self.finish_unfinished_stmt().await;
        self.core.sctx.reset_kv_exec_details();

        self.core.resolve_external_schema_before_stmt()?;
        self.core.prepare_txn_ctx().await?;
        self.core.sctx.load_common_global_variables_if_needed()?;

        if let Some(scope) = admin_flush_plan_cache_scope(&stmt_node) {
            self.admin_flush_plan_cache(&stmt_node, text, scope)?;
            if !self.core.sctx.vars.in_txn() {
                self.core
                    .sctx
                    .vars
                    .set_txn_isolation_level_one_shot_state_for_next_txn();
            }
            return Ok(None);
        }

        // sessVars.StartTime = time.Now() (taken at statement start — after admission token
        // acquisition and SQL parsing, matching Go session.go:2031 — so Query_time and
        // statement-summary latency do not double-count parse time or include token wait).
        let stmt_sys = SystemTime::now();
        let stmt_instant = Instant::now();
        self.core.sctx.vars.start_time = tidb_base::gostd::time::from_system_time(stmt_sys);
        self.core.sctx.start_time = Some(stmt_instant);

        // Write DML statements are still `Stmt::Unported` in the Rust AST (D09.15), so
        // `reset_context_of_stmt` would otherwise fail with `blocked-by:D09.15` before reaching
        // `validate_statement_in_txn`. Enforce N11 D8 (1792) up front for unported write DML,
        // after the staleness check, as below (D05.4 stale read spec §7.2 item 1).
        if matches!(stmt_node, ast::Stmt::Unported(_)) {
            validate_statement_read_only_in_staleness(&self.core.sctx.vars, &stmt_node)?;
            validate_statement_in_txn(&self.core.sctx.vars, &stmt_node)?;
        }

        // Some executions are done in compile stage, so we reset them before compile.
        reset_context_of_stmt(&mut self.core, &stmt_node, text)?;
        // Go `session.go:2037-2045`: evaluate binary protocol parameters AFTER
        // `ResetContextOfStmt` so `ExecBinaryParam` uses this statement's `TypeContext` and
        // preserves warnings (e.g. `truncate_as_warning` for SELECT) on the active `StmtCtx`.
        let mut pre_guard = StmtTrackerGuard::new(self.core.sctx.vars.stmt_ctx_arc());
        if let ast::Stmt::Execute(exec_stmt) = &mut stmt_node
            && let Some(bin_params) = exec_stmt
                .binary_args
                .as_ref()
                .and_then(|args| args.downcast_ref::<Vec<BinaryParam>>())
        {
            let type_ctx = self.core.sctx.vars.stmt_ctx().type_ctx();
            let consts = exec_binary_param(&type_ctx, bin_params)?;
            let exprs: Vec<tidb_expression::ExprRef> = consts
                .into_iter()
                .map(|c| Arc::new(tidb_expression::Expr::Constant(c)) as tidb_expression::ExprRef)
                .collect();
            exec_stmt.binary_args = Some(Arc::new(exprs));
        }
        pre_guard.disarm();
        drop(pre_guard);

        // `stmtNode.Text()`: the text of an EXECUTE statement itself. The binary protocol has no
        // such text, so Go gives the node the text of the prepared statement
        // (`conn_stmt.go:303-313`), which is `original_sql` here.
        let prepared_text;
        let text = match &stmt_node {
            ast::Stmt::Execute(e) if text.is_empty() && e.binary_args.is_some() => {
                prepared_text = self.core.sctx.vars.stmt_ctx().original_sql.clone();
                &*prepared_text
            }
            _ => text,
        };

        let (normalized_sql, sql_digest) = self.core.sctx.vars.stmt_ctx().sql_digest();
        let digest = sql_digest.string().to_owned();
        let cmd_byte = self.core.sctx.vars.command_value as u8;
        // Plan replayer capture, optimizer debug trace: D13.x / D09.13.
        let sql_tag_guard = if tidb_sessionctx::topsql_state::top_sql_enabled() {
            self.core
                .sctx
                .vars
                .stmt_ctx()
                .is_sql_registered
                .store(true, std::sync::atomic::Ordering::SeqCst);
            Some(tidb_observe::topsql::attach_and_register_sql_info(
                normalized_sql,
                Some(sql_digest),
                self.core.sctx.vars.in_restricted_sql,
            ))
        } else {
            None
        };

        // defer OnStmtEnd / tracker detach on early return or future drop before RecordSet handoff.
        let mut guard = OnStmtEnd {
            se: self,
            detach_mode: TrackerDetachMode::Full,
        };
        // Go's validateStatementInTxn (IMPORT INTO only, not in the Rust AST) comes before the
        // staleness check; N11 D8's 1792 for writes and locking reads in a read-only
        // transaction comes after it, so a stale read transaction reports Go's error (D05.4
        // stale read spec §7.2 item 1, option A).
        if let Err(err) =
            validate_statement_read_only_in_staleness(&guard.se.core.sctx.vars, &stmt_node)
        {
            if tidb_base::blocked::blocked_by(&err).is_some() {
                guard.detach_mode = TrackerDetachMode::KeepKiller;
            }
            return Err(err);
        }
        if let Err(err) = validate_statement_in_txn(&guard.se.core.sctx.vars, &stmt_node) {
            if tidb_base::blocked::blocked_by(&err).is_some() {
                guard.detach_mode = TrackerDetachMode::KeepKiller;
            }
            return Err(err);
        }

        // Uncorrelated subqueries will execute once when building plan, so we reset process
        // info before building plan. Match Go `session.go:2082` (`stmtNode.Text()`):
        // `ExecStmt::exec` / `point_get` later updates `ProcessInfo` with `max_execution_time`,
        // resetting `pi.time` so planning time is not charged to execution time.
        guard.se.core.sctx.current_plan = None; // reset current plan
        guard.se.core.set_process_info(text, stmt_sys, cmd_byte, 0);
        guard.se.core.sctx.txn.on_stmt_start(&digest);
        let res = guard
            .se
            .execute_stmt_started(stmt_node, text, raw_span_bytes, client_enc)
            .await;
        if guard.se.core.sctx.external_read.last_report.is_none() {
            guard
                .se
                .core
                .finalize_external_read_report(res.as_ref().err());
        }
        match &res {
            Ok(Some(_)) => {
                // Ownership of closing/detaching the tracker (and any forked Top SQL SQL-digest
                // task-tag guard) transfers to the open RecordSet / RunningStmt.
                guard.detach_mode = TrackerDetachMode::Skip;
                if let Some(run) = guard.se.running.as_mut() {
                    run.sql_tag_guard = sql_tag_guard;
                }
            }
            Err(err) if tidb_base::blocked::blocked_by(err).is_some() => {
                // Preserve any in-flight SqlKiller signal for legal Blocked router fallback.
                guard.detach_mode = TrackerDetachMode::KeepKiller;
            }
            _ => {}
        }
        res
    }

    /// The statement `stmt` returns rows: it stays in the session under a new sequence
    /// number, which its result carries (spec §2.3).
    // glue: spec §2.3
    pub(crate) fn start_running(
        &mut self,
        stmt: ExecStmt,
        rs: tidb_executor::adapter::RecordSet,
        txn_start_ts: u64,
        wrapped: bool,
    ) -> ExecStmtResult {
        self.next_seq += 1;
        let seq = self.next_seq;
        let slot = Arc::new(parking_lot::Mutex::new(Some(rs)));
        self.running = Some(RunningStmt::new(
            stmt,
            txn_start_ts,
            wrapped,
            seq,
            Arc::clone(&slot),
        ));
        ExecStmtResult::new(slot, seq)
    }

    /// The number of statements whose executors were built and opened (VS1 plan §4.3: a
    /// fallback after that is a bug of the caller; a builder's `Blocked` is counted as not
    /// run).
    // glue: VS1 plan §4.3 (router check)
    pub fn executed_stmts(&self) -> u64 {
        self.executed_stmts
    }

    /// The compile of an autocommit `EXECUTE` whose cached plan is a point get, without the state
    /// that only a compile that may stop and start again needs ([`Self::compile_stmt`]). Gives
    /// the statement back, with the session as it was, when it needs that one.
    // glue: short compile path of a cached point get (rs-native-opt)
    #[allow(
        clippy::result_large_err,
        reason = "the statement goes back to the caller, as in compile_retryable"
    )]
    fn compile_cached_point_get(
        &mut self,
        stmt_node: ast::Stmt,
        text: &str,
    ) -> Result<Result<ExecStmt, Error>, ast::Stmt> {
        use tidb_sessionctx::variable::tidb_vars::{RestrictedReadOnly, VarTiDBSuperReadOnly};
        if !matches!(&stmt_node, ast::Stmt::Execute(e) if e.binary_args.is_some()) {
            return Err(stmt_node);
        }
        let sctx = &self.core.sctx;
        let vars = &sctx.vars;
        // What the general path does for these is not done here.
        let general = sctx.active_trace_span.is_some()
            || sctx.external_read.config.is_some()
            || sctx.external_read.cached_info_schema.is_some()
            // A stale read (`staleReadProcessor.OnExecutePreparedStmt`).
            || vars.read_staleness != 0
            || vars.enable_external_ts_read
            || vars
                .state
                .txn_read_ts
                .as_ref()
                .is_some_and(|t| t.peak_txn_read_ts() != 0)
            // `warn_missing_closest_zone_label`. The setting itself: `get_replica_read` says
            // "leader" until the statement is known to be read-only.
            || tidb_kv::option::ReplicaReadType(vars.replica_read).is_closest_read()
            // `allowInReadOnlyMode`.
            || RestrictedReadOnly.load(std::sync::atomic::Ordering::SeqCst)
            || VarTiDBSuperReadOnly.load(std::sync::atomic::Ordering::SeqCst)
            // Tables of a transaction (`SessionExtendedLookup`).
            || self.core.txn_manager.mdl_tables().read().is_some();
        #[cfg(test)]
        let general = general || self.general_compile_only;
        let domain = sctx.domain.as_ref();
        if general
            || domain.is_some_and(|d| {
                d.sessions_intentionally_revoked()
                    // `preload_evicted_sql_bindings`.
                    || (vars.use_plan_baselines && d.bind_info_cache().has_evicted())
            })
        {
            return Err(stmt_node);
        }
        let parts = tidb_planner::planctx::SessionPlanCtx {
            expr_ctx: sctx.expr_ctx() as tidb_sessionctx::exprctx::ExprContextRef,
            refresh_expr_ctx: None,
            client: None,
            has_dirty_content: None,
            advise_txn_warmup: None,
            domain_info_schema: None,
            instance_plan_cache: sctx.instance_plan_cache.clone(),
            privilege_manager: sctx.privilege_manager.clone(),
            session_manager: None,
            domain_accessor: domain
                .map(|d| Arc::clone(d) as Arc<dyn tidb_sessionctx::context::DomainAccessor>),
            stats_handle: domain
                .filter(|_| vars.plan_cache_invalidation_on_fresh_stats)
                .and_then(|d| d.stats_handle()),
            eval_subquery_first_row: None,
            plan_cache_stale_read: None,
        };
        let domain_is = sctx.get_domain_info_schema();
        let Some(is) = self
            .core
            .txn_manager
            .get_txn_info_schema(&mut self.core.sctx)
        else {
            return Err(stmt_node);
        };
        let schema_version = is.schema_meta_version();
        let (warn_count, extra_warn_count) = stmt_warn_counts(&self.core.sctx);
        let compiled = Compiler.compile_cached_point_get(
            &mut self.core,
            stmt_node,
            text,
            is,
            domain_is.as_ref(),
            &parts,
        );
        if compiled.is_err() {
            let sc = self.core.sctx.vars.stmt_ctx();
            let _ = sc.truncate_warnings(warn_count);
            let _ = sc.extra_warn_handler.truncate_warnings(extra_warn_count);
            return compiled;
        }
        let sctx = &mut self.core.sctx;
        // `UseTxnReadTS` marks the (unset) `tx_read_ts` as used.
        tidb_sessionctx::variable::session_state::TxnReadTS::use_txn_read_ts(
            sctx.vars.state.txn_read_ts.as_mut(),
        );
        sctx.vars.binding_preloaded_from_storage = false;
        sctx.external_read.compiled_schema_version = Some(schema_version);
        #[cfg(test)]
        {
            self.short_compiles += 1;
        }
        compiled
    }

    /// `Compile`, started again after what the planner needs and cannot wait for (evicted
    /// tables, statistics, subqueries, stale read timestamps) has been fetched. The outer error
    /// comes from the steps before the first compile.
    // go-part: session.ExecuteStmt
    async fn compile_stmt(
        &mut self,
        stmt_node: ast::Stmt,
        text: &str,
        raw_span_bytes: &[u8],
        client_enc: tidb_parser::gocharset::encoding::Encoding,
    ) -> Result<Result<ExecStmt, Error>, Error> {
        // Pin statement tables for the duration of this compile frame only; ClearPinnedOnDrop
        // guarantees release on return, error, panic, or future cancellation (D06.3 §2.3).
        let _clear_pinned = ClearPinnedOnDrop(Arc::clone(&self.core.sctx.stmt_pinned));
        self.core.sctx.stmt_pinned.lock().clear();
        load_stmt_tables(&self.core.sctx, &stmt_node).await?;
        // The stale read processor's inputs of Compile's Preprocess, over the statement it
        // walks; each compile below takes a copy (D05.4 stale read spec §2.7). An EXECUTE
        // may also need the inputs of the plan cache's Preprocess (PlanCacheStaleRead).
        let stale_read_inputs = self
            .core
            .prefetch_stale_read_for_preprocess(&stmt_node)
            .await?;
        self.core.sctx.plan_cache_stale_read = matches!(stmt_node, ast::Stmt::Execute(_))
            .then(|| Arc::new(parking_lot::Mutex::new(Default::default())));
        let mut plan_cache_stale_read_prefetched = false;

        // Transform abstract syntax tree to a physical plan(stored in executor.ExecStmt).
        let compiler = Compiler;
        // The statement is handed over to Compile, which freezes it after planning (spec §9.2).
        // On a synchronous SIEVE table-cache miss in `GetLatestIndexInfo` / MDL fallback, warm
        // the missing table asynchronously in the live domain InfoSchema and retry (bounded).
        self.core.sctx.nonexistent_domain_tables.clear();
        self.core.sctx.subquery_read_ts = None;
        // D13.2 Decision 4A: when LRU eviction has occurred in the global binding cache,
        // asynchronously preload any evicted `sql_digest` matching this statement before
        // synchronous compilation so the first statement hits the binding without blocking
        // inside `&dyn DomainAccessor`.
        self.preload_evicted_sql_bindings(&stmt_node).await;
        // D13.2 S6: for `CREATE [GLOBAL|SESSION] BINDING FROM HISTORY USING PLAN DIGEST ...`,
        // prefetch matching rows from `information_schema.cluster_statements_summary[_history]`
        // asynchronously before synchronous `PlanBuilder::build_create_bind_plan_from_plan_digest`.
        if let Err(err) = Box::pin(self.prefetch_create_binding_from_history(&stmt_node)).await {
            self.core.sctx.vars.state.prefetched_history_bindings = None;
            self.core.finalize_external_read_report(Some(&err));
            self.core.rollback_on_error();
            return Err(err);
        }
        let (warn_count_before, extra_warn_count_before) = stmt_warn_counts(&self.core.sctx);
        let preprocess_sub_queries_before = self.core.sctx.vars.preprocess_sub_queries;
        let duration_preprocess_sub_query_before =
            self.core.sctx.vars.duration_preprocess_sub_query;
        let mdl_before = MdlRollbackSnapshot::capture(&self.core);
        // Snapshot `UserVars` before the compile loop: `rewrite_user_variable` records written
        // `@var` field types during expression rewriting, so any compile retry (lazy subquery
        // read-TS, SIEVE cache miss, external schema lag, TiFlash replan) must restore the
        // pre-compile `UserVars` snapshot before re-planning.
        let mut user_vars_before = self.core.sctx.vars.state.user_vars.deep_copy();
        let subquery_eval_state = Arc::new(parking_lot::Mutex::new(
            SubqueryEvalState::new_from_vars(&self.core.sctx.vars),
        ));
        let (plan_id_before, plan_column_id_before) = {
            let st = subquery_eval_state.lock();
            (st.plan_id_before, st.plan_column_id_before)
        };
        self.core.sctx.subquery_eval_state = Some(Arc::clone(&subquery_eval_state));
        self.core.sctx.vars.state.stats_load_async_wait = true;
        self.core.sctx.vars.state.stats_load_waited_items = None;
        self.core.sctx.prefetched_sql_digests.clear();
        self.core
            .sctx
            .prefetched_sql_digests
            .set_mem_tracker(self.core.sctx.vars.stmt_ctx().mem_tracker.clone());
        let mut sql_digests_compile_prefetched = false;
        let mut pending_stmt = Some(stmt_node);
        let mut retries = 0usize;
        let mut tiflash_replanned = false;
        let mut subquery_read_ts_resolved = false;
        let stmt = loop {
            begin_compile_pass(&mut self.core, &subquery_eval_state);
            let cur_stmt = pending_stmt
                .take()
                .expect("stmt_node present before compile");
            self.core.sctx.stale_read_inputs = stale_read_inputs.clone();
            let compile_res = {
                let prev_snapshot_is = self.core.sctx.vars.state.snapshot_infoschema.clone();
                if self.core.sctx.external_read.used_cached_snapshot_schema
                    && let Some(is) = self.core.sctx.external_read.cached_info_schema.as_ref()
                {
                    self.core.sctx.vars.state.snapshot_infoschema =
                        Some(TxnInfoSchema(Arc::clone(is) as _));
                }
                let _digest_fold_guard = self.core.sctx.prefetched_sql_digests.enter_compile_fold();
                let r = compiler.compile_retryable_with_raw_span(
                    &mut self.core,
                    cur_stmt,
                    text,
                    raw_span_bytes,
                    client_enc,
                );
                drop(_digest_fold_guard);
                self.core.sctx.vars.state.snapshot_infoschema = prev_snapshot_is;
                r
            };
            match compile_res {
                Ok(mut exec_stmt) => {
                    let (pending_rows, need_full) =
                        self.core.sctx.prefetched_sql_digests.take_pending();
                    if !sql_digests_compile_prefetched && (!pending_rows.is_empty() || need_full) {
                        sql_digests_compile_prefetched = true;
                        let eval_ctx = self.core.get_expr_ctx().get_eval_ctx();
                        let timeout = tidb_executor::decode_sql_digests::decode_sql_digests_timeout(
                            &*eval_ctx,
                        );
                        let exec = self
                            .core
                            .get_restricted_sql_executor()
                            .expect("SessionCore always provides a restricted SQL executor");
                        if let Err(err) =
                            tidb_executor::decode_sql_digests::fetch_sql_digests_into_cache(
                                &self.core.sctx.prefetched_sql_digests,
                                &exec,
                                &pending_rows,
                                need_full,
                                timeout,
                            )
                            .await
                        {
                            break Err(err);
                        }
                        if let Err(err) = self.core.sctx.killer.handle_signal() {
                            break Err(err);
                        }
                        if self.core.sctx.prefetched_sql_digests.has_timeout_error() {
                            self.core
                                .sctx
                                .prefetched_sql_digests
                                .mark_preserve_compile_error();
                        } else if let Some(stmt_arc) = exec_stmt.stmt_node.take() {
                            // Drop `exec_stmt` before unwrapping `stmt_arc` so it has strong_count == 1.
                            let plan_backup = exec_stmt;
                            match Arc::try_unwrap(stmt_arc) {
                                Ok(returned_stmt) => {
                                    drop(plan_backup);
                                    mdl_before.rollback(&self.core);
                                    {
                                        let sc = self.core.sctx.vars.stmt_ctx();
                                        let _ = sc.truncate_warnings(warn_count_before);
                                        let _ = sc
                                            .extra_warn_handler
                                            .truncate_warnings(extra_warn_count_before);
                                    }
                                    self.core.sctx.vars.preprocess_sub_queries =
                                        preprocess_sub_queries_before;
                                    self.core.sctx.vars.duration_preprocess_sub_query =
                                        duration_preprocess_sub_query_before;
                                    self.core
                                        .sctx
                                        .vars
                                        .state
                                        .user_vars
                                        .copy_from(&user_vars_before);
                                    self.core
                                        .sctx
                                        .vars
                                        .state
                                        .plan_id
                                        .0
                                        .store(plan_id_before, std::sync::atomic::Ordering::SeqCst);
                                    self.core.sctx.vars.state.plan_column_id.0.store(
                                        plan_column_id_before,
                                        std::sync::atomic::Ordering::SeqCst,
                                    );
                                    self.core.reset_plan_ctx();
                                    pending_stmt = Some(returned_stmt);
                                    continue;
                                }
                                Err(stmt_arc) => {
                                    let mut restored = plan_backup;
                                    restored.stmt_node = Some(stmt_arc);
                                    exec_stmt = restored;
                                }
                            }
                        }
                    }
                    let schema_ver =
                        tidb_sessionctx::expropt::MetaOnlyInfoSchema::schema_meta_version(
                            &*self.core.sctx.get_info_schema(),
                        );
                    self.core.sctx.external_read.compiled_schema_version = Some(schema_ver);
                    break Ok(exec_stmt);
                }
                Err((Some(returned_stmt), err)) => {
                    if let Some(wait_res) = handle_stats_load_async_wait_retry(
                        &mut self.core,
                        &err,
                        Some(&mdl_before),
                        warn_count_before,
                        extra_warn_count_before,
                        preprocess_sub_queries_before,
                        duration_preprocess_sub_query_before,
                        &user_vars_before,
                        plan_id_before,
                        plan_column_id_before,
                    )
                    .await
                    {
                        match wait_res {
                            Ok(()) => {
                                pending_stmt = Some(returned_stmt);
                                continue;
                            }
                            Err(e) => break Err(e),
                        }
                    }
                    if !plan_cache_stale_read_prefetched
                        && tidb_planner::core::plan_cache::is_plan_cache_needs_stale_read_inputs(
                            &err,
                        )
                    {
                        // The plan cache's Preprocess of the prepared statement needs stale
                        // read inputs: evaluate them over the prepared AST and compile again
                        // (PlanCacheStaleRead, D05.4 stale read spec §2.7), from the state
                        // before the compile, like the retries below.
                        plan_cache_stale_read_prefetched = true;
                        mdl_before.rollback(&self.core);
                        {
                            let sc = self.core.sctx.vars.stmt_ctx();
                            let _ = sc.truncate_warnings(warn_count_before);
                            let _ = sc
                                .extra_warn_handler
                                .truncate_warnings(extra_warn_count_before);
                        }
                        self.core.sctx.vars.preprocess_sub_queries = preprocess_sub_queries_before;
                        self.core.sctx.vars.duration_preprocess_sub_query =
                            duration_preprocess_sub_query_before;
                        self.core
                            .sctx
                            .vars
                            .state
                            .user_vars
                            .copy_from(&user_vars_before);
                        self.core.reset_plan_ctx();
                        if let Err(e) = self
                            .core
                            .prefetch_plan_cache_stale_read(&returned_stmt)
                            .await
                        {
                            break Err(e);
                        }
                        // The prefetch evaluated the prepared statement's `AS OF` once (Go
                        // evaluates it in step 4's Preprocess, once): later compile retries
                        // restore the user variables of after it, keeping its assignments.
                        user_vars_before = self.core.sctx.vars.state.user_vars.deep_copy();
                        pending_stmt = Some(returned_stmt);
                        continue;
                    }
                    if let Some(sub_res) = handle_subquery_async_eval_retry(
                        &mut self.core,
                        &subquery_eval_state,
                        &err,
                        &mut subquery_read_ts_resolved,
                        Some(&mdl_before),
                        warn_count_before,
                        extra_warn_count_before,
                        preprocess_sub_queries_before,
                        duration_preprocess_sub_query_before,
                        &user_vars_before,
                    )
                    .await
                    {
                        match sub_res {
                            Ok(()) => {
                                pending_stmt = Some(returned_stmt);
                                continue;
                            }
                            Err(e) => break Err(e),
                        }
                    }
                    if !subquery_read_ts_resolved
                        && tidb_executor::select::is_subquery_needs_read_ts(&err)
                    {
                        // Retry planning once with the statement's shared read TS resolved.
                        // The re-plan replays the subqueries the first pass evaluated (each body
                        // runs once) and hides the start TS until it reaches the subquery that
                        // activated the transaction, so it plans what Go's single pass plans
                        // (#1633).
                        subquery_read_ts_resolved = true;
                        let start_ts_before = self.core.sctx.vars.state.txn_ctx.start_ts;
                        let ts = match self.core.get_stmt_read_ts().await {
                            Ok(ts) => ts,
                            Err(e) => break Err(e),
                        };
                        let snap = self.core.get_snapshot_with_stmt_read_ts().await;
                        self.core.sctx.subquery_read_ts = Some((ts, snap));
                        mask_start_ts_until_activation(
                            &mut self.core,
                            &subquery_eval_state,
                            start_ts_before,
                        );
                        mdl_before.rollback(&self.core);
                        {
                            let sc = self.core.sctx.vars.stmt_ctx();
                            let _ = sc.truncate_warnings(warn_count_before);
                            let _ = sc
                                .extra_warn_handler
                                .truncate_warnings(extra_warn_count_before);
                        }
                        self.core.sctx.vars.preprocess_sub_queries = preprocess_sub_queries_before;
                        self.core.sctx.vars.duration_preprocess_sub_query =
                            duration_preprocess_sub_query_before;
                        self.core
                            .sctx
                            .vars
                            .state
                            .user_vars
                            .copy_from(&user_vars_before);
                        self.core.reset_plan_ctx();
                        pending_stmt = Some(returned_stmt);
                        continue;
                    }
                    match handle_sieve_miss_retry(
                        &mut self.core,
                        &err,
                        &mut retries,
                        warn_count_before,
                        extra_warn_count_before,
                    )
                    .await
                    {
                        Some(Ok(())) => {
                            mdl_before.rollback(&self.core);
                            self.core
                                .sctx
                                .vars
                                .state
                                .user_vars
                                .copy_from(&user_vars_before);
                            pending_stmt = Some(returned_stmt);
                        }
                        Some(Err(mapped)) => break Err(mapped),
                        None => {
                            match handle_external_schema_lag_retry(
                                &mut self.core,
                                &returned_stmt,
                                &err,
                                warn_count_before,
                                extra_warn_count_before,
                                &mdl_before,
                            )
                            .await
                            {
                                Some(Ok(())) => {
                                    self.core
                                        .sctx
                                        .vars
                                        .state
                                        .user_vars
                                        .copy_from(&user_vars_before);
                                    pending_stmt = Some(returned_stmt);
                                }
                                Some(Err(mapped)) => break Err(mapped),
                                None if should_replan_without_tiflash(
                                    &self.core.sctx.vars,
                                    &err,
                                    tiflash_replanned,
                                ) =>
                                {
                                    // Planning stopped at a TiFlash / MPP boundary before
                                    // anything ran: plan again with TiKV-only access paths
                                    // (ruling R62, D05.3 spec §12).
                                    tiflash_replanned = true;
                                    self.core
                                        .sctx
                                        .vars
                                        .state
                                        .user_vars
                                        .copy_from(&user_vars_before);
                                    begin_replan_without_tiflash(
                                        &mut self.core,
                                        warn_count_before,
                                        extra_warn_count_before,
                                    );
                                    pending_stmt = Some(returned_stmt);
                                }
                                None => break Err(err),
                            }
                        }
                    }
                }
                Err((None, err)) => {
                    if tidb_planner::util::domainmisc::is_latest_table_not_resident(&err).is_some()
                        || tidb_planner::core::plan_cache_utils::is_table_not_resident(&err)
                            .is_some()
                    {
                        tidb_base::log_warn!(
                            "SIEVE table cache miss without recoverable statement AST",
                            "error" => &err,
                        );
                        break Err(tidb_domain::ErrInfoSchemaChanged.clone());
                    }
                    break Err(err);
                }
            }
        };
        unmask_start_ts(&mut self.core, &subquery_eval_state);
        // Release statement-local pinned tables immediately once compile ends (before execution).
        self.core.sctx.stmt_pinned.lock().clear();
        drop(_clear_pinned);
        self.core.sctx.nonexistent_domain_tables.clear();
        self.core.sctx.subquery_read_ts = None;
        self.core.sctx.vars.state.stats_load_async_wait = false;
        self.core.sctx.vars.state.stats_load_waited_items = None;
        self.core.sctx.stale_read_inputs = Default::default();
        self.core.sctx.plan_cache_stale_read = None;
        self.core.sctx.subquery_eval_state = None;
        self.core.sctx.vars.state.prefetched_history_bindings = None;
        restore_tiflash_replan_engines(&mut self.core.sctx);
        Ok(stmt)
    }

    /// The part of `ExecuteStmt` after the deferred `OnStmtEnd`s are registered.
    // go-part: session.ExecuteStmt
    async fn execute_stmt_started(
        &mut self,
        stmt_node: ast::Stmt,
        text: &str,
        raw_span_bytes: &[u8],
        client_enc: tidb_parser::gocharset::encoding::Encoding,
    ) -> Result<Option<ExecStmtResult>, Error> {
        // A re-plan whose planning panicked did not restore the engines (ruling R62).
        restore_tiflash_replan_engines(&mut self.core.sctx);
        self.core.sctx.vars.last_stmt_node_counted = false;
        self.core.sctx.vars.last_compile_duration_recorded = false;
        self.core.on_txn_manager_stmt_start_or_retry(&stmt_node)?;

        // failpoint mockStmtSlow: not ported.

        let mut stmt_label = String::new();
        if let ast::Stmt::Execute(exec_stmt) = &stmt_node
            && let Ok(prepare_stmt) = get_prepared_stmt(exec_stmt, &self.core.sctx.vars)
        {
            let ps = prepare_stmt.lock();
            stmt_label = if !ps.prepared_ast.stmt_type.is_empty() {
                ps.prepared_ast.stmt_type.clone()
            } else {
                crate::glue::get_stmt_label(&ps.prepared_ast.stmt)?
            };
        }
        if stmt_label.is_empty() {
            stmt_label = crate::glue::get_stmt_label(&stmt_node)?;
        }
        self.core.set_request_source(&stmt_label, text);

        if matches!(stmt_node, ast::Stmt::SetSessionStates(_)) {
            return Err(
                tidb_base::dbterror::ErrNotSupportedYet.gen_with_stack_by_args(
                    tidb_base::go_args!["SET SESSION_STATES outside TiDBContext"],
                ),
            );
        }

        let stmt = match self.compile_cached_point_get(stmt_node, text) {
            Ok(stmt) => stmt,
            Err(stmt_node) => {
                self.compile_stmt(stmt_node, text, raw_span_bytes, client_enc)
                    .await?
            }
        };
        // Check if resource group hint is valid (`pkg/session/session.go:2115-2124`):
        // if target resource group doesn't exist, log warning and fallback to session group.
        let stmt_rg = self.core.sctx.vars.stmt_ctx().resource_group_name.clone();
        let sess_rg = self.core.sctx.vars.resource_group_name.clone();
        if stmt_rg != sess_rg {
            let exists = self
                .core
                .sctx
                .get_info_schema()
                .base()
                .resource_group_by_name(&tidb_parser::model::CIStr::new(&stmt_rg))
                .is_some();
            if !exists {
                tidb_base::log_warn!(
                    "Unknown resource group from hint",
                    "name" => stmt_rg.as_str(),
                );
                self.core.sctx.vars.stmt_ctx_mut().resource_group_name = sess_rg.clone();
                if self.core.sctx.txn.valid() {
                    self.core.sctx.txn.set_resource_group_name(&sess_rg);
                }
            } else if self.core.sctx.txn.valid() {
                self.core.sctx.txn.set_resource_group_name(&stmt_rg);
            }
        }
        let stmt = match stmt {
            Ok(stmt) => {
                // Go's transaction manager holds the node since OnStmtStart; here it gets the
                // frozen statement once the planner is done with it (spec §9.2).
                self.core
                    .txn_manager
                    .set_current_stmt(stmt.stmt_node.as_ref().map(Arc::clone));
                stmt
            }
            Err(err) => {
                self.core.finalize_external_read_report(Some(&err));
                self.core.rollback_on_error();

                // Only print log message when this SQL is from the user.
                // Mute the warning for internal SQLs.
                if !self.core.sctx.vars.in_restricted_sql
                    && !tidb_sessionctx::variable::error::ErrUnknownSystemVar.equal(&err)
                {
                    let mode = tidb_parser::failed_stmt_redact_mode(
                        text.as_bytes(),
                        &self.core.sctx.vars.enable_redact_log,
                    );
                    let sql_log = tidb_parser::normalize(text, mode);
                    tidb_base::log_warn!(
                        "compile SQL failed",
                        "conn" => self.core.sctx.vars.connection_id,
                        "session_alias" => &self.core.sctx.vars.session_alias,
                        "error" => &err,
                        "SQL" => &sql_log,
                    );
                }
                return Err(err);
            }
        };

        let dur_compile = self
            .core
            .sctx
            .start_time
            .map_or(std::time::Duration::ZERO, |t| t.elapsed());
        self.core.sctx.vars.duration_compile = dur_compile.as_nanos() as i64;
        tidb_metrics::compile_duration_scoped(dur_compile, self.core.sctx.is_internal());
        self.core.sctx.vars.last_compile_duration_recorded = true;
        self.core.sctx.last_executed_plan = stmt
            .plan
            .clone()
            .or_else(|| stmt.execute_plan.as_ref().and_then(|e| e.plan.clone()));
        self.core.sctx.current_plan = match (&stmt.plan, &stmt.execute_plan) {
            (Some(plan), _) => Some(CurrentPlan::Physical(Arc::clone(plan))),
            (None, Some(execute)) => Some(CurrentPlan::Execute(Arc::new(
                tidb_planner::core::common_plans::ProcessExecute {
                    plan: execute.plan.clone(),
                    params: self.core.sctx.vars.state.plan_cache_params.share(),
                },
            ))),
            (None, None) => None,
        };
        if let Some(ast::Stmt::Execute(exec_stmt)) = stmt.stmt_node.as_deref()
            && exec_stmt.name.is_empty()
        {
            // for exec-stmt on bin-protocol, ignore the plan detail in `show process` to gain performance benefits.
            self.core.sctx.current_plan = None;
        }

        // Execute the physical plan.
        log_stmt(&stmt, &mut self.core);

        // D13.2 S5 (`prepareHints` -> `getHintsForSQL`): validate non-fuzzy, parameter-free
        // `CREATE [GLOBAL|SESSION] BINDING` SQL via isolated `EXPLAIN FORMAT='hint'` before
        // `SQLBindExec` writes to the session cache or `mysql.bind_info`.
        let create_bind_check = stmt
            .plan
            .as_deref()
            .and_then(|p| {
                p.as_any()
                    .downcast_ref::<tidb_planner::core::common_plans::SQLBindPlan>()
            })
            .filter(|p| {
                p.sql_bind_op == tidb_planner::core::common_plans::SQLBindOpType::OpSQLBindCreate
            })
            .map(|p| p.details.clone());
        if let Some(details) = create_bind_check
            && let Err(err) = Box::pin(self.validate_create_sql_binding_details(&details)).await
        {
            self.core.finalize_external_read_report(Some(&err));
            self.core.rollback_on_error();
            return Err(err);
        }

        let r = if stmt.ps_stmt.is_some() {
            // point plan short path
            let mut stmt = stmt;
            let r = stmt.point_get(&mut self.core).await;
            if stmt.executor_opened {
                self.executed_stmts += 1;
            }
            self.core.snapshot_external_read_provider_metrics();
            self.core.sctx.txn.change_to_invalid();
            match r {
                Ok(rs) => {
                    let txn_start_ts = rs.txn_start_ts();
                    Ok(Some(self.start_running(stmt, rs, txn_start_ts, false)))
                }
                Err(e) => Err(e),
            }
        } else {
            run_stmt_with_raw_span(self, stmt, raw_span_bytes, client_enc).await
        };

        self.core.finalize_external_read_report(r.as_ref().err());

        // Observe the resource group query total counter if the resource control is enabled and the
        // current session is attached with a resource group.
        // glue: Go runs a statement that stops at a boundary stub (`blocked`), so it is not counted.
        let resource_group = &self.core.sctx.vars.stmt_ctx().resource_group_name;
        if !resource_group.is_empty()
            && !r
                .as_ref()
                .err()
                .is_some_and(|e| tidb_base::blocked::blocked_by(e).is_some())
        {
            tidb_metrics::resource_group_query_inc(resource_group);
        }

        if let Err(err) = &r
            && !err_is_noisy(err)
        {
            let schema_version = tidb_sessionctx::expropt::MetaOnlyInfoSchema::schema_meta_version(
                &*self.core.sctx.get_info_schema(),
            );
            let sess_str = self.string();
            tidb_base::log_warn!(
                "run statement failed",
                "conn" => self.core.sctx.vars.connection_id,
                "session_alias" => &self.core.sctx.vars.session_alias,
                "schemaVersion" => schema_version,
                "error" => err,
                "session" => &sess_str,
            );
        }
        // Telemetry: not ported.
        r
    }

    /// Finishes the statement whose record set was dropped before `close` (spec §2.3): the
    /// session side of Go's `execStmtResult.Close` (`finishStmt`, then
    /// `ExecStmt.CloseRecordSet`). Called before the next statement.
    // glue: spec §2.3 (Go's deferred rs.Close of the protocol layer)
    pub async fn finish_unfinished_stmt(&mut self) {
        let Some(run) = self.running.as_ref() else {
            return;
        };
        // A result kept but not closed: its record set is still in the slot, so this is
        // Go's `execStmtResult.Close` (the executors are closed too).
        let rs = run.rs.lock().take();
        if let Some(mut rs) = rs {
            if let Err(e) = crate::exec_result::close_running(self, &mut rs).await {
                tidb_base::log_warn!("finish an unfinished statement", "error" => &e);
            }
            return;
        }
        // The result was dropped: the session side of `Close` only (spec §2.3, §4).
        let Some(mut run) = self.running.take() else {
            return;
        };
        if run.wrapped && !run.finished {
            run.finished = true;
            // Go `execStmtResult.Finish` calls `finishStmt(context.Background(), ...)`
            // (`pkg/session/session.go:2408`), outside any active runtime `TRACE` span.
            let mut suspend = TraceSpanSuspendGuard::suspend(&mut self.core);
            if let Err(e) = finish_stmt(suspend.core_mut(), None, &run.stmt).await {
                tidb_base::log_warn!("finish an unfinished statement", "error" => &e);
            }
        }
        let last_err = crate::exec_result::join_errors(&run.last_errs);
        run.stmt
            .close_record_set(&mut self.core, run.txn_start_ts, last_err);
        self.start_ts.sync(&self.core.sctx.vars);
        self.core.sctx.prefetched_sql_digests.clear();
        self.core
            .sctx
            .vars
            .stmt_ctx()
            .detach_without_resetting_killer();
    }

    /// Whether a statement's record set is still open (or was dropped without `close`).
    // glue: spec §2.3
    pub fn has_unfinished_stmt(&self) -> bool {
        self.running.is_some()
    }

    /// PrepareStmt is used for executing prepare statement in binary protocol.
    ///
    /// The statement itself is prepared by `executor.NewPrepareExec` (D12.12), which builds
    /// the plan-cache statement (`PlanCacheStmt`, D13.1). When a statement hits an unsupported
    /// boundary (e.g. a write-only feature), the session state is restored (spec §6.2).
    ///
    /// The prepare dedup cache (`tidb_enable_cache_prepare_stmt`) keeps `PlanCacheStmt`s for
    /// reuse: it is a cache of the plan cache's objects and is counted with the plan-cache
    /// exception A3, so the new session neither reads (a hit is a boundary stub) nor writes
    /// it (D13.1 spec §3).
    // glue: unnamed binary-protocol wrapper around prepare_stmt_inner
    pub async fn prepare_stmt(&mut self, sql: &str) -> Result<PreparedStmtInfo, Error> {
        self.prepare_stmt_inner("", sql.as_bytes()).await
    }

    /// Raw-bytes entry point for `COM_STMT_PREPARE` (`#582`): pre-warms referenced tables and
    /// executes `PrepareExec` directly on wire bytes with full `GetParseParams()`.
    // glue: unnamed raw-bytes binary-protocol wrapper around prepare_stmt_inner
    pub async fn prepare_stmt_bytes(&mut self, sql: &[u8]) -> Result<PreparedStmtInfo, Error> {
        self.prepare_stmt_inner("", sql).await
    }

    /// Prepares a named text-protocol statement (`PREPARE <name> FROM '<sql>'`) directly into
    /// `SessionVars.prepared_stmts` and `prepared_stmt_name_to_id` (used by `SET SESSION_STATES`).
    // glue: named text-protocol prepare helper for TiDBContext::decode_session_states
    pub async fn prepare_named_stmt(
        &mut self,
        name: &str,
        sql: &str,
    ) -> Result<PreparedStmtInfo, Error> {
        self.prepare_stmt_inner(name, sql.as_bytes()).await
    }

    // glue: ends the start timestamp registrations of session.PrepareStmt
    async fn prepare_stmt_inner(
        &mut self,
        name: &str,
        sql: &[u8],
    ) -> Result<PreparedStmtInfo, Error> {
        let _clear_start_ts = self.start_ts.clear_on_drop();
        let res = self.prepare_stmt_tracked(name, sql).await;
        self.start_ts.sync(&self.core.sctx.vars);
        res
    }

    // go: session.PrepareStmt L2 (StmtCtx.DetachMemDiskTracker: no session memory tracker, A1; the prepare dedup cache is the plan-cache exception A3)
    async fn prepare_stmt_tracked(
        &mut self,
        name: &str,
        sql: &[u8],
    ) -> Result<PreparedStmtInfo, Error> {
        if let Some(dom) = &self.core.sctx.domain {
            tidb_sessionctx::context::DomainAccessor::check_admission(dom.as_ref())?;
        }
        let core = &mut self.core;
        // A re-plan whose planning panicked did not restore the engines (ruling R62).
        restore_tiflash_replan_engines(&mut core.sctx);
        if core.sctx.vars.state.txn_ctx.info_schema.is_none() {
            // We don't need to create a transaction for prepare statement, just get
            // information schema will do (Go: pkg/session/session.go:2491).
            // Record the Go-parity `InfoCache.GetLatest` count while preserving the
            // statement-start `domain_is` snapshot so txn and planner stay on one version.
            if let Some(d) = &core.sctx.domain {
                let _ = d.info_schema();
            }
            core.sctx.vars.state.txn_ctx.info_schema =
                Some(TxnInfoSchema(core.sctx.get_domain_info_schema()));
        }
        core.sctx.load_common_global_variables_if_needed()?;

        // NewPrepareExec may need startTS to build the executor, for example prepare
        // statement has subquery in int. So we have to call PrepareTxnCtx here.
        core.prepare_txn_ctx().await?;

        let node = Arc::new(prepare_stmt_node());
        core.on_txn_manager_stmt_start_or_retry(&node)?;
        core.txn_manager.set_current_stmt(Some(node));

        core.txn_manager.advise_warmup(&mut core.sctx)?;

        let mut dedup_key = Vec::new();
        if core.sctx.vars.enable_cache_prepare_stmt {
            // Session-level prepare dedup cache: if the same SQL text has been prepared
            // before in this session (with the same charset/collation/currentDB), reuse
            // the already-built PlanCacheStmt and skip the expensive Preprocess+Build.
            let vars = &mut core.sctx.vars;
            let (charset, collation) = vars.get_charset_info();
            dedup_key = prepare_dedup_cache_key(
                sql,
                &charset,
                &collation,
                &vars.current_db,
                tidb_base::mysql::SQLMode(vars.sql_mode),
            );
            if vars.get_prepare_stmt_dedup_cache(&dedup_key).is_some() {
                // The entry is a `PrepareStmtCacheEntry` and `rebuildFromPrepareCache`
                // rebuilds a `PlanCacheStmt` from it. The new session never writes the
                // cache (A3, see above), so this is not reached.
                core.rollback_on_error();
                // glue: blocked-by:EXC.A3 (the prepare dedup cache is the plan-cache exception A3)
                // log-skip: session.PrepareStmt:2538 prepare dedup cache rebuild is blocked-by:EXC.A3 (A3)
                return Err(blocked(
                    "EXC.A3",
                    "the prepare dedup cache (the plan-cache exception A3)",
                ));
            }
        }

        // The planner's table lookups do not read TiKV (D06.3 spec §11.2): load the
        // statement's tables into the InfoSchema's table cache first. The prepare executor
        // parses the raw bytes again (Go parses once, inside the executor).
        //
        // Binary `COM_STMT_PREPARE` (`name.is_empty()`) carries raw client bytes and runs
        // `ResetContextOfStmt` (`need_reset = true`); named text `PREPARE` (e.g. `SET
        // SESSION_STATES`) carries already-decoded UTF-8 SQL (`need_reset = false`,
        // matching Go `pkg/executor/prepared.go:97-105`).
        let _clear_pinned = ClearPinnedOnDrop(Arc::clone(&core.sctx.stmt_pinned));
        core.sctx.stmt_pinned.lock().clear();
        let need_reset = name.is_empty();
        let parse_opts = core.sctx.vars.parse_options(need_reset);
        let load = tidb_parser::parse_bytes(sql, &parse_opts)
            .ok()
            .and_then(|out| match out.stmts.as_slice() {
                [stmt] => Some(load_stmt_tables(&core.sctx, stmt)),
                _ => None,
            });
        if let Some(load) = load {
            load.await?;
        }

        core.sctx.nonexistent_domain_tables.clear();
        core.sctx.subquery_read_ts = None;
        core.sctx.subquery_eval_state = None;
        let (warn_count_before, extra_warn_count_before) = stmt_warn_counts(&core.sctx);
        let preprocess_sub_queries_before = core.sctx.vars.preprocess_sub_queries;
        let duration_preprocess_sub_query_before = core.sctx.vars.duration_preprocess_sub_query;
        let mdl_before = MdlRollbackSnapshot::capture(core);
        let mut retries = 0usize;
        let mut tiflash_replanned = false;
        let mut subquery_read_ts_resolved = false;
        let user_vars_before = core.sctx.vars.state.user_vars.deep_copy();
        let subquery_eval_state = Arc::new(parking_lot::Mutex::new(
            SubqueryEvalState::new_from_vars(&core.sctx.vars),
        ));
        let (plan_id_before, plan_column_id_before) = {
            let st = subquery_eval_state.lock();
            (st.plan_id_before, st.plan_column_id_before)
        };
        core.sctx.subquery_eval_state = Some(Arc::clone(&subquery_eval_state));
        core.sctx.vars.state.stats_load_async_wait = true;
        core.sctx.vars.state.stats_load_waited_items = None;
        let (prepare_exec, res) = loop {
            begin_compile_pass(core, &subquery_eval_state);
            let mut prepare_exec = if name.is_empty() {
                new_prepare_exec_bytes(sql.to_vec(), true)
            } else {
                new_prepare_exec_bytes(sql.to_vec(), false).with_name(name)
            };
            let res = prepare_exec.next(core).await;
            let Err(err) = res else {
                break (prepare_exec, res);
            };
            if let Some(wait_res) = handle_stats_load_async_wait_retry(
                core,
                &err,
                Some(&mdl_before),
                warn_count_before,
                extra_warn_count_before,
                preprocess_sub_queries_before,
                duration_preprocess_sub_query_before,
                &user_vars_before,
                plan_id_before,
                plan_column_id_before,
            )
            .await
            {
                match wait_res {
                    Ok(()) => continue,
                    Err(e) => break (prepare_exec, Err(e)),
                }
            }
            if let Some(sub_res) = handle_subquery_async_eval_retry(
                core,
                &subquery_eval_state,
                &err,
                &mut subquery_read_ts_resolved,
                Some(&mdl_before),
                warn_count_before,
                extra_warn_count_before,
                preprocess_sub_queries_before,
                duration_preprocess_sub_query_before,
                &user_vars_before,
            )
            .await
            {
                match sub_res {
                    Ok(()) => continue,
                    Err(e) => break (prepare_exec, Err(e)),
                }
            }
            if !subquery_read_ts_resolved && tidb_executor::select::is_subquery_needs_read_ts(&err)
            {
                // Retry PREPARE once with the statement's shared read TS resolved (see retry
                // safety invariant in `Session::execute_stmt_started`).
                subquery_read_ts_resolved = true;
                let start_ts_before = core.sctx.vars.state.txn_ctx.start_ts;
                let ts = match core.get_stmt_read_ts().await {
                    Ok(ts) => ts,
                    Err(e) => break (prepare_exec, Err(e)),
                };
                let snap = core.get_snapshot_with_stmt_read_ts().await;
                core.sctx.subquery_read_ts = Some((ts, snap));
                mask_start_ts_until_activation(core, &subquery_eval_state, start_ts_before);
                mdl_before.rollback(core);
                {
                    let sc = core.sctx.vars.stmt_ctx();
                    let _ = sc.truncate_warnings(warn_count_before);
                    let _ = sc
                        .extra_warn_handler
                        .truncate_warnings(extra_warn_count_before);
                }
                core.sctx.vars.preprocess_sub_queries = preprocess_sub_queries_before;
                core.sctx.vars.duration_preprocess_sub_query = duration_preprocess_sub_query_before;
                core.sctx.vars.state.user_vars.copy_from(&user_vars_before);
                core.reset_plan_ctx();
                continue;
            }
            match handle_sieve_miss_retry(
                core,
                &err,
                &mut retries,
                warn_count_before,
                extra_warn_count_before,
            )
            .await
            {
                Some(Ok(())) => {
                    mdl_before.rollback(core);
                    core.sctx.vars.state.user_vars.copy_from(&user_vars_before);
                    continue;
                }
                Some(Err(mapped)) => break (prepare_exec, Err(mapped)),
                // PREPARE plans the statement, and runs its uncorrelated subqueries to do so
                // (ruling R62, D05.3 spec §12).
                None if handle_tiflash_replan_in_prepare(
                    core,
                    &err,
                    &mut tiflash_replanned,
                    &mdl_before,
                    warn_count_before,
                    extra_warn_count_before,
                    preprocess_sub_queries_before,
                    duration_preprocess_sub_query_before,
                    &user_vars_before,
                    plan_id_before,
                    plan_column_id_before,
                ) => {}
                None => break (prepare_exec, Err(err)),
            }
        };
        unmask_start_ts(core, &subquery_eval_state);
        restore_tiflash_replan_engines(&mut core.sctx);
        core.sctx.stmt_pinned.lock().clear();
        drop(_clear_pinned);
        core.sctx.nonexistent_domain_tables.clear();
        core.sctx.subquery_read_ts = None;
        core.sctx.vars.state.stats_load_async_wait = false;
        core.sctx.vars.state.stats_load_waited_items = None;
        core.sctx.subquery_eval_state = None;
        // Rollback even if err is nil.
        core.rollback_on_error();
        let mut tracker_guard = StmtTrackerGuard::new(core.sctx.vars.stmt_ctx_arc());
        if let Err(err) = &res
            && tidb_base::blocked::blocked_by(err).is_some()
        {
            tracker_guard.keep_killer();
        }
        drop(tracker_guard);
        res?;

        // Store the result in the dedup cache for future Prepares of the same SQL
        // (SetPrepareStmtDedupCache): not written, the plan-cache exception A3 (see above).
        let _ = dedup_key;
        Ok(PreparedStmtInfo {
            stmt_id: prepare_exec.id,
            param_count: prepare_exec.param_count,
            fields: prepare_exec.fields,
        })
    }

    /// Resets the statement context for `SET SESSION_STATES` (matching Go `ResetContextOfStmt`).
    // glue: statement-context reset helper for TiDBContext::execute_stmt_inner
    pub fn reset_context_for_set_session_states(&mut self, sql: &str) -> Result<(), Error> {
        let now = SystemTime::now();
        self.core.sctx.start_time = Some(Instant::now());
        self.core.sctx.vars.start_time = tidb_base::gostd::time::from_system_time(now);
        let stmt_node = ast::Stmt::SetSessionStates(Box::default());
        tidb_executor::select::reset_context_of_stmt(&mut self.core, &stmt_node, sql)
    }

    /// Runs `EXPLAIN FORMAT='hint' <bind_sql>` on this session to validate table existence,
    /// privileges, and hint legality (Go `pkg/bindinfo/global_handle.go:579-606`), keeping
    /// `current_db` unchanged and isolating `use_plan_baselines`, `in_restricted_sql`, `stmt_ctx`,
    /// `last_executed_plan`, and `found_in_*` flags.
    // go: pkg/bindinfo/global_handle.go getHintsForSQL L2 (async execution with full stmt_ctx/plan isolation; keeps current_db unchanged)
    pub async fn get_hints_for_sql(&mut self, bind_sql: &str) -> Result<String, Error> {
        self.get_hints_for_sql_with_stmt_ctx(bind_sql).await.0
    }

    // glue: inner implementation of get_hints_for_sql returning the inner EXPLAIN StatementContext
    // so SET SESSION_STATES can mirror Go's outer FinishExecuteStmt STATEMENTS_SUMMARY recording.
    async fn get_hints_for_sql_with_stmt_ctx(
        &mut self,
        bind_sql: &str,
    ) -> (
        Result<String, Error>,
        Option<Arc<tidb_sessionctx::stmtctx::StatementContext>>,
    ) {
        let explain_sql = format!("EXPLAIN FORMAT='hint' {bind_sql}");
        let opts = tidb_parser::ParseOptions {
            sql_mode: tidb_parser::SQLMode(self.core.sctx.vars.sql_mode),
            ..Default::default()
        };
        let parsed = match tidb_parser::parse(&explain_sql, &opts) {
            Ok(p) => p,
            Err(pe) => {
                return (
                    Err(tidb_parser::format_parse_error(&explain_sql, &pe)),
                    None,
                );
            }
        };
        if parsed.stmts.len() != 1 {
            return (
                Err(tidb_base::terror::ClassParser.new_std(tidb_base::errno::ErrSyntax)),
                None,
            );
        }
        let explain_stmt = parsed.stmts.into_iter().next().expect("1 stmt");

        let saved_use_plan_baselines = self.core.sctx.vars.use_plan_baselines;
        let saved_in_restricted_sql = self.core.sctx.vars.in_restricted_sql;
        let saved_internal_request_source = self.core.sctx.internal_request_source;
        let saved_found_in_binding = self.core.sctx.vars.found_in_binding;
        let saved_prev_found_in_binding = self.core.sctx.vars.prev_found_in_binding;
        let saved_found_in_plan_cache = self.core.sctx.vars.found_in_plan_cache;
        let saved_prev_found_in_plan_cache = self.core.sctx.vars.prev_found_in_plan_cache;
        let saved_stmt_ctx = self.core.sctx.vars.stmt_ctx_arc();
        let saved_current_plan = self.core.sctx.current_plan.take();
        let saved_last_plan = self.core.sctx.last_executed_plan.take();
        let saved_start_time = self.core.sctx.start_time;
        let saved_vars_start_time = self.core.sctx.vars.start_time.clone();
        let saved_last_found_rows = self.core.sctx.vars.last_found_rows;

        // Match Go `ExecuteInternal` (`pkg/session/session.go:1518-1545`) and `spec.md` §3.1:
        // mark the entire internal `EXPLAIN FORMAT='hint'` as restricted SQL with
        // `InternalTxnBindInfo` request source so slow-log/audit/summary treat it identically.
        self.core.sctx.vars.use_plan_baselines = false;
        self.core.sctx.vars.in_restricted_sql = true;
        self.core.sctx.internal_request_source = Some(tidb_kv::option::InternalTxnBindInfo);

        let exec_res: Result<String, Error> = async {
            let rs_opt = self.execute_stmt(explain_stmt, &explain_sql).await?;
            let Some(mut rs) = rs_opt else {
                return Ok(String::new());
            };
            let mut chk = rs.new_chunk()?;
            let next_res = rs.next(self, &mut chk).await;
            let _ = rs.close(self).await;
            next_res?;
            if chk.num_rows() == 0 || chk.num_cols() == 0 {
                return Ok(String::new());
            }
            let bytes = chk.get_row(0).get_string(0);
            Ok(String::from_utf8_lossy(bytes).into_owned())
        }
        .await;

        let inner_stmt_ctx = self.core.sctx.vars.stmt_ctx_arc();

        // Revert any `SET_VAR(...)` optimizer hint mutations pushed onto the inner `stmt_ctx`
        // during `EXPLAIN FORMAT='hint'` before restoring `saved_stmt_ctx`, so validating a
        // binding with `SET_VAR(...)` never leaks onto the live session (even on rollback).
        let set_var_restore: Vec<(String, String)> = inner_stmt_ctx
            .set_var_hint_restore
            .iter()
            .flatten()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        for (name, val) in set_var_restore {
            if self.core.sctx.vars.set_system_var(&name, &val).is_err() {
                tidb_base::log_warn!(
                    "Failed to restore the variable after SET_VAR hint",
                    "variable name" => name.as_str(),
                    "expected value" => val.as_str(),
                );
            }
        }

        self.core.sctx.vars.use_plan_baselines = saved_use_plan_baselines;
        self.core.sctx.vars.in_restricted_sql = saved_in_restricted_sql;
        self.core.sctx.internal_request_source = saved_internal_request_source;
        self.core.sctx.vars.found_in_binding = saved_found_in_binding;
        self.core.sctx.vars.prev_found_in_binding = saved_prev_found_in_binding;
        self.core.sctx.vars.found_in_plan_cache = saved_found_in_plan_cache;
        self.core.sctx.vars.prev_found_in_plan_cache = saved_prev_found_in_plan_cache;
        self.core.sctx.vars.set_stmt_ctx(saved_stmt_ctx);
        self.core.sctx.current_plan = saved_current_plan;
        self.core.sctx.last_executed_plan = saved_last_plan;
        self.core.sctx.start_time = saved_start_time;
        self.core.sctx.vars.start_time = saved_vars_start_time;
        self.core.sctx.vars.last_found_rows = saved_last_found_rows;

        (exec_res, Some(inner_stmt_ctx))
    }

    /// Asynchronously parses, compiles hints, and validates session SQL bindings from
    /// `SessionStates.bindings` record by record in Go's exact order
    /// (`ParseOneStmt` -> `ParseHintsSet` -> `getHintsForSQL` -> `hints.Restore()`/warns,
    /// `pkg/bindinfo/session_handle.go:164-170` + `binding.go:141-183`) WITHOUT mutating the
    /// live session binding handle, so `SET SESSION_STATES` can commit atomically.
    ///
    /// Also returns the last inner `EXPLAIN FORMAT='hint'` [`StatementContext`] (if any ran) so
    /// [`Self::summary_set_session_states`] matches Go's outer `FinishExecuteStmt`
    /// `STATEMENTS_SUMMARY` behavior.
    // glue: D13.2 Decision 2A async pre-validation for SET SESSION_STATES bindings
    pub async fn prepare_session_bindings_for_decode(
        &mut self,
        bindings_json: &str,
    ) -> Result<
        (
            Option<Vec<Arc<tidb_sessionctx::context::SqlBindingEntry>>>,
            Option<Arc<tidb_sessionctx::stmtctx::StatementContext>>,
        ),
        (
            Error,
            Option<Arc<tidb_sessionctx::stmtctx::StatementContext>>,
        ),
    > {
        let records =
            match tidb_planner::session_binding::decode_raw_session_bindings(bindings_json) {
                Ok(Some(r)) => r,
                Ok(None) => return Ok((None, None)),
                Err(err) => return Err((err, None)),
            };
        let mut entries = Vec::with_capacity(records.len());
        let mut last_explain_sc: Option<Arc<tidb_sessionctx::stmtctx::StatementContext>> = None;
        for record in records {
            let pending = match tidb_planner::session_binding::begin_prepare_session_binding(record)
            {
                Ok(p) => p,
                Err(err) => return Err((err, last_explain_sc)),
            };
            if let Some(bind_sql) = pending.bind_sql_for_explain() {
                let (res, sc) = self.get_hints_for_sql_with_stmt_ctx(bind_sql).await;
                if sc.is_some() {
                    last_explain_sc = sc;
                }
                if let Err(err) = res {
                    return Err((err, last_explain_sc));
                }
            }
            let entry = match pending.finish() {
                Ok(e) => e,
                Err(err) => return Err((err, last_explain_sc)),
            };
            entries.push(entry);
        }
        Ok((Some(entries), last_explain_sc))
    }

    /// Asynchronously queries `information_schema.cluster_statements_summary[_history]` for
    /// `CREATE [GLOBAL|SESSION] BINDING FROM HISTORY USING PLAN DIGEST ...` (`D13.2` Slice 6,
    /// mirroring Go `fetchRecordFromClusterStmtSummary` + `GetBindableStmtFromCluster`), caching
    /// the resolved [`tidb_sessionctx::session_binding::HistoryBindableStmt`]s on `SessionState`
    /// for synchronous consumption by `PlanBuilder::build_create_bind_plan_from_plan_digest`.
    // go: pkg/planner/core/planbuilder.go fetchRecordFromClusterStmtSummary L2 (async prefetch in Session before synchronous planning; queries cluster_statements_summary union distinct cluster_statements_summary_history)
    async fn prefetch_create_binding_from_history(
        &mut self,
        stmt: &ast::Stmt,
    ) -> Result<(), Error> {
        let ast::Stmt::CreateBinding(cb) = stmt else {
            return Ok(());
        };
        if cb.hinted_node.is_some() {
            return Ok(());
        }
        let Ok(plan_digests) =
            tidb_planner::core::planbuilder::collect_str_or_user_var_list_from_vars(
                &self.core.sctx.vars,
                &cb.plan_digests,
            )
        else {
            return Ok(());
        };
        if plan_digests.is_empty() {
            return Ok(());
        }

        let mut prefetched: std::collections::HashMap<
            String,
            Option<tidb_sessionctx::session_binding::HistoryBindableStmt>,
        > = std::collections::HashMap::with_capacity(plan_digests.len());

        for plan_digest in plan_digests {
            if prefetched.contains_key(&plan_digest) {
                continue;
            }
            // Go interpolates `planDigest` directly; escaping `\` and `'` is a no-op for all
            // real hex digests while keeping internal SQL safe against arbitrary string inputs.
            let escaped = plan_digest.replace('\\', "\\\\").replace('\'', "''");
            let fields = "stmt_type, schema_name, digest_text, sample_user, prepared, query_sample_text, charset, collation, plan_hint, plan_digest";
            let sql = format!(
                "select {fields} from information_schema.cluster_statements_summary where plan_digest = '{escaped}' union distinct \
                 select {fields} from information_schema.cluster_statements_summary_history where plan_digest = '{escaped}' \
                 order by length(plan_digest) desc"
            );
            let parsed = tidb_parser::parse(&sql, &tidb_parser::ParseOptions::default())
                .map_err(|pe| tidb_parser::format_parse_error(&sql, &pe))?;
            let query_stmt = parsed
                .stmts
                .into_iter()
                .next()
                .ok_or_else(|| Error::plain("empty FROM HISTORY query"))?;

            let saved_use_plan_baselines = self.core.sctx.vars.use_plan_baselines;
            let saved_in_restricted_sql = self.core.sctx.vars.in_restricted_sql;
            let saved_internal_request_source = self.core.sctx.internal_request_source;
            let saved_found_in_binding = self.core.sctx.vars.found_in_binding;
            let saved_prev_found_in_binding = self.core.sctx.vars.prev_found_in_binding;
            let saved_found_in_plan_cache = self.core.sctx.vars.found_in_plan_cache;
            let saved_prev_found_in_plan_cache = self.core.sctx.vars.prev_found_in_plan_cache;
            let saved_stmt_ctx = self.core.sctx.vars.stmt_ctx_arc();
            let saved_current_plan = self.core.sctx.current_plan.take();
            let saved_last_plan = self.core.sctx.last_executed_plan.take();
            let saved_start_time = self.core.sctx.start_time;
            let saved_vars_start_time = self.core.sctx.vars.start_time.clone();
            let saved_last_found_rows = self.core.sctx.vars.last_found_rows;

            self.core.sctx.vars.use_plan_baselines = false;
            self.core.sctx.vars.in_restricted_sql = true;
            self.core.sctx.internal_request_source = Some(tidb_kv::option::InternalTxnBindInfo);

            let exec_res: Result<Vec<tidb_observe::stmtsummary::ClusterStmtSummaryRow>, Error> =
                async {
                    let rs_opt = self.execute_stmt(query_stmt, &sql).await?;
                    let Some(mut rs) = rs_opt else {
                        return Err(Error::plain(format!(
                            "can't find any records for '{plan_digest}' in statement summary"
                        )));
                    };
                    let mut out = Vec::new();
                    let mut chk = rs.new_chunk()?;
                    loop {
                        let next_res = rs.next(self, &mut chk).await;
                        if let Err(err) = next_res {
                            let _ = rs.close(self).await;
                            return Err(err);
                        }
                        if chk.num_rows() == 0 {
                            break;
                        }
                        for r in 0..chk.num_rows() {
                            let row = chk.get_row(r);
                            let str_col = |c: usize| -> String {
                                if row.is_null(c) {
                                    String::new()
                                } else {
                                    String::from_utf8_lossy(row.get_string(c)).into_owned()
                                }
                            };
                            let prepared = if row.is_null(4) { 0 } else { row.get_int64(4) };
                            out.push(tidb_observe::stmtsummary::ClusterStmtSummaryRow {
                                stmt_type: str_col(0),
                                schema_name: str_col(1),
                                sample_user: str_col(3),
                                prepared,
                                query_sample_text: str_col(5),
                                charset: str_col(6),
                                collation: str_col(7),
                                plan_hint: str_col(8),
                            });
                        }
                    }
                    let _ = rs.close(self).await;
                    Ok(out)
                }
                .await;

            self.core.sctx.vars.use_plan_baselines = saved_use_plan_baselines;
            self.core.sctx.vars.in_restricted_sql = saved_in_restricted_sql;
            self.core.sctx.internal_request_source = saved_internal_request_source;
            self.core.sctx.vars.found_in_binding = saved_found_in_binding;
            self.core.sctx.vars.prev_found_in_binding = saved_prev_found_in_binding;
            self.core.sctx.vars.found_in_plan_cache = saved_found_in_plan_cache;
            self.core.sctx.vars.prev_found_in_plan_cache = saved_prev_found_in_plan_cache;
            self.core.sctx.vars.set_stmt_ctx(saved_stmt_ctx);
            self.core.sctx.current_plan = saved_current_plan;
            self.core.sctx.last_executed_plan = saved_last_plan;
            self.core.sctx.start_time = saved_start_time;
            self.core.sctx.vars.start_time = saved_vars_start_time;
            self.core.sctx.vars.last_found_rows = saved_last_found_rows;

            let rows = exec_res?;
            let found = tidb_observe::stmtsummary::get_bindable_stmt_from_cluster(&rows).map(|b| {
                tidb_sessionctx::session_binding::HistoryBindableStmt {
                    schema: b.schema,
                    query: b.query,
                    plan_hint: b.plan_hint,
                    charset: b.charset,
                    collation: b.collation,
                }
            });
            prefetched.insert(plan_digest, found);
        }

        self.core.sctx.vars.state.prefetched_history_bindings = Some(prefetched);
        Ok(())
    }

    /// Runs Go `prepareHints(sctx, binding)` (`pkg/bindinfo/binding.go:134-184`) asynchronously
    /// for each detail of a `CREATE [GLOBAL|SESSION] BINDING` plan before `SQLBindExec` commits:
    /// validates non-fuzzy, parameter-free `bind_sql` via isolated `EXPLAIN FORMAT='hint'`
    /// (`getHintsForSQL`) and escalates completely-invalid hints to errors.
    // glue: D13.2 S5 async prepareHints pre-validation for CREATE [GLOBAL|SESSION] BINDING
    async fn validate_create_sql_binding_details(
        &mut self,
        details: &[tidb_planner::core::common_plans::SQLBindOpDetail],
    ) -> Result<(), Error> {
        for detail in details {
            let parse_opts = tidb_parser::ParseOptions::default().with_charsets(
                "utf8mb4",
                &detail.charset,
                &detail.collation,
            );
            let parsed = tidb_parser::parse(&detail.bind_sql, &parse_opts)
                .map_err(|pe| tidb_parser::format_parse_error(&detail.bind_sql, &pe))?;
            let stmt = parsed
                .stmts
                .into_iter()
                .next()
                .ok_or_else(|| Error::plain("empty bind_sql in CREATE BINDING"))?;
            let table_names = tidb_parser::collect_table_names(&stmt);
            let is_fuzzy = table_names.iter().any(|(s, _)| s == "*");
            let db_for_hints = if is_fuzzy { "*" } else { detail.db.as_str() };
            if !is_fuzzy && !tidb_planner::session_binding::stmt_has_param_marker(&stmt) {
                self.get_hints_for_sql(&detail.bind_sql).await?;
            }
            tidb_planner::core::planbuilder::check_hinted_sql(
                &detail.bind_sql,
                &detail.charset,
                &detail.collation,
                db_for_hints,
            )?;
        }
        Ok(())
    }

    /// Records `STATEMENTS_SUMMARY` for `SET SESSION_STATES` at outer `FinishExecuteStmt` time
    /// (matching Go `pkg/session/session.go:2373` + `pkg/executor/adapter.go:624-625`): when an
    /// inner `getHintsForSQL` (`EXPLAIN FORMAT='hint'`) ran during binding decode, Go's
    /// `getHintsForSQL` leaves the inner `StmtCtx` on `sessionVars`, so outer `FinishExecuteStmt`
    /// summarizes it under `InRestrictedSQL = false` (`ExplainSQL` on success, `other` on compile
    /// error) while we keep our restored `StatementContext` intact on `SessionVars`.
    // glue: outer FinishExecuteStmt STATEMENTS_SUMMARY hook for TiDBContext SET SESSION_STATES
    pub fn summary_set_session_states(
        &mut self,
        raw_sql: &str,
        explain_stmt_ctx: Option<Arc<tidb_sessionctx::stmtctx::StatementContext>>,
        err: Option<&Error>,
    ) {
        if err.is_some_and(|e| tidb_base::blocked::blocked_by(e).is_some()) {
            return;
        }
        // Build the outer `Simple` plan matching Go `Compiler.Compile` + `adapter.go:1592-1595`:
        // `FinishExecuteStmt` attaches `a.Plan` (Simple) to the active `StmtCtx` before
        // `SummaryStmt`, so both successful and failed inner `EXPLAIN FORMAT='hint'` statements
        // (and plain `SET SESSION_STATES` without bindings) encode cleanly without panicking in
        // `EncodeFlatPlan`.
        let simple_plan: Plan = Arc::new(tidb_planner::core::common_plans::Simple::from_stmt(
            tidb_planner::core::common_plans::SimpleStmt::SetSessionStates(String::new()),
            0,
            None,
        ));
        let plan_any: Arc<dyn Any + Send + Sync> = Arc::new(Arc::clone(&simple_plan));
        let mut exec_stmt = ExecStmt::new(
            raw_sql.to_owned(),
            Some(simple_plan),
            Some(self.core.sctx.get_info_schema()),
        );
        exec_stmt.stmt_node = Some(Arc::new(ast::Stmt::SetSessionStates(Box::default())));
        let succ = err.is_none();
        if let Some(explain_sc) = explain_stmt_ctx {
            let saved_sc = self.core.sctx.vars.stmt_ctx_arc();
            self.core.sctx.vars.set_stmt_ctx(explain_sc);
            self.core.sctx.vars.stmt_ctx_mut().set_plan(Some(plan_any));
            exec_stmt.summary_stmt(&mut self.core, succ);
            self.core.sctx.vars.set_stmt_ctx(saved_sc);
        } else {
            self.core.sctx.vars.stmt_ctx_mut().set_plan(Some(plan_any));
            exec_stmt.summary_stmt(&mut self.core, succ);
        }
    }

    /// Restores session states from `session_states` (Go `pkg/session/session.go:4755-4780`):
    /// 1. Validates `bindings` (supports current `[]Binding` and pre-v8.0.0 `{OriginalSQL,Db,Bindings}`
    ///    formats; commits atomically only once `SessionVars` decode succeeds);
    /// 2. Applies `system_vars` in `OrderByDependency` order, logging `WARN` and continuing on
    ///    unsupported / experimental variables;
    /// 3. Restores `SessionVars` and `StatementContext` last so warnings / `affected_rows` /
    ///    `last_insert_id` / `prepared_stmt_id` / `current_db` are not overwritten by earlier steps.
    ///
    /// Prepared statements are restored first by `TiDBContext::decode_session_states` (which owns
    /// the protocol-layer `stmts` map in `tidb-server`), and async `EXPLAIN FORMAT='hint'`
    /// validation runs in [`Self::prepare_session_bindings_for_decode`] beforehand.
    // go: session.DecodeSessionStates L2 (prepared statements handler runs in higher-rank TiDBContext; async EXPLAIN validation runs in prepare_session_bindings_for_decode; resource group restored after SessionVars.DecodeSessionStates, see below)
    // go-fix: pingcap/tidb@b7e1c201db #59601
    pub fn decode_session_states(
        &mut self,
        session_states: &tidb_sessionctx::sessionstates::SessionStates,
    ) -> Result<(), Error> {
        let prevalidated = tidb_planner::session_binding::decode_session_bindings_for_validation(
            &session_states.bindings,
        )?
        .map(|items| items.into_iter().map(|d| d.entry).collect());
        self.decode_session_states_with_prevalidated_bindings(session_states, prevalidated)
    }

    /// Like [`Self::decode_session_states`], consuming bindings already validated asynchronously by
    /// [`Self::prepare_session_bindings_for_decode`] and committing them atomically only after
    /// `SessionVars` decode succeeds.
    // glue: D13.2 Decision 2A atomic commit of prevalidated session bindings
    pub fn decode_session_states_with_prevalidated_bindings(
        &mut self,
        session_states: &tidb_sessionctx::sessionstates::SessionStates,
        prevalidated_bindings: Option<Vec<Arc<tidb_sessionctx::context::SqlBindingEntry>>>,
    ) -> Result<(), Error> {
        // Decode session variables in dependency order (Go session.go:4765-4775).
        if let Some(sys_vars) = &session_states.system_vars {
            let names = tidb_sessionctx::variable::variable::order_by_dependency(
                sys_vars.keys().map(String::as_str),
            );
            for name in names {
                let val = &sys_vars[name];
                if let Err(err) = self.core.sctx.vars.set_system_var(name, val) {
                    tidb_base::log_warn!(
                        "set session variable during decoding session states error",
                        "name" => name,
                        "value" => val.as_str(),
                        "error" => &err,
                    );
                }
            }
        }

        // Put resource group privilege check from sessionVars to session to avoid circular dependency.
        // Difference from Go v8.5.8 (security, ruling R103): v8.5.8 applies the resource group
        // unconditionally in SessionVars.DecodeSessionStates; this is the later upstream fix
        // `59601`. `SessionVars::decode_session_states` keeps the v8.5.8 behaviour (pinned by its
        // vectors), so a denied change is undone after it returns instead of being skipped here.
        let source_resource_group = self.core.sctx.vars.resource_group_name.clone();
        let mut keep_resource_group = false;
        if session_states.resource_group_name != source_resource_group {
            let mut has_priv = true;
            if tidb_sessionctx::variable::tidb_vars::EnableResourceControlStrictMode
                .load(Ordering::SeqCst)
                && let Some(checker) = &self.core.sctx.privilege_manager
            {
                let active_roles = &self.core.sctx.vars.active_roles;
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
            if !has_priv {
                tidb_base::log_warn!(
                    "set session states error, no privilege to set resource group, skip changing resource group",
                    "source_resource_group" => source_resource_group.as_str(),
                    "target_resource_group" => session_states.resource_group_name.as_str(),
                );
                keep_resource_group = true;
            }
        }

        // Preserve InSetSessionStatesStmt even if inner prepared-statement restoration ran
        // ResetContextOfStmt, so the next statement inherits PrevAffectedRows accurately.
        self.core
            .sctx
            .vars
            .stmt_ctx_mut()
            .in_set_session_states_stmt = true;

        // Decode SessionVars and StatementContext last (Go session.go:4779).
        let res = self.core.sctx.vars.decode_session_states(session_states);
        if keep_resource_group {
            self.core
                .sctx
                .vars
                .set_resource_group_name(&source_resource_group);
        }
        res?;
        if let Some(entries) = prevalidated_bindings
            && let Some(handle) = &self.core.sctx.vars.state.session_binding_handle
        {
            handle.append_all(entries);
        }
        Ok(())
    }

    /// ExecutePreparedStmt executes a prepared statement with pre-evaluated `Datum` arguments.
    ///
    /// Go turns the statement into an `ast.ExecuteStmt` holding its `PlanCacheStmt` and runs
    /// it through `ExecuteStmt`, whose compiler reaches the plan cache's miss path
    /// (`OptimizeExecStmt` → `GetPlanFromPlanCache`, ported in the planner). The statement node
    /// has no text (Go's `Text()` of a node built here is empty).
    // go: session.ExecutePreparedStmt L1
    pub async fn execute_prepared_stmt(
        &mut self,
        stmt_id: u32,
        params: Vec<Datum>,
    ) -> Result<Option<ExecStmtResult>, Error> {
        self.execute_prepared_stmt_with_args(stmt_id, Arc::new(params))
            .await
    }

    /// Evaluates raw binary protocol parameters inside [`Session::execute_stmt`] AFTER
    /// `reset_context_of_stmt` (matching Go `pkg/session/session.go:2034-2045`), preserving the
    /// prepared statement's `TypeContext` and parameter truncation warnings.
    // glue: raw BinaryParam entry to session.ExecutePreparedStmt
    pub async fn execute_prepared_stmt_binary(
        &mut self,
        stmt_id: u32,
        params: Vec<BinaryParam>,
    ) -> Result<Option<ExecStmtResult>, Error> {
        self.execute_prepared_stmt_with_args(stmt_id, Arc::new(params))
            .await
    }

    // go-part: session.ExecutePreparedStmt L1
    async fn execute_prepared_stmt_with_args(
        &mut self,
        stmt_id: u32,
        binary_args: Arc<dyn Any + Send + Sync>,
    ) -> Result<Option<ExecStmtResult>, Error> {
        self.core.sctx.external_read.begin_stmt();
        self.core.sctx.last_executed_plan = None;
        // `COM_STMT_EXECUTE` does not parse SQL: clear any stale `duration_parse` left by an
        // earlier statement that bypassed `FinishExecuteStmt` (e.g., an error).
        self.core.sctx.vars.duration_parse = 0;
        let Ok(prep_stmt) = self.core.sctx.vars.get_prepared_stmt_by_id(stmt_id) else {
            tidb_base::log_error!("prepared statement not found", "stmtID" => u64::from(stmt_id));
            let err = ErrStmtNotFound.clone();
            self.core.finalize_external_read_report(Some(&err));
            return Err(err);
        };
        if !prep_stmt.is::<parking_lot::Mutex<PlanCacheStmt>>() {
            let err =
                tidb_base::errors::new(format!("invalid PlanCacheStmt type, stmtID: {stmt_id}"));
            self.core.finalize_external_read_report(Some(&err));
            return Err(err);
        }
        let exec_stmt = ast::ExecuteStmt {
            binary_args: Some(binary_args),
            prep_stmt: Some(prep_stmt),
            prep_stmt_id: stmt_id,
            ..Default::default()
        };
        self.execute_stmt(ast::Stmt::Execute(Box::new(exec_stmt)), "")
            .await
    }

    /// DropPreparedStmt (COM_STMT_CLOSE): the statement is only recorded; `cleanRetryInfo`
    /// removes it when the transaction ends (commit, rollback, the end of an autocommit
    /// statement), so until then it can still be executed and still counts toward
    /// `max_prepared_stmt_count` (spec §6.1).
    // go: session.DropPreparedStmt L1
    pub fn drop_prepared_stmt(&mut self, stmt_id: u32) -> Result<(), Error> {
        let vars = &mut self.core.sctx.vars;
        if !vars.state.prepared_stmts.contains_key(&stmt_id) {
            return Err(ErrStmtNotFound.clone());
        }
        vars.state
            .retry_info
            .dropped_prepared_stmt_ids
            .push(stmt_id);
        Ok(())
    }

    /// GetSessionPlanCache: the session's prepared plan cache, `None` when both plan caches
    /// are off; built lazily (a stand-in that holds no plans, [`SessionPlanCache`]).
    // go: session.GetSessionPlanCache L1
    pub fn get_session_plan_cache(&mut self) -> Option<&mut SessionPlanCache> {
        let vars = &self.core.sctx.vars;
        // use the prepared plan cache
        if !vars.enable_prepared_plan_cache && !vars.enable_non_prepared_plan_cache {
            return None;
        }
        Some(self.core.sctx.get_session_plan_cache())
    }
}

/// The node `PrepareStmt` starts the transaction manager's statement with (Go
/// `&ast.PrepareStmt{SQLText: sql}`).
// glue: ast.PrepareStmt
fn prepare_stmt_node() -> ast::Stmt {
    ast::Stmt::Prepare(Box::default())
}

/// resolvePreparedStmt: the statement an `EXECUTE` runs (`Go: (ast.StmtNode, error)`).
///
/// The statement of an `EXECUTE` is owned by its `PlanCacheStmt` behind a lock, so it is
/// returned as the statement's handle ([`ResolvedStmt::Prepared`]); Go's `nil` (no session
/// variables, or no prepared AST, which a `PlanCacheStmt` always has here) is `None`. Go's
/// only caller (`shouldCheckConnectionAliveBeforeCommit`) asks whether a statement writes;
/// it is not ported (the write path).
// go: resolvePreparedStmt L2 (the prepared statement is returned as its handle)
pub fn resolve_prepared_stmt<'a>(
    stmt: Option<&'a ast::Stmt>,
    vars: Option<&SessionVars>,
) -> Result<Option<ResolvedStmt<'a>>, Error> {
    let Some(stmt) = stmt else {
        return Ok(None);
    };
    let ast::Stmt::Execute(exec_stmt) = stmt else {
        return Ok(Some(ResolvedStmt::Stmt(stmt)));
    };
    let Some(vars) = vars else {
        return Ok(None);
    };
    let prepare_stmt = get_prepared_stmt(exec_stmt, vars)?;
    Ok(Some(ResolvedStmt::Prepared(prepare_stmt)))
}

/// The statement [`resolve_prepared_stmt`] finds.
pub enum ResolvedStmt<'a> {
    /// The statement itself (not an `EXECUTE`).
    Stmt(&'a ast::Stmt),
    /// The prepared statement of an `EXECUTE`: its AST is `PreparedAst.Stmt`.
    Prepared(PlanCacheStmtRef),
}

/// RAII guard detaching a statement's memory and disk trackers from the session root on drop.
///
/// `mem_root.children` / `disk_root.children` hold strong `Arc<Tracker>` references, so
/// dropping a `StatementContext` never auto-detaches; this guard guarantees zero leaks on early
/// returns, errors, or async future drops.
pub(crate) struct StmtTrackerGuard {
    stmt_ctx: Arc<tidb_sessionctx::stmtctx::StatementContext>,
    mode: TrackerDetachMode,
}

impl StmtTrackerGuard {
    pub(crate) fn new(stmt_ctx: Arc<tidb_sessionctx::stmtctx::StatementContext>) -> Self {
        Self {
            stmt_ctx,
            mode: TrackerDetachMode::Full,
        }
    }

    pub(crate) fn keep_killer(&mut self) {
        self.mode = TrackerDetachMode::KeepKiller;
    }

    pub(crate) fn disarm(&mut self) {
        self.mode = TrackerDetachMode::Skip;
    }
}

impl Drop for StmtTrackerGuard {
    fn drop(&mut self) {
        match self.mode {
            TrackerDetachMode::Skip => {}
            TrackerDetachMode::Full => self.stmt_ctx.detach_mem_disk_tracker(),
            TrackerDetachMode::KeepKiller => self.stmt_ctx.detach_without_resetting_killer(),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TrackerDetachMode {
    /// Detachment ownership transferred to an open `RecordSet`.
    Skip,
    /// Full Go `DetachMemDiskTracker` (detaches from session root and resets `SqlKiller`).
    Full,
    /// Detach without resetting `SqlKiller` (legal `Blocked` fallback preserves in-flight KILL).
    KeepKiller,
}

/// The deferred `OnStmtEnd`s of `ExecuteStmt` (Go: `defer s.txn.onStmtEnd()`, `defer
/// sessiontxn.GetTxnManager(s).OnStmtEnd()`, plus tracker detach on early return / drop).
struct OnStmtEnd<'a> {
    se: &'a mut Session,
    detach_mode: TrackerDetachMode,
}

impl Drop for OnStmtEnd<'_> {
    // glue: M-DEFER
    fn drop(&mut self) {
        self.se.core.sctx.txn.on_stmt_end();
        self.se.core.txn_manager.on_stmt_end();
        match self.detach_mode {
            TrackerDetachMode::Skip => {}
            TrackerDetachMode::Full => {
                self.se.core.sctx.prefetched_sql_digests.clear();
                self.se.core.sctx.vars.stmt_ctx().detach_mem_disk_tracker();
            }
            TrackerDetachMode::KeepKiller => {
                self.se.core.sctx.prefetched_sql_digests.clear();
                self.se
                    .core
                    .sctx
                    .vars
                    .stmt_ctx()
                    .detach_without_resetting_killer();
            }
        }
    }
}

// glue: helper for is_read_only_txn_write_or_lock
fn select_has_lock(sel: &ast::SelectStmt) -> bool {
    sel.lock_info
        .as_ref()
        .is_some_and(|l| l.lock_type != ast::SelectLockType::None || l.unported.is_some())
}

// glue: helper for is_read_only_txn_write_or_lock on SetOprStmt
fn set_opr_list_has_lock(list: &ast::SetOprSelectList) -> bool {
    list.selects.iter().any(|node| match node {
        ast::SetOprNode::Select(sel) => select_has_lock(sel),
        ast::SetOprNode::List(inner) => set_opr_list_has_lock(inner),
        ast::SetOprNode::Unported(_) => false,
    })
}

/// Whether `stmt` is a write DML or locking `SELECT` (`FOR UPDATE` / `FOR SHARE` /
/// `LOCK IN SHARE MODE`) rejected with MySQL error 1792 inside a read-only transaction
/// (N11 D8 / VS2-09).
// glue: N11 D8 read-only transaction write/locking-read check
pub fn is_read_only_txn_write_or_lock(stmt: &ast::Stmt, vars: &SessionVars) -> bool {
    match stmt {
        ast::Stmt::Execute(exec_stmt) => {
            if let Ok(ps) = get_prepared_stmt(exec_stmt, vars) {
                is_read_only_txn_write_or_lock(&ps.lock().prepared_ast.stmt, vars)
            } else {
                false
            }
        }
        ast::Stmt::Select(sel) => select_has_lock(sel),
        ast::Stmt::SetOpr(set_opr) => set_opr_list_has_lock(&set_opr.select_list),
        ast::Stmt::Unported(n) => matches!(
            n.kind.split('#').next().unwrap_or(""),
            "InsertIntoStmt"
                | "ReplaceIntoStmt"
                | "UpdateStmt"
                | "UpdateStmtNoWith"
                | "DeleteFromStmt"
                | "DeleteWithoutUsingStmt"
                | "DeleteWithUsingStmt"
                | "LoadDataStmt"
        ),
        _ => false,
    }
}

/// `validateStatementInTxn`: rejects DML writes and locking reads inside an active or
/// `autocommit=0` read-only transaction with 1792 (`ErrCantExecuteInReadOnlyTransaction`, N11 D8).
/// (`IMPORT INTO` is write-path `X` / D09.17.)
// glue: stub of session.validateStatementInTxn, blocked-by:X (ast.ImportIntoStmt is write-path D09.17/X; enforces N11 D8 1792 for writes and locking reads)
fn validate_statement_in_txn(vars: &SessionVars, node: &ast::Stmt) -> Result<(), Error> {
    if (vars.in_txn() || !vars.is_autocommit()) && is_read_only_txn_write_or_lock(node, vars) {
        return Err(tidb_sessiontxn::isolation::err_read_only_txn());
    }
    Ok(())
}

/// The scope of `ADMIN FLUSH <scope> PLAN_CACHE` (`AdminStmt#28` of the grammar; still untyped
/// in `Stmt::Admin`), `None` for any other statement. The label is positional (a grammar
/// regeneration can renumber it); `crates/parser/tests/placeholder_labels.rs` pins it and the
/// `StatementScope` child read here.
// glue: untyped AdminStmt#28 alternative and its StatementScope child
pub fn admin_flush_plan_cache_scope(
    stmt: &ast::Stmt,
) -> Option<tidb_executor::simple::StatementScope> {
    use tidb_executor::simple::StatementScope;
    let ast::Stmt::Unported(node) = stmt else {
        return None;
    };
    if node.kind != "AdminStmt#28" {
        return None;
    }
    let scope = node
        .children
        .first()?
        .downcast_ref::<tidb_parser::gen_types::StatementScope>()?;
    Some(match scope.0.as_ref().map(|n| n.kind) {
        Some("StatementScope#1") => StatementScope::Global,
        Some("StatementScope#2") => StatementScope::Instance,
        // StatementScope#0 (no keyword) and #3 (SESSION): ast.StatementScopeSession
        _ => StatementScope::Session,
    })
}

/// `validateStatementReadOnlyInStaleness`. The Rust AST has no node for some statements
/// (D02.2): they are told apart by their grammar rule ([`ast::Node::kind`]), `DO` and
/// `SPLIT REGION` among them; `SetOprSelectList` is never a statement of the Rust AST.
// go: session.validateStatementReadOnlyInStaleness L1
pub fn validate_statement_read_only_in_staleness(
    vars: &SessionVars,
    stmt_node: &ast::Stmt,
) -> Result<(), Error> {
    let peak = vars
        .state
        .txn_read_ts
        .as_ref()
        .map_or(0, |t| t.peak_txn_read_ts());
    if (!vars.state.txn_ctx.is_staleness && peak == 0 && !vars.enable_external_ts_read)
        || vars.in_restricted_sql
    {
        return Ok(());
    }
    let err_msg = "only support read-only statement during read-only staleness transactions";
    match stmt_node {
        ast::Stmt::Select(v) => {
            // select lock statement needs start a transaction which will be conflict to stale read,
            // we forbid select lock statement in stale read for now.
            if v.lock_info.is_some() {
                return Err(tidb_base::errors::new(
                    "select lock hasn't been supported in stale read yet",
                ));
            }
            if !tidb_planner::optimize::is_read_only(stmt_node, vars)? {
                return Err(tidb_base::errors::new(err_msg));
            }
            return Ok(());
        }
        ast::Stmt::Explain(_)
        | ast::Stmt::Show(_)
        | ast::Stmt::Do(_)
        | ast::Stmt::SetOpr(_)
        | ast::Stmt::Execute(_) => {
            if !tidb_planner::optimize::is_read_only(stmt_node, vars)? {
                return Err(tidb_base::errors::new(err_msg));
            }
            return Ok(());
        }
        ast::Stmt::Unported(n) => match n.kind.split('#').next().unwrap_or("") {
            "SplitRegionStmt" => return Ok(()),
            // covered DeleteStmt/InsertStmt/UpdateStmt/CallStmt/LoadDataStmt: the other
            // ast.DMLNode statements.
            "InsertIntoStmt"
            | "ReplaceIntoStmt"
            | "UpdateStmt"
            | "UpdateStmtNoWith"
            | "DeleteFromStmt"
            | "DeleteWithoutUsingStmt"
            | "DeleteWithUsingStmt"
            | "LoadDataStmt"
            | "ImportIntoStmt"
            | "CallStmt"
            | "NonTransactionalDMLStmt"
            | "DistributeTableStmt" => return Err(tidb_base::errors::new(err_msg)),
            _ => {}
        },
        _ => {}
    }
    Ok(())
}

/// Test helper calling [`run_stmt_with_raw_span`] with UTF-8 `origin_text` bytes.
#[cfg(test)]
// glue: test wrapper for run_stmt_with_raw_span
pub(crate) async fn run_stmt(
    se: &mut Session,
    s: ExecStmt,
) -> Result<Option<ExecStmtResult>, Error> {
    let raw = s.origin_text().as_bytes().to_vec();
    run_stmt_with_raw_span(
        se,
        s,
        &raw,
        tidb_parser::gocharset::encoding::Encoding::UTF8,
    )
    .await
}

/// `runStmt`: executes the compiled statement; a statement with rows stays in the session
/// until its result is closed (spec §2.3).
// go: runStmt L2 (no DDL / pipelined DML / EXPLAIN ANALYZE DML / LOAD DATA branches: writes are not ported)
pub(crate) async fn run_stmt_with_raw_span(
    se: &mut Session,
    s: ExecStmt,
    raw_span_bytes: &[u8],
    client_enc: tidb_parser::gocharset::encoding::Encoding,
) -> Result<Option<ExecStmtResult>, Error> {
    let mut trace_guard = ActiveTraceSpanGuard::enter(se, "session.runStmt");
    tidb_execdetails::tracing::util::log_kv(trace_guard.span(), "sql", s.origin_text());
    let res = run_stmt_inner(trace_guard.inner_mut(), s, raw_span_bytes, client_enc).await;
    drop(trace_guard);
    res
}

// go-part: runStmt
async fn run_stmt_inner(
    se: &mut Session,
    mut s: ExecStmt,
    raw_span_bytes: &[u8],
    client_enc: tidb_parser::gocharset::encoding::Encoding,
) -> Result<Option<ExecStmtResult>, Error> {
    // failpoint assertTxnManagerInRunStmt: not ported.
    se.core
        .sctx
        .set_value(QueryString, Box::new(s.origin_text().to_owned()));
    // tidb-rs runs no DDL (ast.DDLNode).
    se.core.sctx.clear_value(LastExecuteDDL);

    // Save origTxnCtx here to avoid it reset in the transaction retry.
    let orig_txn_start_ts = se.core.sctx.vars.state.txn_ctx.start_ts;
    se.check_txn_aborted(&s)?;
    if se.core.sctx.vars.state.txn_ctx.could_retry && !s.is_read_only(&se.core.sctx.vars)? {
        // Only when the txn is could retry and the statement is not read only, need to do
        // stmt-count-limit check.
        crate::tidb::check_stmt_limit(&mut se.core, false).await?;
    }

    let runtime_trace_plan: Option<tidb_planner::core::common_plans::Trace> = s
        .plan
        .as_ref()
        .and_then(|p| {
            p.as_any()
                .downcast_ref::<tidb_planner::core::common_plans::Trace>()
                .cloned()
        })
        .or_else(|| {
            s.execute_plan.as_ref().and_then(|e| {
                e.plan.as_ref().and_then(|p| {
                    p.as_any()
                        .downcast_ref::<tidb_planner::core::common_plans::Trace>()
                        .cloned()
                })
            })
        })
        .filter(|t| !t.optimizer_trace);

    if let Some(trace_plan) = &runtime_trace_plan {
        execute_runtime_trace_child(se, &s, trace_plan, raw_span_bytes, client_enc).await?;
    }

    let needs_inner_compile_retry = runtime_trace_plan.is_none()
        && (matches!(
            s.stmt_node.as_deref(),
            Some(ast::Stmt::Prepare(_) | ast::Stmt::Trace(_))
        ) || s
            .plan
            .as_ref()
            .is_some_and(|p| p.as_any().is::<tidb_planner::core::common_plans::Trace>())
            || s.execute_plan
                .as_ref()
                .and_then(|e| e.plan.as_ref())
                .is_some_and(|p| p.as_any().is::<tidb_planner::core::common_plans::Trace>()));

    let r =
        if needs_inner_compile_retry {
            // Text-protocol `PREPARE <name> FROM ...` and `TRACE PLAN [TARGET='estimation'] ...` run
            // inner planning inside `s.exec` (`PrepareExec::next` / `executorBuilder::build_trace`),
            // so attach the same progress-based SIEVE-miss pinning/retry loop used by
            // `Session::execute_stmt_started` / `prepare_stmt_bytes`.
            let _clear_pinned = ClearPinnedOnDrop(Arc::clone(&se.core.sctx.stmt_pinned));
            se.core.sctx.stmt_pinned.lock().clear();
            if let Some(stmt_node) = s.stmt_node.as_deref()
                && let Err(e) = load_stmt_tables(&se.core.sctx, stmt_node).await
            {
                se.core.sctx.stmt_pinned.lock().clear();
                drop(_clear_pinned);
                return Err(e);
            }
            let (warn_count_before, extra_warn_count_before) = stmt_warn_counts(&se.core.sctx);
            let preprocess_sub_queries_before = se.core.sctx.vars.preprocess_sub_queries;
            let duration_preprocess_sub_query_before =
                se.core.sctx.vars.duration_preprocess_sub_query;
            let mdl_before = MdlRollbackSnapshot::capture(&se.core);
            let user_vars_before = se.core.sctx.vars.state.user_vars.deep_copy();
            let subquery_eval_state = Arc::new(parking_lot::Mutex::new(
                SubqueryEvalState::new_from_vars(&se.core.sctx.vars),
            ));
            let (plan_id_before, plan_column_id_before) = {
                let st = subquery_eval_state.lock();
                (st.plan_id_before, st.plan_column_id_before)
            };
            se.core.sctx.subquery_eval_state = Some(Arc::clone(&subquery_eval_state));
            se.core.sctx.vars.state.stats_load_async_wait = true;
            se.core.sctx.vars.state.stats_load_waited_items = None;
            let mut retries = 0usize;
            let mut tiflash_replanned = false;
            let mut subquery_read_ts_resolved = false;
            let res =
                loop {
                    begin_compile_pass(&mut se.core, &subquery_eval_state);
                    match s.exec(&mut se.core).await {
                        Ok(ok) => break Ok(ok),
                        Err(err) => {
                            if let Some(wait_res) = handle_stats_load_async_wait_retry(
                                &mut se.core,
                                &err,
                                Some(&mdl_before),
                                warn_count_before,
                                extra_warn_count_before,
                                preprocess_sub_queries_before,
                                duration_preprocess_sub_query_before,
                                &user_vars_before,
                                plan_id_before,
                                plan_column_id_before,
                            )
                            .await
                            {
                                match wait_res {
                                    Ok(()) => continue,
                                    Err(e) => break Err(e),
                                }
                            }
                            if let Some(sub_res) = handle_subquery_async_eval_retry(
                                &mut se.core,
                                &subquery_eval_state,
                                &err,
                                &mut subquery_read_ts_resolved,
                                Some(&mdl_before),
                                warn_count_before,
                                extra_warn_count_before,
                                preprocess_sub_queries_before,
                                duration_preprocess_sub_query_before,
                                &user_vars_before,
                            )
                            .await
                            {
                                match sub_res {
                                    Ok(()) => continue,
                                    Err(e) => break Err(e),
                                }
                            }
                            if !subquery_read_ts_resolved
                                && tidb_executor::select::is_subquery_needs_read_ts(&err)
                            {
                                subquery_read_ts_resolved = true;
                                let start_ts_before = se.core.sctx.vars.state.txn_ctx.start_ts;
                                let ts = match se.core.get_stmt_read_ts().await {
                                    Ok(ts) => ts,
                                    Err(e) => break Err(e),
                                };
                                let snap = se.core.get_snapshot_with_stmt_read_ts().await;
                                se.core.sctx.subquery_read_ts = Some((ts, snap));
                                mask_start_ts_until_activation(
                                    &mut se.core,
                                    &subquery_eval_state,
                                    start_ts_before,
                                );
                                mdl_before.rollback(&se.core);
                                {
                                    let sc = se.core.sctx.vars.stmt_ctx();
                                    let _ = sc.truncate_warnings(warn_count_before);
                                    let _ = sc
                                        .extra_warn_handler
                                        .truncate_warnings(extra_warn_count_before);
                                }
                                se.core.sctx.vars.preprocess_sub_queries =
                                    preprocess_sub_queries_before;
                                se.core.sctx.vars.duration_preprocess_sub_query =
                                    duration_preprocess_sub_query_before;
                                se.core
                                    .sctx
                                    .vars
                                    .state
                                    .user_vars
                                    .copy_from(&user_vars_before);
                                se.core
                                    .sctx
                                    .vars
                                    .state
                                    .plan_id
                                    .0
                                    .store(plan_id_before, std::sync::atomic::Ordering::SeqCst);
                                se.core.sctx.vars.state.plan_column_id.0.store(
                                    plan_column_id_before,
                                    std::sync::atomic::Ordering::SeqCst,
                                );
                                se.core
                                    .sctx
                                    .vars
                                    .state
                                    .map_hash_code_to_unique_id_4_extended_col
                                    .clear();
                                se.core.reset_plan_ctx();
                                continue;
                            }
                            match handle_sieve_miss_retry(
                                &mut se.core,
                                &err,
                                &mut retries,
                                warn_count_before,
                                extra_warn_count_before,
                            )
                            .await
                            {
                                Some(Ok(())) => {
                                    mdl_before.rollback(&se.core);
                                    se.core
                                        .sctx
                                        .vars
                                        .state
                                        .user_vars
                                        .copy_from(&user_vars_before);
                                    se.core
                                        .sctx
                                        .vars
                                        .state
                                        .plan_id
                                        .0
                                        .store(plan_id_before, std::sync::atomic::Ordering::SeqCst);
                                    se.core.sctx.vars.state.plan_column_id.0.store(
                                        plan_column_id_before,
                                        std::sync::atomic::Ordering::SeqCst,
                                    );
                                    se.core
                                        .sctx
                                        .vars
                                        .state
                                        .map_hash_code_to_unique_id_4_extended_col
                                        .clear();
                                    continue;
                                }
                                Some(Err(mapped)) => break Err(mapped),
                                // As in `prepare_stmt_tracked` (ruling R62).
                                None if handle_tiflash_replan_in_prepare(
                                    &mut se.core,
                                    &err,
                                    &mut tiflash_replanned,
                                    &mdl_before,
                                    warn_count_before,
                                    extra_warn_count_before,
                                    preprocess_sub_queries_before,
                                    duration_preprocess_sub_query_before,
                                    &user_vars_before,
                                    plan_id_before,
                                    plan_column_id_before,
                                ) => {}
                                None => break Err(err),
                            }
                        }
                    }
                };
            unmask_start_ts(&mut se.core, &subquery_eval_state);
            restore_tiflash_replan_engines(&mut se.core.sctx);
            se.core.sctx.stmt_pinned.lock().clear();
            drop(_clear_pinned);
            se.core.sctx.nonexistent_domain_tables.clear();
            se.core.sctx.subquery_read_ts = None;
            se.core.sctx.vars.state.stats_load_async_wait = false;
            se.core.sctx.vars.state.stats_load_waited_items = None;
            se.core.sctx.subquery_eval_state = None;
            res
        } else {
            s.exec(&mut se.core).await
        };
    if s.executor_opened {
        se.executed_stmts += 1;
    }

    // Pipelined DML errors: the write path.
    // se.updateTelemetryMetric: telemetry, not ported.
    se.core.sctx.vars.state.txn_ctx.statement_count += 1;
    if let Ok(Some(rs)) = r {
        // StmtCtx.IsExplainAnalyzeDML: EXPLAIN ANALYZE of DML (write path).
        let txn_start_ts = rs.txn_start_ts();
        return Ok(Some(se.start_running(s, rs, txn_start_ts, true)));
    }

    let meets_err = r.err();
    let err = finish_stmt(&mut se.core, meets_err, &s).await;
    // hasFileTransInConn: LOAD DATA (write path). If it is not a select statement or special
    // query, we record its slow log here, then it could include the transaction commit time.
    s.finish_execute_stmt(&mut se.core, orig_txn_start_ts, err.as_ref().err(), false);
    err.map(|()| None)
}

/// Trait for session wrappers owning an `active_trace_span` slot.
trait HasActiveTraceSpan {
    fn active_trace_span_mut(&mut self)
    -> &mut Option<tidb_execdetails::tracing::util::SpanHandle>;
}

impl HasActiveTraceSpan for SessCtx {
    // glue: D14.3 RAII trace-span slot access for SessCtx
    fn active_trace_span_mut(
        &mut self,
    ) -> &mut Option<tidb_execdetails::tracing::util::SpanHandle> {
        &mut self.active_trace_span
    }
}

impl HasActiveTraceSpan for SessionCore {
    // glue: D14.3 RAII trace-span slot access for SessionCore
    fn active_trace_span_mut(
        &mut self,
    ) -> &mut Option<tidb_execdetails::tracing::util::SpanHandle> {
        &mut self.sctx.active_trace_span
    }
}

impl HasActiveTraceSpan for Session {
    // glue: D14.3 RAII trace-span slot access for Session
    fn active_trace_span_mut(
        &mut self,
    ) -> &mut Option<tidb_execdetails::tracing::util::SpanHandle> {
        &mut self.core.sctx.active_trace_span
    }
}

/// RAII guard pushing a child tracing span onto `active_trace_span` and restoring the previous
/// span before finishing the region on normal exit, future cancellation, or panic.
struct ActiveTraceSpanGuard<'a, T: HasActiveTraceSpan> {
    target: &'a mut T,
    prev: Option<Option<tidb_execdetails::tracing::util::SpanHandle>>,
    region: tidb_execdetails::tracing::util::RegionGuard,
}

impl<'a, T: HasActiveTraceSpan> ActiveTraceSpanGuard<'a, T> {
    // glue: D14.3 RAII trace-span scope guard
    fn enter(target: &'a mut T, op_name: &'static str) -> Self {
        // Go `r, ctx := tracing.StartRegionEx(ctx, op_name)`: the session carries the span of ctx.
        let (region, span) = tidb_execdetails::tracing::util::start_region_ex(
            target.active_trace_span_mut().as_ref(),
            op_name,
        );
        let prev = span.map(|span| target.active_trace_span_mut().replace(span));
        Self {
            target,
            prev,
            region,
        }
    }

    // glue: access active child span for kv/event logging
    fn span(&self) -> Option<&tidb_execdetails::tracing::util::SpanHandle> {
        self.region.span()
    }

    // glue: mutable target access while guard is held
    fn inner_mut(&mut self) -> &mut T {
        self.target
    }
}

impl<T: HasActiveTraceSpan> Drop for ActiveTraceSpanGuard<'_, T> {
    // glue: D14.3 restore previous trace span before TraceRegion finishes on Drop
    fn drop(&mut self) {
        if let Some(prev) = self.prev.take() {
            *self.target.active_trace_span_mut() = prev;
        }
    }
}

/// RAII guard holding a per-command `TraceInfo` (`connection_id`, `session_alias`) snapshot
/// on [`Session`] for the duration of one MySQL command packet (matching Go
/// `pkg/server/conn.go:1103-1112`). Restores the previous slot on drop so nested or
/// sequential commands never leak state.
// glue: Go conn.go:1103-1112 per-command TraceInfo RAII guard (#1454)
pub struct CommandTraceInfoGuard {
    slot: Arc<parking_lot::Mutex<Option<tidb_kv::TraceInfo>>>,
    prev: Option<tidb_kv::TraceInfo>,
}

impl Drop for CommandTraceInfoGuard {
    // glue: restore command TraceInfo slot on exit, cancel, or unwind
    fn drop(&mut self) {
        *self.slot.lock() = self.prev.take();
    }
}

/// RAII guard temporarily clearing `core.sctx.active_trace_span` to mirror Go calls that pass
/// `context.Background()` (such as `execStmtResult.Finish` -> `finishStmt` at
/// `pkg/session/session.go:2408`), restoring the suspended span on normal exit, cancel, or unwind.
pub(crate) struct TraceSpanSuspendGuard<'a> {
    core: &'a mut SessionCore,
    saved: Option<tidb_execdetails::tracing::util::SpanHandle>,
}

impl<'a> TraceSpanSuspendGuard<'a> {
    // glue: D14.3 context.Background() equivalent for execStmtResult.Finish
    pub(crate) fn suspend(core: &'a mut SessionCore) -> Self {
        let saved = core.sctx.active_trace_span.take();
        Self { core, saved }
    }

    // glue: mutable SessionCore access while trace span is suspended
    pub(crate) fn core_mut(&mut self) -> &mut SessionCore {
        self.core
    }
}

impl Drop for TraceSpanSuspendGuard<'_> {
    // glue: D14.3 restore suspended trace span on Drop
    fn drop(&mut self) {
        if let Some(span) = self.saved.take() {
            self.core.sctx.active_trace_span = Some(span);
        }
    }
}

/// RAII guard saving and restoring outer session state around `execute_runtime_trace_child` so
/// future cancellation at `.await` or a caught panic never leaks `in_restricted_sql`,
/// `internal_request_source`, `active_trace_span`, `stmt_ctx`, or internal orchestration slots.
struct RuntimeTraceChildGuard<'a> {
    se: &'a mut Session,
    root_span: tidb_execdetails::tracing::util::SpanHandle,
    saved_stmt_ctx: Option<Arc<tidb_sessionctx::stmtctx::StatementContext>>,
    saved_in_restricted_sql: bool,
    saved_internal_request_source: Option<&'static str>,
    saved_active_trace_span: Option<tidb_execdetails::tracing::util::SpanHandle>,
    saved_current_plan: Option<CurrentPlan>,
    saved_last_executed_plan: Option<Plan>,
    saved_external_read: Option<ExternalReadState>,
    saved_subquery_eval_state: Option<Arc<parking_lot::Mutex<SubqueryEvalState>>>,
    saved_stats_load_async_wait: bool,
    saved_stats_load_waited_items: Option<std::collections::HashSet<tidb_model::TableItemID>>,
    saved_nonexistent_domain_tables: std::collections::HashSet<i64>,
    saved_subquery_read_ts: Option<SubqueryReadTsSnapshot>,
    restored: bool,
}

impl<'a> RuntimeTraceChildGuard<'a> {
    // glue: D14.3 RAII session-state isolation guard for runtime TRACE inner execution
    fn enter(se: &'a mut Session, root_span: tidb_execdetails::tracing::util::SpanHandle) -> Self {
        let saved_stmt_ctx = se.core.sctx.vars.stmt_ctx_arc();
        let saved_in_restricted_sql = se.core.sctx.vars.in_restricted_sql;
        let saved_internal_request_source = se.core.sctx.internal_request_source;
        let saved_active_trace_span = se.core.sctx.active_trace_span.take();
        let saved_current_plan = se.core.sctx.current_plan.take();
        let saved_last_executed_plan = se.core.sctx.last_executed_plan.take();
        let saved_external_read = std::mem::take(&mut se.core.sctx.external_read);
        if let Some(cfg) = saved_external_read.config {
            se.core.sctx.external_read.set_config(cfg);
        }
        let saved_subquery_eval_state = se.core.sctx.subquery_eval_state.take();
        let saved_stats_load_async_wait = se.core.sctx.vars.state.stats_load_async_wait;
        let saved_stats_load_waited_items = se.core.sctx.vars.state.stats_load_waited_items.take();
        let saved_nonexistent_domain_tables =
            std::mem::take(&mut se.core.sctx.nonexistent_domain_tables);
        let saved_subquery_read_ts = se.core.sctx.subquery_read_ts.take();

        se.core.sctx.active_trace_span = Some(root_span.clone());
        se.core.sctx.vars.in_restricted_sql = true;
        se.core.sctx.internal_request_source = Some(tidb_kv::option::InternalTxnTrace);

        Self {
            se,
            root_span,
            saved_stmt_ctx: Some(saved_stmt_ctx),
            saved_in_restricted_sql,
            saved_internal_request_source,
            saved_active_trace_span,
            saved_current_plan,
            saved_last_executed_plan,
            saved_external_read: Some(saved_external_read),
            saved_subquery_eval_state,
            saved_stats_load_async_wait,
            saved_stats_load_waited_items,
            saved_nonexistent_domain_tables,
            saved_subquery_read_ts,
            restored: false,
        }
    }

    // glue: restore outer session state and finish root trace span
    fn restore_inner(&mut self) {
        if self.restored {
            return;
        }
        self.restored = true;

        // Revert any `SET_VAR(...)` optimizer hint mutations pushed onto the inner `stmt_ctx`.
        let inner_stmt_ctx = self.se.core.sctx.vars.stmt_ctx_arc();
        let set_var_restore: Vec<(String, String)> = inner_stmt_ctx
            .set_var_hint_restore
            .iter()
            .flatten()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        for (name, val) in set_var_restore {
            if self.se.core.sctx.vars.set_system_var(&name, &val).is_err() {
                tidb_base::log_warn!(
                    "Failed to restore the variable after SET_VAR hint",
                    "variable name" => name.as_str(),
                    "expected value" => val.as_str(),
                );
            }
        }

        // Restore outer state.
        self.se.core.sctx.vars.in_restricted_sql = self.saved_in_restricted_sql;
        self.se.core.sctx.internal_request_source = self.saved_internal_request_source;
        self.se.core.sctx.active_trace_span = self.saved_active_trace_span.take();
        self.se.core.sctx.current_plan = self.saved_current_plan.take();
        self.se.core.sctx.last_executed_plan = self.saved_last_executed_plan.take();
        if let Some(ext) = self.saved_external_read.take() {
            self.se.core.sctx.external_read = ext;
        }
        self.se.core.sctx.subquery_eval_state = self.saved_subquery_eval_state.take();
        self.se.core.sctx.vars.state.stats_load_async_wait = self.saved_stats_load_async_wait;
        self.se.core.sctx.vars.state.stats_load_waited_items =
            self.saved_stats_load_waited_items.take();
        self.se.core.sctx.nonexistent_domain_tables =
            std::mem::take(&mut self.saved_nonexistent_domain_tables);
        self.se.core.sctx.subquery_read_ts = self.saved_subquery_read_ts.take();
        if let Some(saved_stmt_ctx) = self.saved_stmt_ctx.take() {
            if let Some(stmt_mem) = &saved_stmt_ctx.mem_tracker {
                let _ = stmt_mem.attach_to(&self.se.core.sctx.vars.mem_root);
            }
            if tidb_sessionctx::variable::tidb_vars::EnableTmpStorageOnOOM
                .load(std::sync::atomic::Ordering::SeqCst)
                && let Some(stmt_disk) = &saved_stmt_ctx.disk_tracker
            {
                let _ = stmt_disk.attach_to(&self.se.core.sctx.vars.disk_root);
            }
            self.se.core.sctx.vars.set_stmt_ctx(saved_stmt_ctx);
        }

        self.root_span.finish();
    }
}

impl Drop for RuntimeTraceChildGuard<'_> {
    // glue: D14.3 guarantee state restoration and root span finish on cancel/panic
    fn drop(&mut self) {
        self.restore_inner();
    }
}

/// Extracts the inner statement's SQL text for runtime `TRACE` using `inner_start_offset`,
/// matching Go `parser.y:5473, 5483` (`string(parser.src[startOffset:])`): slices from
/// `inner_start_offset` verbatim to the end of the batch's raw wire bytes, decodes with
/// `client_enc`, and does not trim trailing whitespace or subsequent statements in the batch.
// glue: D14.3 runtime TRACE inner SQL slicer (Go parser.src[startOffset:] parity)
pub(crate) fn extract_runtime_trace_inner_sql(
    origin_text: &str,
    raw_span_bytes: &[u8],
    client_enc: tidb_parser::gocharset::encoding::Encoding,
    inner_start_offset: usize,
) -> String {
    let is_utf8 = client_enc.tp() == tidb_parser::gocharset::encoding::EncodingTpUTF8;
    if !origin_text.is_empty() && inner_start_offset <= raw_span_bytes.len() {
        let encoded_origin: std::borrow::Cow<'_, [u8]> = if is_utf8 {
            std::borrow::Cow::Borrowed(origin_text.as_bytes())
        } else {
            let (enc, _) = client_enc.transform(
                origin_text.as_bytes(),
                tidb_parser::gocharset::encoding::OpEncode,
            );
            enc
        };
        let needle = encoded_origin.as_ref();
        if !needle.is_empty()
            && needle.len() <= raw_span_bytes.len()
            && raw_span_bytes
                .windows(needle.len())
                .enumerate()
                .any(|(pos, w)| {
                    pos <= inner_start_offset
                        && inner_start_offset <= pos + needle.len()
                        && w == needle
                })
        {
            let slice = &raw_span_bytes[inner_start_offset..];
            return if is_utf8 {
                String::from_utf8_lossy(slice).into_owned()
            } else {
                let (utf8, _) =
                    client_enc.transform(slice, tidb_parser::gocharset::encoding::OpDecode);
                String::from_utf8_lossy(&utf8).into_owned()
            };
        }
    }
    origin_text
        .get(inner_start_offset..)
        .unwrap_or(origin_text)
        .to_owned()
}

/// Matches Go `pkg/executor/trace.go:284-287, 306-309`: a direct `err.(*terror.Error)` type
/// assertion only matches unstacked `*terror.Error` values (`FastGen*` / `NewStd`); stack-wrapped
/// errors (`GenWithStack*` / `errors.Trace`) evaluate to `0`.
// glue: Go `err.(*terror.Error)` parity in TraceExec.{executeChild,drainRecordSet}
fn trace_log_err_code(err: &Error) -> u16 {
    if !tidb_base::errors::has_stack(err) && !err.rfc_code().is_empty() {
        tidb_base::terror::to_sql_error(err).code
    } else {
        0
    }
}

/// Executes the inner statement of runtime `TRACE [FORMAT = 'row' | 'json' | 'log']`, collects
/// all spans under the root `"trace"` span, and stores them on `trace_plan.runtime_trace` so
/// `executorBuilder::build_trace` / `TraceExec` can render them (D14.3, spec §4.3).
///
/// Session-state isolation strictly follows Go v8.5.8 (`trace.go:82-84, 276-280`, spec §4.3.3):
/// restores only `tidb-rs`-internal orchestration slots plus outer `stmt_ctx` and
/// `vars.in_restricted_sql`, while preserving Go-visible session state (`found_in_binding`,
/// `found_in_plan_cache`, `last_found_rows`, explicit transaction state).
// go: pkg/executor/trace.go TraceExec.executeChild L2 (drives async inner ExecuteStmt + drainRecordSet from Session::run_stmt under N2)
async fn execute_runtime_trace_child(
    se: &mut Session,
    s: &ExecStmt,
    trace_plan: &tidb_planner::core::common_plans::Trace,
    raw_span_bytes: &[u8],
    client_enc: tidb_parser::gocharset::encoding::Encoding,
) -> Result<(), Error> {
    let Some(inner_stmt) = trace_plan.stmt_node.lock().take() else {
        return Err(tidb_base::errors::new("Trace plan missing inner stmtNode"));
    };
    let (inner_sql, inner_raw_bytes, inner_enc) = match s.execute_plan.as_ref() {
        Some(exec_plan) if !exec_plan.stmt_text.is_empty() => {
            let utf8 = tidb_parser::gocharset::encoding::Encoding::UTF8;
            let sql = extract_runtime_trace_inner_sql(
                &exec_plan.stmt_text,
                exec_plan.stmt_text.as_bytes(),
                utf8,
                trace_plan.inner_start_offset,
            );
            (sql, None, utf8)
        }
        _ => {
            let sql = extract_runtime_trace_inner_sql(
                s.origin_text(),
                raw_span_bytes,
                client_enc,
                trace_plan.inner_start_offset,
            );
            (sql, Some(raw_span_bytes), client_enc)
        }
    };

    let recorder = tidb_execdetails::tracing::util::SpanRecorder::new();
    let root_span = recorder.start_root("trace");
    let guard = RuntimeTraceChildGuard::enter(se, root_span.clone());

    let mut blocked_err: Option<Error> = None;
    let exec_res = Box::pin(guard.se.execute_stmt_with_raw_span(
        inner_stmt,
        &inner_sql,
        inner_raw_bytes.unwrap_or(inner_sql.as_bytes()),
        inner_enc,
    ))
    .await;
    match exec_res {
        Ok(Some(rs)) => {
            if let Err(err) = drain_record_set(guard.se, rs, &root_span).await {
                blocked_err = Some(err);
            }
        }
        Ok(None) => {}
        Err(err) => {
            if tidb_base::blocked::blocked_by(&err).is_some() {
                blocked_err = Some(err);
            } else {
                let err_code = trace_log_err_code(&err);
                root_span.event(format!("execute with error({err_code}): {err}"));
            }
        }
    }

    if blocked_err.is_none() {
        let affected = guard.se.core.sctx.vars.stmt_ctx_arc().affected_rows();
        root_span.event(format!("execute done, modify row: {affected}"));
    }

    drop(guard);

    if let Some(err) = blocked_err {
        return Err(err);
    }
    *trace_plan.runtime_trace.lock() = Some(recorder.take_spans());
    Ok(())
}

/// Drains all rows from the inner `RecordSet` of runtime `TRACE`, recording Go's exact
/// completion/error events on `root_span`, and propagates any `blocked` error after closing `rs`.
// go: pkg/executor/trace.go drainRecordSet L2 (closes rs before propagating blocked errors)
async fn drain_record_set(
    se: &mut Session,
    mut rs: ExecStmtResult,
    root_span: &tidb_execdetails::tracing::util::SpanHandle,
) -> Result<(), Error> {
    let mut chk = match rs.new_chunk() {
        Ok(c) => c,
        Err(err) => {
            let _ = rs.close(se).await;
            if tidb_base::blocked::blocked_by(&err).is_some() {
                return Err(err);
            }
            let err_code = trace_log_err_code(&err);
            root_span.event(format!("execute with error({err_code}): {err}"));
            return Ok(());
        }
    };
    let mut row_count = 0usize;
    loop {
        let next_res = rs.next(se, &mut chk).await;
        match next_res {
            Err(err) => {
                if tidb_base::blocked::blocked_by(&err).is_some() {
                    let _ = rs.close(se).await;
                    return Err(err);
                }
                let err_code = trace_log_err_code(&err);
                root_span.event(format!("execute with error({err_code}): {err}"));
                if let Err(close_err) = rs.close(se).await {
                    tidb_base::log_error!(
                        "run trace close result with error",
                        "error" => &close_err,
                    );
                }
                return Ok(());
            }
            Ok(()) if chk.num_rows() == 0 => {
                let affected = se.core.sctx.vars.stmt_ctx().affected_rows();
                root_span.event(format!(
                    "execute done, ReturnRow: {row_count}, ModifyRow: {affected}"
                ));
                if let Err(close_err) = rs.close(se).await {
                    tidb_base::log_error!(
                        "run trace close result with error",
                        "error" => &close_err,
                    );
                }
                return Ok(());
            }
            Ok(()) => {
                row_count += chk.num_rows();
            }
        }
    }
}

/// Parses `jobs_ids_map` (`jobID -> "id1,id2,..."`) into a `HashMap<i64, HashSet<i64>>`
/// once per [`SessionManager::check_old_running_txn`] sweep (Go: `util.Str2Int64Map`).
// glue: parsed table-ID sets shared across CheckOldRunningTxn session iteration
pub fn parse_job_table_ids(
    job2ids: &HashMap<i64, String>,
) -> HashMap<i64, std::collections::HashSet<i64>> {
    job2ids
        .iter()
        .map(|(&job_id, raw)| {
            let ids = raw
                .split(',')
                .filter_map(|p| p.trim().parse::<i64>().ok())
                .collect();
            (job_id, ids)
        })
        .collect()
}

/// RemoveLockDDLJobs over a live [`SessionMdlState`](tidb_sessionctx::session_mgr::SessionMdlState)
/// snapshot shared with `ConnControl`, removing DDL jobs whose table IDs overlap a session's held
/// MDL lock at an older schema version and emitting Go's `old running transaction block DDL` logs.
// go: RemoveLockDDLJobs L2 (operates on SessionMdlState snapshot shared with ConnControl)
pub fn remove_lock_ddl_jobs_from_state(
    state: &tidb_sessionctx::session_mgr::SessionMdlState,
    connection_id: u64,
    job2ver: &mut HashMap<i64, i64>,
    job2ids: &HashMap<i64, std::collections::HashSet<i64>>,
    print_log: bool,
) {
    if state.in_restricted_sql || job2ver.is_empty() {
        return;
    }
    let Some(mdl) = &state.related_table_for_mdl else {
        return;
    };
    let mdl_snapshot: Vec<(i64, i64)> = mdl.0.lock().iter().map(|(&k, &v)| (k, v)).collect();
    if mdl_snapshot.is_empty() {
        return;
    }
    let elapsed_time = if state.start_ts != 0 {
        let start_time = tidb_kv::txn::get_time_from_ts(state.start_ts);
        SystemTime::now()
            .duration_since(start_time)
            .unwrap_or_default()
    } else if let Some(ct) = state.create_time {
        SystemTime::now().duration_since(ct).unwrap_or_default()
    } else {
        std::time::Duration::ZERO
    };
    for (tbl_id, value) in mdl_snapshot {
        job2ver.retain(|&job_id, &mut ver| {
            let blocked = job2ids
                .get(&job_id)
                .is_some_and(|ids| ids.contains(&tbl_id))
                && value < ver;
            if blocked {
                if elapsed_time > std::time::Duration::from_secs(60) && print_log {
                    tidb_base::log_info!(
                        "old running transaction block DDL",
                        "table ID" => tbl_id,
                        "jobID" => job_id,
                        "connection ID" => connection_id,
                        "elapsed time" => elapsed_time,
                    );
                } else {
                    tidb_base::log_debug!(
                        "old running transaction block DDL",
                        "table ID" => tbl_id,
                        "jobID" => job_id,
                        "connection ID" => connection_id,
                        "elapsed time" => elapsed_time,
                    );
                }
            }
            !blocked
        });
    }
}

/// Output of [`Session::parse_bytes`] returned to `tidb-server` without creating a reverse
/// dependency from `tidb-session` (rank 15) to `tidb-server`'s `QueryStmt` (rank 16).
// glue: return carrier of Session::parse_bytes (avoids tidb-session -> tidb-server layer violation)
pub struct ParsedWireBytes {
    pub output: tidb_parser::ParseOutput,
    pub opts: tidb_parser::ParseOptions,
    pub client_enc: tidb_parser::gocharset::encoding::Encoding,
}

/// `GetDBNames` returns the distinct database names referenced by the current statement when
/// `status.record-db-label` is enabled, or `[""]` otherwise
/// (Go `GetDBNames`, `pkg/session/session.go:4964`).
// go: GetDBNames L1
pub fn get_db_names(vars: &SessionVars) -> Vec<String> {
    if !tidb_base::config::get_global_config()
        .status
        .record_db_label
    {
        return vec![String::new()];
    }
    let mut names = std::collections::BTreeSet::new();
    for t in &vars.stmt_ctx().tables {
        names.insert(t.db.clone());
    }
    if names.is_empty() {
        names.insert(vars.current_db.clone());
    }
    names.into_iter().collect()
}

#[cfg(test)]
mod strip_stats_annotations_tests {
    use super::strip_stats_annotations;

    #[test]
    fn drops_the_stats_annotations() {
        for (info, want) in [
            ("keep order:false, stats:pseudo", "keep order:false"),
            ("keep order:false", "keep order:false"),
            (
                "table:t, range:[1,1], keep order:false, stats:pseudo",
                "table:t, range:[1,1], keep order:false",
            ),
            (
                "keep order:false, stats:partial[idx:allEvicted, a:unInitialized, b:allEvicted...(more: 1 allEvicted, 2 unInitialized)]",
                "keep order:false",
            ),
            (
                "keep order:true, desc, stats:partial[a:unInitialized]",
                "keep order:true, desc",
            ),
            (
                "stats:partial[a:unInitialized, b:allEvicted], keep order:false",
                "keep order:false",
            ),
            ("stats:pseudo", ""),
            // Not an annotation: kept.
            ("eq(test.t.stats:x, 1)", "eq(test.t.stats:x, 1)"),
        ] {
            assert_eq!(strip_stats_annotations(info), want, "{info}");
        }
    }
}
