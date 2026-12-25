//! Non-blocking async prefetch helpers for `TIDB_DECODE_SQL_DIGESTS(...)` (`#1526`).
//!
//! Synchronous expression evaluation (`tidb_decode_sql_digests_eval`) reads only from a
//! per-operator [`PrefetchedSqlDigests`] cache exposed through [`ArmedSqlDigestEvalContext`] —
//! never calling `block_on` on a Tokio worker thread (`--runtime-topology no-steal` safe) and
//! never mutating shared statement-wide arming or error state across concurrent operators.
//!
//! - When `arg0` has no side effects and is deterministic, `prefetch_for_chunk` /
//!   `prefetch_for_scalar_expr` pre-evaluates `arg0` across all rows of the chunk (including rows
//!   that an enclosing `IF`/`CASE` will skip) under [`SilentWarnEvalContext`] (discarding all
//!   warnings and errors), fetches local `statements_summary[_history]` (branch 1 unfiltered,
//!   branch 2 filtered by the chunk union `WHERE digest IN (...)`, matching Go
//!   `pkg/expression/util.go:1819-1828`), and evaluates Go's exact per-row `RetrieveLocal`
//!   cluster-fallback condition (`#1630`) in `O(|row_digests|)` time (precomputing empty-text
//!   summary keys once per fetch; synchronous evaluation via `resolve_prefetched_digests` also
//!   filters by each row's own digests in `O(|row_digests|)` without copying `statements_summary`)
//!   before issuing a cluster query only when at least one row requires it.
//! - When `arg0` has side effects or is volatile (user variables, sequences, `RAND`, `SLEEP`, etc.),
//!   one full-snapshot async prefetch is performed instead so `arg0` is never evaluated twice; its
//!   cached bytes are accounted to the statement's memory tracker and released when the chunk's
//!   `ArmedSqlDigestEvalContext` drops.
//! - Empty inputs (zero rows or zero digest strings) send zero internal SQL queries.
//! - Callers without `PROCESS` privilege send zero internal SQL queries and let synchronous
//!   evaluation return MySQL `1227`.
//! - Prefetch obeys `min(max_execution_time, 20s)` timeout without listening to the kill signal
//!   during the internal query (matching Go `builtin_info.go:1309` `context.WithTimeout(
//!   context.Background(), timeout)`); existing executor `handle_sql_killer_signal()` checkpoints
//!   report the real kill reason (`1317` for `KILL QUERY`, `3024` for `max_execution_time`).

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::mysql::ProcessPriv;
use tidb_chunk::Row;
use tidb_chunk::chunk::Chunk;
use tidb_execdetails::execdetails::BasicRuntimeStats;
use tidb_expression::aggregation::AggFuncDesc;
use tidb_expression::expression::{EvalState, ExprRef};
use tidb_expression::util::{
    collect_decode_sql_digest_args, expr_has_decode_sql_digests, extract_digests_from_json_array,
};
use tidb_memory::sqlkiller::SqlKiller;
use tidb_memory::tracker::Tracker;
use tidb_planner::util::ByItems;
use tidb_sessionctx::exprctx::{EvalContext, EvalContextRef, ExprContextRef};
use tidb_sessionctx::expropt::{
    ArmedSqlDigestEvalContext, ArmedSqlDigestExprContext, PrefetchedSqlDigests,
    PrivilegeCheckerPropReader, RestrictedSqlArg, RestrictedSqlOptions, SQLExecutorRef,
    SessionVarsPropReader, SilentWarnEvalContext,
};
use tidb_sessionctx::variable::session::SessionVars;

use crate::exec::ExecCtx;
use crate::glue::SessionContext;
use crate::internal::exec::executor::{self as exec, BaseExecutorV2, Executor};

/// Go `SQLDigestTextRetriever.fetchAllLimit` (`pkg/expression/util.go`): above this threshold,
/// query the statements summary tables without an `IN (...)` filter.
const FETCH_ALL_LIMIT: usize = 512;

/// Go `builtinTiDBDecodeSQLDigestsSig.evalString` maximum timeout cap (20 seconds).
const MAX_DECODE_TIMEOUT_MS: u64 = 20_000;

/// Checks whether the caller holds `PROCESS` privilege before issuing any internal SQL query.
// glue: pre-prefetch PROCESS privilege check for TIDB_DECODE_SQL_DIGESTS (#1526)
pub fn has_process_priv(eval_ctx: &dyn EvalContext) -> bool {
    PrivilegeCheckerPropReader
        .get_privilege_checker(eval_ctx)
        .is_ok_and(|checker| checker.request_verification("", "", "", ProcessPriv))
}

/// Computes `min(max_execution_time, 20s)` (default `20s` when `max_execution_time == 0`),
/// matching Go `builtinTiDBDecodeSQLDigestsSig.evalString`.
// glue: timeout computation for TIDB_DECODE_SQL_DIGESTS (#1526)
pub fn decode_sql_digests_timeout(eval_ctx: &dyn EvalContext) -> Duration {
    let ms = SessionVarsPropReader
        .get_session_vars(eval_ctx)
        .map(|vars| vars.max_execution_time())
        .unwrap_or(0);
    let clamped = match ms {
        0 => MAX_DECODE_TIMEOUT_MS,
        v if v > MAX_DECODE_TIMEOUT_MS => MAX_DECODE_TIMEOUT_MS,
        v => v,
    };
    Duration::from_millis(clamped)
}

type SummarySplit = (HashMap<String, String>, HashMap<String, String>);

/// Runs one restricted SQL query fetching `(digest, digest_text, src)` where `src = 0` is the
/// unfiltered `statements_summary` (or `cluster_statements_summary`) branch and `src = 1` is the
/// `statements_summary_history` (or `cluster_statements_summary_history`) branch (filtered by
/// `WHERE digest IN (%?)` when `in_values` is `Some`), matching Go `pkg/expression/util.go:1819-1828`.
// glue: internal restricted SQL helper preserving Go UNION branch split (#1526, #1630)
async fn run_summary_query(
    exec: &SQLExecutorRef,
    query_global: bool,
    in_values: Option<&[String]>,
) -> Result<SummarySplit, Error> {
    let (sql, args): (&str, Vec<RestrictedSqlArg<'_>>) = match (query_global, in_values) {
        (false, Some(vals)) => (
            "select digest, digest_text, 0 from information_schema.statements_summary union all select digest, digest_text, 1 from information_schema.statements_summary_history where digest in (%?)",
            vec![RestrictedSqlArg::StrSlice(vals)],
        ),
        (false, None) => (
            "select digest, digest_text, 0 from information_schema.statements_summary union all select digest, digest_text, 1 from information_schema.statements_summary_history",
            Vec::new(),
        ),
        (true, Some(vals)) => (
            "select digest, digest_text, 0 from information_schema.cluster_statements_summary union all select digest, digest_text, 1 from information_schema.cluster_statements_summary_history where digest in (%?)",
            vec![RestrictedSqlArg::StrSlice(vals)],
        ),
        (true, None) => (
            "select digest, digest_text, 0 from information_schema.cluster_statements_summary union all select digest, digest_text, 1 from information_schema.cluster_statements_summary_history",
            Vec::new(),
        ),
    };
    let opts = RestrictedSqlOptions {
        internal_request_source: Some(tidb_kv::option::InternalTxnOthers),
        ignore_warning: true,
        inspection_table_cache: None,
    };
    let res = exec.exec_restricted_sql_async(sql, &args, opts).await?;
    let mut summary = HashMap::new();
    let mut history = HashMap::new();
    for row in res.rows {
        if row.len() >= 2 {
            // Match Go `row.GetString(0)` / `row.GetString(1)` (`pkg/expression/util.go:1835-1837`):
            // SQL `NULL` converts to `""` and still counts toward `len(queryResult)` (e.g. the
            // evicted-statements summary row with `DIGEST IS NULL`).
            let digest = if row[0].is_null() {
                String::new()
            } else {
                String::from_utf8_lossy(row[0].get_string()).into_owned()
            };
            let text = if row[1].is_null() {
                String::new()
            } else {
                String::from_utf8_lossy(row[1].get_string()).into_owned()
            };
            let is_history = row.len() >= 3 && !row[2].is_null() && row[2].get_int64() != 0;
            let dst = if is_history {
                &mut history
            } else {
                &mut summary
            };
            dst.entry(digest)
                .and_modify(|existing: &mut String| {
                    if existing.is_empty() && !text.is_empty() {
                        *existing = text.clone();
                    }
                })
                .or_insert(text);
        }
    }
    Ok((summary, history))
}

/// Evaluates Go v8.5.8's exact per-row `RetrieveLocal` + `RetrieveGlobal` cluster-fallback check
/// (`pkg/expression/util.go:1856-1929`, `#1630`) for a single call's deduplicated digest set in
/// `O(|row_digests|)` time (never copying or scanning `local_summary` per row).
///
/// `local_empty_summary_keys` holds keys in `local_summary` whose `digest_text` is empty (e.g.
/// the evicted `""` row), precomputed once per chunk. It is only scanned when
/// `local_summary.len() + history_only == row_digests.len() <= FETCH_ALL_LIMIT` (so
/// `local_empty_summary_keys.len() <= local_summary.len() <= row_digests.len()`).
///
/// Returns `(unknown_digests_for_cluster, need_unfiltered_cluster)`.
// glue: O(|row_digests|) Go-exact per-row RetrieveLocal cluster fallback predicate (#1526, #1630)
fn row_cluster_fallback(
    row_digests: &BTreeSet<String>,
    local_summary: &HashMap<String, String>,
    local_history: &HashMap<String, String>,
    local_empty_summary_keys: &[String],
) -> (Vec<String>, bool) {
    if row_digests.is_empty() {
        return (Vec::new(), false);
    }
    let m = row_digests.len();
    let over_limit = m > FETCH_ALL_LIMIT;

    if !over_limit {
        let history_only = row_digests
            .iter()
            .filter(|d| {
                !local_summary.contains_key(d.as_str()) && local_history.contains_key(d.as_str())
            })
            .count();
        // Go `pkg/expression/util.go:1873-1876`: when len(row_digests) <= 512 and len(qr) ==
        // len(row_digests), Go replaces SQLDigestsMap with `qr` and skips `updateDigestInfo`;
        // RetrieveGlobal (`util.go:1903-1908`) then collects keys in `qr` whose text is `""`
        // (including `""` for an evicted NULL-digest row).
        if local_summary.len() + history_only == m {
            let mut unknown = Vec::new();
            for k in local_empty_summary_keys {
                let filled_by_history = row_digests.contains(k.as_str())
                    && local_history.get(k.as_str()).is_some_and(|v| !v.is_empty());
                if !filled_by_history {
                    unknown.push(k.clone());
                }
            }
            for d in row_digests {
                if !local_summary.contains_key(d.as_str())
                    && local_history.get(d.as_str()).is_some_and(String::is_empty)
                {
                    unknown.push(d.clone());
                }
            }
            return (unknown, false);
        }
    }

    let unknown: Vec<String> = row_digests
        .iter()
        .filter(|d| {
            let s_non_empty = local_summary.get(d.as_str()).is_some_and(|v| !v.is_empty());
            let h_non_empty = local_history.get(d.as_str()).is_some_and(|v| !v.is_empty());
            !(s_non_empty || h_non_empty)
        })
        .cloned()
        .collect();
    let need_full = over_limit && !unknown.is_empty();
    (unknown, need_full)
}

/// Two-stage lookup matching Go v8.5.8 `RetrieveLocal` + `RetrieveGlobal` (`pkg/expression/util.go:
/// 1856-1929`, `#1630`):
/// 1. Fetch local `statements_summary` (unfiltered) + `statements_summary_history` (filtered by
///    chunk union unless `full_snapshot` or > 512 digests).
/// 2. Check each individual row/call's digest set using Go's exact `len(queryResult) ==
///    len(SQLDigestsMap)` rule; query `cluster_statements_summary[_history]` only if `full_snapshot`
///    or at least one row still has unknown digests.
// glue: Go-exact two-stage async SQL digest retriever (#1526, #1630)
async fn fetch_two_stage(
    exec: &SQLExecutorRef,
    row_digests: &[BTreeSet<String>],
    full_snapshot: bool,
) -> Result<
    (
        HashMap<String, String>,
        HashMap<String, String>,
        Option<SummarySplit>,
    ),
    Error,
> {
    let mut union_digests = BTreeSet::new();
    let mut any_row_over_limit = false;
    for set in row_digests {
        if set.len() > FETCH_ALL_LIMIT {
            any_row_over_limit = true;
        }
        for d in set {
            union_digests.insert(d.clone());
        }
    }
    let use_full_local =
        full_snapshot || any_row_over_limit || union_digests.len() > FETCH_ALL_LIMIT;
    let union_list: Vec<String> = if use_full_local {
        Vec::new()
    } else {
        union_digests.into_iter().collect()
    };
    let (local_summary, local_history) = run_summary_query(
        exec,
        false,
        if use_full_local {
            None
        } else {
            Some(union_list.as_slice())
        },
    )
    .await?;

    if full_snapshot {
        let cluster = run_summary_query(exec, true, None).await?;
        return Ok((local_summary, local_history, Some(cluster)));
    }

    let local_empty_summary_keys: Vec<String> = local_summary
        .iter()
        .filter(|(_, v)| v.is_empty())
        .map(|(k, _)| k.clone())
        .collect();
    let mut cluster_unknown = BTreeSet::new();
    let mut need_full_cluster = false;
    for set in row_digests {
        let (unknown, row_full) = row_cluster_fallback(
            set,
            &local_summary,
            &local_history,
            &local_empty_summary_keys,
        );
        need_full_cluster |= row_full;
        for d in unknown {
            cluster_unknown.insert(d);
        }
    }
    if cluster_unknown.is_empty() {
        return Ok((local_summary, local_history, None));
    }

    let use_full_cluster = need_full_cluster || cluster_unknown.len() > FETCH_ALL_LIMIT;
    let cluster_list: Vec<String> = if use_full_cluster {
        Vec::new()
    } else {
        cluster_unknown.into_iter().collect()
    };
    let cluster = run_summary_query(
        exec,
        true,
        if use_full_cluster {
            None
        } else {
            Some(cluster_list.as_slice())
        },
    )
    .await?;
    Ok((local_summary, local_history, Some(cluster)))
}

/// Asynchronously fetches SQL digests (per-row targeted or full snapshot) into `cache` under
/// `timeout` (matching Go `context.WithTimeout(context.Background(), timeout)` — does not listen
/// to kill signals during prefetch; existing executor kill checkpoints report 1317/3024).
///
/// - Records `context deadline exceeded` (timeout) or internal SQL errors into `cache` so
///   `tidb_decode_sql_digests_eval` surfaces Go's exact error or warning + `NULL`.
/// - Propagates memory-tracker OOM errors directly.
// glue: shared async SQL digest prefetch entry point for Session and executors (#1526)
pub async fn fetch_sql_digests_into_cache(
    cache: &Arc<PrefetchedSqlDigests>,
    exec: &SQLExecutorRef,
    row_digests: &[BTreeSet<String>],
    full_snapshot: bool,
    timeout: Duration,
) -> Result<(), Error> {
    if !full_snapshot && row_digests.iter().all(BTreeSet::is_empty) {
        return Ok(());
    }
    let deadline = tokio::time::Instant::now() + timeout;
    match tokio::time::timeout_at(deadline, fetch_two_stage(exec, row_digests, full_snapshot)).await
    {
        Err(_elapsed) => {
            cache.record_error(Error::plain("context deadline exceeded"));
            Ok(())
        }
        Ok(Err(err)) => {
            cache.record_error(err);
            Ok(())
        }
        Ok(Ok((local_summary, local_history, cluster))) => {
            cache.record_snapshot(local_summary, local_history, cluster)?;
            Ok(())
        }
    }
}

/// Prefetches digests for `exprs` over all rows of `input` (for `ProjectionExec` / `SelectionExec`)
/// into a fresh per-operator [`PrefetchedSqlDigests`] cache and returns a per-operator
/// [`ArmedSqlDigestEvalContext`] wrapping `eval_ctx`.
///
/// Never mutates shared statement-wide mode or error state.
// glue: chunk-level async prefetch helper returning per-operator EvalContext (#1526)
#[allow(clippy::too_many_arguments)]
pub(crate) async fn prefetch_for_chunk(
    eval_ctx: &EvalContextRef,
    eval_state: &EvalState,
    compile_cache: Option<&Arc<PrefetchedSqlDigests>>,
    exec: Option<&SQLExecutorRef>,
    stmt_mem_tracker: Option<&Arc<Tracker>>,
    exprs: &[ExprRef],
    input: &Chunk,
) -> Result<EvalContextRef, Error> {
    if input.num_rows() == 0 {
        return Ok(Arc::clone(eval_ctx));
    }
    let Some(exec) = exec else {
        return Ok(Arc::clone(eval_ctx));
    };
    let op_cache = Arc::new(PrefetchedSqlDigests::new());
    if let Some(tracker) = stmt_mem_tracker {
        op_cache.set_mem_tracker(Some(Arc::clone(tracker)));
    }
    if let Some(err) = compile_cache.and_then(|c| c.take_preserved_compile_error()) {
        op_cache.record_error(err);
        return Ok(Arc::new(ArmedSqlDigestEvalContext::new(
            Arc::clone(eval_ctx),
            op_cache,
        )));
    }
    if !has_process_priv(&**eval_ctx) {
        return Ok(Arc::new(ArmedSqlDigestEvalContext::new(
            Arc::clone(eval_ctx),
            op_cache,
        )));
    }
    let mut pure_arg0s = Vec::new();
    let mut needs_full = false;
    for expr in exprs {
        collect_decode_sql_digest_args(expr, &mut pure_arg0s, &mut needs_full);
    }
    let timeout = decode_sql_digests_timeout(&**eval_ctx);
    if needs_full {
        fetch_sql_digests_into_cache(&op_cache, exec, &[], true, timeout).await?;
    } else if !pure_arg0s.is_empty() {
        let silent_ctx = SilentWarnEvalContext::new(Arc::clone(eval_ctx));
        let mut row_digests = Vec::new();
        for arg0 in &pure_arg0s {
            for r in 0..input.num_rows() {
                if let Ok(Some(bytes)) = arg0.eval_string(&silent_ctx, eval_state, input.get_row(r))
                {
                    let mut set = BTreeSet::new();
                    extract_digests_from_json_array(bytes.as_ref(), &mut set);
                    if !set.is_empty() {
                        row_digests.push(set);
                    }
                }
            }
        }
        if !row_digests.is_empty() {
            fetch_sql_digests_into_cache(&op_cache, exec, &row_digests, false, timeout).await?;
        }
    }
    Ok(Arc::new(ArmedSqlDigestEvalContext::new(
        Arc::clone(eval_ctx),
        op_cache,
    )))
}

/// Prefetches digests for a single scalar expression (used by `SetExecutor` for
/// `SET @v = TIDB_DECODE_SQL_DIGESTS(...)`) into a fresh local cache and returns a per-evaluation
/// [`ArmedSqlDigestEvalContext`].
// glue: scalar async prefetch helper for SetExecutor (#1526)
pub(crate) async fn prefetch_for_scalar_expr(
    eval_ctx: &EvalContextRef,
    compile_cache: Option<&Arc<PrefetchedSqlDigests>>,
    exec: Option<&SQLExecutorRef>,
    stmt_mem_tracker: Option<&Arc<Tracker>>,
    expr: &ExprRef,
) -> Result<EvalContextRef, Error> {
    let Some(exec) = exec else {
        return Ok(Arc::clone(eval_ctx));
    };
    let op_cache = Arc::new(PrefetchedSqlDigests::new());
    if let Some(tracker) = stmt_mem_tracker {
        op_cache.set_mem_tracker(Some(Arc::clone(tracker)));
    }
    if let Some(err) = compile_cache.and_then(|c| c.take_preserved_compile_error()) {
        op_cache.record_error(err);
        return Ok(Arc::new(ArmedSqlDigestEvalContext::new(
            Arc::clone(eval_ctx),
            op_cache,
        )));
    }
    if !has_process_priv(&**eval_ctx) {
        return Ok(Arc::new(ArmedSqlDigestEvalContext::new(
            Arc::clone(eval_ctx),
            op_cache,
        )));
    }
    let mut pure_arg0s = Vec::new();
    let mut needs_full = false;
    collect_decode_sql_digest_args(expr, &mut pure_arg0s, &mut needs_full);
    let timeout = decode_sql_digests_timeout(&**eval_ctx);
    if needs_full {
        fetch_sql_digests_into_cache(&op_cache, exec, &[], true, timeout).await?;
    } else if !pure_arg0s.is_empty() {
        let silent_ctx = SilentWarnEvalContext::new(Arc::clone(eval_ctx));
        let eval_state = EvalState::default();
        let mut row_digests = Vec::new();
        for arg0 in &pure_arg0s {
            if let Ok(Some(bytes)) = arg0.eval_string(&silent_ctx, &eval_state, Row::default()) {
                let mut set = BTreeSet::new();
                extract_digests_from_json_array(bytes.as_ref(), &mut set);
                if !set.is_empty() {
                    row_digests.push(set);
                }
            }
        }
        if !row_digests.is_empty() {
            fetch_sql_digests_into_cache(&op_cache, exec, &row_digests, false, timeout).await?;
        }
    }
    Ok(Arc::new(ArmedSqlDigestEvalContext::new(
        Arc::clone(eval_ctx),
        op_cache,
    )))
}

/// Determines which child input side(s) must produce at least one row before
/// [`LazyFullSnapshotPrefetch`] issues its single full-snapshot internal SQL query (`#1526` PR-2).
///
/// This guarantees empty tables (and `other_conditions`-only joins where either side is empty)
/// send ZERO internal SQL queries.
// glue: lazy prefetch trigger condition for non-Projection/Selection/Set operators (#1526)
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TriggerCondition {
    /// Trigger once the specified child side (`0` or `1`) yields a non-empty chunk.
    Side(u8),
    /// Trigger once any wrapped child yields a non-empty chunk.
    Any,
    /// Trigger only after BOTH side `0` and side `1` have yielded at least one non-empty chunk
    /// (used for `other_conditions`-only joins so an empty build or probe side sends zero queries).
    Both,
}

impl TriggerCondition {
    fn is_met(self, seen_mask: u8) -> bool {
        match self {
            TriggerCondition::Side(bit) => (seen_mask & (1u8 << bit)) != 0,
            TriggerCondition::Any => seen_mask != 0,
            TriggerCondition::Both => (seen_mask & 0b11) == 0b11,
        }
    }
}

/// Per-operator lazy full-snapshot async prefetcher attached to one or more
/// [`SqlDigestPrefetchChildExec`] wrappers (or directly to `UnionScanExec`) for operators that
/// evaluate expressions outside `ProjectionExec` / `SelectionExec` / `SetExecutor` (`HashAgg`,
/// `StreamAgg`, `Sort`, `TopN`, joins, `Window`, `Expand`, `Shuffle`, `UnionScan`; `#1526` PR-2).
///
/// Each instance owns a private [`PrefetchedSqlDigests`] cache exposed exclusively through this
/// operator's [`ArmedSqlDigestEvalContext`] / [`ArmedSqlDigestExprContext`]: it never mutates
/// shared statement-wide arming or error state across concurrent operators.
///
/// The first call to [`Self::on_non_empty_chunk`] that satisfies [`TriggerCondition`] serializes
/// concurrent child/worker tasks under `fetch_lock` and fetches the full statements-summary
/// snapshot once (accounted to `stmt_mem_tracker`, released on drop) under Go's
/// `min(max_execution_time, 20s)` timeout.
// glue: per-operator lazy full-snapshot async prefetch coordinator (#1526)
pub struct LazyFullSnapshotPrefetch {
    eval_ctx: EvalContextRef,
    /// Private cache belonging exclusively to this operator.
    op_cache: Arc<PrefetchedSqlDigests>,
    /// Base session compile cache, consulted ONLY to consume a preserved compile-time timeout
    /// error once via `take_preserved_compile_error`.
    compile_cache: Option<Arc<PrefetchedSqlDigests>>,
    exec: SQLExecutorRef,
    seen_mask: AtomicU8,
    trigger: TriggerCondition,
    fetch_lock: tokio::sync::Mutex<bool>,
}

impl LazyFullSnapshotPrefetch {
    /// Constructs a per-operator lazy prefetcher from session context when a restricted SQL
    /// executor is available.
    // glue: constructor from SessionContext for ExecutorBuilder (#1526)
    pub(crate) fn from_session(
        sctx: &dyn SessionContext,
        trigger: TriggerCondition,
    ) -> Option<Arc<Self>> {
        let exec = sctx.get_restricted_sql_executor()?;
        let compile_cache = sctx.prefetched_sql_digests();
        let eval_ctx = sctx.get_expr_ctx().get_eval_ctx();
        let stmt_mem_tracker = sctx.get_session_vars().stmt_ctx().mem_tracker.clone();
        Self::from_parts(
            eval_ctx,
            compile_cache,
            Some(exec),
            stmt_mem_tracker,
            trigger,
        )
    }

    /// Constructs a per-operator lazy prefetcher from already-captured components (used by
    /// `AggBuildEnv` and `UnionScanExec` where `&dyn SessionContext` is not held under N2).
    // glue: constructor from captured components for N2 builders (#1526)
    pub(crate) fn from_parts(
        eval_ctx: EvalContextRef,
        compile_cache: Option<Arc<PrefetchedSqlDigests>>,
        exec: Option<SQLExecutorRef>,
        stmt_mem_tracker: Option<Arc<Tracker>>,
        trigger: TriggerCondition,
    ) -> Option<Arc<Self>> {
        let exec = exec?;
        let op_cache = Arc::new(PrefetchedSqlDigests::new());
        if let Some(tracker) = stmt_mem_tracker {
            op_cache.set_mem_tracker(Some(tracker));
        }
        Some(Arc::new(Self {
            eval_ctx,
            op_cache,
            compile_cache,
            exec,
            seen_mask: AtomicU8::new(0),
            trigger,
            fetch_lock: tokio::sync::Mutex::new(false),
        }))
    }

    /// Wraps `base` in a per-operator [`ArmedSqlDigestEvalContext`] bound strictly to this
    /// operator's private [`PrefetchedSqlDigests`] cache.
    // glue: per-operator EvalContext wrapper constructor (#1526)
    pub(crate) fn armed_eval_ctx(&self, base: EvalContextRef) -> EvalContextRef {
        Arc::new(ArmedSqlDigestEvalContext::new(
            base,
            Arc::clone(&self.op_cache),
        ))
    }

    /// Wraps `base` in a per-operator [`ArmedSqlDigestExprContext`] whose `get_eval_ctx()`
    /// returns an [`ArmedSqlDigestEvalContext`] bound strictly to this operator's private cache.
    // glue: per-operator ExprContext wrapper constructor (#1526)
    pub(crate) fn armed_expr_ctx(&self, base: ExprContextRef) -> ExprContextRef {
        Arc::new(ArmedSqlDigestExprContext::new(
            base,
            Arc::clone(&self.op_cache),
        ))
    }

    /// Records that `side_bit` produced at least one row; once `trigger` is satisfied, fetches the
    /// full statements-summary snapshot asynchronously into `self.op_cache` (unless caller lacks
    /// `PROCESS` privilege or a compile-time timeout error is being handed off).
    // glue: lazy full-snapshot trigger called from SqlDigestPrefetchChildExec / UnionScanExec (#1526)
    pub async fn on_non_empty_chunk(&self, side_bit: u8) -> Result<(), Error> {
        let prev = self.seen_mask.fetch_or(1u8 << side_bit, Ordering::AcqRel);
        let mask = prev | (1u8 << side_bit);
        if !self.trigger.is_met(mask) {
            return Ok(());
        }
        let mut done = self.fetch_lock.lock().await;
        if *done {
            return Ok(());
        }
        if let Some(err) = self
            .compile_cache
            .as_ref()
            .and_then(|c| c.take_preserved_compile_error())
        {
            self.op_cache.record_error(err);
            *done = true;
            return Ok(());
        }
        if has_process_priv(&*self.eval_ctx) {
            let timeout = decode_sql_digests_timeout(&*self.eval_ctx);
            fetch_sql_digests_into_cache(&self.op_cache, &self.exec, &[], true, timeout).await?;
        }
        *done = true;
        Ok(())
    }
}

/// Transparent pass-through executor wrapper that triggers [`LazyFullSnapshotPrefetch`] on the
/// first non-empty chunk from its child (`#1526` PR-2).
///
/// Uses `id = 0` and returns `runtime_stats() = None` so `EXPLAIN ANALYZE` output is completely
/// unchanged, while delegating `agg_is_child_return_empty`, `is_union_exec`, and `as_projection`
/// transparently to its child.
// glue: transparent child wrapper triggering lazy async SQL digest prefetch (#1526)
pub(crate) struct SqlDigestPrefetchChildExec {
    base: BaseExecutorV2,
    prefetch: Arc<LazyFullSnapshotPrefetch>,
    side_bit: u8,
}

#[async_trait]
impl Executor for SqlDigestPrefetchChildExec {
    fn go_type_name(&self) -> &'static str {
        self.base
            .meta
            .child_ref(0)
            .expect("SqlDigestPrefetchChildExec always wraps a child executor")
            .go_type_name()
    }

    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }

    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }

    fn runtime_stats(&self) -> Option<&Arc<BasicRuntimeStats>> {
        None
    }

    fn can_detach(&self) -> bool {
        false
    }

    fn detach(&self) -> Option<Box<dyn Executor>> {
        None
    }

    fn as_point_get(&mut self) -> Option<&mut dyn crate::glue::PointGetExecutor> {
        self.all_children_mut()
            .first_mut()
            .and_then(|c| c.as_point_get())
    }

    fn as_projection(&self) -> Option<&crate::projection::ProjectionExec> {
        self.base.meta.child_ref(0).and_then(|c| c.as_projection())
    }

    fn agg_is_child_return_empty(&self) -> Option<bool> {
        self.base
            .meta
            .child_ref(0)
            .and_then(|c| c.agg_is_child_return_empty())
    }

    fn is_union_exec(&self) -> bool {
        self.base
            .meta
            .child_ref(0)
            .is_some_and(|c| c.is_union_exec())
    }

    fn as_any(&self) -> Option<&dyn std::any::Any> {
        self.base.meta.child_ref(0).and_then(|c| c.as_any())
    }

    fn as_any_mut(&mut self) -> Option<&mut dyn std::any::Any> {
        self.all_children_mut()
            .first_mut()
            .and_then(|c| c.as_any_mut())
    }

    async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        self.base.open(ctx).await
    }

    async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        exec::next(ctx, self.base.meta.children(0).as_mut(), req).await?;
        if req.num_rows() > 0 {
            self.prefetch.on_non_empty_chunk(self.side_bit).await?;
            self.base.killer.handle_sql_killer_signal()?;
        }
        Ok(())
    }

    async fn close(&mut self) -> Result<(), Error> {
        self.base.close().await
    }
}

/// Reports whether any expression in `exprs` calls `TIDB_DECODE_SQL_DIGESTS`.
// glue: expression-slice scan for TIDB_DECODE_SQL_DIGESTS (#1526)
pub(crate) fn exprs_have_decode_sql_digests(exprs: &[ExprRef]) -> bool {
    exprs.iter().any(|e| expr_has_decode_sql_digests(e))
}

/// Reports whether any `ByItems` expression calls `TIDB_DECODE_SQL_DIGESTS`.
// glue: ByItems scan for TIDB_DECODE_SQL_DIGESTS (#1526)
pub(crate) fn by_items_have_decode_sql_digests(by_items: &[ByItems]) -> bool {
    by_items
        .iter()
        .any(|item| expr_has_decode_sql_digests(&item.expr))
}

/// Reports whether any `GROUP BY` item or aggregate argument/`ORDER BY` calls
/// `TIDB_DECODE_SQL_DIGESTS`.
// glue: aggregation expression scan for TIDB_DECODE_SQL_DIGESTS (#1526)
pub(crate) fn agg_has_decode_sql_digests(
    group_by_items: &[ExprRef],
    agg_funcs: &[AggFuncDesc],
) -> bool {
    exprs_have_decode_sql_digests(group_by_items)
        || agg_funcs.iter().any(|desc| {
            exprs_have_decode_sql_digests(&desc.base.args)
                || by_items_have_decode_sql_digests(&desc.order_by_items)
        })
}

/// Wraps `child` in a [`SqlDigestPrefetchChildExec`] using `vars`/`killer`.
// glue: wrap child executor with lazy SQL digest prefetch (#1526)
pub(crate) fn wrap_child_with_prefetch(
    child: Box<dyn Executor>,
    prefetch: Arc<LazyFullSnapshotPrefetch>,
    side_bit: u8,
    vars: &SessionVars,
    killer: &Arc<SqlKiller>,
) -> Box<dyn Executor> {
    let schema = child.schema();
    let ret_types = Arc::from(child.ret_field_types().to_vec());
    let base = exec::new_base_executor_v2_with_ret_types(
        vars,
        killer,
        Some(schema),
        Some(ret_types),
        0,
        vec![child],
    );
    Box::new(SqlDigestPrefetchChildExec {
        base,
        prefetch,
        side_bit,
    })
}

/// Wraps `child` in a [`SqlDigestPrefetchChildExec`] built from a prototype `BaseExecutorV2`
/// (used by N2 builders such as `AggBuildEnv` and `DataReaderBuilder`).
// glue: wrap child executor with lazy SQL digest prefetch from prototype base (#1526)
pub(crate) fn wrap_child_with_prefetch_from_proto(
    child: Box<dyn Executor>,
    prefetch: Arc<LazyFullSnapshotPrefetch>,
    side_bit: u8,
    proto: &BaseExecutorV2,
) -> Box<dyn Executor> {
    let schema = child.schema();
    let base = proto.build_new_base_executor_v2(None, Some(schema), 0, vec![child]);
    Box::new(SqlDigestPrefetchChildExec {
        base,
        prefetch,
        side_bit,
    })
}

/// Wraps a single child executor when `needs_prefetch` is true and a restricted SQL executor is
/// available, returning `(child, Some(prefetch))` so the caller can arm its own `EvalContext` /
/// `ExprContext`.
// glue: single-child lazy prefetch wrapper helper for ExecutorBuilder (#1526)
pub(crate) fn maybe_wrap_single_child(
    sctx: &dyn SessionContext,
    child: Box<dyn Executor>,
    needs_prefetch: bool,
) -> (Box<dyn Executor>, Option<Arc<LazyFullSnapshotPrefetch>>) {
    if !needs_prefetch {
        return (child, None);
    }
    let Some(prefetch) = LazyFullSnapshotPrefetch::from_session(sctx, TriggerCondition::Side(0))
    else {
        return (child, None);
    };
    let killer = sctx.sql_killer();
    let wrapped = wrap_child_with_prefetch(
        child,
        Arc::clone(&prefetch),
        0,
        sctx.get_session_vars(),
        &killer,
    );
    (wrapped, Some(prefetch))
}

/// Return tuple of [`maybe_wrap_join_children`]: `(left_exec, right_exec, optional_prefetch)`.
pub(crate) type WrappedJoinChildren = (
    Box<dyn Executor>,
    Box<dyn Executor>,
    Option<Arc<LazyFullSnapshotPrefetch>>,
);

/// Wraps two-child join inputs (`left_exec` = side 0, `right_exec` = side 1) with a shared
/// per-operator [`LazyFullSnapshotPrefetch`] using the narrowest [`TriggerCondition`] that
/// preserves the empty-input zero-query invariant (`#1526` PR-2), returning `Some(prefetch)` so the
/// join builder arms its own `EvalContext`.
// glue: two-child join lazy prefetch wrapper helper for ExecutorBuilder (#1526)
pub(crate) fn maybe_wrap_join_children(
    sctx: &dyn SessionContext,
    left_exec: Box<dyn Executor>,
    right_exec: Box<dyn Executor>,
    left_has: bool,
    right_has: bool,
    other_has: bool,
) -> WrappedJoinChildren {
    let trigger = match (left_has, right_has, other_has) {
        (false, false, false) => return (left_exec, right_exec, None),
        (true, true, _) => TriggerCondition::Any,
        (true, false, _) => TriggerCondition::Side(0),
        (false, true, _) => TriggerCondition::Side(1),
        (false, false, true) => TriggerCondition::Both,
    };
    let Some(prefetch) = LazyFullSnapshotPrefetch::from_session(sctx, trigger) else {
        return (left_exec, right_exec, None);
    };
    let killer = sctx.sql_killer();
    let vars = sctx.get_session_vars();
    match trigger {
        TriggerCondition::Side(0) => (
            wrap_child_with_prefetch(left_exec, Arc::clone(&prefetch), 0, vars, &killer),
            right_exec,
            Some(prefetch),
        ),
        TriggerCondition::Side(1) => (
            left_exec,
            wrap_child_with_prefetch(right_exec, Arc::clone(&prefetch), 1, vars, &killer),
            Some(prefetch),
        ),
        TriggerCondition::Any | TriggerCondition::Both => (
            wrap_child_with_prefetch(left_exec, Arc::clone(&prefetch), 0, vars, &killer),
            wrap_child_with_prefetch(right_exec, Arc::clone(&prefetch), 1, vars, &killer),
            Some(prefetch),
        ),
        TriggerCondition::Side(_) => unreachable!(),
    }
}
