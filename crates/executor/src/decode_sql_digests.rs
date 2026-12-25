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
use std::time::Duration;

use tidb_base::Error;
use tidb_base::mysql::ProcessPriv;
use tidb_chunk::Row;
use tidb_chunk::chunk::Chunk;
use tidb_expression::expression::{EvalState, ExprRef};
use tidb_expression::util::{collect_decode_sql_digest_args, extract_digests_from_json_array};
use tidb_memory::tracker::Tracker;
use tidb_sessionctx::exprctx::{EvalContext, EvalContextRef};
use tidb_sessionctx::expropt::{
    ArmedSqlDigestEvalContext, PrefetchedSqlDigests, PrivilegeCheckerPropReader, RestrictedSqlArg,
    RestrictedSqlOptions, SQLExecutorRef, SessionVarsPropReader, SilentWarnEvalContext,
};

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
