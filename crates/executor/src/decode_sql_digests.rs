//! Non-blocking async prefetch helpers for `TIDB_DECODE_SQL_DIGESTS(...)` (`#1526`).
//!
//! Synchronous expression evaluation (`tidb_decode_sql_digests_eval`) reads only from the
//! statement-scoped [`PrefetchedSqlDigests`] cache via `PrefetchedOnlySqlExecutor` — never
//! calling `block_on` on a Tokio worker thread (`--runtime-topology no-steal` safe).
//!
//! - When `arg0` has no side effects and is deterministic, `prefetch_for_chunk` /
//!   `prefetch_for_scalar_expr` pre-evaluates `arg0` across all rows of the chunk (including rows
//!   that an enclosing `IF`/`CASE` will skip) under [`SilentWarnEvalContext`] (discarding all
//!   warnings and errors), then fetches the deduplicated uncached digests in one two-stage async
//!   batch (local `statements_summary[_history]`, then cluster `cluster_statements_summary[_history]`
//!   for remaining misses).
//! - When `arg0` has side effects or is volatile (user variables, sequences, `RAND`, `SLEEP`, etc.),
//!   one full-snapshot async prefetch is performed instead so `arg0` is never evaluated twice; its
//!   cached bytes are accounted to the statement's memory tracker.
//! - Empty inputs (zero rows or zero digest strings) send zero internal SQL queries.
//! - Callers without `PROCESS` privilege send zero internal SQL queries and let synchronous
//!   evaluation return MySQL `1227`.
//! - `KILL QUERY` / client disconnect interrupts prefetch immediately with `ErrQueryInterrupted`
//!   (`1317`); only the `min(max_execution_time, 20s)` deadline timeout maps to Go's
//!   `Retrieving cancelled internally with error: context deadline exceeded`.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

use tidb_base::Error;
use tidb_base::dbterror::exeerrors::ErrQueryInterrupted;
use tidb_base::mysql::ProcessPriv;
use tidb_chunk::Row;
use tidb_chunk::chunk::Chunk;
use tidb_expression::expression::{EvalState, ExprRef};
use tidb_expression::util::{collect_decode_sql_digest_args, extract_digests_from_json_array};
use tidb_memory::tracker::Tracker;
use tidb_runtime::cancel::KillCancel;
use tidb_sessionctx::exprctx::{EvalContext, EvalContextRef};
use tidb_sessionctx::expropt::{
    PrefetchedSqlDigests, PrivilegeCheckerPropReader, RestrictedSqlArg, RestrictedSqlOptions,
    SQLExecutorRef, SessionVarsPropReader, SilentWarnEvalContext, SqlDigestModeGuard,
    SqlDigestPrefetchMode,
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

/// Runs one restricted SQL query returning `(digest, digest_text)` pairs, merging entries whose
/// digest is not already present (with a non-empty text) in `out`.
// glue: internal restricted SQL helper for TIDB_DECODE_SQL_DIGESTS (#1526)
async fn run_summary_query(
    exec: &SQLExecutorRef,
    query_global: bool,
    in_values: Option<&[String]>,
    out: &mut HashMap<String, String>,
) -> Result<(), Error> {
    let (sql, args): (&str, Vec<RestrictedSqlArg<'_>>) = match (query_global, in_values) {
        (false, Some(vals)) => (
            "select digest, digest_text from information_schema.statements_summary where digest in (%?) union distinct select digest, digest_text from information_schema.statements_summary_history where digest in (%?)",
            vec![
                RestrictedSqlArg::StrSlice(vals),
                RestrictedSqlArg::StrSlice(vals),
            ],
        ),
        (false, None) => (
            "select digest, digest_text from information_schema.statements_summary union distinct select digest, digest_text from information_schema.statements_summary_history",
            Vec::new(),
        ),
        (true, Some(vals)) => (
            "select digest, digest_text from information_schema.cluster_statements_summary where digest in (%?) union distinct select digest, digest_text from information_schema.cluster_statements_summary_history where digest in (%?)",
            vec![
                RestrictedSqlArg::StrSlice(vals),
                RestrictedSqlArg::StrSlice(vals),
            ],
        ),
        (true, None) => (
            "select digest, digest_text from information_schema.cluster_statements_summary union distinct select digest, digest_text from information_schema.cluster_statements_summary_history",
            Vec::new(),
        ),
    };
    let opts = RestrictedSqlOptions {
        internal_request_source: Some(tidb_kv::option::InternalTxnOthers),
        ignore_warning: true,
        inspection_table_cache: None,
    };
    let res = exec.exec_restricted_sql_async(sql, &args, opts).await?;
    for row in res.rows {
        if row.len() >= 2 && !row[0].is_null() && !row[1].is_null() {
            let digest = String::from_utf8_lossy(row[0].get_string()).into_owned();
            let text = String::from_utf8_lossy(row[1].get_string()).into_owned();
            out.entry(digest)
                .and_modify(|existing| {
                    if existing.is_empty() && !text.is_empty() {
                        *existing = text.clone();
                    }
                })
                .or_insert(text);
        }
    }
    Ok(())
}

/// Two-stage lookup: local `statements_summary[_history]` first, then cluster
/// `cluster_statements_summary[_history]` only for digests still missing (or full table when
/// `use_full` is true). Unlike Go v8.5.8, both `UNION DISTINCT` branches carry `WHERE digest IN`
/// and cluster fallback checks exact key membership rather than `len(result) == len(requested)`.
// glue: two-stage async SQL digest retriever (#1526)
async fn fetch_two_stage(
    exec: &SQLExecutorRef,
    missing: &[String],
    use_full: bool,
) -> Result<HashMap<String, String>, Error> {
    let mut found = HashMap::new();
    if use_full {
        run_summary_query(exec, false, None, &mut found).await?;
        run_summary_query(exec, true, None, &mut found).await?;
        return Ok(found);
    }
    run_summary_query(exec, false, Some(missing), &mut found).await?;
    let unknown: Vec<String> = missing
        .iter()
        .filter(|d| !found.get(*d).is_some_and(|text| !text.is_empty()))
        .cloned()
        .collect();
    if !unknown.is_empty() {
        run_summary_query(exec, true, Some(&unknown), &mut found).await?;
    }
    Ok(found)
}

/// Asynchronously fetches SQL digests (targeted or full snapshot) into `cache` under `timeout`
/// and `cancel`.
///
/// - Returns `Err(ErrQueryInterrupted)` directly if `cancel` fires (not wrapped in Go's
///   `Retrieving cancelled internally`).
/// - Records `context deadline exceeded` (timeout) or non-KILL internal SQL errors into `cache`
///   so `tidb_decode_sql_digests_eval` surfaces Go's exact error or warning + `NULL`.
/// - Propagates memory-tracker OOM errors directly.
// glue: shared async SQL digest prefetch entry point for Session and executors (#1526)
pub async fn fetch_sql_digests_into_cache(
    cache: &Arc<PrefetchedSqlDigests>,
    exec: &SQLExecutorRef,
    digests: &[String],
    full_snapshot: bool,
    timeout: Duration,
    cancel: &KillCancel,
) -> Result<(), Error> {
    if cancel.is_killed() {
        return Err(ErrQueryInterrupted.clone());
    }
    if full_snapshot && cache.is_full_snapshot_loaded() {
        return Ok(());
    }
    let missing: Vec<String> = if full_snapshot {
        Vec::new()
    } else {
        let mut uniq = BTreeSet::new();
        for d in digests {
            if !cache.is_resolved(d) {
                uniq.insert(d.clone());
            }
        }
        if uniq.is_empty() {
            return Ok(());
        }
        uniq.into_iter().collect()
    };
    let use_full = full_snapshot || missing.len() > FETCH_ALL_LIMIT;
    let deadline = tokio::time::Instant::now() + timeout;
    let fetch_res = tokio::select! {
        biased;
        _ = cancel.cancelled() => {
            return Err(ErrQueryInterrupted.clone());
        }
        r = tokio::time::timeout_at(deadline, fetch_two_stage(exec, &missing, use_full)) => r,
    };
    match fetch_res {
        Err(_elapsed) => {
            cache.record_error(Error::plain("context deadline exceeded"));
            Ok(())
        }
        Ok(Err(err)) => {
            if ErrQueryInterrupted.equal(&err) || cancel.is_killed() {
                return Err(ErrQueryInterrupted.clone());
            }
            cache.record_error(err);
            Ok(())
        }
        Ok(Ok(found)) => {
            if use_full {
                cache.record_full_snapshot(found)?;
            } else {
                cache.record_results(&missing, found)?;
            }
            Ok(())
        }
    }
}

/// Prefetches digests for `exprs` over all rows of `input` (for `ProjectionExec` / `SelectionExec`)
/// and returns an RAII [`SqlDigestModeGuard`] that arms `cache` strictly for the synchronous
/// evaluation of this chunk.
// glue: chunk-level async prefetch helper for ProjectionExec and SelectionExec (#1526)
#[allow(clippy::too_many_arguments)]
pub(crate) async fn prefetch_for_chunk(
    eval_ctx: &EvalContextRef,
    eval_state: &EvalState,
    cache: Option<&Arc<PrefetchedSqlDigests>>,
    exec: Option<&SQLExecutorRef>,
    stmt_mem_tracker: Option<&Arc<Tracker>>,
    exprs: &[ExprRef],
    input: &Chunk,
    cancel: &KillCancel,
) -> Result<Option<SqlDigestModeGuard>, Error> {
    if input.num_rows() == 0 {
        return Ok(None);
    }
    let (Some(cache), Some(exec)) = (cache, exec) else {
        return Ok(None);
    };
    if stmt_mem_tracker.is_some() {
        cache.set_mem_tracker(stmt_mem_tracker.map(Arc::clone));
    }
    if cache.take_preserve_compile_error() {
        return Ok(Some(cache.enter_mode(SqlDigestPrefetchMode::Armed)));
    }
    cache.clear_error();
    if !has_process_priv(&**eval_ctx) {
        return Ok(Some(cache.enter_mode(SqlDigestPrefetchMode::Armed)));
    }
    let mut pure_arg0s = Vec::new();
    let mut needs_full = false;
    for expr in exprs {
        collect_decode_sql_digest_args(expr, &mut pure_arg0s, &mut needs_full);
    }
    let timeout = decode_sql_digests_timeout(&**eval_ctx);
    if needs_full {
        fetch_sql_digests_into_cache(cache, exec, &[], true, timeout, cancel).await?;
    } else if !pure_arg0s.is_empty() {
        let silent_ctx = SilentWarnEvalContext::new(Arc::clone(eval_ctx));
        let mut digests = BTreeSet::new();
        for arg0 in &pure_arg0s {
            for r in 0..input.num_rows() {
                if let Ok(Some(bytes)) = arg0.eval_string(&silent_ctx, eval_state, input.get_row(r))
                {
                    extract_digests_from_json_array(bytes.as_ref(), &mut digests);
                }
            }
        }
        if !digests.is_empty() {
            let list: Vec<String> = digests.into_iter().collect();
            fetch_sql_digests_into_cache(cache, exec, &list, false, timeout, cancel).await?;
        }
    }
    Ok(Some(cache.enter_mode(SqlDigestPrefetchMode::Armed)))
}

/// Prefetches digests for a single scalar expression (used by `SetExecutor` for
/// `SET @v = TIDB_DECODE_SQL_DIGESTS(...)`) and returns an RAII [`SqlDigestModeGuard`] arming
/// `cache` strictly for that evaluation.
// glue: scalar async prefetch helper for SetExecutor (#1526)
pub(crate) async fn prefetch_for_scalar_expr(
    eval_ctx: &EvalContextRef,
    cache: Option<&Arc<PrefetchedSqlDigests>>,
    exec: Option<&SQLExecutorRef>,
    stmt_mem_tracker: Option<&Arc<Tracker>>,
    expr: &ExprRef,
    cancel: &KillCancel,
) -> Result<Option<SqlDigestModeGuard>, Error> {
    let (Some(cache), Some(exec)) = (cache, exec) else {
        return Ok(None);
    };
    if stmt_mem_tracker.is_some() {
        cache.set_mem_tracker(stmt_mem_tracker.map(Arc::clone));
    }
    if cache.take_preserve_compile_error() {
        return Ok(Some(cache.enter_mode(SqlDigestPrefetchMode::Armed)));
    }
    cache.clear_error();
    if !has_process_priv(&**eval_ctx) {
        return Ok(Some(cache.enter_mode(SqlDigestPrefetchMode::Armed)));
    }
    let mut pure_arg0s = Vec::new();
    let mut needs_full = false;
    collect_decode_sql_digest_args(expr, &mut pure_arg0s, &mut needs_full);
    let timeout = decode_sql_digests_timeout(&**eval_ctx);
    if needs_full {
        fetch_sql_digests_into_cache(cache, exec, &[], true, timeout, cancel).await?;
    } else if !pure_arg0s.is_empty() {
        let silent_ctx = SilentWarnEvalContext::new(Arc::clone(eval_ctx));
        let eval_state = EvalState::default();
        let mut digests = BTreeSet::new();
        for arg0 in &pure_arg0s {
            if let Ok(Some(bytes)) = arg0.eval_string(&silent_ctx, &eval_state, Row::default()) {
                extract_digests_from_json_array(bytes.as_ref(), &mut digests);
            }
        }
        if !digests.is_empty() {
            let list: Vec<String> = digests.into_iter().collect();
            fetch_sql_digests_into_cache(cache, exec, &list, false, timeout, cancel).await?;
        }
    }
    Ok(Some(cache.enter_mode(SqlDigestPrefetchMode::Armed)))
}
