//! go-file: pkg/executor/adapter_slow_log.go
//!
//! The items of a statement's slow log record (`SetSlowLogItems`), the part of the slow log
//! writer (D14.2, the statements summary and slow log block) that runs in the executor.
//!
//! The slow log rules (`tidb_slow_log_rules`: `PrepareSlowLogItemsForRules`, `Match`,
//! `ShouldWriteSlowLog`, the effective rule fields) and the rate limiter
//! (`tidb_slow_log_max_per_sec`) are a later part of the slow log work. A statement that
//! would be judged by them stops before it executes ([`check_slow_log_boundary`]), so the
//! router can fall back while nothing has run; with no rule in effect Go's effective fields
//! are empty, and `CompleteSlowLogItemsForRules` runs every setter.
//!
//! The fields the new stack does not collect are not written and are listed in the
//! record's `Blocked_fields` line (D14.2 spec §5.4); each is marked where Go reads the value.

use std::collections::HashSet;
use std::sync::atomic::Ordering;

use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_base::structured_log::LogLevel;
use tidb_execdetails::clientgo::RUDetails;
use tidb_parser::ast;
use tidb_sessionctx::variable::hook_state::{GenerateBinaryPlan, GlobalSlowLogRateLimit};
use tidb_sessionctx::variable::session::SessionVars;
use tidb_sessionctx::variable::session_methods::RewritePhaseInfo;
use tidb_sessionctx::variable::slow_log::{
    SLOW_LOG_RULE_FIELD_SETTERS, SlowLogBinaryPlan, SlowLogBinaryPlanPrefix, SlowLogCtx,
    SlowLogKeyspaceID, SlowLogParseTimeStr, SlowLogPlanSuffix, SlowLogPrevStmt, SlowLogQuerySQLStr,
    SlowLogRRU, SlowLogTikvCPUUsageDuration, SlowLogUseDBLine, SlowLogWaitRUDuration,
    SlowQueryLogItems, collect_warnings_for_slow_log,
};
use tidb_sessionctx::variable::slow_log_rules::{GlobalSlowLogRules, UnsetConnID};

use crate::adapter::{
    ExecStmt, format_sql, get_binary_plan, get_plan_digest, get_plan_tree, get_result_rows_count,
};
use crate::glue::SessionContext;

/// The `Setter` of the `Plan_digest` accessor, which Go's `init` adds to
/// `SlowLogRuleFieldAccessors`: the plan digest needs the session for its planning context
/// (M-CTX), so it is not in the table of `tidb-sessionctx`.
// go: init L2 (the Setter of the Plan_digest accessor; its Match is the rule part of the slow log)
fn set_plan_digest_item(sctx: &mut dyn SessionContext, items: &mut SlowQueryLogItems) {
    let (_, plan_digest) = get_plan_digest(sctx);
    items.plan_digest = plan_digest.string().to_owned();
}

/// The `GoCtx` values the setters read (M-GOCTX): the server's `StmtExecDetails`. client-go's
/// `util.ExecDetails` is never in it (the KV / PD / backoff totals are not collected, see the
/// KV exec detail setter of `tidb-sessionctx`).
// glue: a.GoCtx of the slow log (M-GOCTX)
fn slow_log_ctx(sctx: &dyn SessionContext) -> SlowLogCtx {
    SlowLogCtx {
        stmt_exec_details: sctx.stmt_exec_details(),
        kv_exec_details: None,
    }
}

/// Whether `updateAllRuleFields` would find effective rule fields for the session: the
/// session's rules, the rules of its connection or the cluster rules name a field.
// glue: the EffectiveFields of updateAllRuleFields, read only to decide the rules boundary
pub(crate) fn slow_log_rules_in_effect(se_vars: &SessionVars) -> bool {
    if se_vars
        .state
        .slow_log_rules
        .slow_log_rules
        .as_ref()
        .is_some_and(|r| !r.fields.is_empty())
    {
        return true;
    }
    let global_rules = GlobalSlowLogRules.read();
    [se_vars.connection_id as i64, UnsetConnID]
        .iter()
        .any(|id| {
            global_rules
                .rules_map
                .get(id)
                .is_some_and(|r| !r.fields.is_empty())
        })
}

/// `log.GetLevel() <= zapcore.DebugLevel || trace.IsEnabled()`: the slow log is written for
/// every statement at the debug level. Go's `runtime/trace` has no Rust counterpart (never
/// enabled).
// glue: the force condition of LogSlowQuery
pub(crate) fn slow_log_forced() -> bool {
    tidb_log::get_level() as u8 <= LogLevel::Debug as u8
}

/// Stops a statement before it executes when its slow log would be decided by the slow log
/// rules or limited by the rate limiter, which are not ported: in fallback mode the
/// prototype runs it, nothing of it having run here. The conditions are `LogSlowQuery`'s
/// with what is known before execution (the `WRITE_SLOW_LOG` hint, `tidb_enable_slow_log`,
/// the debug level).
// glue: the boundary of the slow log rules and rate limiter, checked where the router can fall back
pub(crate) fn check_slow_log_boundary(sctx: &dyn SessionContext) -> Result<(), Error> {
    let se_vars = sctx.get_session_vars();
    let write_slow_log = se_vars.stmt_ctx().stmt_hints.write_slow_log;
    let cfg = tidb_base::config::get_global_config();
    let enabled = cfg.instance.enable_slow_log.load() || slow_log_forced();
    if !write_slow_log && enabled && slow_log_rules_in_effect(se_vars) {
        return Err(blocked("D14.2", "slow log rules (tidb_slow_log_rules)"));
    }
    if (write_slow_log || enabled) && !GlobalSlowLogRateLimit.load().is_infinite() {
        return Err(blocked(
            "D14.2",
            "the slow log rate limit (tidb_slow_log_max_per_sec)",
        ));
    }
    Ok(())
}

/// CompleteSlowLogItemsForRules fills in the remaining fields of SlowQueryLogItems that were
/// not required by the session's effective rule set.
///
/// No rule is in effect when the slow log is written (see [`check_slow_log_boundary`]), so
/// every setter runs.
// go: CompleteSlowLogItemsForRules L2 (no effective rule fields: rules are a boundary; the Plan_digest setter is the executor's, M-CTX)
pub fn complete_slow_log_items_for_rules(
    sctx: &mut dyn SessionContext,
    ctx: &SlowLogCtx,
    items: &mut SlowQueryLogItems,
) {
    for (_, setter) in SLOW_LOG_RULE_FIELD_SETTERS {
        setter(ctx, sctx.get_session_vars(), items);
    }
    set_plan_digest_item(sctx, items);
}

/// SetSlowLogItems fills the remaining fields of SlowQueryLogItems after SQL execution.
// go: SetSlowLogItems L2 (the statement and the session are passed in; uncollected fields are listed in Blocked_fields, D14.2 spec §5.4)
pub fn set_slow_log_items(
    a: &ExecStmt,
    sctx: &mut dyn SessionContext,
    mut txn_ts: u64,
    has_more_results: bool,
    items: &mut SlowQueryLogItems,
) {
    let ctx = slow_log_ctx(sctx);
    complete_slow_log_items_for_rules(sctx, &ctx, items);

    let sess_vars = sctx.get_session_vars();
    let stmt_ctx = sess_vars.stmt_ctx();
    let mut index_names = String::new();
    let stmt_index_names = stmt_ctx.index_names();
    if !stmt_index_names.is_empty() {
        // remove duplicate index.
        let mut idx_map = HashSet::new();
        let mut buf = String::with_capacity(4);
        buf.push('[');
        for idx in &stmt_index_names {
            if !idx_map.insert(idx.as_str()) {
                continue;
            }
            if buf.len() > 1 {
                buf.push(',');
            }
            buf.push_str(idx);
        }
        buf.push(']');
        index_names = buf;
    }

    // a.GoCtx.Value(util.RUDetailsCtxKey): no request unit is counted (resource control),
    // so Go's `util.NewRUDetails()` stands. Go writes Request_unit_read for a statement that
    // read from the storage, and Time_queued_by_rc when its requests waited for the resource
    // group; a read-only statement writes no request unit (Request_unit_write).
    let ru_details = RUDetails::new();
    let read_storage =
        stmt_ctx.is_tikv.load(Ordering::SeqCst) || stmt_ctx.is_tiflash.load(Ordering::SeqCst);
    if read_storage {
        // glue: blocked-by:N10 (the request units and the resource group wait of util.RUDetailsCtxKey: resource control does not count them on the new stack)
        items.blocked_fields.insert(SlowLogRRU);
        items.blocked_fields.insert(SlowLogWaitRUDuration);
    }
    // SQLCPUUsages: the coprocessor reads merge TiKV's process time (select_result), the point
    // get executors do not (client-rust gives their snapshot no time detail), so a TiKV read
    // without CPU time may be a read whose time Go would have written.
    if stmt_ctx.is_tikv.load(Ordering::SeqCst)
        && sess_vars
            .sql_cpu_usages
            .get_cpu_usages()
            .tikv_cpu_time
            .is_zero()
    {
        // glue: blocked-by:D14.2 (D07.2 storage client gap: the TiKV time detail of a point get / batch point get snapshot is not given by client-rust)
        items.blocked_fields.insert(SlowLogTikvCPUUsageDuration);
    }

    // Go always writes Parse_time; the router parses the statement and does not time it
    // (DurationParse stays 0).
    // glue: blocked-by:D05.3 (SessionVars.DurationParse: the parse time of the statement is not measured)
    items.blocked_fields.insert(SlowLogParseTimeStr);

    let mut binary_plan = String::new();
    if GenerateBinaryPlan.load(Ordering::SeqCst) {
        match get_binary_plan(sctx) {
            Ok(bp) => binary_plan = bp,
            // A boundary stub of the binary plan (see get_binary_plan): not written.
            Err(_) => {
                items.blocked_fields.insert(SlowLogBinaryPlan);
            }
        }
        if !binary_plan.is_empty() {
            binary_plan = format!("{SlowLogBinaryPlanPrefix}{binary_plan}{SlowLogPlanSuffix}");
        }
    }

    let keyspace_id: u32 = 0;
    let keyspace_name = tidb_base::config::get_global_keyspace_name();
    if !keyspace_name.is_empty() {
        // glue: blocked-by:D14.2 (D07.1 store driver gap: Store.GetCodec().GetKeyspaceID(): the store driver's keyspace codec is not on the executor's session)
        items.blocked_fields.insert(SlowLogKeyspaceID);
    }
    let sess_vars = sctx.get_session_vars();
    if txn_ts == 0 {
        // TODO: txnTS maybe ambiguous, consider logging stale-read-ts with a new field in the slow log.
        txn_ts = sess_vars.state.txn_ctx.stale_read_ts;
    }

    items.txn_ts = txn_ts;
    items.keyspace_name = keyspace_name;
    items.keyspace_id = keyspace_id;
    items.sql = match a.get_text_to_log(sctx, true) {
        Ok(sql) => format_sql(&sql),
        // The text of tidb_redact_log = ON is a boundary stub (see get_text_to_log).
        Err(_) => {
            items.blocked_fields.insert(SlowLogQuerySQLStr);
            String::new()
        }
    };
    items.index_names = index_names;
    items.plan = get_plan_tree(sctx);
    items.binary_plan = binary_plan;
    let sess_vars = sctx.get_session_vars();
    let stmt_ctx = sess_vars.stmt_ctx();
    items.prepared = a.is_prepared_stmt;
    items.has_more_results = has_more_results;
    items.plan_from_cache = sess_vars.found_in_plan_cache;
    items.plan_from_binding = sess_vars.found_in_binding;
    items.rewrite_info = RewritePhaseInfo {
        duration_rewrite: sess_vars.duration_rewrite,
        duration_preprocess_sub_query: sess_vars.duration_preprocess_sub_query,
        preprocess_sub_queries: sess_vars.preprocess_sub_queries,
    };
    items.result_rows = match &a.plan {
        Some(p) => get_result_rows_count(stmt_ctx, p),
        None => 0,
    };
    items.is_explicit_txn = sess_vars.state.txn_ctx.is_explicit;
    items.is_write_cache_table = !stmt_ctx.wait_lock_lease_time.is_zero();
    items.used_stats = stmt_ctx.get_used_stats_info(false);
    items.is_sync_stats_failed = stmt_ctx.is_sync_stats_failed;
    items.warnings = collect_warnings_for_slow_log(stmt_ctx);
    items.resource_group_name = stmt_ctx.resource_group_name.clone();
    items.ru_details = Some(ru_details);
    items.cpu_usages = sess_vars.sql_cpu_usages.get_cpu_usages();
    items.storage_kv = stmt_ctx.is_tikv.load(Ordering::SeqCst);
    items.storage_mpp = stmt_ctx.is_tiflash.load(Ordering::SeqCst);
    if let Some(info) = &sess_vars.connection_info
        && !info.attributes.is_empty()
    {
        items.session_connect_attrs = Some(info.attributes.clone());
    }

    if a.retry_count > 0 {
        items.exec_retry_time = items.time_total
            - sess_vars.duration_parse
            - sess_vars.duration_compile
            - a.retry_start_time
                .map_or(0, |t| t.elapsed().as_nanos() as i64);
    }
    if matches!(a.stmt_node.as_deref(), Some(ast::Stmt::Commit(_))) {
        // sessVars.PrevStmt != nil: the previous statement is not kept (see
        // ExecStmt::update_prev_stmt).
        // glue: blocked-by:D14.2 (SessionVars.PrevStmt is not kept: the previous statement of a COMMIT)
        items.blocked_fields.insert(SlowLogPrevStmt);
    }
    if !sess_vars.current_db.is_empty() {
        // SlowLogFormat writes `use <db>;` when CurrentDBChanged: USE runs on the prototype,
        // which does not set the flag, so whether Go writes the line is not known.
        // glue: blocked-by:D12.12 (SessionVars.CurrentDBChanged: USE / COM_INIT_DB do not run on the new stack)
        items.blocked_fields.insert(SlowLogUseDBLine);
    }
}
