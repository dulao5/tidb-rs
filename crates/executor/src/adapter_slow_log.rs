//! go-file: pkg/executor/adapter_slow_log.go
//!
//! The items of a statement's slow log record (`SetSlowLogItems`), the part of the slow log
//! writer (D14.2, the statements summary and slow log block) that runs in the executor.
//!
//! The slow log rules (`tidb_slow_log_rules`: `PrepareSlowLogItemsForRules`, `Match`,
//! `ShouldWriteSlowLog`, the effective rule fields) decide whether `LogSlowQuery` writes a
//! statement's record when a rule is in effect; the rate limiter (`tidb_slow_log_max_per_sec`)
//! is `GlobalSlowLogRateLimiter` of `tidb-sessionctx`. A rule on a field the new stack does
//! not collect is rejected by a `SET` on tidb-rs; when one is in effect anyway (set on a Go
//! TiDB and loaded from the cluster), a statement it would judge stops before it executes
//! ([`check_slow_log_rules_boundary`], D14.2 spec §5.4).
//!
//! The fields the new stack does not collect are not written and are listed in the
//! record's `Blocked_fields` line (D14.2 spec §5.4); each is marked where Go reads the value.

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use tidb_base::Error;
use tidb_base::structured_log::LogLevel;
use tidb_execdetails::clientgo::RUDetails;
use tidb_parser::ast;
use tidb_sessionctx::variable::hook_state::GenerateBinaryPlan;
use tidb_sessionctx::variable::lazy_text::LazyStmtText;
use tidb_sessionctx::variable::session::SessionVars;
use tidb_sessionctx::variable::session_methods::RewritePhaseInfo;
use tidb_sessionctx::variable::slow_log::{
    MatchValue, SLOW_LOG_RULE_FIELD_SETTERS, SlowLogBinaryPlan, SlowLogBinaryPlanPrefix,
    SlowLogCtx, SlowLogFieldMatcher, SlowLogKeyspaceID, SlowLogParseTimeStr, SlowLogPlanSuffix,
    SlowLogQuerySQLStr, SlowLogRRU, SlowLogTikvCPUUsageDuration, SlowLogUseDBLine,
    SlowLogWaitRUDuration, SlowQueryLogItems, collect_warnings_for_slow_log, match_equal,
    slow_log_rule_field_matcher, slow_log_rule_field_setter,
};
use tidb_sessionctx::variable::slow_log_rules::{
    GlobalSlowLogRules, SlowLogRules, UnsetConnID, check_slow_log_rule_fields_collected,
};

use crate::adapter::{
    ExecStmt, format_sql, get_binary_plan, get_plan_digest, get_plan_tree, get_result_rows_count,
};
use crate::glue::SessionContext;

/// The `Setter` of the `Plan_digest` accessor, which Go's `init` adds to
/// `SlowLogRuleFieldAccessors`: the plan digest needs the session for its planning context
/// (M-CTX), so it is not in the table of `tidb-sessionctx`.
// go: init L2 (the Setter of the Plan_digest accessor; its Match is match_plan_digest_item, its Parse the string parser of slow_log_rules)
fn set_plan_digest_item(sctx: &mut dyn SessionContext, items: &mut SlowQueryLogItems) {
    let (_, plan_digest) = get_plan_digest(sctx);
    items.plan_digest = plan_digest.string().to_owned();
}

/// The `Match` of the `Plan_digest` accessor, which Go's `init` adds to
/// `SlowLogRuleFieldAccessors`.
// go-part: init L1 (the Match of the Plan_digest accessor)
fn match_plan_digest_item(
    _: &SessionVars,
    items: &SlowQueryLogItems,
    threshold: &tidb_sessionctx::variable::slow_log_rules::Threshold,
) -> bool {
    match_equal(
        threshold,
        &MatchValue::Str(&tidb_base::gostd::to_lower(&items.plan_digest)),
    )
}

/// `SlowLogRuleFieldAccessors[field].Match` with the executor's `Plan_digest` accessor.
// glue: the accessor map of the executor (tidb-sessionctx's table plus Go's init)
fn rule_field_matcher(field: &str) -> Option<SlowLogFieldMatcher> {
    if field == PLAN_DIGEST_FIELD {
        return Some(match_plan_digest_item);
    }
    slow_log_rule_field_matcher(field)
}

/// `strings.ToLower(variable.SlowLogPlanDigest)`, the key of the executor's accessor.
const PLAN_DIGEST_FIELD: &str = "plan_digest";

/// The `GoCtx` values the setters read (M-GOCTX): the server's `StmtExecDetails`. client-go's
/// `util.ExecDetails` is never in it (the KV / PD / backoff totals are not collected, see the
/// KV exec detail setter of `tidb-sessionctx`).
// glue: a.GoCtx of the slow log (M-GOCTX)
pub(crate) fn slow_log_ctx(sctx: &dyn SessionContext) -> SlowLogCtx {
    SlowLogCtx {
        stmt_exec_details: sctx.stmt_exec_details(),
        kv_exec_details: None,
    }
}

/// `log.GetLevel() <= zapcore.DebugLevel || trace.IsEnabled()`: the slow log is written for
/// every statement at the debug level. Go's `runtime/trace` has no Rust counterpart (never
/// enabled).
// glue: the force condition of LogSlowQuery
pub(crate) fn slow_log_forced() -> bool {
    tidb_log::get_level() as u8 <= LogLevel::Debug as u8
}

/// The sampled logger of the slow log's rate limiting message: one message per level and
/// text a minute.
// glue: the package-level var sampleLoggerFactory (logutil.SampleLoggerFactory(time.Minute, 1, category "slow log"))
pub(crate) static SAMPLE_LOGGER_FACTORY: tidb_log::SampleLoggerFactory =
    tidb_log::SampleLoggerFactory::new(60 * tidb_base::gostd::time::SECOND, 1, || {
        vec![tidb_log::OwnedLogField::string("category", "slow log")]
    });

// go: mergeConditionFields L1
fn merge_condition_fields(dst: &mut BTreeSet<String>, src: &BTreeSet<String>) {
    for k in src {
        dst.insert(k.clone());
    }
}

// go: updateAllRuleFields L1
fn update_all_rule_fields(global_rules: &GlobalSlowLogRules, se_vars: &mut SessionVars) {
    let rules = &mut se_vars.state.slow_log_rules;
    if rules.need_update_effective_fields
        || global_rules.raw_rules_hash != rules.global_raw_rules_hash
    {
        let mut all_rule_fields = BTreeSet::new();
        if let Some(session_rules) = &rules.slow_log_rules {
            merge_condition_fields(&mut all_rule_fields, &session_rules.fields);
        }
        if let Some(specific_session_rules) =
            global_rules.rules_map.get(&(se_vars.connection_id as i64))
        {
            merge_condition_fields(&mut all_rule_fields, &specific_session_rules.fields);
        }
        if let Some(cluster_rules) = global_rules.rules_map.get(&UnsetConnID) {
            merge_condition_fields(&mut all_rule_fields, &cluster_rules.fields);
        }
        let rules = &mut se_vars.state.slow_log_rules;
        rules.effective_fields = all_rule_fields;
        rules.global_raw_rules_hash = global_rules.raw_rules_hash;
        rules.need_update_effective_fields = false;
    }
}

/// Stops a statement before it executes when a slow log rule in effect for its session (the
/// session's own rules, the global rules of its connection or of the cluster) names a field
/// the new stack does not collect: the rule would be matched against a value Go has and
/// tidb-rs does not. In fallback mode the prototype runs the statement, nothing of it having
/// run here; in strict mode it returns 1235. The conditions are `LogSlowQuery`'s under which
/// the rules are used, with what is known before execution (no `WRITE_SLOW_LOG` hint, the
/// slow log enabled or the debug level). The uncollected fields and what each misses are the
/// blocked-by markers of `check_slow_log_rule_fields_collected` (D14.2, D05.3).
// glue: the boundary of slow log rules on uncollected fields, checked where the router can fall back
pub(crate) fn check_slow_log_rules_boundary(sctx: &dyn SessionContext) -> Result<(), Error> {
    let se_vars = sctx.get_session_vars();
    if se_vars.stmt_ctx().stmt_hints.write_slow_log {
        return Ok(());
    }
    let cfg = tidb_base::config::get_global_config();
    if !cfg.instance.enable_slow_log.load() && !slow_log_forced() {
        return Ok(());
    }
    let global_rules = Arc::clone(&GlobalSlowLogRules.read());
    let mut fields = BTreeSet::new();
    if let Some(session_rules) = &se_vars.state.slow_log_rules.slow_log_rules {
        fields.extend(&session_rules.fields);
    }
    for conn_id in [se_vars.connection_id as i64, UnsetConnID] {
        if let Some(rules) = global_rules.rules_map.get(&conn_id) {
            fields.extend(&rules.fields);
        }
    }
    check_slow_log_rule_fields_collected(fields)
}

/// Runs the `Setter` of a lower-cased field's accessor, if it has one (the executor's
/// `Plan_digest` setter included); whether it had one.
// glue: `if gs, ok := variable.SlowLogRuleFieldAccessors[field]; ok && gs.Setter != nil`
fn run_rule_field_setter(
    field: &str,
    sctx: &mut dyn SessionContext,
    ctx: &SlowLogCtx,
    items: &mut Option<SlowQueryLogItems>,
) -> bool {
    if field == PLAN_DIGEST_FIELD {
        set_plan_digest_item(sctx, items.get_or_insert_with(Default::default));
        return true;
    }
    match slow_log_rule_field_setter(field) {
        Some(setter) => {
            setter(
                ctx,
                sctx.get_session_vars(),
                items.get_or_insert_with(Default::default),
            );
            true
        }
        None => false,
    }
}

/// PrepareSlowLogItemsForRules builds a SlowQueryLogItems containing only the fields referenced by the effective slow log rules.
/// These pre-collected fields are later used for matching SQL execution details against the rules.
// Note: no items pool (getSlowLogItems): a fresh value.
// go: PrepareSlowLogItemsForRules L1 [M-GOCTX]
pub fn prepare_slow_log_items_for_rules(
    ctx: &SlowLogCtx,
    global_rules: &GlobalSlowLogRules,
    sctx: &mut dyn SessionContext,
) -> Option<SlowQueryLogItems> {
    update_all_rule_fields(global_rules, sctx.get_session_vars_mut());
    if sctx
        .get_session_vars()
        .state
        .slow_log_rules
        .effective_fields
        .is_empty()
    {
        return None;
    }

    let mut items: Option<SlowQueryLogItems> = None;
    let fields: Vec<String> = sctx
        .get_session_vars()
        .state
        .slow_log_rules
        .effective_fields
        .iter()
        .cloned()
        .collect();
    for field in &fields {
        run_rule_field_setter(field, sctx, ctx, &mut items);
    }

    items
}

/// Match checks whether the given SlowQueryLogItems satisfies any of the
/// current session's slow log trigger rules.
///
/// Matching is evaluated in two levels of logical relationship:
///   - Rules are combined with OR: if any rule is satisfied, the function returns true.
///   - Conditions inside a rule are combined with AND: all conditions must be met for that rule.
///
/// Returns true if any rule matches, false otherwise.
///
/// `items` is `None` when no effective field has a setter (Go's nil items); only the
/// accessors without a setter, which read the session, are then evaluated.
// go: Match L1
pub fn r#match(
    se_vars: &SessionVars,
    items: Option<&SlowQueryLogItems>,
    rules: Option<&SlowLogRules>,
) -> bool {
    let Some(rules) = rules else {
        return false;
    };
    let empty;
    let items = match items {
        Some(items) => items,
        None => {
            empty = SlowQueryLogItems::default();
            &empty
        }
    };

    // Or logical relationship
    for rule in &rules.rules {
        let mut matched = true;

        // And logical relationship
        for condition in &rule.conditions {
            // Every parsed field has an accessor (the parser rejects the others); Go calls
            // the nil Match of an unknown field and panics.
            let Some(accessor_match) =
                rule_field_matcher(&tidb_base::gostd::to_lower(&condition.field))
            else {
                unreachable!("no slow log field accessor for {}", condition.field)
            };
            if !accessor_match(se_vars, items, &condition.threshold) {
                matched = false;
                break;
            }
        }

        if matched {
            return true;
        }
    }

    false
}

/// ShouldWriteSlowLog determines whether the current query should be written to the slow log.
/// The decision is based on the following rule hierarchy:
///
/// 1. Session-level rules: if defined, they take precedence.
/// 2. Global-level rules:
///   - If a rule specifies a ConnID that matches the current session, it is applied.
///   - If a rule does not specify ConnID (global default), it is also applied.
///
/// 3. All applicable rules are combined with logical OR.
///
/// Returns true if any rule matches, otherwise false.
// go: ShouldWriteSlowLog L1
pub fn should_write_slow_log(
    global_rules: &GlobalSlowLogRules,
    se_vars: &SessionVars,
    items: Option<&SlowQueryLogItems>,
) -> bool {
    if r#match(
        se_vars,
        items,
        se_vars.state.slow_log_rules.slow_log_rules.as_ref(),
    ) {
        return true;
    }

    if let Some(specific_session_rules) =
        global_rules.rules_map.get(&(se_vars.connection_id as i64))
        && r#match(se_vars, items, Some(specific_session_rules))
    {
        return true;
    }
    if let Some(cluster_rules) = global_rules.rules_map.get(&UnsetConnID)
        && r#match(se_vars, items, Some(cluster_rules))
    {
        return true;
    }

    false
}

/// CompleteSlowLogItemsForRules fills in the remaining fields of SlowQueryLogItems
/// that were not required by the session's effective rule set.
/// It's exporting for testing.
// go: CompleteSlowLogItemsForRules L2 (the GoCtx values are a SlowLogCtx, M-GOCTX; the Plan_digest setter is the executor's, M-CTX; the setters run in table order, Go's in map order: they write disjoint fields)
pub fn complete_slow_log_items_for_rules(
    sctx: &mut dyn SessionContext,
    ctx: &SlowLogCtx,
    items: &mut SlowQueryLogItems,
) {
    for (field, setter) in SLOW_LOG_RULE_FIELD_SETTERS {
        if sctx
            .get_session_vars()
            .state
            .slow_log_rules
            .effective_fields
            .contains(*field)
        {
            continue;
        }

        setter(ctx, sctx.get_session_vars(), items);
    }
    if !sctx
        .get_session_vars()
        .state
        .slow_log_rules
        .effective_fields
        .contains(PLAN_DIGEST_FIELD)
    {
        set_plan_digest_item(sctx, items);
    }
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
    if matches!(a.stmt_node.as_deref(), Some(ast::Stmt::Commit(_)))
        && let Some(prev_stmt) = sctx.get_session_vars_mut().prev_stmt.as_mut()
    {
        items.prev_stmt =
            String::from_utf8_lossy(&LazyStmtText::string(Some(prev_stmt))).into_owned();
    }
    let sess_vars = sctx.get_session_vars();
    if !sess_vars.current_db.is_empty() {
        // SlowLogFormat writes `use <db>;` when CurrentDBChanged: USE runs on the prototype,
        // which does not set the flag, so whether Go writes the line is not known.
        // glue: blocked-by:D12.12 (SessionVars.CurrentDBChanged: USE / COM_INIT_DB do not run on the new stack)
        items.blocked_fields.insert(SlowLogUseDBLine);
    }
}

#[cfg(test)]
#[path = "adapter_slow_log_tests.rs"]
mod tests;
