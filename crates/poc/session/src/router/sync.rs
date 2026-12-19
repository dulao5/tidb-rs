//! The session-state sync of VS1 plan §4.1: when the PoC runs `USE`, `SET NAMES` or
//! `SET <sysvar>` (step-0 states such as its own transaction, or a `SET` the new stack does not
//! serve yet, `specs/D12.12-set` §3.2), the router writes the same change into the new session,
//! whose `SessionVars` are the source of truth; the reverse direction, after a new-stack `SET`,
//! is `Router::sync_set_back`. Only the variables of [`SYNCED_SYSVARS`] (the ones the PoC accepts) are synced;
//! when the new session rejects a value the PoC accepted, the variable is *diverged* and step 0
//! keeps statements on the PoC until a later `SET` brings both sides together again.

use std::collections::{BTreeMap, BTreeSet};

use tidb_sessionctx::variable::session::SessionVars;
use tidb_sql::ir::{Literal, SetAssignment, SetValue};

use super::PocValues;

/// Session-scoped variables the prototype honors (or that are provably result-neutral on the
/// prototype path) and accepts via `SET`, synced into the new session.
pub const SYNCED_SYSVARS: &[&str] = &[
    // Connection / result state honored by the PoC:
    "autocommit",
    "character_set_client",
    "character_set_connection",
    "character_set_results",
    "collation_connection",
    "sql_mode",
    "sql_select_limit",
    "tidb_enable_window_function",
    "tidb_replica_read",
    "tikv_client_read_timeout",
    // Result-neutral on the PoC path (timeouts, DML/DDL checks, and switches synced into NewSession):
    "auto_increment_increment",
    "auto_increment_offset",
    "block_encryption_mode",
    "character_set_server",
    "collation_server",
    "cte_max_recursion_depth",
    "div_precision_increment",
    "foreign_key_checks",
    "group_concat_max_len",
    "innodb_lock_wait_timeout",
    "interactive_timeout",
    "max_execution_time",
    "net_read_timeout",
    "net_write_timeout",
    "sql_safe_updates",
    "tidb_batch_pending_tiflash_count",
    "tidb_enable_noop_functions",
    "timestamp",
    "default_week_format",
    "tidb_sysdate_is_now",
    "tidb_enable_parallel_apply",
    "tidb_enable_parallel_hashagg_spill",
    "tidb_enable_pipelined_window_function",
    "tidb_enable_plan_cache_for_param_limit",
    "tidb_enable_prepared_plan_cache",
    "tidb_executor_concurrency",
    "tidb_hashagg_final_concurrency",
    "tidb_hashagg_partial_concurrency",
    "tidb_ignore_prepared_cache_close_stmt",
    "tidb_mem_quota_query",
    "tidb_opt_advanced_join_hint",
    "tidb_opt_derive_topn",
    "tidb_opt_force_inline_cte",
    "tidb_opt_partial_ordered_index_for_topn",
    "tidb_window_concurrency",
    "windowing_use_high_precision",
    "tidb_adaptive_closest_read_threshold",
    "tidb_partition_prune_mode",
    "tidb_skip_isolation_level_check",
    "tidb_skip_missing_partition_stats",
    "tidb_opt_fix_control",
    "tidb_enable_plan_cache_for_subquery",
    "tidb_enable_inl_join_inner_multi_pattern",
    "tidb_enable_new_only_full_group_by_check",
    "tidb_multi_statement_mode",
    "rand_seed1",
    "rand_seed2",
    "time_zone",
    "transaction_isolation",
    "transaction_read_only",
    "tx_isolation",
    "tx_isolation_one_shot",
    "tx_read_only",
    "unique_checks",
    "wait_timeout",
];

/// Session-scoped variables whose semantics the prototype / read-only node cannot honor and
/// whose session `SET` stays fenced with 1235.
#[cfg(test)]
pub(crate) const FENCED_SYSVARS: &[&str] = &[
    "tidb_snapshot",
    "tidb_read_staleness",
    "tx_read_ts",
    "tidb_txn_mode",
    "tidb_read_consistency",
    "tidb_rc_read_check_ts",
];

/// Go `variable.SetNamesVariables`.
pub(crate) const SET_NAMES_VARIABLES: [&str; 3] = [
    "character_set_client",
    "character_set_connection",
    "character_set_results",
];
/// Go `variable.SetCharsetVariables`.
pub(crate) const SET_CHARSET_VARIABLES: [&str; 2] =
    ["character_set_client", "character_set_results"];

/// Removes `name` (canonicalized) and all its registered aliases from `diverged` and optional `pending_defaults`.
fn clear_aliases_in(
    diverged: &mut BTreeSet<String>,
    mut pending_defaults: Option<&mut BTreeMap<String, &'static str>>,
    name: &str,
) -> Option<&'static str> {
    if let Some(sv) = tidb_sessionctx::variable::get_sys_var(name) {
        diverged.remove(sv.name);
        if let Some(pd) = pending_defaults.as_mut() {
            pd.remove(sv.name);
        }
        for &alias in sv.aliases {
            diverged.remove(alias);
            if let Some(pd) = pending_defaults.as_mut() {
                pd.remove(alias);
            }
        }
        Some(sv.name)
    } else {
        diverged.remove(name);
        if let Some(pd) = pending_defaults {
            pd.remove(name);
        }
        None
    }
}

/// Writes `name = value` into the new session, recording whether it diverged.
pub(super) fn set(
    vars: &mut SessionVars,
    diverged: &mut BTreeSet<String>,
    name: &str,
    value: &str,
) {
    if vars.set_system_var(name, value).is_ok() {
        clear_aliases_in(diverged, None, name);
    } else {
        let canonical = tidb_sessionctx::variable::get_sys_var(name).map_or(name, |sv| sv.name);
        diverged.insert(canonical.to_owned());
    }
}

/// The text Go's `SetExecutor.getVarValue` (pkg/executor/set.go:304) makes of a session
/// `SET` value: the literal's `Datum.ToString()` (`TRUE` is the integer 1; a bare identifier is
/// its original text, `PlanBuilder.buildSet`), the empty string for `NULL`, and for `DEFAULT`
/// the global value, read through `vars`'s accessor (the cluster's `mysql.global_variables`,
/// the loader's sysvar cache, D06.5 spec §8). `None` when the prototype cannot tell (an
/// expression) or the global value cannot be read: the PoC does
/// not validate it, and the variable diverges. Used for the PoC's validation of `SET`
/// (`crate::validated_session_value`) and for the sync.
// glue: getVarValue of the literal values the prototype's SET lowers (the SET executor is D12.12)
pub(crate) fn value_text(vars: &mut SessionVars, name: &str, v: &SetValue) -> Option<String> {
    match v {
        SetValue::Literal(Literal::Int(i)) => Some(i.to_string()),
        SetValue::Literal(Literal::UInt(u)) => Some(u.to_string()),
        SetValue::Literal(Literal::Bool(b)) => Some(if *b { "1" } else { "0" }.to_owned()),
        SetValue::Literal(Literal::Str(s)) | SetValue::Ident(s) => Some(s.clone()),
        // `Datum.ToString()` of a decimal (`MyDecimal.String()`) and of a float
        // (`strconv.FormatFloat(f, 'f', -1, 64)`): `SET max_execution_time = 1.5` validates
        // the text `1.5`, which Go rejects with 1232.
        SetValue::Literal(Literal::Decimal(d)) => {
            let mut dec = tidb_types::mydecimal::MyDecimal::default();
            dec.from_string(d.as_bytes()).ok()?;
            Some(dec.string())
        }
        SetValue::Literal(Literal::Float(f)) => {
            String::from_utf8(tidb_types::datum::new_float64_datum(*f).to_string().ok()?).ok()
        }
        // `if err != nil || nativeVal.IsNull() { return "", err }`.
        SetValue::Literal(Literal::Null) => Some(String::new()),
        // `SET x = DEFAULT` of a session variable: the global value (Go
        // `SetExecutor.getVarValue` with no sysVar: `GetGlobalSystemVar`), or for session-only
        // variables (`!sv.has_global_scope()`, e.g. `timestamp`), the sysvar's own default value.
        SetValue::Default => {
            if let Some(sv) = tidb_sessionctx::variable::get_sys_var(name)
                && !sv.has_global_scope()
            {
                Some(sv.value.to_owned())
            } else {
                vars.get_global_system_var(name).ok()
            }
        }
        _ => None,
    }
}

/// After the PoC executed `SET assignments` successfully; `poc` is the PoC's state after it.
pub(crate) fn sync_set(
    vars: &mut SessionVars,
    diverged: &mut BTreeSet<String>,
    pending_defaults: &mut BTreeMap<String, &'static str>,
    globals_loaded: bool,
    assignments: &[SetAssignment],
    poc: &PocValues,
) {
    for a in assignments {
        match a {
            // Go `SetExecutor.setCharset(cs, co, true)`, with the collation the PoC resolved.
            SetAssignment::Names { .. } => {
                for v in SET_NAMES_VARIABLES {
                    pending_defaults.remove(v);
                    set(vars, diverged, v, &poc.charset);
                }
                pending_defaults.remove("collation_connection");
                set(vars, diverged, "collation_connection", &poc.collation);
            }
            // Go `setCharset(cs, "", false)`: client and results, connection from the database.
            SetAssignment::Charset { .. } => {
                let cs = poc.results_charset.clone().unwrap_or_default();
                for v in SET_CHARSET_VARIABLES {
                    pending_defaults.remove(v);
                    set(vars, diverged, v, &cs);
                }
                for (var, db_var) in [
                    ("character_set_connection", "character_set_database"),
                    ("collation_connection", "collation_database"),
                ] {
                    match vars.get_global_system_var(db_var) {
                        Ok(v) => {
                            pending_defaults.remove(var);
                            set(vars, diverged, var, &v);
                        }
                        Err(_) if !globals_loaded => {
                            diverged.remove(var);
                            pending_defaults.insert(var.to_owned(), db_var);
                        }
                        Err(_) => {
                            pending_defaults.remove(var);
                            diverged.insert(var.to_owned());
                        }
                    }
                }
            }
            // Go's `setSysVariable` parses and ignores a removed variable.
            SetAssignment::SysVar {
                name,
                global: false,
                ..
            } if tidb_sessionctx::variable::removed::is_removed_sys_var(name) => {}
            // Legacy non-GLOBAL `SET <ScopeInstance var> = ...` (when
            // `tidb_enable_legacy_instance_scope` is ON) writes directly to shared process-global
            // config via `VarWrite::GlobalInstance`, so there is no per-session state to sync or
            // diverge.
            SetAssignment::SysVar {
                name,
                global: false,
                ..
            } if tidb_sessionctx::variable::get_sys_var(name)
                .as_deref()
                .is_some_and(crate::supports_global_instance_set) => {}
            SetAssignment::SysVar {
                name,
                global: false,
                ..
            } if !is_synced(name) => {
                let canonical = tidb_sessionctx::variable::get_sys_var(name)
                    .map_or(name.as_str(), |sv| sv.name);
                diverged.insert(canonical.to_owned());
            }
            SetAssignment::SysVar {
                name,
                global: false,
                value,
            } => {
                if *value == SetValue::Default
                    && !globals_loaded
                    && tidb_sessionctx::variable::get_sys_var(name)
                        .is_none_or(|sv| sv.has_global_scope())
                {
                    if let Some(canonical) =
                        clear_aliases_in(diverged, Some(pending_defaults), name)
                    {
                        pending_defaults.insert(canonical.to_owned(), canonical);
                    }
                    continue;
                }
                let canonical =
                    clear_aliases_in(diverged, Some(pending_defaults), name).unwrap_or(name);
                match value_text(vars, canonical, value) {
                    Some(v) => set(vars, diverged, canonical, &v),
                    None => {
                        diverged.insert(canonical.to_owned());
                    }
                }
            }
            // Supported ScopeInstance `SET GLOBAL` writes shared process-global state directly
            // (no per-session sync needed); other `SET GLOBAL` and user variables are rejected.
            SetAssignment::SysVar { global: true, .. } | SetAssignment::UserVar { .. } => {}
        }
    }
}

/// After the PoC changed the current database (`USE`, `COM_INIT_DB`, the handshake).
pub(super) fn sync_db(vars: &mut SessionVars, poc: &PocValues) {
    let new_db = poc.current_db.clone().unwrap_or_default();
    vars.current_db_changed = new_db != vars.current_db;
    vars.current_db = new_db;
    // Go `executeUse` also sets `collation_database` (and through it
    // `character_set_database`) to the database's collation.
    if let Some(co) = &poc.collation_database {
        // The only error is `ErrUnknownSystemVar`, and `collation_database` is registered.
        let _ = tidb_executor::simple::set_use_db_collation(vars, co);
    }
}

/// Whether `name` is synced (`SET` of anything else is rejected by the PoC): a variable of
/// [`SYNCED_SYSVARS`] or a noop variable (`noop.go`), which the PoC accepts because Go only
/// stores it.
pub fn is_synced(name: &str) -> bool {
    tidb_sessionctx::variable::get_sys_var(name)
        .is_some_and(|sv| SYNCED_SYSVARS.contains(&sv.name) || sv.is_noop)
}

/// Every session variable the PoC reads from its session (`SYNCED_SYSVARS` and the noop
/// variables), except `tx_isolation_one_shot`, whose state `Router::finish_new` hands over
/// itself: what a new-stack `SET` is compared on before writing changes back to the PoC
/// (`specs/D12.12-set` §3.3).
pub(super) fn poc_visible_sysvars() -> &'static [&'static str] {
    static NAMES: std::sync::LazyLock<Vec<&'static str>> = std::sync::LazyLock::new(|| {
        let mut names: Vec<&'static str> = tidb_sessionctx::variable::get_sys_vars()
            .filter(|sv| {
                (sv.is_noop || SYNCED_SYSVARS.contains(&sv.name)) && sv.has_session_scope()
            })
            .map(|sv| sv.name)
            .filter(|&n| n != tidb_sessionctx::variable::names::TxnIsolationOneShot)
            .collect();
        names.sort_unstable();
        names.dedup();
        names
    });
    &NAMES
}

/// Every writable session-scoped variable NOT in [`SYNCED_SYSVARS`], NOT noop, and NOT one of
/// the 4 stale-read variables already guarded by `Router::stale_read_refusal`.
///
/// Each entry stores `(name, compile_default, tikv_bootstrap_default)`: on a fresh TiKV cluster
/// Go's `bootstrap.go:3767` populates `mysql.global_variables` with
/// `GlobalSystemVariableInitialValue(name, value)` (which differs from `sv.value` on 6
/// write-path-only variables such as `tidb_enable_async_commit`, `tidb_enable_1pc`, and
/// `tidb_row_format_version`).
fn unsynced_session_sysvars() -> &'static [(&'static str, String, String)] {
    static ENTRIES: std::sync::LazyLock<Vec<(&'static str, String, String)>> =
        std::sync::LazyLock::new(|| {
            use tidb_sessionctx::variable::names::{TiDBSnapshot, TiDBTxnReadTS};
            let mut entries: Vec<(&'static str, String, String)> =
                tidb_sessionctx::variable::get_sys_vars()
                    .filter(|sv| {
                        sv.has_session_scope()
                            && !sv.read_only
                            && !sv.is_noop
                            && !sv.has_instance_scope()
                            && !SYNCED_SYSVARS.contains(&sv.name)
                            && ![
                                TiDBSnapshot,
                                TiDBTxnReadTS,
                                "tidb_read_staleness",
                                "tidb_enable_external_ts_read",
                            ]
                            .contains(&sv.name)
                    })
                    .map(|sv| {
                        let tikv_init =
                            tidb_sessionctx::variable::global_system_variable_initial_value_for_store(
                                sv.name, &sv.value, "tikv", false,
                            );
                        (sv.name, sv.value.clone(), tikv_init)
                    })
                    .collect();
            entries.sort_unstable_by_key(|(name, _, _)| *name);
            entries
        });
    &ENTRIES
}

/// SET2 PoC-unfit guard (`specs/D12.12-set` §3.4): returns the lexicographically first
/// unsynced, non-noop session variable whose current value in `vars` differs from its
/// compile-time default (and TiKV bootstrap initial value).
///
/// `collation_database` and `character_set_database` are synced to the PoC on `USE <db>`
/// (`Router::sync_new_db_to_poc` / `sync_db`), so values matching `poc_collation_database` do
/// not trip the guard; an explicit `SET collation_database` / `SET character_set_database` that
/// diverges from the PoC's database collation still trips it.
pub(super) fn unsynced_non_default_sysvar(
    vars: &SessionVars,
    poc_collation_database: Option<&str>,
) -> Option<&'static str> {
    for &(name, ref compile_default, ref tikv_init) in unsynced_session_sysvars() {
        let Some(val) = vars.get_system_var_ref(name) else {
            continue;
        };
        if name == tidb_sessionctx::variable::names::CollationDatabase {
            if poc_collation_database == Some(val) {
                continue;
            }
        } else if name == tidb_sessionctx::variable::names::CharsetDatabase
            && let Some(co) = poc_collation_database
            && let Ok(coll) = tidb_types::collate::get_collation_by_name(co)
            && coll.charset_name.eq_ignore_ascii_case(val)
        {
            continue;
        }
        if val != compile_default.as_str() && val != tikv_init.as_str() {
            return Some(name);
        }
    }
    None
}

/// The session variables the PoC itself wrote with `assignments` (a `SET` it ran and accepted,
/// so their values are ones it honours): `SET NAMES` / `SET CHARACTER SET` write the
/// connection charset variables, a system variable writes its name and aliases. A new-stack
/// `SET` may have left one of them in `Router::poc_unfit`; the PoC's own `SET` lifts that
/// (`specs/D12.12-set` §3.3).
pub(super) fn poc_written_sysvars(assignments: &[SetAssignment]) -> Vec<&'static str> {
    let mut out = Vec::new();
    for a in assignments {
        match a {
            SetAssignment::Names { .. } => {
                out.extend(SET_NAMES_VARIABLES);
                out.push("collation_connection");
            }
            SetAssignment::Charset { .. } => {
                out.extend(SET_CHARSET_VARIABLES);
                out.extend(["character_set_connection", "collation_connection"]);
            }
            SetAssignment::SysVar {
                name,
                global: false,
                ..
            } => {
                if let Some(sv) = tidb_sessionctx::variable::get_sys_var(name) {
                    out.push(sv.name);
                    out.extend(sv.aliases);
                }
            }
            SetAssignment::SysVar { global: true, .. } | SetAssignment::UserVar { .. } => {}
        }
    }
    out
}
