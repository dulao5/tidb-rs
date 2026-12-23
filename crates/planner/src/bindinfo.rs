//! go-file: pkg/bindinfo/binding_match.go
//!
//! Global SQL binding hint preparation and matching (`D13.2`, `#832`).
//!
//! `tidb-domain` owns the KV loader and lock-free `BindInfoCache` snapshot; this module
//! compiles each candidate's `bind_sql` into a [`HintsSet`] lazily via
//! [`SqlBindingEntry::compiled_hints`] and scores candidates using Go's `leastWildcards`
//! precedence (`pkg/bindinfo/binding_cache.go:getFromMemory` +
//! `pkg/bindinfo/binding_match.go:matchSQLBinding`).

use std::collections::HashSet;
use std::sync::{Arc, LazyLock};

use parking_lot::Mutex;
use tidb_base::Error;
use tidb_base::blocked::{blocked, blocked_by};
use tidb_parser::ast::Stmt;
use tidb_parser::{collect_table_names, normalize_stmt_for_binding};
use tidb_sessionctx::context::{
    CompiledBindingError, DomainAccessor, SqlBindingEntry, SqlBindingLookup,
};
use tidb_sessionctx::variable::session::SessionVars;

use crate::hint::{HintIgnorePlanCache, HintsSet, parse_hints_set};

/// Tracks `sql_digest` values whose `bind_sql` failed hint compilation so we log at most once.
static WARNED_INVALID_BINDINGS: LazyLock<Mutex<HashSet<String>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

/// Scope label matching Go `bindinfo.ScopeGlobal`.
pub const SCOPE_GLOBAL: &str = "global";

/// Scope label matching Go `bindinfo.ScopeSession`.
pub const SCOPE_SESSION: &str = "session";

/// Registers the planner's hint compiler with `tidb-domain` so `mysql.bind_info` rows populate
/// `compiled_hints` and `compiled_id` at load time (mirroring Go `newBinding` calling
/// `prepareHints` for byte-exact `Binding.size()` / `calcBindCacheKVMem` accounting).
// glue: N0 inversion hook registering prepare_entry_hints with tidb-domain
pub fn register_binding_hint_preparer() {
    tidb_domain::set_prepare_binding_hints(|entry| {
        let _ = prepare_entry_hints(entry);
    });
}

/// Cached statement matching metadata stored on `PlanCacheStmt` (Go `bindinfo.BindingMatchInfo`).
#[derive(Clone, Debug, Default)]
pub struct BindingMatchInfo {
    /// Fuzzy digest (`RestoreWithoutDB` + `NormalizeDigestForBinding`).
    pub fuzzy_digest: String,
    /// Lowercased `(schema, table)` references from `collect_table_names`.
    pub table_names: Vec<(String, String)>,
}

/// A matched global SQL binding together with its compiled [`HintsSet`].
#[derive(Clone, Debug)]
pub struct MatchedBinding {
    pub entry: Arc<SqlBindingEntry>,
    pub hints_set: Arc<HintsSet>,
    pub scope: &'static str,
}

/// Compiles (once per cached snapshot entry) and returns the [`HintsSet`] for `entry`,
/// mirroring Go `pkg/bindinfo/binding.go:prepareHints`.
// go: pkg/bindinfo/binding.go prepareHints L2 (EXPLAIN validation skipped on read-only cache load)
pub fn prepare_entry_hints(entry: &SqlBindingEntry) -> Result<Arc<HintsSet>, CompiledBindingError> {
    // Go pkg/bindinfo/binding.go:142: skip deleted bindings so `compiled_id` stays empty and
    // `is_same` falls back to `bind_sql` comparison.
    if entry.status == "deleted" {
        return Err(CompiledBindingError::InvalidHintOrSql(
            "binding is deleted".to_owned(),
        ));
    }
    let compiled = entry.compiled_hints.get_or_init(|| {
        if entry.unported_ast {
            return Err(CompiledBindingError::UnsupportedAst(
                "bind_sql uses an unported AST".to_owned(),
            ));
        }
        let db_name = if entry.is_universal {
            "*"
        } else {
            entry.default_db.as_str()
        };
        let (hints_set, _stmt, warns) =
            match parse_hints_set(&entry.bind_sql, &entry.charset, &entry.collation, db_name) {
                Ok(res) => res,
                Err(err) => {
                    return if blocked_by(&err).is_some() {
                        Err(CompiledBindingError::UnsupportedAst(err.to_string()))
                    } else {
                        Err(CompiledBindingError::InvalidHintOrSql(err.to_string()))
                    };
                }
            };
        match hints_set.restore() {
            Ok(hints_str) => {
                if hints_str.is_empty() && !warns.is_empty() {
                    return Err(CompiledBindingError::InvalidHintOrSql(warns[0].to_string()));
                }
                let _ = entry.compiled_id.set(hints_str);
            }
            Err(err) => {
                return Err(CompiledBindingError::InvalidHintOrSql(err.to_string()));
            }
        }
        Ok(Arc::new(hints_set) as Arc<dyn std::any::Any + Send + Sync>)
    });

    match compiled {
        Ok(any_hints) => {
            let hs = Arc::clone(any_hints)
                .downcast::<HintsSet>()
                .expect("SqlBindingEntry.compiled_hints always stores HintsSet");
            Ok(hs)
        }
        Err(err) => Err(err.clone()),
    }
}

/// Matches `stmt_tables` against `binding_tables`, returning `(num_wildcards, matched)`.
// go: fuzzyMatchBindingTableName L1
pub fn fuzzy_match_binding_table_name(
    current_db_lower: &str,
    stmt_tables: &[(String, String)],
    binding_tables: &[(String, String)],
) -> (usize, bool) {
    if stmt_tables.len() != binding_tables.len() {
        return (0, false);
    }
    let mut num_wildcards = 0usize;
    for ((stmt_schema, stmt_name), (bind_schema, bind_name)) in
        stmt_tables.iter().zip(binding_tables.iter())
    {
        if stmt_name != bind_name {
            return (0, false);
        }
        if bind_schema == "*" {
            num_wildcards += 1;
            continue;
        }
        if bind_schema == stmt_schema || (stmt_schema.is_empty() && bind_schema == current_db_lower)
        {
            continue;
        }
        return (0, false);
    }
    (num_wildcards, true)
}

/// Strips leading whitespace and SQL comments (`/* ... */`, `-- ...`, `# ...`) so keyword
/// inspection handles comment-prefixed DML bindings accurately.
// glue: skip leading SQL comments before inspecting leading keyword
fn skip_leading_sql_comments(mut s: &str) -> &str {
    loop {
        s = s.trim_start();
        if let Some(rest) = s.strip_prefix("/*") {
            match rest.find("*/") {
                Some(end) => s = &rest[end + 2..],
                None => return "",
            }
        } else if let Some(rest) = s.strip_prefix("--") {
            match rest.find('\n') {
                Some(end) => s = &rest[end + 1..],
                None => return "",
            }
        } else if let Some(rest) = s.strip_prefix('#') {
            match rest.find('\n') {
                Some(end) => s = &rest[end + 1..],
                None => return "",
            }
        } else {
            return s;
        }
    }
}

/// Classifies an unported binding SQL string by its real owning block (`D09.15` for DML ASTs,
/// `D02.2` for any other unported AST).
// glue: D13.2 S1 Decision 6B unported binding AST block classification
pub fn unported_binding_ast_error(bind_sql: &str, reason: &str) -> Error {
    let trimmed = skip_leading_sql_comments(bind_sql);
    let head = trimmed
        .split(|c: char| !c.is_ascii_alphabetic())
        .next()
        .unwrap_or("");
    let block = if head.eq_ignore_ascii_case("insert")
        || head.eq_ignore_ascii_case("update")
        || head.eq_ignore_ascii_case("delete")
        || head.eq_ignore_ascii_case("replace")
    {
        "D09.15"
    } else {
        "D02.2"
    };
    blocked(block, reason)
}

/// Matches a statement against enabled global SQL bindings in `mysql.bind_info`.
///
/// Mirrors Go `pkg/bindinfo/binding_match.go:matchSQLBinding` +
/// `pkg/bindinfo/binding_cache.go:getFromMemory`:
/// - Returns `Ok(None)` when `tidb_use_plan_baselines = OFF`, no enabled bindings exist, or
///   `mysql.bind_info` has not finished its initial load yet (Decision 6B, matching Go
///   `pkg/bindinfo/binding_match.go:62-64,86-88`).
/// - Fails closed with `blocked("D09.15" | "D02.2", ...)` when a matching binding uses an
///   unported AST.
/// - Checks session bindings unconditionally before global bindings (Go
///   `pkg/bindinfo/binding_match.go:82-92`: a matching session binding always wins even if a
///   global binding has fewer wildcards).
/// - Selects the enabled binding with the fewest wildcard schemas (`leastWildcards`),
///   respecting `tidb_opt_enable_fuzzy_binding`.
// go: MatchSQLBinding L1
// go: matchSQLBinding L1
pub fn match_sql_binding(
    vars: &SessionVars,
    domain_accessor: Option<&dyn DomainAccessor>,
    stmt: &Stmt,
    info: Option<&mut BindingMatchInfo>,
) -> Result<Option<MatchedBinding>, Error> {
    if !vars.use_plan_baselines {
        return Ok(None);
    }
    let session_handle = vars.state.session_binding_handle.as_deref();
    let has_session = session_handle.is_some_and(|h| h.has_any_enabled());
    let has_global = domain_accessor.is_some_and(|a| a.has_any_enabled_sql_binding());
    if !has_session && !has_global {
        return Ok(None);
    }
    let bindable_stmt = match stmt {
        Stmt::Select(_) | Stmt::SetOpr(_) => true,
        Stmt::Explain(ex) => matches!(ex.stmt, Stmt::Select(_) | Stmt::SetOpr(_)),
        _ => false,
    };
    if !bindable_stmt {
        return Ok(None);
    }

    let current_db_lower = vars.current_db.to_lowercase();

    let (fuzzy_digest, table_names) = if let Some(info) = info {
        if info.fuzzy_digest.is_empty() {
            let Some((_, fd)) = normalize_stmt_for_binding(stmt, "", true) else {
                return Err(blocked(
                    "D02.2",
                    "SQL statement cannot be normalized for binding matching (unported AST)",
                ));
            };
            info.fuzzy_digest = fd;
            info.table_names = collect_table_names(stmt);
        }
        (info.fuzzy_digest.clone(), info.table_names.clone())
    } else {
        let Some((_, fd)) = normalize_stmt_for_binding(stmt, "", true) else {
            return Err(blocked(
                "D02.2",
                "SQL statement cannot be normalized for binding matching (unported AST)",
            ));
        };
        (fd, collect_table_names(stmt))
    };

    let exact_digest = normalize_stmt_for_binding(stmt, &current_db_lower, false).map(|(_, d)| d);
    let enable_fuzzy = vars.enable_fuzzy_binding;

    // 1. Session bindings take unconditional precedence over global bindings
    //    (Go `pkg/bindinfo/binding_match.go:82-84`).
    if has_session
        && let Some(sh) = session_handle
        && let SqlBindingLookup::Candidates {
            by_fuzzy,
            exact_fallback,
        } = sh.lookup_candidates(exact_digest.as_deref(), Some(&fuzzy_digest))
        && let Some(matched) = pick_best_binding_candidate(
            by_fuzzy,
            exact_fallback,
            &current_db_lower,
            &table_names,
            enable_fuzzy,
            SCOPE_SESSION,
        )?
    {
        return Ok(Some(matched));
    }

    // 2. Global bindings fallback (Go `pkg/bindinfo/binding_match.go:86-92`).
    let Some(accessor) = domain_accessor else {
        return Ok(None);
    };
    if !has_global {
        return Ok(None);
    }
    let lookup = accessor.sql_binding_candidates(exact_digest.as_deref(), Some(&fuzzy_digest));
    let (by_fuzzy, exact_fallback) = match lookup {
        SqlBindingLookup::None | SqlBindingLookup::CacheNotLoaded => return Ok(None),
        SqlBindingLookup::Candidates {
            by_fuzzy,
            exact_fallback,
        } => (by_fuzzy, exact_fallback),
    };

    let best = pick_best_binding_candidate(
        by_fuzzy,
        exact_fallback,
        &current_db_lower,
        &table_names,
        enable_fuzzy,
        SCOPE_GLOBAL,
    )?;
    if best.is_some() && !vars.binding_preloaded_from_storage {
        accessor.record_binding_cache_hit();
    }
    Ok(best)
}

// glue: shared leastWildcards candidate selector for session and global binding scopes
fn pick_best_binding_candidate(
    by_fuzzy: Vec<Arc<SqlBindingEntry>>,
    exact_fallback: Option<Arc<SqlBindingEntry>>,
    current_db_lower: &str,
    table_names: &[(String, String)],
    enable_fuzzy: bool,
    scope: &'static str,
) -> Result<Option<MatchedBinding>, Error> {
    let mut best: Option<MatchedBinding> = None;
    let mut least_wildcards = table_names.len() + 1;

    for entry in by_fuzzy {
        if !entry.is_binding_enabled() {
            continue;
        }
        let (num_wildcards, matched) =
            fuzzy_match_binding_table_name(current_db_lower, table_names, &entry.table_names);
        if !matched || (num_wildcards > 0 && !enable_fuzzy) {
            continue;
        }
        if num_wildcards >= least_wildcards {
            continue;
        }
        match prepare_entry_hints(&entry) {
            Ok(hints_set) => {
                least_wildcards = num_wildcards;
                best = Some(MatchedBinding {
                    entry,
                    hints_set,
                    scope,
                });
            }
            Err(CompiledBindingError::UnsupportedAst(msg)) => {
                return Err(unported_binding_ast_error(
                    &entry.bind_sql,
                    &format!("SQL binding uses unported AST: {msg}"),
                ));
            }
            Err(CompiledBindingError::InvalidHintOrSql(msg)) => {
                if WARNED_INVALID_BINDINGS
                    .lock()
                    .insert(format!("{scope}:{}", entry.sql_digest))
                {
                    let log_msg = if scope == SCOPE_SESSION {
                        "skipping invalid session SQL binding during hint compilation"
                    } else {
                        "skipping invalid mysql.bind_info row during hint compilation"
                    };
                    tidb_base::log_warn!(
                        log_msg,
                        "sqlDigest" => entry.sql_digest.as_str(),
                        "error" => msg.as_str(),
                    );
                }
            }
        }
    }

    if least_wildcards > 0
        && let Some(entry) = exact_fallback
        && entry.unported_ast
    {
        return Err(unported_binding_ast_error(
            &entry.bind_sql,
            "SQL binding uses an unported AST (mysql.bind_info)",
        ));
    }

    Ok(best)
}

/// Matches a prepared statement against enabled global SQL bindings for plan-cache keying.
///
/// Returns `(bind_sql, ignore_plan_cache)`.
// go: MatchSQLBindingForPlanCache L1
pub fn match_sql_binding_for_plan_cache(
    vars: &SessionVars,
    domain_accessor: Option<&dyn DomainAccessor>,
    stmt: &Stmt,
    info: &mut BindingMatchInfo,
) -> Result<(String, bool), Error> {
    match match_sql_binding(vars, domain_accessor, stmt, Some(info))? {
        Some(matched) => Ok((
            matched.entry.bind_sql.clone(),
            matched.hints_set.contain_table_hint(HintIgnorePlanCache),
        )),
        None => Ok((String::new(), false)),
    }
}
