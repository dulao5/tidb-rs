//! go-file: pkg/bindinfo/binding_match.go
//!
//! Global SQL binding hint preparation and matching (`D13.2`, `#832`).
//!
//! `tidb-domain` owns the KV loader and lock-free `BindInfoCache` snapshot; this module
//! compiles each candidate's `bind_sql` into a [`HintsSet`] lazily via
//! [`SqlBindingEntry::compiled_hints`] and scores candidates using Go's `leastWildcards`
//! precedence (`pkg/bindinfo/binding_cache.go:getFromMemory` +
//! `pkg/bindinfo/binding_match.go:matchSQLBinding`).

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock};

use parking_lot::Mutex;
use tidb_base::Error;
use tidb_base::blocked::{blocked, blocked_by};
use tidb_domain::BindingValidationOutcome;
use tidb_infoschema::InfoSchemaV2;
use tidb_infoschema::table::TableRef;
use tidb_model::{DBInfo, TableInfo};
use tidb_parser::ast::Stmt;
use tidb_parser::model::CIStr;
use tidb_parser::{ParseOptions, collect_table_names, normalize_stmt_for_binding};
use tidb_sessionctx::context::{
    CompiledBindingError, DomainAccessor, SqlBindingEntry, SqlBindingLookup,
};
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};

use crate::core::plan_cache_utils::{InfoSchemaLookup, NotResidentTarget, is_table_not_resident};
use crate::hint::{HintIgnorePlanCache, HintsSet, parse_hints_set};
use crate::planctx::PlanCtx;

/// Tracks `sql_digest` values whose `bind_sql` failed hint compilation so we log at most once.
static WARNED_INVALID_BINDINGS: LazyLock<Mutex<HashSet<String>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

/// Scope label matching Go `bindinfo.ScopeGlobal`.
pub const SCOPE_GLOBAL: &str = "global";

/// Scope label matching Go `bindinfo.ScopeSession`.
pub const SCOPE_SESSION: &str = "session";

/// Minimal read-only [`GlobalVarAccessor`] for isolated binding-load validation (`#1329`).
struct ValidationGlobalVarAccessor;

impl GlobalVarAccessor for ValidationGlobalVarAccessor {
    // glue: no-op GlobalVarAccessor for isolated binding validation
    fn get_global_sys_var(&self, _name: &str) -> Result<String, Error> {
        Err(tidb_base::errors::new("empty result"))
    }
    // glue: no-op GlobalVarAccessor for isolated binding validation
    fn set_global_sys_var_only(
        &mut self,
        _name: &str,
        _val: &str,
        _update_local: bool,
    ) -> Result<(), Error> {
        Ok(())
    }
    // glue: no-op GlobalVarAccessor for isolated binding validation
    fn get_tidb_table_value(&self, _name: &str) -> Result<String, Error> {
        Err(tidb_base::errors::new("empty result"))
    }
    // glue: no-op GlobalVarAccessor for isolated binding validation
    fn set_tidb_table_value(
        &mut self,
        _name: &str,
        _val: &str,
        _comment: &str,
    ) -> Result<(), Error> {
        Ok(())
    }
}

/// Overlay [`InfoSchemaLookup`] checking asynchronously preloaded [`TableRef`]s ahead of
/// `InfoSchemaV2`'s resident SIEVE cache so SIEVE-evicted valid tables are never falsely dropped.
struct BindingValidationLookup<'a> {
    is: &'a InfoSchemaV2,
    by_name: &'a HashMap<(String, String), TableRef>,
    by_id: &'a HashMap<i64, TableRef>,
}

impl InfoSchemaLookup for BindingValidationLookup<'_> {
    // glue: InfoSchemaLookup::table_by_name with async-preloaded overlay
    fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
        if !self.by_name.is_empty()
            && let Some(t) = self.by_name.get(&(schema.l.clone(), table.l.clone()))
        {
            return Ok(Arc::clone(t.meta()));
        }
        InfoSchemaLookup::table_by_name(self.is, schema, table)
    }

    // glue: borrowed TableByName with async-preloaded overlay
    fn with_table_by_name(
        &self,
        schema: &CIStr,
        table: &CIStr,
        f: &mut dyn FnMut(&TableInfo),
    ) -> Result<(), Error> {
        if !self.by_name.is_empty()
            && let Some(t) = self.by_name.get(&(schema.l.clone(), table.l.clone()))
        {
            f(t.meta());
            return Ok(());
        }
        self.is.with_table_by_name(schema, table, f)
    }

    // glue: InfoSchemaLookup::full_table_by_name with async-preloaded overlay
    fn full_table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Option<TableRef>, Error> {
        if !self.by_name.is_empty()
            && let Some(t) = self.by_name.get(&(schema.l.clone(), table.l.clone()))
        {
            return Ok(Some(Arc::clone(t)));
        }
        self.is.full_table_by_name(schema, table)
    }

    // glue: InfoSchemaLookup::table_by_id with async-preloaded overlay
    fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        if let Some(t) = self.by_id.get(&id) {
            return Ok(Some(Arc::clone(t.meta())));
        }
        InfoSchemaLookup::table_by_id(self.is, id)
    }

    // glue: borrowed TableByID with async-preloaded overlay
    fn with_table_by_id(
        &self,
        id: i64,
        f: &mut dyn FnMut(Option<&Arc<TableInfo>>),
    ) -> Result<(), Error> {
        if let Some(t) = self.by_id.get(&id) {
            f(Some(t.meta()));
            return Ok(());
        }
        self.is.with_table_by_id(id, f)
    }

    // glue: InfoSchemaLookup::full_table_by_id with async-preloaded overlay
    fn full_table_by_id(&self, id: i64) -> Result<Option<TableRef>, Error> {
        if let Some(t) = self.by_id.get(&id) {
            return Ok(Some(Arc::clone(t)));
        }
        self.is.full_table_by_id(id)
    }

    // glue: InfoSchemaLookup::find_table_by_tbl_or_part_id delegation
    fn find_table_by_tbl_or_part_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        if let Some(t) = self.by_id.get(&id) {
            return Ok(Some(Arc::clone(t.meta())));
        }
        self.is.find_table_by_tbl_or_part_id(id)
    }

    // glue: InfoSchemaLookup::schema_name_by_id delegation
    fn schema_name_by_id(&self, id: i64) -> Option<CIStr> {
        self.is.schema_name_by_id(id)
    }

    // glue: InfoSchemaLookup::schema_by_id delegation
    fn schema_by_id(&self, id: i64) -> Option<Arc<DBInfo>> {
        self.is.schema_by_id(id)
    }

    // glue: InfoSchemaLookup::schema_meta_version delegation
    fn schema_meta_version(&self) -> i64 {
        self.is.schema_meta_version()
    }

    // glue: InfoSchemaLookup::has_temporary_table (load validation never sees session temp tables)
    fn has_temporary_table(&self) -> bool {
        false
    }

    // glue: InfoSchemaLookup::snapshot returning owned overlay for subquery/view sub-plans
    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(OwnedBindingValidationLookup {
            is: self.is.snapshot(),
            by_name: self.by_name.clone(),
            by_id: self.by_id.clone(),
        })
    }
}

/// Owned snapshot counterpart of [`BindingValidationLookup`] returned by `InfoSchemaLookup::snapshot`.
struct OwnedBindingValidationLookup {
    is: Arc<dyn InfoSchemaLookup>,
    by_name: HashMap<(String, String), TableRef>,
    by_id: HashMap<i64, TableRef>,
}

impl InfoSchemaLookup for OwnedBindingValidationLookup {
    // glue: owned InfoSchemaLookup::table_by_name with async-preloaded overlay
    fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
        if !self.by_name.is_empty()
            && let Some(t) = self.by_name.get(&(schema.l.clone(), table.l.clone()))
        {
            return Ok(Arc::clone(t.meta()));
        }
        self.is.table_by_name(schema, table)
    }

    // glue: owned borrowed TableByName with async-preloaded overlay
    fn with_table_by_name(
        &self,
        schema: &CIStr,
        table: &CIStr,
        f: &mut dyn FnMut(&TableInfo),
    ) -> Result<(), Error> {
        if !self.by_name.is_empty()
            && let Some(t) = self.by_name.get(&(schema.l.clone(), table.l.clone()))
        {
            f(t.meta());
            return Ok(());
        }
        self.is.with_table_by_name(schema, table, f)
    }

    // glue: owned InfoSchemaLookup::full_table_by_name with async-preloaded overlay
    fn full_table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Option<TableRef>, Error> {
        if !self.by_name.is_empty()
            && let Some(t) = self.by_name.get(&(schema.l.clone(), table.l.clone()))
        {
            return Ok(Some(Arc::clone(t)));
        }
        self.is.full_table_by_name(schema, table)
    }

    // glue: owned InfoSchemaLookup::table_by_id with async-preloaded overlay
    fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        if let Some(t) = self.by_id.get(&id) {
            return Ok(Some(Arc::clone(t.meta())));
        }
        self.is.table_by_id(id)
    }

    // glue: owned borrowed TableByID with async-preloaded overlay
    fn with_table_by_id(
        &self,
        id: i64,
        f: &mut dyn FnMut(Option<&Arc<TableInfo>>),
    ) -> Result<(), Error> {
        if let Some(t) = self.by_id.get(&id) {
            f(Some(t.meta()));
            return Ok(());
        }
        self.is.with_table_by_id(id, f)
    }

    // glue: owned InfoSchemaLookup::full_table_by_id with async-preloaded overlay
    fn full_table_by_id(&self, id: i64) -> Result<Option<TableRef>, Error> {
        if let Some(t) = self.by_id.get(&id) {
            return Ok(Some(Arc::clone(t)));
        }
        self.is.full_table_by_id(id)
    }

    // glue: owned InfoSchemaLookup::find_table_by_tbl_or_part_id delegation
    fn find_table_by_tbl_or_part_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        if let Some(t) = self.by_id.get(&id) {
            return Ok(Some(Arc::clone(t.meta())));
        }
        self.is.find_table_by_tbl_or_part_id(id)
    }

    // glue: owned InfoSchemaLookup::schema_name_by_id delegation
    fn schema_name_by_id(&self, id: i64) -> Option<CIStr> {
        self.is.schema_name_by_id(id)
    }

    // glue: owned InfoSchemaLookup::schema_by_id delegation
    fn schema_by_id(&self, id: i64) -> Option<Arc<DBInfo>> {
        self.is.schema_by_id(id)
    }

    // glue: owned InfoSchemaLookup::schema_meta_version delegation
    fn schema_meta_version(&self) -> i64 {
        self.is.schema_meta_version()
    }

    // glue: owned InfoSchemaLookup::has_temporary_table
    fn has_temporary_table(&self) -> bool {
        false
    }

    // glue: owned InfoSchemaLookup::snapshot
    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(Self {
            is: self.is.snapshot(),
            by_name: self.by_name.clone(),
            by_id: self.by_id.clone(),
        })
    }
}

/// Validates a loaded global binding entry against `InfoSchemaV2`, mirroring Go
/// `pkg/bindinfo/binding.go:prepareHints` (`#1329`):
/// - `"deleted"` rows pass immediately (Go `binding.go:142`).
/// - Parses `bind_sql` and compiles hints (`prepare_entry_hints`), escalating invalid-hint
///   warnings to errors when `hints_str` is empty (`binding.go:177-179`).
/// - When `is_opt` is `Some`, `!entry.is_universal`, and `bind_sql` contains no `?` parameter
///   markers (`binding.go:160-169`), validates `bind_sql` via synchronous `optimize_stmt_for_explain`
///   with an isolated `SessionVars` (`use_plan_baselines = false`, `in_restricted_sql = true`,
///   `explain_non_evaled_sub_query = true`, `stats_load_sync_wait = 0`, `eval_subquery_first_row = None`,
///   `stats_handle = None`) so subqueries are never executed and stats sync-load never waits.
/// - Recovers panics as [`BindingValidationOutcome::Invalid`] (`binding.go:135-139`).
/// - Keeps unported `blocked-by:*` AST/features as [`BindingValidationOutcome::Valid`] so valid
///   Go bindings (e.g. DML bindings under `D09.15`) are not falsely hidden.
// glue: load-time prepareHints + EXPLAIN plan validation hook invoked by tidb-domain (#1329)
pub fn validate_binding_entry_for_load(
    entry: &SqlBindingEntry,
    is_opt: Option<&InfoSchemaV2>,
    preloaded_by_name: &HashMap<(String, String), TableRef>,
    preloaded_by_id: &HashMap<i64, TableRef>,
) -> BindingValidationOutcome {
    if entry.status == "deleted" {
        return BindingValidationOutcome::Valid;
    }

    let res = tidb_base::panic_guard::catch_unwind_silent(std::panic::AssertUnwindSafe(|| {
        if entry.unported_ast {
            return BindingValidationOutcome::Valid;
        }
        let parse_opts =
            ParseOptions::default().with_charsets("utf8mb4", &entry.charset, &entry.collation);
        let parsed = match tidb_parser::parse(&entry.bind_sql, &parse_opts) {
            Ok(p) => p,
            Err(pe) => {
                return BindingValidationOutcome::Invalid(tidb_parser::format_parse_error(
                    &entry.bind_sql,
                    &pe,
                ));
            }
        };
        if parsed.stmts.len() != 1 {
            return BindingValidationOutcome::Invalid(
                tidb_base::terror::ClassParser.new_std(tidb_base::errno::ErrSyntax),
            );
        }
        let mut stmt = parsed.stmts.into_iter().next().expect("1 stmt");
        if matches!(stmt, Stmt::Unported(_)) {
            return BindingValidationOutcome::Valid;
        }

        match prepare_entry_hints(entry) {
            Ok(_) => {}
            Err(CompiledBindingError::UnsupportedAst(_)) => {
                return BindingValidationOutcome::Valid;
            }
            Err(CompiledBindingError::InvalidHintOrSql(msg)) => {
                return BindingValidationOutcome::Invalid(tidb_base::errors::new(msg));
            }
        }

        let Some(is) = is_opt else {
            return BindingValidationOutcome::Valid;
        };
        if entry.is_universal || crate::session_binding::stmt_has_param_marker(&stmt) {
            return BindingValidationOutcome::Valid;
        }

        let mut vars = SessionVars::new(Box::new(ValidationGlobalVarAccessor));
        vars.use_plan_baselines = false;
        vars.in_restricted_sql = true;
        vars.explain_non_evaled_sub_query = true;
        vars.state.stats_load_sync_wait = 0;
        vars.current_db = entry.default_db.clone();
        vars.stmt_ctx_mut().in_explain_stmt = true;
        vars.stmt_ctx_mut().in_explain_analyze_stmt = false;

        let ev = es::new_eval_context(vec![]);
        let expr_ctx = es::new_expr_context(vec![es::with_eval_ctx(ev)]);
        let mut pctx = PlanCtx::new(&mut vars, expr_ctx);
        pctx.has_dirty_content = Some(Arc::new(|_| false));
        pctx.eval_subquery_first_row = None;
        pctx.stats_handle = None;

        let lookup = BindingValidationLookup {
            is,
            by_name: preloaded_by_name,
            by_id: preloaded_by_id,
        };
        let mut node = crate::core::resolve::new_node_w(&mut stmt);
        match crate::optimize::optimize_stmt_for_explain(
            &mut pctx,
            &mut node,
            &lookup,
            Some(&lookup),
        ) {
            Ok(_) => BindingValidationOutcome::Valid,
            Err(err) => {
                if let Some(target) = is_table_not_resident(&err) {
                    match target {
                        NotResidentTarget::ByName { schema, table, .. } => {
                            BindingValidationOutcome::NotResidentByName { schema, table }
                        }
                        NotResidentTarget::ById { table_id, .. } => {
                            BindingValidationOutcome::NotResidentById { table_id }
                        }
                    }
                } else if blocked_by(&err).is_some() {
                    BindingValidationOutcome::Valid
                } else {
                    BindingValidationOutcome::Invalid(err)
                }
            }
        }
    }));

    match res {
        Ok(outcome) => outcome,
        Err(payload) => {
            let msg = if let Some(s) = payload.downcast_ref::<&str>() {
                (*s).to_owned()
            } else if let Some(s) = payload.downcast_ref::<String>() {
                s.clone()
            } else {
                "unknown panic".to_owned()
            };
            BindingValidationOutcome::Invalid(tidb_base::errors::new(format!(
                "panic when preparing hints for binding {}, panic: {msg}",
                entry.bind_sql
            )))
        }
    }
}

/// Registers the planner's hint compiler and load-time validator with `tidb-domain` so
/// `mysql.bind_info` rows populate `compiled_hints`/`compiled_id` and skip invalid bindings
/// (e.g. dropped tables) on load, mirroring Go `newBinding` calling `prepareHints` (`#1329`).
// glue: N0 inversion hook registering validate_binding_entry_for_load with tidb-domain
pub fn register_binding_hint_preparer() {
    tidb_domain::set_prepare_binding_hints(validate_binding_entry_for_load);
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
