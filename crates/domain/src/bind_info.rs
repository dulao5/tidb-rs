//! Direct read-only KV loader and in-memory cache for `mysql.bind_info` (`D13.2`, `#832`).
//!
//! Scans `mysql.bind_info` directly from TiKV via `Storage` + `InfoCache` + `MetaReadPolicy`
//! (mirroring [`crate::stats_kv`]), reconciles rows by `(update_time, create_time)` order,
//! and serves lock-free candidate lookups through
//! [`DomainAccessor::sql_binding_candidates`](tidb_sessionctx::context::DomainAccessor::sql_binding_candidates).

use std::cmp::Ordering as CmpOrdering;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, OnceLock};
use std::time::Duration;

use parking_lot::{Mutex, RwLock};
use tidb_base::Error;
use tidb_base::gostd::time::{Location, parse_duration, utc};
use tidb_base::mysql::has_pri_key_flag;
use tidb_infoschema::InfoCache;
use tidb_infoschema::infoschema_v2::Ctx;
use tidb_kv::kv::Storage;
use tidb_kv::txn_scope_var::GlobalTxnScope;
use tidb_model::{ColumnInfo, TableInfo};
use tidb_parser::ast::Stmt;
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_parser::{
    ParseOptions, collect_table_names, digest_normalized, normalize_stmt_for_binding,
};
use tidb_sessionctx::context::{SqlBindingEntry, SqlBindingLookup};
use tidb_tablecodec::tablecodec as tc;
use tidb_types::datum::{Datum, KindBytes, KindMysqlTime, KindString};
use tidb_types::time::Time;

use crate::meta_policy::{MetaReadPolicy, MetaReadTier};

/// Default refresh period for `mysql.bind_info` (`config.performance.bind_info_lease`).
pub const DEFAULT_BIND_INFO_LEASE: Duration = Duration::from_secs(3);

/// Builtin lock row stored in `mysql.bind_info` (`pkg/bindinfo/global_handle.go`).
pub const BUILTIN_PSEUDO_SQL_FOR_BIND_LOCK: &str = "builtin_pseudo_sql_for_bind_lock";

/// Cooperative yield stride during KV range scans so 2-thread `ControlRuntime` workers
/// stay responsive for `mdl_check_loop` and `/health`.
const YIELD_STRIDE: usize = 256;

/// Tracks `sql_digest` values for which an unparsable `mysql.bind_info` row has already
/// emitted a warning, so periodic `bind_info_lease` reloads log each bad row once.
static WARNED_UNPARSABLE_BINDINGS: LazyLock<Mutex<HashSet<String>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

enum ParsedBindingSql {
    Ok {
        fuzzy_digest: String,
        table_names: Vec<(String, String)>,
    },
    UnportedAst,
    ParseError,
}

// glue: parse a binding SQL string into (fuzzy_digest, table_names) without rewriting empty CTE schemas
fn parse_fuzzy_binding(sql: &str, opts: &ParseOptions) -> ParsedBindingSql {
    let Ok(parsed) = tidb_parser::parse(sql, opts) else {
        return ParsedBindingSql::ParseError;
    };
    if parsed.stmts.len() != 1 {
        return ParsedBindingSql::ParseError;
    }
    let stmt = &parsed.stmts[0];
    if matches!(stmt, Stmt::Unported(_)) {
        return ParsedBindingSql::UnportedAst;
    }
    let Some((_, fuzzy_digest)) = normalize_stmt_for_binding(stmt, "", true) else {
        return ParsedBindingSql::UnportedAst;
    };
    let table_names = collect_table_names(stmt);
    ParsedBindingSql::Ok {
        fuzzy_digest,
        table_names,
    }
}

/// Parses `config.performance.bind_info_lease` (Go duration string).
///
/// Mirrors Go's `config.toml` / `BindInfoLease`: non-positive values disable the periodic
/// loop (`None`); invalid strings fall back to [`DEFAULT_BIND_INFO_LEASE`].
// glue: parse performance.bind_info_lease duration
pub fn parse_bind_info_lease(raw: &str) -> Option<Duration> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Some(DEFAULT_BIND_INFO_LEASE);
    }
    match parse_duration(trimmed) {
        Ok(nanos) if nanos <= 0 => None,
        Ok(nanos) => Some(Duration::from_nanos(nanos as u64)),
        Err(_) => Some(DEFAULT_BIND_INFO_LEASE),
    }
}

/// One decoded row from `mysql.bind_info`.
#[derive(Clone, Debug, Default)]
pub struct BindInfoRow {
    pub original_sql: String,
    pub bind_sql: String,
    pub default_db: String,
    pub status: String,
    pub create_time: Time,
    pub update_time: Time,
    pub charset: String,
    pub collation: String,
    pub source: String,
    pub sql_digest: String,
    pub plan_digest: String,
}

/// Canonical fingerprint of surviving non-deleted bindings so unchanged periodic reloads keep
/// the existing [`BindInfoSnapshot`] (and its lazily compiled `HintsSet` caches).
type SnapshotFingerprint = Vec<(
    String,
    String,
    String,
    String,
    String,
    String,
    Vec<u8>,
    Vec<u8>,
    String,
    String,
    String,
    String,
)>;

/// Immutable snapshot of global SQL bindings from `mysql.bind_info`.
#[derive(Clone, Debug, Default)]
pub struct BindInfoSnapshot {
    /// Exact normalized binding digests (`mysql.bind_info.sql_digest` or
    /// `DigestNormalized(original_sql)`) -> surviving enabled non-universal entry.
    exact_entries: HashMap<String, Arc<SqlBindingEntry>>,
    /// Fuzzy digest (`RestoreWithoutDB` + `NormalizeDigestForBinding`) -> enabled entries.
    fuzzy_entries: HashMap<String, Vec<Arc<SqlBindingEntry>>>,
    /// All surviving non-`"deleted"` global bindings (including `"disabled"`), sorted descending
    /// by `(update_time, create_time)` for `SHOW GLOBAL BINDINGS` (`pkg/executor/show.go:343-350`).
    all_entries: Vec<Arc<SqlBindingEntry>>,
    /// Number of surviving enabled binding rows in this snapshot.
    enabled_count: usize,
    /// Raw count of rows in `mysql.bind_info` whose `status` is `"enabled"` or `"using"`
    /// (`SELECT count(*) FROM mysql.bind_info WHERE status = 'enabled' OR status = 'using'`).
    raw_enabled_table_count: i64,
    /// Approximate memory bytes of cached bindings matching Go `Binding.size()`.
    mem_usage: i64,
    /// Sorted canonical metadata fingerprint of surviving non-deleted rows.
    fingerprint: SnapshotFingerprint,
}

impl BindInfoSnapshot {
    /// Builds a snapshot from raw rows scanned out of `mysql.bind_info`.
    ///
    /// Reconciles multiple rows per `(sql_digest, bind_sql)` in `(update_time, create_time)`
    /// ascending order (mirroring Go's `LoadFromStorageToCache` + `merge` +
    /// `removeDeletedBindings`), keeping all non-`"deleted"` rows in [`Self::all_bindings`] and
    /// indexing rows whose final status is `"enabled"` or `"using"` for plan matching.
    // glue: reconcile mysql.bind_info rows into an immutable lookup snapshot
    pub fn from_rows(mut rows: Vec<BindInfoRow>) -> Self {
        let raw_enabled_table_count = rows
            .iter()
            .filter(|r| is_binding_enabled(&r.status))
            .count() as i64;
        rows.sort_by(|a, b| {
            let u = compare_time(&a.update_time, &b.update_time);
            if u != CmpOrdering::Equal {
                return u;
            }
            compare_time(&a.create_time, &b.create_time)
        });

        // Reconcile per `(effective_digest, bind_sql)` in ascending `(update_time, create_time)`
        // order: a newer `deleted` / `disabled` row replaces an older `enabled` row and vice
        // versa (Go `merge` compares `UpdateTime >= 0` on matching bindings).
        let mut latest: HashMap<(String, String), (String, BindInfoRow)> = HashMap::new();
        for row in rows {
            if row.original_sql == BUILTIN_PSEUDO_SQL_FOR_BIND_LOCK
                || row.source.eq_ignore_ascii_case("builtin")
                || row.status.eq_ignore_ascii_case("builtin")
            {
                continue;
            }
            let effective_digest = if !row.sql_digest.is_empty() {
                row.sql_digest.clone()
            } else if !row.original_sql.is_empty() {
                digest_normalized(&row.original_sql).string().to_owned()
            } else {
                continue;
            };
            let key = (effective_digest.clone(), row.bind_sql.clone());
            match latest.get(&key) {
                Some((_, prev))
                    if compare_time(&row.update_time, &prev.update_time) == CmpOrdering::Less => {}
                _ => {
                    latest.insert(key, (effective_digest, row));
                }
            }
        }

        // Deterministic ascending ordering of surviving non-deleted rows (Go
        // LoadFromStorageToCache + removeDeletedBindings orders by update_time, create_time;
        // break ties by effective_digest, bind_sql).
        let mut surviving: Vec<(String, BindInfoRow)> = latest
            .into_values()
            .filter(|(_, r)| r.status != "deleted")
            .collect();
        surviving.sort_by(|(da, a), (db, b)| {
            let u = compare_time(&a.update_time, &b.update_time);
            if u != CmpOrdering::Equal {
                return u;
            }
            let c = compare_time(&a.create_time, &b.create_time);
            if c != CmpOrdering::Equal {
                return c;
            }
            (da, &a.bind_sql).cmp(&(db, &b.bind_sql))
        });

        let mut exact_entries: HashMap<String, Arc<SqlBindingEntry>> = HashMap::new();
        let mut fuzzy_entries: HashMap<String, Vec<Arc<SqlBindingEntry>>> = HashMap::new();
        let mut all_entries: Vec<Arc<SqlBindingEntry>> = Vec::with_capacity(surviving.len());
        let mut fingerprint: SnapshotFingerprint = Vec::with_capacity(surviving.len());
        let mut enabled_count = 0usize;

        for (effective_digest, row) in surviving {
            // Go global_handle.go:556-562: map "using" -> "enabled", lowercase Db.
            let status = if row.status == "using" {
                "enabled".to_owned()
            } else {
                row.status
            };
            let default_db = row.default_db.to_lowercase();
            let enabled = is_binding_enabled(&status);

            fingerprint.push((
                effective_digest.clone(),
                row.sql_digest.clone(),
                row.original_sql.clone(),
                row.bind_sql.clone(),
                default_db.clone(),
                status.clone(),
                row.create_time.string(),
                row.update_time.string(),
                row.charset.clone(),
                row.collation.clone(),
                row.source.clone(),
                row.plan_digest.clone(),
            ));

            let mut is_universal = default_db == "*";
            let (fuzzy_digest, table_names, unported_ast) = if enabled {
                let parse_opts =
                    ParseOptions::default().with_charsets("utf8mb4", &row.charset, &row.collation);
                // Keep parsed schemas verbatim (no default_db rewrite): Go's CollectTableNames
                // leaves CTE references with schema "" so a CTE binding matches from any DB.
                let parsed = match parse_fuzzy_binding(&row.bind_sql, &parse_opts) {
                    ParsedBindingSql::Ok {
                        fuzzy_digest,
                        table_names,
                    } => Ok((fuzzy_digest, table_names)),
                    first_err => match parse_fuzzy_binding(&row.original_sql, &parse_opts) {
                        ParsedBindingSql::Ok {
                            fuzzy_digest,
                            table_names,
                        } => {
                            // `original_sql` parsed cleanly but `bind_sql` did not: keep `unported_ast`
                            // accurate so planner can skip Go-invalid `bind_sql` vs fail-closed unported AST.
                            let unported = matches!(first_err, ParsedBindingSql::UnportedAst);
                            Err((Some((fuzzy_digest, table_names)), unported))
                        }
                        second_err => {
                            let unported = matches!(first_err, ParsedBindingSql::UnportedAst)
                                || matches!(second_err, ParsedBindingSql::UnportedAst);
                            Err((None, unported))
                        }
                    },
                };

                match parsed {
                    Ok((fd, tbls)) => {
                        if tbls.iter().any(|(s, _)| s == "*") {
                            is_universal = true;
                        }
                        (fd, tbls, false)
                    }
                    Err((Some((fd, tbls)), unported)) => {
                        if tbls.iter().any(|(s, _)| s == "*") {
                            is_universal = true;
                        }
                        (fd, tbls, unported)
                    }
                    Err((None, unported)) => {
                        if row.original_sql.contains("`*` .") {
                            is_universal = true;
                        }
                        if WARNED_UNPARSABLE_BINDINGS
                            .lock()
                            .insert(effective_digest.clone())
                        {
                            tidb_base::log_warn!(
                                "failed to parse mysql.bind_info row for fuzzy matching; falling back to exact digest",
                                "sqlDigest" => effective_digest.as_str(),
                                "defaultDB" => default_db.as_str(),
                                "isUniversal" => is_universal,
                            );
                        }
                        (String::new(), Vec::new(), unported)
                    }
                }
            } else {
                (String::new(), Vec::new(), false)
            };

            let entry = Arc::new(SqlBindingEntry {
                original_sql: row.original_sql,
                bind_sql: row.bind_sql,
                default_db,
                status,
                create_time: row.create_time,
                update_time: row.update_time,
                charset: row.charset,
                collation: row.collation,
                source: row.source,
                sql_digest: effective_digest.clone(),
                raw_sql_digest: row.sql_digest,
                plan_digest: row.plan_digest,
                fuzzy_digest: fuzzy_digest.clone(),
                table_names,
                is_universal,
                unported_ast,
                invalid: std::sync::atomic::AtomicBool::new(false),
                compiled_hints: OnceLock::new(),
            });

            if enabled {
                enabled_count += 1;
                if !fuzzy_digest.is_empty() {
                    fuzzy_entries
                        .entry(fuzzy_digest)
                        .or_default()
                        .push(Arc::clone(&entry));
                }
                if !is_universal {
                    exact_entries.insert(effective_digest, Arc::clone(&entry));
                }
            }
            all_entries.push(entry);
        }

        // Go `ShowExec.fetchShowBind` (`pkg/executor/show.go:343-350`): sort descending by
        // `(UpdateTime, CreateTime)`.
        all_entries.sort_by(|a, b| {
            let u = compare_time(&b.update_time, &a.update_time);
            if u != CmpOrdering::Equal {
                return u;
            }
            let c = compare_time(&b.create_time, &a.create_time);
            if c != CmpOrdering::Equal {
                return c;
            }
            (&a.sql_digest, &a.bind_sql).cmp(&(&b.sql_digest, &b.bind_sql))
        });

        // Go `Binding.size()` (`pkg/bindinfo/binding.go:234-237`):
        // `len(OriginalSQL) + len(Db) + len(BindSQL) + len(Status) + 2*sizeof(types.Time) + len(Charset) + len(Collation) + len(ID)`.
        // Go `types.Time` is 16 bytes (one uint64 coreTime + uint8 fsp + padding).
        const GO_TYPES_TIME_SIZE: usize = 16;
        let mem_usage: i64 = all_entries
            .iter()
            .filter(|e| is_binding_enabled(&e.status))
            .map(|e| {
                (e.original_sql.len()
                    + e.default_db.len()
                    + e.bind_sql.len()
                    + e.status.len()
                    + 2 * GO_TYPES_TIME_SIZE
                    + e.charset.len()
                    + e.collation.len()
                    + e.sql_digest.len()) as i64
            })
            .sum();

        Self {
            exact_entries,
            fuzzy_entries,
            all_entries,
            enabled_count,
            raw_enabled_table_count,
            mem_usage,
            fingerprint,
        }
    }

    /// Number of enabled global bindings in this snapshot.
    // glue: diagnostic count of enabled bindings
    pub fn enabled_count(&self) -> usize {
        self.enabled_count
    }

    /// Raw count of `mysql.bind_info` rows with `status IN ('enabled', 'using')`.
    // glue: SHOW BINDING_CACHE STATUS bindings_in_table count
    pub fn raw_enabled_table_count(&self) -> i64 {
        self.raw_enabled_table_count
    }

    /// Approximate memory usage in bytes of cached enabled bindings (Go `Binding.size()`).
    // glue: SHOW BINDING_CACHE STATUS memory_usage bytes
    pub fn mem_usage(&self) -> i64 {
        self.mem_usage
    }

    /// All surviving non-`"deleted"` global bindings sorted descending by
    /// `(update_time, create_time)` (mirrors `BindHandle().GetAllGlobalBindings()` +
    /// `ShowExec.fetchShowBind`'s `sort.Slice`).
    // glue: list all non-deleted global bindings for SHOW GLOBAL BINDINGS
    pub fn all_bindings(&self) -> Vec<Arc<SqlBindingEntry>> {
        self.all_entries.clone()
    }

    /// Returns candidate enabled global bindings matching `fuzzy_digest` (and an optional
    /// exact-digest entry for fail-closed handling when `bind_sql` used an unported AST).
    // glue: candidate lookup for planner bindinfo matching
    pub fn candidates(
        &self,
        exact_digest: Option<&str>,
        fuzzy_digest: Option<&str>,
    ) -> SqlBindingLookup {
        if self.exact_entries.is_empty() && self.fuzzy_entries.is_empty() {
            return SqlBindingLookup::None;
        }
        let by_fuzzy = fuzzy_digest
            .and_then(|fd| self.fuzzy_entries.get(fd))
            .cloned()
            .unwrap_or_default();
        let exact_fallback = exact_digest
            .and_then(|ed| self.exact_entries.get(ed))
            .cloned();
        if by_fuzzy.is_empty() && exact_fallback.is_none() {
            SqlBindingLookup::None
        } else {
            SqlBindingLookup::Candidates {
                by_fuzzy,
                exact_fallback,
            }
        }
    }

    /// Returns `true` if any enabled global binding matches the statement.
    // glue: convenience matcher used by domain unit tests
    pub fn matches(
        &self,
        exact_digest: Option<&str>,
        fuzzy_digest: Option<&str>,
        current_db: &str,
        stmt_tables: &[(String, String)],
        enable_fuzzy_binding: bool,
    ) -> bool {
        if self.exact_entries.is_empty() && self.fuzzy_entries.is_empty() {
            return false;
        }
        if let Some(fd) = fuzzy_digest
            && let Some(entries) = self.fuzzy_entries.get(fd)
        {
            let current_db_lower = current_db.to_lowercase();
            for entry in entries {
                if entry.is_universal && !enable_fuzzy_binding {
                    continue;
                }
                if fuzzy_match_binding_table_name(
                    &current_db_lower,
                    stmt_tables,
                    &entry.table_names,
                ) {
                    return true;
                }
            }
        }
        if let Some(ed) = exact_digest
            && self.exact_entries.contains_key(ed)
        {
            return true;
        }
        false
    }
}

/// Thread-safe cache of the latest [`BindInfoSnapshot`] loaded from `mysql.bind_info`.
#[derive(Default)]
pub struct BindInfoCache {
    snapshot: RwLock<Arc<BindInfoSnapshot>>,
    loaded: AtomicBool,
}

impl BindInfoCache {
    /// Creates an unloaded [`BindInfoCache`].
    // glue: construct unloaded BindInfoCache
    pub fn new() -> Self {
        Self {
            snapshot: RwLock::new(Arc::new(BindInfoSnapshot::default())),
            loaded: AtomicBool::new(false),
        }
    }

    /// Returns `true` once at least one [`BindInfoSnapshot`] has been successfully stored.
    // glue: track whether initial mysql.bind_info load has succeeded
    pub fn is_loaded(&self) -> bool {
        self.loaded.load(Ordering::Acquire)
    }

    /// Replaces the active snapshot atomically and marks the cache as loaded.
    ///
    /// When the new snapshot has the exact same surviving enabled rows as the currently cached
    /// snapshot, the previous `Arc<BindInfoSnapshot>` is retained so lazily compiled `HintsSet`
    /// entries survive steady-state `bind_info_lease` reloads.
    // glue: swap BindInfoCache snapshot (preserving compiled hints when unchanged)
    pub fn store(&self, snapshot: BindInfoSnapshot) {
        let mut guard = self.snapshot.write();
        if !self.loaded.load(Ordering::Relaxed)
            || guard.fingerprint != snapshot.fingerprint
            || guard.raw_enabled_table_count != snapshot.raw_enabled_table_count
        {
            *guard = Arc::new(snapshot);
        }
        self.loaded.store(true, Ordering::Release);
    }

    /// Returns the currently loaded [`BindInfoSnapshot`].
    // glue: load current BindInfoSnapshot
    pub fn load(&self) -> Arc<BindInfoSnapshot> {
        Arc::clone(&self.snapshot.read())
    }

    /// Returns `true` if at least one enabled global binding is currently loaded.
    // glue: fast-path non-empty check
    pub fn has_any(&self) -> bool {
        self.load().enabled_count > 0
    }

    /// Returns all surviving non-`"deleted"` global bindings sorted descending by
    /// `(update_time, create_time)` for `SHOW GLOBAL BINDINGS`.
    // glue: synchronous list of all non-deleted global bindings
    pub fn all_bindings(&self) -> Vec<Arc<SqlBindingEntry>> {
        self.load().all_bindings()
    }

    /// Looks up candidate enabled bindings in the latest loaded snapshot.
    // glue: synchronous candidate lookup called by DomainAccessor::sql_binding_candidates
    pub fn candidates(
        &self,
        exact_digest: Option<&str>,
        fuzzy_digest: Option<&str>,
    ) -> SqlBindingLookup {
        self.load().candidates(exact_digest, fuzzy_digest)
    }

    /// Matches a statement against the latest loaded snapshot.
    // glue: synchronous match helper used by domain unit tests
    pub fn matches(
        &self,
        exact_digest: Option<&str>,
        fuzzy_digest: Option<&str>,
        current_db: &str,
        stmt_tables: &[(String, String)],
        enable_fuzzy_binding: bool,
    ) -> bool {
        self.load().matches(
            exact_digest,
            fuzzy_digest,
            current_db,
            stmt_tables,
            enable_fuzzy_binding,
        )
    }
}

/// Scans `mysql.bind_info` directly from TiKV at a consistent snapshot (decoding `TIMESTAMP`
/// columns in UTC) and builds a [`BindInfoSnapshot`].
///
/// Returns `Ok(None)` when `InfoSchema` is not initialized or `mysql.bind_info` does not
/// exist in the schema (e.g. stripped mock stores in unrelated unit tests) without opening a
/// KV snapshot.
// glue: direct-KV full scan of mysql.bind_info (UTC convenience wrapper)
pub async fn load_bind_info_snapshot(
    store: &Arc<dyn Storage>,
    info_cache: &InfoCache,
    policy: &MetaReadPolicy,
) -> Result<Option<BindInfoSnapshot>, Error> {
    let loc = utc();
    load_bind_info_snapshot_with_loc(store, info_cache, policy, &loc).await
}

/// Like [`load_bind_info_snapshot`], decoding `mysql.bind_info` `TIMESTAMP(3)` columns in `loc`
/// (Go's pooled internal `do.sysSessionPool` session timezone latched once via
/// `loadCommonGlobalVariablesIfNeeded` / `CommonGlobalLoaded`).
// glue: direct-KV full scan of mysql.bind_info with explicit timestamp Location
pub async fn load_bind_info_snapshot_with_loc(
    store: &Arc<dyn Storage>,
    info_cache: &InfoCache,
    policy: &MetaReadPolicy,
    loc: &Arc<Location>,
) -> Result<Option<BindInfoSnapshot>, Error> {
    let Some(is) = info_cache.get_latest() else {
        return Ok(None);
    };
    let tbl = match is
        .table_by_name(
            Ctx::background(),
            &CIStr::new("mysql"),
            &CIStr::new("bind_info"),
        )
        .await
    {
        Ok(tbl_ref) => Arc::clone(tbl_ref.meta()),
        Err(_) => return Ok(None),
    };

    let schema = BindInfoCols::resolve(&tbl)?;
    let col_types = schema.col_types();
    let handle_cols = handle_col_ids(&tbl);

    let ver = store.current_version(GlobalTxnScope).await?;
    let snap = store.get_snapshot(ver);
    policy.apply_snapshot_options(
        snap.as_ref(),
        MetaReadTier::FullLoad,
        tidb_kv::option::InternalTxnBindInfo,
    );

    let start = tc::gen_table_record_prefix(tbl.id);
    let end = start.prefix_next();
    let mut it = snap.iter(&start, &end).await?;
    let mut rows = Vec::new();
    let mut steps = 0usize;
    while it.valid() {
        let key_bytes = &it.key().0;
        if tc::is_record_key(key_bytes) {
            let decoded =
                decode_record_datums(key_bytes, it.value(), &col_types, &handle_cols, loc)?;
            rows.push(schema.decode(&decoded)?);
        }
        it.next().await?;
        steps += 1;
        if steps.is_multiple_of(YIELD_STRIDE) {
            tokio::task::yield_now().await;
        }
    }
    it.close();

    Ok(Some(BindInfoSnapshot::from_rows(rows)))
}

// glue: mirrors Go Binding.IsBindingEnabled (status == "enabled" || status == "using")
fn is_binding_enabled(status: &str) -> bool {
    status == "enabled" || status == "using"
}

// glue: mirrors Go pkg/bindinfo/binding_match.go fuzzyMatchBindingTableName
fn fuzzy_match_binding_table_name(
    current_db_lower: &str,
    stmt_tables: &[(String, String)],
    binding_tables: &[(String, String)],
) -> bool {
    if stmt_tables.len() != binding_tables.len() {
        return false;
    }
    for ((stmt_schema, stmt_name), (bind_schema, bind_name)) in
        stmt_tables.iter().zip(binding_tables.iter())
    {
        if stmt_name != bind_name {
            return false;
        }
        if bind_schema == stmt_schema
            || (stmt_schema.is_empty() && bind_schema == current_db_lower)
            || bind_schema == "*"
        {
            continue;
        }
        return false;
    }
    true
}

// glue: compare two tidb_types::time::Time values using Time::compare
fn compare_time(a: &Time, b: &Time) -> CmpOrdering {
    match a.compare(b) {
        c if c < 0 => CmpOrdering::Less,
        c if c > 0 => CmpOrdering::Greater,
        _ => CmpOrdering::Equal,
    }
}

struct BindInfoCols<'a> {
    original_sql: &'a ColumnInfo,
    bind_sql: &'a ColumnInfo,
    default_db: &'a ColumnInfo,
    status: &'a ColumnInfo,
    create_time: Option<&'a ColumnInfo>,
    update_time: Option<&'a ColumnInfo>,
    charset: Option<&'a ColumnInfo>,
    collation: Option<&'a ColumnInfo>,
    source: Option<&'a ColumnInfo>,
    sql_digest: Option<&'a ColumnInfo>,
    plan_digest: Option<&'a ColumnInfo>,
}

impl<'a> BindInfoCols<'a> {
    // glue: resolve mysql.bind_info column metadata by lowercase name
    fn resolve(tbl: &'a TableInfo) -> Result<Self, Error> {
        Ok(Self {
            original_sql: req_col(tbl, "original_sql")?,
            bind_sql: req_col(tbl, "bind_sql")?,
            default_db: req_col(tbl, "default_db")?,
            status: req_col(tbl, "status")?,
            create_time: opt_col(tbl, "create_time"),
            update_time: opt_col(tbl, "update_time"),
            charset: opt_col(tbl, "charset"),
            collation: opt_col(tbl, "collation"),
            source: opt_col(tbl, "source"),
            sql_digest: opt_col(tbl, "sql_digest"),
            plan_digest: opt_col(tbl, "plan_digest"),
        })
    }

    // glue: build col_id -> FieldType map for tablecodec row decoding
    fn col_types(&self) -> HashMap<i64, &'a FieldType> {
        let mut m = HashMap::with_capacity(11);
        m.insert(self.original_sql.id, &self.original_sql.field_type);
        m.insert(self.bind_sql.id, &self.bind_sql.field_type);
        m.insert(self.default_db.id, &self.default_db.field_type);
        m.insert(self.status.id, &self.status.field_type);
        if let Some(c) = self.create_time {
            m.insert(c.id, &c.field_type);
        }
        if let Some(c) = self.update_time {
            m.insert(c.id, &c.field_type);
        }
        if let Some(c) = self.charset {
            m.insert(c.id, &c.field_type);
        }
        if let Some(c) = self.collation {
            m.insert(c.id, &c.field_type);
        }
        if let Some(c) = self.source {
            m.insert(c.id, &c.field_type);
        }
        if let Some(c) = self.sql_digest {
            m.insert(c.id, &c.field_type);
        }
        if let Some(c) = self.plan_digest {
            m.insert(c.id, &c.field_type);
        }
        m
    }

    // glue: decode one mysql.bind_info row from a datum map
    fn decode(&self, row: &HashMap<i64, Datum>) -> Result<BindInfoRow, Error> {
        Ok(BindInfoRow {
            original_sql: datum_string_or_empty(row, self.original_sql.id)?,
            bind_sql: datum_string_or_empty(row, self.bind_sql.id)?,
            default_db: datum_string_or_empty(row, self.default_db.id)?,
            status: datum_string_or_empty(row, self.status.id)?,
            create_time: self
                .create_time
                .map(|c| datum_time_or_zero(row, c.id))
                .transpose()?
                .unwrap_or_default(),
            update_time: self
                .update_time
                .map(|c| datum_time_or_zero(row, c.id))
                .transpose()?
                .unwrap_or_default(),
            charset: self
                .charset
                .map(|c| datum_string_or_empty(row, c.id))
                .transpose()?
                .unwrap_or_default(),
            collation: self
                .collation
                .map(|c| datum_string_or_empty(row, c.id))
                .transpose()?
                .unwrap_or_default(),
            source: self
                .source
                .map(|c| datum_string_or_empty(row, c.id))
                .transpose()?
                .unwrap_or_default(),
            sql_digest: self
                .sql_digest
                .map(|c| datum_string_or_empty(row, c.id))
                .transpose()?
                .unwrap_or_default(),
            plan_digest: self
                .plan_digest
                .map(|c| datum_string_or_empty(row, c.id))
                .transpose()?
                .unwrap_or_default(),
        })
    }
}

// glue: find required column in TableInfo by lowercase name
fn req_col<'a>(tbl: &'a TableInfo, name: &str) -> Result<&'a ColumnInfo, Error> {
    opt_col(tbl, name).ok_or_else(|| {
        tidb_base::errors::new(format!("mysql.{} has no {} column", tbl.name.l, name))
    })
}

// glue: find optional column in TableInfo by lowercase name
fn opt_col<'a>(tbl: &'a TableInfo, name: &str) -> Option<&'a ColumnInfo> {
    tbl.columns
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .find(|c| c.name.l == name)
        .map(|c| c.as_ref())
}

// glue: compute handle column IDs for record decoding (mirrors stats_kv.rs)
fn handle_col_ids(tbl: &TableInfo) -> Vec<i64> {
    if tbl.is_common_handle {
        if let Some(pk) = tbl
            .indices
            .as_deref()
            .unwrap_or(&[])
            .iter()
            .find(|i| i.primary)
        {
            let cols = tbl.columns.as_deref().unwrap_or(&[]);
            return pk
                .columns
                .as_deref()
                .unwrap_or(&[])
                .iter()
                .filter_map(|ic| cols.get(ic.offset as usize).map(|c| c.id))
                .collect();
        }
    } else if tbl.pk_is_handle
        && let Some(pk_col) = tbl
            .columns
            .as_deref()
            .unwrap_or(&[])
            .iter()
            .find(|c| has_pri_key_flag(c.field_type.get_flag()))
    {
        return vec![pk_col.id];
    }
    Vec::new()
}

// glue: decode rowcodec value and merge handle columns from record key (mirrors stats_kv.rs)
fn decode_record_datums(
    key: &[u8],
    val: &[u8],
    col_types: &HashMap<i64, &FieldType>,
    handle_cols: &[i64],
    loc: &Arc<tidb_base::gostd::time::Location>,
) -> Result<HashMap<i64, Datum>, Error> {
    let row = tc::decode_row_to_datum_map(val, col_types, Some(loc))?;
    if handle_cols.is_empty() {
        return Ok(row);
    }
    let handle = tc::decode_row_key(key)?;
    let (merged, res) =
        tc::decode_handle_to_datum_map(Some(&handle), handle_cols, col_types, Some(loc), Some(row));
    res?;
    Ok(merged)
}

// glue: extract UTF-8 string from Datum (empty when absent/null)
fn datum_string_or_empty(row: &HashMap<i64, Datum>, col_id: i64) -> Result<String, Error> {
    let Some(d) = row.get(&col_id) else {
        return Ok(String::new());
    };
    if d.is_null() {
        return Ok(String::new());
    }
    match d.kind() {
        k if k == KindString => Ok(String::from_utf8_lossy(d.get_string()).into_owned()),
        k if k == KindBytes => Ok(String::from_utf8_lossy(d.get_bytes()).into_owned()),
        other => Err(tidb_base::errors::new(format!(
            "unexpected datum kind {other} for string column {col_id} in mysql.bind_info"
        ))),
    }
}

// glue: extract Time from Datum (zero when absent/null)
fn datum_time_or_zero(row: &HashMap<i64, Datum>, col_id: i64) -> Result<Time, Error> {
    let Some(d) = row.get(&col_id) else {
        return Ok(Time::default());
    };
    if d.is_null() {
        return Ok(Time::default());
    }
    match d.kind() {
        k if k == KindMysqlTime => Ok(d.get_mysql_time()),
        other => Err(tidb_base::errors::new(format!(
            "unexpected datum kind {other} for timestamp column {col_id} in mysql.bind_info"
        ))),
    }
}
