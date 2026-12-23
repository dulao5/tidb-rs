//! go-file: pkg/bindinfo/session_handle.go
//!
//! Session-scoped SQL plan binding handle and `SESSION_STATES` JSON codec (`D13.2` Slice 2,
//! Decision 2A).
//!
//! Ports Go TiDB v8.5.8 `pkg/bindinfo/session_handle.go` (10 functions) and
//! `pkg/bindinfo/global_handle.go:paramMarkerChecker.{Enter,Leave}` (2 functions; `getHintsForSQL`
//! lives on `tidb-session::Session` where async `EXPLAIN FORMAT='hint'` execution runs).

use std::any::Any;
use std::cmp::Ordering as CmpOrdering;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use parking_lot::Mutex;
use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_base::gostd::json::{self, Raw};
use tidb_base::gostd::time::{Location, now};
use tidb_base::mysql::TypeTimestamp;
use tidb_parser::ast::Stmt;
use tidb_parser::{
    ParseOptions, collect_table_names, digest_normalized, normalize_stmt_for_binding, parse,
};
use tidb_sessionctx::context::{SqlBindingEntry, SqlBindingLookup};
use tidb_sessionctx::session_binding::SessionBindingStore;
use tidb_sessionctx::sessionstates::SessionStates;
use tidb_sessionctx::variable::tidb_vars::MemQuotaBindingCache;
use tidb_types::time::{Time, from_go_time, new_time};

use crate::bindinfo::fuzzy_match_binding_table_name;
use crate::core::plan_cacheable_checker::{CNode, Visit, Walker};
use crate::hint::{HintsSet, parse_hints_set};

/// Checks whether a parsed statement AST contains any `?` parameter markers
/// (`pkg/bindinfo/global_handle.go:675-689`).
#[derive(Default)]
pub struct ParamMarkerChecker {
    pub has_param_marker: bool,
}

impl Visit for ParamMarkerChecker {
    // go: pkg/bindinfo/global_handle.go paramMarkerChecker.Enter L1
    fn enter(&mut self, node: CNode<'_>) -> bool {
        if matches!(node, CNode::ParamMarker(_)) {
            self.has_param_marker = true;
            return true;
        }
        false
    }

    // go: pkg/bindinfo/global_handle.go paramMarkerChecker.Leave L1
    fn leave(&mut self, _node: CNode<'_>) -> bool {
        true
    }

    // glue: Visit::fail no-op for ParamMarkerChecker
    fn fail(&mut self, _e: Error) {}
}

/// Returns `true` if `stmt` contains at least one `?` parameter marker.
// glue: convenience wrapper around ParamMarkerChecker + Walker
pub fn stmt_has_param_marker(stmt: &Stmt) -> bool {
    let mut checker = ParamMarkerChecker::default();
    Walker(&mut checker).stmt(stmt);
    checker.has_param_marker
}

/// Input specification for [`SessionBindingHandle::create_session_binding`] (used by S5 DDL and tests).
#[derive(Clone, Debug, Default)]
pub struct SessionBindingSpec {
    pub original_sql: String,
    pub bind_sql: String,
    pub default_db: String,
    pub status: String,
    pub charset: String,
    pub collation: String,
    pub source: String,
    pub sql_digest: String,
    pub plan_digest: String,
}

/// One decoded session binding ready for optional async `EXPLAIN FORMAT='hint'` (`getHintsForSQL`)
/// validation in `tidb-session` before atomic commit.
#[derive(Clone, Debug)]
pub struct DecodedSessionBinding {
    pub entry: Arc<SqlBindingEntry>,
    /// True when Go `prepareHints(sctx, &binding)` (`pkg/bindinfo/binding.go:160-169`) would invoke
    /// `getHintsForSQL(sctx, binding.BindSQL)`: `!is_universal && !has_param_marker && status != "deleted"`.
    pub needs_explain_validation: bool,
}

/// Raw record parsed from `SessionStates.bindings` JSON (either current `[]Binding` format or
/// pre-v8.0.0 `[{OriginalSQL, Db, Bindings: [...]}]` format).
#[derive(Clone, Debug, Default)]
pub struct RawSessionBindingRecord {
    original_sql: String,
    db: String,
    bind_sql: String,
    status: String,
    create_time: Time,
    update_time: Time,
    source: String,
    charset: String,
    collation: String,
    sql_digest: String,
    plan_digest: String,
}

/// Intermediate state for one session binding between `hint.ParseHintsSet` (step 1),
/// optional async `getHintsForSQL` (`EXPLAIN FORMAT='hint'`) in `tidb-session` (step 2),
/// and `hints.Restore()` + warning promotion (step 3), preserving exact Go
/// `pkg/bindinfo/binding.go:141-183` validation order and error codes.
pub enum PendingSessionBinding {
    /// Deleted bindings skip `prepareHints` and `EXPLAIN`.
    Ready(Arc<SqlBindingEntry>),
    /// Active bindings awaiting optional `EXPLAIN FORMAT='hint'` and final `hints.Restore()` check.
    NeedsFinish {
        entry: Arc<SqlBindingEntry>,
        hints_set: HintsSet,
        warns: Vec<Error>,
        needs_explain_validation: bool,
    },
}

impl PendingSessionBinding {
    /// Returns the `BindSQL` to pass to `getHintsForSQL` (`EXPLAIN FORMAT='hint'`) when
    /// Go `prepareHints` would run it (`!isFuzzy && !hasParamMarker && status != "deleted"`).
    // glue: Go binding.go:160-169 predicate for per-record EXPLAIN validation
    pub fn bind_sql_for_explain(&self) -> Option<&str> {
        match self {
            Self::Ready(_) => None,
            Self::NeedsFinish {
                entry,
                needs_explain_validation,
                ..
            } => needs_explain_validation.then_some(entry.bind_sql.as_str()),
        }
    }

    /// Runs the final `hints.Restore()` + warning check (`pkg/bindinfo/binding.go:171-180`),
    /// preserving the exact MySQL error code on invalid hints (e.g., `1064` `ErrParse`),
    /// and caches the compiled [`HintsSet`] on `entry.compiled_hints`.
    // go-part: pkg/bindinfo/binding.go prepareHints L1
    pub fn finish(self) -> Result<Arc<SqlBindingEntry>, Error> {
        match self {
            Self::Ready(entry) => Ok(entry),
            Self::NeedsFinish {
                entry,
                hints_set,
                warns,
                ..
            } => {
                let hints_str = hints_set.restore()?;
                if hints_str.is_empty() && !warns.is_empty() {
                    return Err(warns.into_iter().next().expect("checked non-empty"));
                }
                let _ = entry.compiled_id.set(hints_str);
                let _ = entry
                    .compiled_hints
                    .set(Ok(Arc::new(hints_set) as Arc<dyn Any + Send + Sync>));
                Ok(entry)
            }
        }
    }
}

#[derive(Debug)]
struct SessionBindingInner {
    /// `sql_digest -> (entries, tracked_mem_bytes)` (pure in-memory session cache; no storage loader, no Prometheus metrics).
    by_digest: HashMap<String, (Vec<Arc<SqlBindingEntry>>, i64)>,
    /// Insertion order of `sql_digest` keys for bounded `mem_capacity` eviction.
    order: VecDeque<String>,
    /// Approximate tracked memory usage (bytes).
    mem_usage: i64,
    /// Latched capacity from `MemQuotaBindingCache` at handle creation (matching Go `newBindCache`).
    mem_capacity: i64,
    /// `fuzzy_digest -> Vec<sql_digest>`.
    fuzzy2sql_digests: HashMap<String, Vec<String>>,
    /// `sql_digest -> fuzzy_digest`.
    sql2fuzzy_digest: HashMap<String, String>,
}

impl Default for SessionBindingInner {
    fn default() -> Self {
        Self {
            by_digest: HashMap::new(),
            order: VecDeque::new(),
            mem_usage: 0,
            mem_capacity: MemQuotaBindingCache.load(Ordering::SeqCst),
            fuzzy2sql_digests: HashMap::new(),
            sql2fuzzy_digest: HashMap::new(),
        }
    }
}

/// Pure in-memory session SQL binding handle (`pkg/bindinfo/session_handle.go:sessionBindingHandle`).
#[derive(Debug, Default)]
pub struct SessionBindingHandle {
    inner: Mutex<SessionBindingInner>,
}

/// Creates a new [`SessionBindingHandle`] (Go `pkg/bindinfo/session_handle.go:62`).
// go: pkg/bindinfo/session_handle.go NewSessionBindingHandle L1
pub fn new_session_binding_handle() -> SessionBindingHandle {
    SessionBindingHandle::default()
}

impl SessionBindingHandle {
    /// Creates a new [`SessionBindingHandle`] with an explicit memory capacity (used in tests).
    // glue: test constructor with explicit LRU quota
    pub fn with_mem_capacity(mem_capacity: i64) -> Self {
        Self {
            inner: Mutex::new(SessionBindingInner {
                mem_capacity,
                ..Default::default()
            }),
        }
    }

    /// Appends or replaces `meta` under `sql_digest` in the session binding cache, enforcing
    /// the latched `MemQuotaBindingCache` LRU quota (logging a warning on overflow, matching Go
    /// `session_handle.go:70-75`).
    // go: pkg/bindinfo/session_handle.go sessionBindingHandle.appendSessionBinding L1
    pub fn append_session_binding(&self, sql_digest: &str, meta: Vec<Arc<SqlBindingEntry>>) {
        let mut guard = self.inner.lock();
        if let Err(err) = set_binding_inner(&mut guard, sql_digest, meta) {
            tidb_base::log_warn!("SessionHandle.appendSessionBinding", "error" => &err);
        }
    }

    /// Creates session bindings in memory, compiling hints first so any error leaves existing
    /// session bindings untouched (Go `pkg/bindinfo/session_handle.go:79-99`).
    ///
    /// Note: callers that require async `EXPLAIN FORMAT='hint'` (`getHintsForSQL`) validation
    /// (e.g. S5 `CREATE SESSION BINDING`) run `Session::get_hints_for_sql` before calling this.
    // go: pkg/bindinfo/session_handle.go sessionBindingHandle.CreateSessionBinding L2 (async getHintsForSQL runs in tidb-session before commit)
    pub fn create_session_binding(
        &self,
        bindings: Vec<SessionBindingSpec>,
        tz: &Arc<Location>,
    ) -> Result<(), Error> {
        let mut prepared = Vec::with_capacity(bindings.len());
        let ts = new_time(from_go_time(&now().in_loc(tz)), TypeTimestamp, 3);
        for spec in bindings {
            let db_lower = spec.default_db.to_lowercase();
            let raw = RawSessionBindingRecord {
                original_sql: spec.original_sql,
                db: db_lower,
                bind_sql: spec.bind_sql,
                status: if spec.status.is_empty() {
                    "enabled".to_owned()
                } else {
                    spec.status
                },
                create_time: ts,
                update_time: ts,
                source: if spec.source.is_empty() {
                    "manual".to_owned()
                } else {
                    spec.source
                },
                charset: spec.charset,
                collation: spec.collation,
                sql_digest: spec.sql_digest,
                plan_digest: spec.plan_digest,
            };
            let decoded = build_and_prepare_session_binding(raw)?;
            prepared.push(decoded.entry);
        }
        for entry in prepared {
            let key = digest_normalized(&entry.original_sql).string().to_owned();
            self.append_session_binding(&key, vec![entry]);
        }
        Ok(())
    }

    /// Drops session bindings matching `sql_digests` (Go `pkg/bindinfo/session_handle.go:102-110`).
    // go: pkg/bindinfo/session_handle.go sessionBindingHandle.DropSessionBinding L1
    pub fn drop_session_binding(&self, sql_digests: &[String]) -> Result<(), Error> {
        if sql_digests.iter().any(|d| d.is_empty()) {
            return Err(tidb_base::errors::new("sql digest is empty"));
        }
        let mut guard = self.inner.lock();
        for sql_digest in sql_digests {
            remove_digest_from_inner(&mut guard, sql_digest);
        }
        Ok(())
    }

    /// Matches a statement against enabled session bindings using `leastWildcards` precedence
    /// (Go `pkg/bindinfo/session_handle.go:113-116`), promoting accessed digests in LRU order.
    // go: pkg/bindinfo/session_handle.go sessionBindingHandle.MatchSessionBinding L1
    pub fn match_session_binding(
        &self,
        current_db: &str,
        fuzzy_digest: &str,
        table_names: &[(String, String)],
        enable_fuzzy_binding: bool,
    ) -> Option<Arc<SqlBindingEntry>> {
        let mut guard = self.inner.lock();
        let sql_digests = guard.fuzzy2sql_digests.get(fuzzy_digest)?.clone();
        let current_db_lower = current_db.to_lowercase();
        let mut best: Option<Arc<SqlBindingEntry>> = None;
        let mut least_wildcards = table_names.len() + 1;
        for sql_digest in &sql_digests {
            let Some((entries, _)) = guard.by_digest.get(sql_digest) else {
                continue;
            };
            let entries_cloned = entries.clone();
            touch_digest_in_inner(&mut guard, sql_digest);
            for entry in &entries_cloned {
                if !entry.is_binding_enabled() {
                    continue;
                }
                let (num_wildcards, matched) = fuzzy_match_binding_table_name(
                    &current_db_lower,
                    table_names,
                    &entry.table_names,
                );
                if !matched || (num_wildcards > 0 && !enable_fuzzy_binding) {
                    continue;
                }
                if num_wildcards < least_wildcards {
                    least_wildcards = num_wildcards;
                    best = Some(Arc::clone(entry));
                    break;
                }
            }
        }
        best
    }

    /// Returns all session bindings sorted descending by `(update_time, create_time)`
    /// (Go `pkg/bindinfo/session_handle.go:119-121` + `pkg/executor/show.go:343-350`).
    // go: pkg/bindinfo/session_handle.go sessionBindingHandle.GetAllSessionBindings L1
    pub fn get_all_session_bindings(&self) -> Vec<Arc<SqlBindingEntry>> {
        let guard = self.inner.lock();
        let mut out: Vec<Arc<SqlBindingEntry>> = guard
            .by_digest
            .values()
            .flat_map(|(v, _)| v.iter().map(Arc::clone))
            .collect();
        out.sort_by(|a, b| {
            compare_time(&b.update_time, &a.update_time)
                .then_with(|| compare_time(&b.create_time, &a.create_time))
                .then_with(|| (&a.sql_digest, &a.bind_sql).cmp(&(&b.sql_digest, &b.bind_sql)))
        });
        out
    }

    /// Encodes all session bindings as JSON into `session_states.bindings`
    /// (Go `pkg/bindinfo/session_handle.go:124-135`).
    // go: pkg/bindinfo/session_handle.go sessionBindingHandle.EncodeSessionStates L1
    pub fn encode_session_states(&self, session_states: &mut SessionStates) -> Result<(), Error> {
        let bindings = self.get_all_session_bindings();
        if bindings.is_empty() {
            return Ok(());
        }
        let mut out = String::from("[");
        for (i, b) in bindings.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            encode_binding_json(&mut out, b)?;
        }
        out.push(']');
        session_states.bindings = out;
        Ok(())
    }

    /// Closes the session handle and clears all in-memory session bindings
    /// (Go `pkg/bindinfo/session_handle.go:198`).
    // go: pkg/bindinfo/session_handle.go sessionBindingHandle.Close L1
    pub fn close(&self) {
        let mut guard = self.inner.lock();
        guard.by_digest.clear();
        guard.order.clear();
        guard.fuzzy2sql_digests.clear();
        guard.sql2fuzzy_digest.clear();
        guard.mem_usage = 0;
    }
}

impl SessionBindingStore for SessionBindingHandle {
    // glue: SessionBindingStore::has_any_enabled
    fn has_any_enabled(&self) -> bool {
        let guard = self.inner.lock();
        guard
            .by_digest
            .values()
            .any(|(v, _)| v.iter().any(|e| e.is_binding_enabled()))
    }

    // glue: SessionBindingStore::lookup_candidates
    fn lookup_candidates(
        &self,
        exact_digest: Option<&str>,
        fuzzy_digest: Option<&str>,
    ) -> SqlBindingLookup {
        let mut guard = self.inner.lock();
        if guard.by_digest.is_empty() {
            return SqlBindingLookup::None;
        }
        let mut by_fuzzy = Vec::new();
        let fuzzy_digests = fuzzy_digest
            .and_then(|fd| guard.fuzzy2sql_digests.get(fd))
            .cloned();
        if let Some(sql_digests) = fuzzy_digests {
            for d in &sql_digests {
                let mut touched = false;
                if let Some((entries, _)) = guard.by_digest.get(d) {
                    touched = true;
                    for e in entries {
                        if e.is_binding_enabled() {
                            by_fuzzy.push(Arc::clone(e));
                        }
                    }
                }
                if touched {
                    touch_digest_in_inner(&mut guard, d);
                }
            }
        }
        let mut exact_touched = false;
        let exact_fallback = exact_digest.and_then(|ed| {
            guard.by_digest.get(ed).and_then(|(entries, _)| {
                exact_touched = true;
                entries
                    .iter()
                    .find(|e| e.is_binding_enabled() && !e.is_universal)
                    .map(Arc::clone)
            })
        });
        if exact_touched && let Some(ed) = exact_digest {
            touch_digest_in_inner(&mut guard, ed);
        }
        if by_fuzzy.is_empty() && exact_fallback.is_none() {
            SqlBindingLookup::None
        } else {
            SqlBindingLookup::Candidates {
                by_fuzzy,
                exact_fallback,
            }
        }
    }

    // glue: SessionBindingStore::get_all_session_bindings
    fn get_all_session_bindings(&self) -> Vec<Arc<SqlBindingEntry>> {
        SessionBindingHandle::get_all_session_bindings(self)
    }

    // glue: SessionBindingStore::encode_session_states
    fn encode_session_states(&self, states: &mut SessionStates) -> Result<(), Error> {
        SessionBindingHandle::encode_session_states(self, states)
    }

    // glue: SessionBindingStore::append_all
    fn append_all(&self, entries: Vec<Arc<SqlBindingEntry>>) {
        // Merge atomically under a single lock, preserving bindings under unrelated digests
        // (matching Go `session_handle.go:164-170`).
        let mut guard = self.inner.lock();
        for entry in entries {
            let key = digest_normalized(&entry.original_sql).string().to_owned();
            if let Err(err) = set_binding_inner(&mut guard, &key, vec![entry]) {
                tidb_base::log_warn!("SessionHandle.appendSessionBinding", "error" => &err);
            }
        }
    }

    // glue: SessionBindingStore::close
    fn close(&self) {
        SessionBindingHandle::close(self);
    }

    // glue: SessionBindingStore::as_any
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Parses `session_states.bindings` JSON (supporting both current `[]Binding` format and
/// pre-v8.0.0 `{OriginalSQL, Db, Bindings}` format) into raw records for record-by-record
/// preparation and async `EXPLAIN FORMAT='hint'` validation (`pkg/bindinfo/session_handle.go:138-174`).
///
/// Returns `Ok(None)` when `bindings_json` is empty, `"null"`, or `"[]"` (no-op).
// go: pkg/bindinfo/session_handle.go sessionBindingHandle.DecodeSessionStates L2 (JSON decode stage; per-record prepareHints + async getHintsForSQL & atomic commit run in tidb-session / driver_tidb per Decision 2A)
pub fn decode_raw_session_bindings(
    bindings_json: &str,
) -> Result<Option<Vec<RawSessionBindingRecord>>, Error> {
    if bindings_json.is_empty() {
        return Ok(None);
    }
    let raw = json::unmarshal_raw(bindings_json.as_bytes()).map_err(tidb_base::errors::new)?;
    let elems = match &raw {
        Raw::Null => return Ok(None),
        Raw::Array(elems, _) if elems.is_empty() => return Ok(None),
        Raw::Array(elems, _) => elems,
        other => {
            return Err(tidb_base::errors::new(format!(
                "json: cannot unmarshal {} into Go value of type []map[string]interface {{}}",
                other.kind()
            )));
        }
    };

    // Match Go `session_handle.go:154-159`: key "Bindings" on element 0 indicates pre-v8.0.0 format.
    let is_old_style = match &elems[0] {
        Raw::Object(pairs, _) => pairs.iter().any(|(k, _)| k == "Bindings"),
        Raw::Null => false,
        other => {
            return Err(tidb_base::errors::new(format!(
                "json: cannot unmarshal {} into Go value of type map[string]interface {{}}",
                other.kind()
            )));
        }
    };

    let records = if is_old_style {
        decode_old_style_session_states(elems)?
    } else {
        decode_new_style_session_states(elems)?
    };
    Ok(Some(records))
}

/// Parses and hint-prepares `session_states.bindings` JSON synchronously (without running async
/// `getHintsForSQL`), used by unit tests and synchronous `Session::decode_session_states`.
// glue: synchronous wrapper around decode_raw_session_bindings + begin_prepare_session_binding + finish
pub fn decode_session_bindings_for_validation(
    bindings_json: &str,
) -> Result<Option<Vec<DecodedSessionBinding>>, Error> {
    let Some(records) = decode_raw_session_bindings(bindings_json)? else {
        return Ok(None);
    };
    let mut prepared = Vec::with_capacity(records.len());
    for record in records {
        prepared.push(build_and_prepare_session_binding(record)?);
    }
    Ok(Some(prepared))
}

/// Decodes pre-v8.0.0 `SessionStates.bindings` JSON (`[{OriginalSQL, Db, Bindings: [...]}]`)
/// into flat [`RawSessionBindingRecord`] items (Go `pkg/bindinfo/session_handle.go:176-195`).
// go: pkg/bindinfo/session_handle.go sessionBindingHandle.decodeOldStyleSessionStates L1
fn decode_old_style_session_states(elems: &[Raw]) -> Result<Vec<RawSessionBindingRecord>, Error> {
    let mut out = Vec::with_capacity(elems.len());
    for elem in elems {
        match elem {
            Raw::Null => continue,
            Raw::Object(pairs, _) => {
                let mut orig_sql = String::new();
                let mut db = String::new();
                let mut inner_bindings: Vec<RawSessionBindingRecord> = Vec::new();
                for (k, v) in pairs {
                    if k.eq_ignore_ascii_case("OriginalSQL") {
                        orig_sql = decode_json_string(v, "bindRecord.OriginalSQL")?;
                    } else if k.eq_ignore_ascii_case("Db") {
                        db = decode_json_string(v, "bindRecord.Db")?;
                    } else if k.eq_ignore_ascii_case("Bindings") {
                        match v {
                            Raw::Null => {}
                            Raw::Array(arr, _) => {
                                inner_bindings = decode_new_style_session_states(arr)?;
                            }
                            other => {
                                return Err(tidb_base::errors::new(format!(
                                    "json: cannot unmarshal {} into Go struct field bindRecord.Bindings of type []bindinfo.Binding",
                                    other.kind()
                                )));
                            }
                        }
                    }
                }
                for mut b in inner_bindings {
                    b.original_sql = orig_sql.clone();
                    b.db = db.clone();
                    out.push(b);
                }
            }
            other => {
                return Err(tidb_base::errors::new(format!(
                    "json: cannot unmarshal {} into Go value of type bindinfo.bindRecord",
                    other.kind()
                )));
            }
        }
    }
    Ok(out)
}

// glue: decode current `[]Binding` JSON array (Go json.Unmarshal into []Binding)
fn decode_new_style_session_states(elems: &[Raw]) -> Result<Vec<RawSessionBindingRecord>, Error> {
    let mut out = Vec::with_capacity(elems.len());
    for elem in elems {
        match elem {
            Raw::Null => out.push(RawSessionBindingRecord::default()),
            Raw::Object(pairs, _) => {
                let mut rec = RawSessionBindingRecord::default();
                for (k, v) in pairs {
                    if k.eq_ignore_ascii_case("OriginalSQL") {
                        rec.original_sql = decode_json_string(v, "Binding.OriginalSQL")?;
                    } else if k.eq_ignore_ascii_case("Db") {
                        rec.db = decode_json_string(v, "Binding.Db")?;
                    } else if k.eq_ignore_ascii_case("BindSQL") {
                        rec.bind_sql = decode_json_string(v, "Binding.BindSQL")?;
                    } else if k.eq_ignore_ascii_case("Status") {
                        rec.status = decode_json_string(v, "Binding.Status")?;
                    } else if k.eq_ignore_ascii_case("CreateTime") {
                        rec.create_time = decode_json_time(v)?;
                    } else if k.eq_ignore_ascii_case("UpdateTime") {
                        rec.update_time = decode_json_time(v)?;
                    } else if k.eq_ignore_ascii_case("Source") {
                        rec.source = decode_json_string(v, "Binding.Source")?;
                    } else if k.eq_ignore_ascii_case("Charset") {
                        rec.charset = decode_json_string(v, "Binding.Charset")?;
                    } else if k.eq_ignore_ascii_case("Collation") {
                        rec.collation = decode_json_string(v, "Binding.Collation")?;
                    } else if k.eq_ignore_ascii_case("SQLDigest") {
                        rec.sql_digest = decode_json_string(v, "Binding.SQLDigest")?;
                    } else if k.eq_ignore_ascii_case("PlanDigest") {
                        rec.plan_digest = decode_json_string(v, "Binding.PlanDigest")?;
                    }
                }
                out.push(rec);
            }
            other => {
                return Err(tidb_base::errors::new(format!(
                    "json: cannot unmarshal {} into Go value of type bindinfo.Binding",
                    other.kind()
                )));
            }
        }
    }
    Ok(out)
}

/// Parses `bind_sql` matching Go `parser.New().ParseOneStmt` (`pkg/bindinfo/binding.go:146-149`),
/// returning the raw `line N column M near ...` error (wire code `1105`) without wrapping in
/// `ErrParse` (`1064 You have an error in your SQL syntax...`).
// glue: Go parser.ParseOneStmt raw error formatting
fn parse_one_stmt_raw_err(sql: &str, charset: &str, collation: &str) -> Result<Stmt, Error> {
    const ERR_PARSE_PREFIX: &str = "You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use ";
    let parse_opts = ParseOptions::default().with_charsets("utf8mb4", charset, collation);
    let parsed = match parse(sql, &parse_opts) {
        Ok(p) => p,
        Err(tidb_parser::ParseError::Semantic(ref d)) if d.code != 0 => {
            return Err(d.class.synthesize(d.code, d.msg.clone()));
        }
        Err(pe) => {
            let full = tidb_parser::format_parse_error(sql, &pe);
            let err_bytes = full.error();
            let msg = String::from_utf8_lossy(&err_bytes);
            let raw = msg.strip_prefix("[parser:1064]").unwrap_or(&msg);
            let raw = raw.strip_prefix(ERR_PARSE_PREFIX).unwrap_or(raw);
            return Err(tidb_base::errors::new(raw.to_owned()));
        }
    };
    if parsed.stmts.len() != 1 {
        return Err(tidb_base::terror::ClassParser.new_std(tidb_base::errno::ErrSyntax));
    }
    Ok(parsed.stmts.into_iter().next().expect("checked len == 1"))
}

/// Phase 1 of Go `prepareHints` (`pkg/bindinfo/binding.go:141-159`) for a single session binding
/// record: parses `BindSQL`, rejects unported/DML ASTs, extracts `fuzzy_digest`/`table_names`/
/// `is_universal`/`has_param_marker`, and runs `hint.ParseHintsSet` — pausing right before
/// `getHintsForSQL` (`EXPLAIN FORMAT='hint'`) and `hints.Restore()` so callers validate in exact
/// Go order (`ParseOneStmt` -> `ParseHintsSet` -> `getHintsForSQL` -> `hints.Restore()`/warns).
// go-part: pkg/bindinfo/binding.go prepareHints L1
// go: pkg/bindinfo/binding_match.go isFuzzyBinding L2 (inlined as table_names.iter().any(|(s, _)| s == "*"))
pub fn begin_prepare_session_binding(
    rec: RawSessionBindingRecord,
) -> Result<PendingSessionBinding, Error> {
    // Go `pkg/bindinfo/binding.go:142`: deleted rows skip prepareHints.
    // Keep `status` verbatim (matching Go `session_handle.go:158-169`); `is_binding_enabled()`
    // treats both `"enabled"` and `"using"` as enabled.
    let status = rec.status;

    // Match Go `session_handle.go:96,169`: always hash `OriginalSQL` via `DigestNormalized`.
    let effective_digest = digest_normalized(&rec.original_sql).string().to_owned();

    if status == "deleted" {
        let entry = Arc::new(SqlBindingEntry {
            original_sql: rec.original_sql,
            bind_sql: rec.bind_sql,
            default_db: rec.db,
            status,
            create_time: rec.create_time,
            update_time: rec.update_time,
            charset: rec.charset,
            collation: rec.collation,
            source: rec.source,
            sql_digest: effective_digest,
            raw_sql_digest: rec.sql_digest,
            plan_digest: rec.plan_digest,
            fuzzy_digest: String::new(),
            table_names: Vec::new(),
            is_universal: false,
            unported_ast: false,
            invalid: AtomicBool::new(false),
            compiled_id: OnceLock::new(),
            compiled_hints: OnceLock::new(),
        });
        return Ok(PendingSessionBinding::Ready(entry));
    }

    let stmt = parse_one_stmt_raw_err(&rec.bind_sql, &rec.charset, &rec.collation)?;
    if matches!(stmt, Stmt::Unported(_)) {
        return Err(classify_unported_session_binding_ast(&stmt));
    }
    let Some((_, fuzzy_digest)) = normalize_stmt_for_binding(&stmt, "", true) else {
        return Err(classify_unported_session_binding_ast(&stmt));
    };
    let table_names = collect_table_names(&stmt);
    // Match Go `isFuzzyBinding(bindingStmt)` (`pkg/bindinfo/binding_match.go:119-126`).
    let is_universal = table_names.iter().any(|(s, _)| s == "*");
    let has_param_marker = stmt_has_param_marker(&stmt);

    let db_name = if is_universal { "*" } else { rec.db.as_str() };
    let (hints_set, _parsed_stmt, warns) =
        match parse_hints_set(&rec.bind_sql, &rec.charset, &rec.collation, db_name) {
            Ok(res) => res,
            Err(err) => {
                if tidb_base::blocked::blocked_by(&err).is_some() {
                    return Err(classify_unported_session_binding_ast(&stmt));
                }
                return Err(err);
            }
        };

    let entry = Arc::new(SqlBindingEntry {
        original_sql: rec.original_sql,
        bind_sql: rec.bind_sql,
        default_db: rec.db,
        status,
        create_time: rec.create_time,
        update_time: rec.update_time,
        charset: rec.charset,
        collation: rec.collation,
        source: rec.source,
        sql_digest: effective_digest,
        raw_sql_digest: rec.sql_digest,
        plan_digest: rec.plan_digest,
        fuzzy_digest,
        table_names,
        is_universal,
        unported_ast: false,
        invalid: AtomicBool::new(false),
        compiled_id: OnceLock::new(),
        compiled_hints: OnceLock::new(),
    });

    Ok(PendingSessionBinding::NeedsFinish {
        entry,
        hints_set,
        warns,
        needs_explain_validation: !is_universal && !has_param_marker,
    })
}

// glue: parse one RawSessionBindingRecord into SqlBindingEntry synchronously (without async EXPLAIN)
fn build_and_prepare_session_binding(
    rec: RawSessionBindingRecord,
) -> Result<DecodedSessionBinding, Error> {
    let pending = begin_prepare_session_binding(rec)?;
    let needs_explain_validation = pending.bind_sql_for_explain().is_some();
    let entry = pending.finish()?;
    Ok(DecodedSessionBinding {
        entry,
        needs_explain_validation,
    })
}

// glue: classify unported session binding AST using parsed AST kind (D09.15 for DML, D02.2 otherwise)
fn classify_unported_session_binding_ast(stmt: &Stmt) -> Error {
    fn is_dml_stmt(stmt: &Stmt) -> bool {
        match stmt {
            Stmt::Explain(exp) => is_dml_stmt(&exp.stmt),
            Stmt::Unported(node) => {
                node.kind.starts_with("Insert")
                    || node.kind.starts_with("Replace")
                    || node.kind.starts_with("Update")
                    || node.kind.starts_with("Delete")
            }
            _ => false,
        }
    }
    let block = if is_dml_stmt(stmt) { "D09.15" } else { "D02.2" };
    blocked(block, "session SQL binding uses an unported AST")
}

// glue: Go json.Marshal of one Binding struct in exact Go field order
fn encode_binding_json(out: &mut String, b: &SqlBindingEntry) -> Result<(), Error> {
    out.push_str("{\"OriginalSQL\":");
    json::append_string(out, &b.original_sql);
    out.push_str(",\"Db\":");
    json::append_string(out, &b.default_db);
    out.push_str(",\"BindSQL\":");
    json::append_string(out, &b.bind_sql);
    out.push_str(",\"Status\":");
    json::append_string(out, &b.status);
    out.push_str(",\"CreateTime\":");
    let ct = b.create_time.marshal_json()?;
    out.push_str(&String::from_utf8_lossy(&ct));
    out.push_str(",\"UpdateTime\":");
    let ut = b.update_time.marshal_json()?;
    out.push_str(&String::from_utf8_lossy(&ut));
    out.push_str(",\"Source\":");
    json::append_string(out, &b.source);
    out.push_str(",\"Charset\":");
    json::append_string(out, &b.charset);
    out.push_str(",\"Collation\":");
    json::append_string(out, &b.collation);
    out.push_str(",\"SQLDigest\":");
    json::append_string(out, &b.raw_sql_digest);
    out.push_str(",\"PlanDigest\":");
    json::append_string(out, &b.plan_digest);
    out.push('}');
    Ok(())
}

// glue: decode JSON string field (null -> empty string, matching Go encoding/json)
fn decode_json_string(v: &Raw, field: &str) -> Result<String, Error> {
    match v {
        Raw::Null => Ok(String::new()),
        Raw::String(s, _) => Ok(s.clone()),
        other => Err(tidb_base::errors::new(format!(
            "json: cannot unmarshal {} into Go struct field {field} of type string",
            other.kind()
        ))),
    }
}

// glue: decode JSON types.Time field via Time::unmarshal_json
fn decode_json_time(v: &Raw) -> Result<Time, Error> {
    match v {
        Raw::Null => Ok(Time::default()),
        Raw::Number(num) => {
            let mut t = Time::default();
            t.unmarshal_json(num.as_bytes())?;
            Ok(t)
        }
        other => Err(tidb_base::errors::new(format!(
            "json: cannot unmarshal {} into Go value of type types.Time",
            other.kind()
        ))),
    }
}

// glue: bounded insertion into SessionBindingInner under held write lock
fn set_binding_inner(
    guard: &mut SessionBindingInner,
    sql_digest: &str,
    entries: Vec<Arc<SqlBindingEntry>>,
) -> Result<(), Error> {
    let mem_cap = guard.mem_capacity;
    let new_mem = calc_session_kv_mem(sql_digest, &entries);
    if new_mem > mem_cap {
        return Err(tidb_base::errors::new(
            "The memory usage of all available bindings exceeds the cache's mem quota. As a result, all available bindings cannot be held on the cache. Please increase the value of the system variable 'tidb_mem_quota_binding_cache' and execute 'admin reload bindings' to ensure that all bindings exist in the cache and can be used normally",
        ));
    }

    // Remove any prior registration for `sql_digest` before re-inserting.
    remove_digest_from_inner(guard, sql_digest);

    let mut quota_err: Option<Error> = None;
    while guard.mem_usage + new_mem > mem_cap {
        quota_err = Some(tidb_base::errors::new(
            "The memory usage of all available bindings exceeds the cache's mem quota. As a result, all available bindings cannot be held on the cache. Please increase the value of the system variable 'tidb_mem_quota_binding_cache' and execute 'admin reload bindings' to ensure that all bindings exist in the cache and can be used normally",
        ));
        let Some(oldest) = guard.order.pop_front() else {
            return Err(quota_err.expect("quota_err set"));
        };
        // Clean evicted digest from fuzzy maps as well (session handle has no storage loader).
        remove_digest_from_inner(guard, &oldest);
    }

    for entry in &entries {
        if !entry.fuzzy_digest.is_empty() {
            let list = guard
                .fuzzy2sql_digests
                .entry(entry.fuzzy_digest.clone())
                .or_default();
            if !list.iter().any(|d| d == sql_digest) {
                list.push(sql_digest.to_owned());
            }
            guard
                .sql2fuzzy_digest
                .insert(sql_digest.to_owned(), entry.fuzzy_digest.clone());
        }
    }
    guard.mem_usage += new_mem;
    guard
        .by_digest
        .insert(sql_digest.to_owned(), (entries, new_mem));
    guard.order.push_back(sql_digest.to_owned());
    match quota_err {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

// glue: promote sql_digest to MRU position (matching Go SimpleLRUCache.Get)
fn touch_digest_in_inner(guard: &mut SessionBindingInner, sql_digest: &str) {
    if guard.order.back().map(String::as_str) == Some(sql_digest) {
        return;
    }
    guard.order.retain(|d| d != sql_digest);
    guard.order.push_back(sql_digest.to_owned());
}

// glue: remove sql_digest from SessionBindingInner maps and LRU queue
fn remove_digest_from_inner(guard: &mut SessionBindingInner, sql_digest: &str) {
    if let Some((_, old_mem)) = guard.by_digest.remove(sql_digest) {
        guard.mem_usage -= old_mem;
    }
    guard.order.retain(|d| d != sql_digest);
    if let Some(fd) = guard.sql2fuzzy_digest.remove(sql_digest)
        && let Some(list) = guard.fuzzy2sql_digests.get_mut(&fd)
    {
        list.retain(|d| d != sql_digest);
        if list.is_empty() {
            guard.fuzzy2sql_digests.remove(&fd);
        }
    }
}

// glue: Go calcBindCacheKVMem memory estimate for session binding cache (including compiled hint ID)
fn calc_session_kv_mem(key: &str, entries: &[Arc<SqlBindingEntry>]) -> i64 {
    const GO_TYPES_TIME_SIZE: usize = 8;
    let val_mem: usize = entries
        .iter()
        .map(|b| {
            let id_len = b
                .compiled_hints
                .get()
                .and_then(|res| res.as_ref().ok())
                .and_then(|any| any.downcast_ref::<crate::hint::HintsSet>())
                .and_then(|hs| hs.restore().ok())
                .map_or(0, |s| s.len());
            b.original_sql.len()
                + b.default_db.len()
                + b.bind_sql.len()
                + b.status.len()
                + 2 * GO_TYPES_TIME_SIZE
                + b.charset.len()
                + b.collation.len()
                + id_len
        })
        .sum();
    (key.len() + val_mem) as i64
}

// glue: compare two tidb_types::time::Time values
fn compare_time(a: &Time, b: &Time) -> CmpOrdering {
    match a.compare(b) {
        c if c < 0 => CmpOrdering::Less,
        c if c > 0 => CmpOrdering::Greater,
        _ => CmpOrdering::Equal,
    }
}
