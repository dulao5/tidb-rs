//! go-file: pkg/bindinfo/capture.go
//!
//! Automatic plan baseline capture (`D13.2` Slice 6):
//! - `ParseCaptureTableFilter` & `captureFilter.{Enter,Leave,isEmpty}` (matching Go
//!   `pkg/util/table-filter` wildcard/regexp/quoted syntax while forbidding leading `!` / `@`)
//! - Direct-KV read of `mysql.capture_plan_baselines_blacklist` (`extractCaptureFilterFromStorage`)
//! - `GenerateBindingSQL` (`pkg/bindinfo/global_handle.go:609-673`, safely skipping unported DML)

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock};

use regex::Regex;
use tidb_base::Error;
use tidb_base::gostd::time::utc;
use tidb_infoschema::InfoCache;
use tidb_infoschema::infoschema_v2::Ctx;
use tidb_kv::kv::Storage;
use tidb_kv::txn_scope_var::GlobalTxnScope;
use tidb_model::TableInfo;
use tidb_parser::ast::Stmt;
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_tablecodec::tablecodec as tc;
use tidb_types::datum::Datum;

use crate::bind_info::{decode_record_datums, handle_col_ids};
use crate::meta_policy::{MetaReadPolicy, MetaReadTier};

const YIELD_STRIDE: usize = 256;

static REGEXP_PAT: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^/(?:\\.|[^/])+/").expect("valid regexp"));
static DOUBLE_QUOTED_PAT: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"^"(?:""|[^"])+""#).expect("valid regexp"));
static BACKQUOTED_PAT: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^`(?:``|[^`])+`").expect("valid regexp"));
static WILDCARD_RANGE_PAT: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\[!?(?:\\[^0-9a-zA-Z]|[^\\\]])+\]").expect("valid regexp"));

/// Matcher for one schema or table component of a Go `table-filter` rule.
#[derive(Clone, Debug)]
enum PatternMatcher {
    Literal(String),
    True,
    Regex(Regex),
}

impl PatternMatcher {
    // glue: evaluate parsed table-filter pattern matcher
    fn match_str(&self, name: &str) -> bool {
        match self {
            Self::Literal(s) => s == name,
            Self::True => true,
            Self::Regex(re) => re.is_match(name),
        }
    }
}

/// Parsed single-rule table filter from `mysql.capture_plan_baselines_blacklist`
/// (`tablefilter.Filter`, `pkg/bindinfo/capture.go:68-84`).
#[derive(Clone, Debug)]
pub struct CaptureTableFilter {
    schema: PatternMatcher,
    table: PatternMatcher,
}

impl CaptureTableFilter {
    /// Returns `true` if `(schema, table)` matches this blacklist rule.
    // glue: tablefilter.Filter.MatchTable for CaptureTableFilter
    pub fn match_table(&self, schema: &str, table: &str) -> bool {
        self.schema.match_str(schema) && self.table.match_str(table)
    }
}

/// Checks whether `table_filter` is valid and parses it (`pkg/bindinfo/capture.go:68-84`).
///
/// Forbids leading `!` and `@` (matching Go's safety guard), empty strings, and malformed
/// `schema.table` patterns; accepts Go `table-filter` wildcards (`*`, `?`, `[...]`, `[!...]`),
/// `/regex/`, `"double"`, and `` `backtick` `` identifiers.
// go: pkg/bindinfo/capture.go ParseCaptureTableFilter L1
pub fn parse_capture_table_filter(table_filter: &str) -> Option<CaptureTableFilter> {
    let trimmed = table_filter.trim_start_matches([' ', '\t']);
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.starts_with('!') || trimmed.starts_with('@') {
        return None;
    }
    let line = trimmed.trim_end_matches([' ', '\t']);
    if line.is_empty() || line.starts_with('#') {
        // Go `tablefilter.Parse([]string{"#..."})` succeeds with an empty filter (matches nothing);
        // treat comments consistently by returning a filter that matches nothing? Wait: Go returns
        // `(tableFilter{}, true)` for `#comment`, which never matches any table.
        if line.starts_with('#') {
            return Some(CaptureTableFilter {
                schema: PatternMatcher::Regex(Regex::new("a^").expect("never matches")),
                table: PatternMatcher::Regex(Regex::new("a^").expect("never matches")),
            });
        }
        return None;
    }
    let (schema, rest) = parse_pattern(line, true)?;
    let rest = rest.strip_prefix('.')?;
    let (table, trailing) = parse_pattern(rest, true)?;
    if !trailing.is_empty() {
        return None;
    }
    Some(CaptureTableFilter { schema, table })
}

// glue: compile regex pattern matcher for table-filter blacklist
fn new_regex_matcher(pat: &str) -> Option<PatternMatcher> {
    if pat == "(?s)^.*$" {
        return Some(PatternMatcher::True);
    }
    Regex::new(pat).ok().map(PatternMatcher::Regex)
}

// glue: parse one schema/table pattern token for table-filter blacklist
fn parse_pattern(line: &str, needs_dot_separator: bool) -> Option<(PatternMatcher, &str)> {
    let first = *line.as_bytes().first()?;
    match first {
        b'/' => {
            let m = REGEXP_PAT.find(line)?;
            let inner = &line[1..m.end() - 1];
            let matcher = new_regex_matcher(inner)?;
            Some((matcher, &line[m.end()..]))
        }
        b'"' => {
            let m = DOUBLE_QUOTED_PAT.find(line)?;
            let unescaped = line[1..m.end() - 1].replace("\"\"", "\"");
            Some((PatternMatcher::Literal(unescaped), &line[m.end()..]))
        }
        b'`' => {
            let m = BACKQUOTED_PAT.find(line)?;
            let unescaped = line[1..m.end() - 1].replace("``", "`");
            Some((PatternMatcher::Literal(unescaped), &line[m.end()..]))
        }
        _ => parse_wildcard_pattern(line, needs_dot_separator),
    }
}

// glue: parse wildcard pattern syntax for table-filter blacklist
fn parse_wildcard_pattern(line: &str, needs_dot_separator: bool) -> Option<(PatternMatcher, &str)> {
    let bytes = line.as_bytes();
    let mut literal = String::with_capacity(line.len());
    let mut pattern = String::with_capacity(line.len() + 6);
    pattern.push_str("(?s)^");
    let mut is_literal = true;
    let mut i = 0usize;

    while i < bytes.len() {
        let c = bytes[i];
        match c {
            b'\\' => {
                if i + 1 >= bytes.len() {
                    return None;
                }
                let esc = bytes[i + 1];
                if esc.is_ascii_alphanumeric() {
                    return None;
                }
                if is_literal {
                    // Safe because we advance on UTF-8 char boundaries below for non-ASCII.
                    if esc < 0x80 {
                        literal.push(esc as char);
                    } else {
                        let ch = line[i + 1..].chars().next()?;
                        literal.push(ch);
                        pattern.push(ch);
                        i += 1 + ch.len_utf8();
                        continue;
                    }
                }
                if esc < 0x80 {
                    pattern.push('\\');
                    pattern.push(esc as char);
                    i += 2;
                } else {
                    let ch = line[i + 1..].chars().next()?;
                    pattern.push(ch);
                    i += 1 + ch.len_utf8();
                }
            }
            b'.' => {
                if needs_dot_separator {
                    break;
                }
                return None;
            }
            b'*' => {
                is_literal = false;
                pattern.push_str(".*");
                i += 1;
            }
            b'?' => {
                is_literal = false;
                pattern.push('.');
                i += 1;
            }
            b'[' => {
                is_literal = false;
                let m = WILDCARD_RANGE_PAT.find(&line[i..])?;
                let end = i + m.end();
                match bytes[i + 1] {
                    b'!' => {
                        pattern.push_str("[^");
                        pattern.push_str(&line[i + 2..end]);
                    }
                    b'^' => {
                        pattern.push_str(r"[\^");
                        pattern.push_str(&line[i + 2..end]);
                    }
                    _ => pattern.push_str(&line[i..end]),
                }
                i = end;
            }
            _ if c == b'$' || c == b'_' || c.is_ascii_alphanumeric() => {
                if is_literal {
                    literal.push(c as char);
                }
                pattern.push(c as char);
                i += 1;
            }
            _ if c >= 0x80 => {
                let ch = line[i..].chars().next()?;
                if is_literal {
                    literal.push(ch);
                }
                pattern.push(ch);
                i += ch.len_utf8();
            }
            _ => return None,
        }
    }

    let rest = &line[i..];
    if is_literal {
        return Some((PatternMatcher::Literal(literal), rest));
    }
    pattern.push('$');
    let matcher = new_regex_matcher(&pattern)?;
    Some((matcher, rest))
}

/// Capture blacklist filter loaded from `mysql.capture_plan_baselines_blacklist`
/// (`pkg/bindinfo/capture.go:32-65`).
#[derive(Clone, Debug)]
pub struct CaptureFilter {
    pub frequency: i64,
    pub tables: Vec<CaptureTableFilter>,
    pub users: HashSet<String>,
    pub fail: bool,
    pub current_db: String,
}

impl Default for CaptureFilter {
    // glue: Go extractCaptureFilterFromStorage initializes frequency = 1
    fn default() -> Self {
        Self {
            frequency: 1,
            tables: Vec::new(),
            users: HashSet::new(),
            fail: false,
            current_db: String::new(),
        }
    }
}

impl CaptureFilter {
    /// Checks a single `(schema_lower, table_lower)` reference against `self.tables`
    /// (`pkg/bindinfo/capture.go:41-57`).
    // go: pkg/bindinfo/capture.go captureFilter.Enter L1
    pub fn enter(&mut self, schema_lower: &str, table_lower: &str) -> bool {
        let db = if schema_lower.is_empty() {
            self.current_db.as_str()
        } else {
            schema_lower
        };
        for table_filter in &self.tables {
            if table_filter.match_table(db, table_lower) {
                self.fail = true;
            }
        }
        self.fail
    }

    /// Leave hook matching Go's `ast.Visitor` (`pkg/bindinfo/capture.go:59-61`).
    // go: pkg/bindinfo/capture.go captureFilter.Leave L1
    pub fn leave(&self) -> bool {
        true
    }

    /// Returns `true` when neither table nor user blacklist rules are present
    /// (`pkg/bindinfo/capture.go:63-65`).
    // go: pkg/bindinfo/capture.go captureFilter.isEmpty L1
    pub fn is_empty(&self) -> bool {
        self.tables.is_empty() && self.users.is_empty()
    }

    /// Evaluates `self.tables` across all table references in `stmt` using `current_db`,
    /// returning `true` when any table is blacklisted.
    // glue: walk AST TableNames via captureFilter.Enter/Leave
    pub fn matches_stmt_tables(&mut self, stmt: &Stmt, current_db: &str) -> bool {
        self.fail = false;
        self.current_db = current_db.to_lowercase();
        for (schema, table) in tidb_parser::collect_table_names(stmt) {
            if self.enter(&schema, &table) {
                break;
            }
            if !self.leave() {
                break;
            }
        }
        self.fail
    }

    /// Returns `true` when `self.users` is non-empty and every user in `users` is blacklisted
    /// (`pkg/bindinfo/capture.go:158-169`).
    // glue: user-blacklist predicate from CaptureBaselines
    pub fn filters_all_users<'a>(&self, mut users: impl Iterator<Item = &'a str>) -> bool {
        if self.users.is_empty() {
            return false;
        }
        users.all(|u| self.users.contains(u))
    }
}

/// Parses `(filter_type, filter_value)` rows from `mysql.capture_plan_baselines_blacklist` into a
/// [`CaptureFilter`] (`pkg/bindinfo/capture.go:100-130`).
// glue: row parser for globalBindingHandle.extractCaptureFilterFromStorage
pub fn extract_capture_filter_from_rows(rows: &[(String, String)]) -> CaptureFilter {
    let mut filter = CaptureFilter::default();
    for (raw_tp, raw_val) in rows {
        let filter_tp = raw_tp.to_lowercase();
        let val_str = raw_val.to_lowercase();
        match filter_tp.as_str() {
            "table" => match parse_capture_table_filter(&val_str) {
                Some(tf) => filter.tables.push(tf),
                None => {
                    tidb_base::log_warn!(
                        "capture table filter is invalid, ignore it",
                        "filter_value" => val_str.as_str(),
                    );
                }
            },
            "user" => {
                filter.users.insert(val_str);
            }
            "frequency" => match val_str.parse::<i64>() {
                Ok(f) if f < 1 => {
                    tidb_base::log_warn!(
                        "frequency threshold is less than 1, ignore it",
                        "frequency" => f,
                    );
                }
                Ok(f) => {
                    if f > filter.frequency {
                        filter.frequency = f;
                    }
                }
                Err(err) => {
                    let err_str = err.to_string();
                    tidb_base::log_warn!(
                        "failed to parse frequency type value, ignore it",
                        "filter_value" => val_str.as_str(),
                        "error" => err_str.as_str(),
                    );
                }
            },
            _ => {
                tidb_base::log_warn!(
                    "unknown capture filter type, ignore it",
                    "filter_type" => filter_tp.as_str(),
                );
            }
        }
    }
    filter
}

/// Reads `(filter_type, filter_value)` rows directly from `mysql.capture_plan_baselines_blacklist`
/// via a TiKV snapshot (`D13.2` Slice 6).
// glue: direct-KV reader for mysql.capture_plan_baselines_blacklist
pub async fn load_capture_blacklist_rows(
    store: &Arc<dyn Storage>,
    info_cache: &InfoCache,
    policy: &MetaReadPolicy,
) -> Result<Vec<(String, String)>, Error> {
    let Some(is) = info_cache.get_latest() else {
        return Ok(Vec::new());
    };
    let tbl: Arc<TableInfo> = match is
        .table_by_name(
            Ctx::background(),
            &CIStr::new("mysql"),
            &CIStr::new("capture_plan_baselines_blacklist"),
        )
        .await
    {
        Ok(tbl_ref) => Arc::clone(tbl_ref.meta()),
        Err(err) => return Err(err),
    };

    let cols = tbl.columns.as_deref().unwrap_or(&[]);
    let find_col = |name: &str| -> Result<(i64, FieldType), Error> {
        cols.iter()
            .find(|c| c.name.l == name)
            .map(|c| (c.id, c.field_type.clone()))
            .ok_or_else(|| {
                tidb_base::errors::new(format!(
                    "mysql.capture_plan_baselines_blacklist missing column `{name}`"
                ))
            })
    };
    let (tp_id, tp_ft) = find_col("filter_type")?;
    let (val_id, val_ft) = find_col("filter_value")?;
    let mut col_types: HashMap<i64, &FieldType> = HashMap::with_capacity(2);
    col_types.insert(tp_id, &tp_ft);
    col_types.insert(val_id, &val_ft);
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
    let loc = utc();
    let mut rows = Vec::new();
    let mut steps = 0usize;
    while it.valid() {
        let key_bytes = &it.key().0;
        if tc::is_record_key(key_bytes) {
            let decoded =
                decode_record_datums(key_bytes, it.value(), &col_types, &handle_cols, &loc)?;
            let tp = datum_to_string(decoded.get(&tp_id));
            let val = datum_to_string(decoded.get(&val_id));
            rows.push((tp, val));
        }
        it.next().await?;
        steps += 1;
        if steps.is_multiple_of(YIELD_STRIDE) {
            tokio::task::yield_now().await;
        }
    }
    it.close();
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(rows)
}

// glue: convert optional decoded Datum to UTF-8 string
fn datum_to_string(d: Option<&Datum>) -> String {
    match d {
        None => String::new(),
        Some(d) if d.is_null() => String::new(),
        Some(d) => match d.to_string() {
            Ok(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
            Err(_) => String::new(),
        },
    }
}

/// Generates bindable SQL by stripping existing hints from `stmt_node`, restoring with
/// `default_db`, and injecting `/*+ plan_hint*/` after `SELECT`
/// (`pkg/bindinfo/global_handle.go:609-673`).
///
/// Unported DML statements (`Stmt::Unported`) and unsupported statement types safely return an
/// empty string without panicking (`spec.md` §5.3 #6).
// go: pkg/bindinfo/global_handle.go GenerateBindingSQL L2 (DML ASTs are Stmt::Unported on read-only stack and safely return "")
pub fn generate_binding_sql(
    stmt_node: &mut Stmt,
    plan_hint: &str,
    skip_check_if_has_param: bool,
    default_db: &str,
) -> String {
    if plan_hint.is_empty() {
        return String::new();
    }
    if !skip_check_if_has_param && tidb_parser::stmt_has_param_marker(stmt_node) {
        return String::new();
    }
    tidb_parser::strip_hints_in_stmt(stmt_node);
    let Ok(bind_sql) = stmt_node.restore_with_default_db(default_db) else {
        return String::new();
    };
    if bind_sql.is_empty() {
        return String::new();
    }
    match stmt_node {
        Stmt::Select(sel) => {
            if let Some(with_clause) = &sel.with {
                let Some(with_idx) = bind_sql.find("WITH") else {
                    return String::new();
                };
                let Ok(with_restored) = with_clause.restore_with_default_db(default_db) else {
                    return String::new();
                };
                let with_end = with_idx + with_restored.len();
                if with_end > bind_sql.len() || !bind_sql.is_char_boundary(with_end) {
                    return String::new();
                }
                let tail = bind_sql[with_end..].replacen(
                    "SELECT",
                    &format!("SELECT /*+ {plan_hint}*/"),
                    1,
                );
                let mut out = String::with_capacity(with_restored.len() + tail.len());
                out.push_str(&bind_sql[with_idx..with_end]);
                out.push_str(&tail);
                return out;
            }
            let Some(select_idx) = bind_sql.find("SELECT") else {
                return String::new();
            };
            bind_sql[select_idx..].replacen("SELECT", &format!("SELECT /*+ {plan_hint}*/"), 1)
        }
        _ => String::new(),
    }
}

/// Computes Go's `util/parser.GetDefaultDB(stmt, current_db)` for baseline capture.
// glue: matches util/parser.GetDefaultDB for CaptureBaselines
pub(crate) fn capture_default_db(stmt: &Stmt, current_db: &str) -> String {
    let tables = tidb_parser::collect_table_names(stmt);
    if tables.iter().any(|(s, _)| s.is_empty()) {
        current_db.to_lowercase()
    } else {
        String::new()
    }
}
