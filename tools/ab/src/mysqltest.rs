//! Reading mysql-tester `.test` files (TiDB's `tests/integrationtest/t`) and classifying their
//! statements for the hybrid run of `ab integrationtest`.
//!
//! The file format follows pingcap/mysql-tester: lines are trimmed; `#` lines are comments;
//! `--cmd args` lines are directives; other lines are SQL, joined until a line ends with `;`.
//! A comment or directive line also ends a statement that has no `;` yet. `connect (...)`,
//! `connection name` and `disconnect name` are written without `--`.

use crate::sql::{self, TokenKind, Word, skip_quoted, words};

/// One item of a test file, in order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Item {
    /// `--cmd arg` (cmd lower-cased, `;` stripped from the end).
    Directive {
        line: usize,
        cmd: String,
        arg: String,
    },
    /// A SQL statement without its trailing `;`.
    Query { line: usize, sql: String },
    /// `connect (name, host, user, password, db)`.
    Connect {
        line: usize,
        name: String,
        user: String,
        password: String,
        db: String,
    },
    /// `connection name`.
    Connection { line: usize, name: String },
    /// `disconnect name`.
    Disconnect { line: usize, name: String },
}

/// Directives mysql-tester knows (and whether `ab integrationtest` acts on them). Lines such as
/// `-- text` or `--` alone are comments.
pub const DIRECTIVES: [&str; 15] = [
    "error",
    "echo",
    "sorted_result",
    "replace_regex",
    "replace_column",
    "enable_warnings",
    "disable_warnings",
    "enable_info",
    "disable_info",
    "enable_result_log",
    "disable_result_log",
    "remove_file",
    "begin_concurrent",
    "end_concurrent",
    "sleep",
];

pub fn parse(src: &str) -> Vec<Item> {
    // (first line, text) of the raw queries, as mysql-tester's loadQueries builds them.
    let mut raw: Vec<(usize, String)> = Vec::new();
    let mut new_stmt = true;
    let mut out = Vec::new();
    let flush = |raw: &mut Vec<(usize, String)>, out: &mut Vec<Item>| {
        for (line, q) in raw.drain(..) {
            if let Some(item) = query_item(line, &q) {
                out.push(item);
            }
        }
    };
    for (i, l) in src.lines().enumerate() {
        let line = i + 1;
        let s = l.trim();
        if s.starts_with('#') {
            new_stmt = true;
            continue;
        }
        if let Some(d) = s.strip_prefix("--") {
            flush(&mut raw, &mut out);
            new_stmt = true;
            // `--error 1146` and `-- error 1146` are both directives; `-- text` is a comment.
            let d = d.trim().trim_end_matches(';').trim_end();
            let (cmd, arg) = match d.find(char::is_whitespace) {
                Some(p) => (&d[..p], d[p..].trim()),
                None => (d, ""),
            };
            let cmd = cmd.to_ascii_lowercase();
            if DIRECTIVES.contains(&cmd.as_str()) {
                out.push(Item::Directive {
                    line,
                    cmd,
                    arg: arg.to_string(),
                });
            }
            continue;
        }
        if s.is_empty() {
            continue;
        }
        if new_stmt {
            flush(&mut raw, &mut out);
            raw.push((line, s.to_string()));
        } else if let Some(last) = raw.last_mut() {
            last.1.push('\n');
            last.1.push_str(s);
        }
        new_stmt = s.ends_with(';');
    }
    flush(&mut raw, &mut out);
    out
}

fn query_item(line: usize, q: &str) -> Option<Item> {
    let sql = q.trim().trim_end_matches(';').trim_end();
    if sql.is_empty() {
        return None;
    }
    let lower = sql.to_ascii_lowercase();
    let first = lower
        .split(|c: char| c.is_whitespace() || c == '(')
        .next()?;
    let rest = sql[first.len()..].trim();
    match first {
        "connect" => {
            let inner = rest.trim_start_matches('(').trim_end_matches(')');
            let f: Vec<String> = inner.split(',').map(|x| x.trim().to_string()).collect();
            let get = |i: usize| f.get(i).cloned().unwrap_or_default();
            Some(Item::Connect {
                line,
                name: get(0),
                user: get(2),
                password: get(3),
                db: get(4),
            })
        }
        "connection" => Some(Item::Connection {
            line,
            name: rest.to_string(),
        }),
        "disconnect" => Some(Item::Disconnect {
            line,
            name: rest.to_string(),
        }),
        _ => Some(Item::Query {
            line,
            sql: sql.to_string(),
        }),
    }
}

/// What the hybrid run does with a statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Class {
    /// Read-only: runs on A and B and is compared. The tag is `select`, `show` or `explain`.
    Read(&'static str),
    /// Session state (session SET, SET ROLE, SET RESOURCE GROUP, USE, PREPARE, DEALLOCATE,
    /// SELECT ... INTO @var, CREATE / DROP of a session binding) or the state of one server
    /// (ADMIN RELOAD of a blacklist table): runs on A and is mirrored to B; not compared.
    Session,
    /// Everything else (DML, DDL, transactions, global settings, locking reads, ADMIN, ...):
    /// A only.
    Write,
}

fn has_seq(w: &[Word], seq: &[&str]) -> bool {
    w.windows(seq.len())
        .any(|win| win.iter().zip(seq).all(|(a, b)| a.text == *b))
}

/// `CREATE | DROP [SESSION] BINDING ..`: without a scope a binding is the session's.
fn is_session_binding_change(w: &[Word]) -> bool {
    let t = |i: usize| w.get(i).map_or("", |x| x.text.as_str());
    matches!(t(0), "CREATE" | "DROP")
        && (t(1) == "BINDING" || (t(1) == "SESSION" && t(2) == "BINDING"))
}

/// `ADMIN RELOAD EXPR_PUSHDOWN_BLACKLIST | OPT_RULE_BLACKLIST`: only the server that runs it
/// reads the table again.
fn reloads_blacklist(w: &[Word]) -> bool {
    has_seq(w, &["ADMIN", "RELOAD", "EXPR_PUSHDOWN_BLACKLIST"])
        || has_seq(w, &["ADMIN", "RELOAD", "OPT_RULE_BLACKLIST"])
}

/// Whether a `SET` changes more than its session: one of its targets is a global, persisted or
/// instance variable. A value that only reads one (`SET x = @@GLOBAL.x`) does not count, except
/// for a user variable, which would then hold each server's own global value.
fn sets_shared_state(sql: &str) -> bool {
    let names_shared = |toks: &[sql::Token]| {
        toks.iter().any(|t| {
            let text = t.text(sql).to_ascii_uppercase();
            matches!(
                text.as_str(),
                "GLOBAL" | "PERSIST" | "PERSIST_ONLY" | "INSTANCE"
            ) || ["@@GLOBAL.", "@@PERSIST", "@@INSTANCE."]
                .iter()
                .any(|p| text.starts_with(p))
        })
    };
    let toks = sql::tokens(sql);
    if !assigned_user_vars(sql).is_empty() {
        return names_shared(&toks);
    }
    toks.split(|t| t.depth == 0 && t.kind == TokenKind::Punct && t.text(sql) == ",")
        .any(|item| {
            let target = item
                .iter()
                .position(|t| t.depth == 0 && t.kind == TokenKind::Punct && t.text(sql) == "=")
                .unwrap_or(item.len());
            names_shared(&item[..target])
        })
}

/// Classifies a statement. `prepared_read(name)` tells whether a prepared statement of that
/// name is a read (for EXECUTE).
pub fn classify(sql: &str, prepared_read: impl Fn(&str) -> Option<bool>) -> Class {
    let w = words(sql);
    let Some(first) = w.first() else {
        return Class::Write;
    };
    let second = w.get(1).map_or("", |x| x.text.as_str());
    match first.text.as_str() {
        "SELECT" | "TABLE" | "VALUES" | "WITH" => select_class(&w),
        "SHOW" => Class::Read("show"),
        "EXPLAIN" | "DESC" | "DESCRIBE" => {
            // EXPLAIN ANALYZE executes the statement: a read only if that statement is one.
            if let Some(a) = w.iter().skip(1).take(3).position(|x| x.text == "ANALYZE") {
                let stmt = w[a + 2..].iter().position(|x| {
                    matches!(
                        x.text.as_str(),
                        "SELECT"
                            | "TABLE"
                            | "VALUES"
                            | "WITH"
                            | "INSERT"
                            | "UPDATE"
                            | "DELETE"
                            | "REPLACE"
                            | "LOAD"
                            | "IMPORT"
                    )
                });
                return match stmt.map(|p| select_class(&w[a + 2 + p..])) {
                    Some(Class::Read(_)) => Class::Read("explain"),
                    _ => Class::Write,
                };
            }
            Class::Read("explain")
        }
        "USE" => Class::Session,
        "PREPARE" => Class::Session,
        "DEALLOCATE" => Class::Session,
        "DROP" if second == "PREPARE" => Class::Session,
        "DROP" if second == "HYPO" && w.get(2).is_some_and(|x| x.text == "INDEX") => Class::Session,
        "CREATE" if is_create_hypo_index(&w) => Class::Session,
        "CREATE" | "DROP" if is_session_binding_change(&w) => Class::Session,
        "ADMIN" if reloads_blacklist(&w) => Class::Session,
        "EXECUTE" => match execute_name(sql).and_then(|n| prepared_read(&n)) {
            Some(true) => Class::Read("select"),
            _ => Class::Write,
        },
        "SET" => {
            if matches!(second, "PASSWORD" | "DEFAULT" | "CONFIG" | "BINDING") {
                return Class::Write;
            }
            if sets_shared_state(sql) {
                return Class::Write;
            }
            Class::Session
        }
        _ => Class::Write,
    }
}

/// Whether `w` is a `CREATE [UNIQUE|...] INDEX ... TYPE|USING HYPO` statement (session-local
/// hypothetical index DDL). Matches Go `parser.y:4257-4272`: an option-list `TYPE`/`USING` after
/// `ON` overrides the `IndexTypeOpt` before `ON`, and the last option-list type wins.
fn is_create_hypo_index(w: &[Word]) -> bool {
    let mut i = 1;
    if w.get(i).is_some_and(|x| {
        matches!(
            x.text.as_str(),
            "UNIQUE" | "SPATIAL" | "FULLTEXT" | "VECTOR"
        )
    }) {
        i += 1;
    }
    if !w.get(i).is_some_and(|x| x.text == "INDEX") {
        return false;
    }
    let mut before_on: Option<&str> = None;
    let mut after_on: Option<&str> = None;
    let mut seen_on = false;
    let mut j = i + 1;
    while j < w.len() {
        if w[j].depth == 0 {
            if !seen_on && w[j].text == "ON" {
                seen_on = true;
            } else if matches!(w[j].text.as_str(), "TYPE" | "USING")
                && let Some(next) = w.get(j + 1)
                && next.depth == 0
            {
                if seen_on {
                    after_on = Some(next.text.as_str());
                } else {
                    before_on = Some(next.text.as_str());
                }
                j += 2;
                continue;
            }
        }
        j += 1;
    }
    after_on.or(before_on) == Some("HYPO")
}

/// `w` starts at the statement keyword.
fn select_class(w: &[Word]) -> Class {
    if !matches!(
        w.first().map(|x| x.text.as_str()),
        Some("SELECT" | "TABLE" | "VALUES" | "WITH")
    ) {
        return Class::Write;
    }
    for bad in [
        &["FOR", "UPDATE"][..],
        &["FOR", "SHARE"],
        &["LOCK", "IN", "SHARE", "MODE"],
        &["INTO", "OUTFILE"],
        &["INTO", "DUMPFILE"],
    ] {
        if has_seq(w, bad) {
            return Class::Write;
        }
    }
    // WITH ... UPDATE/DELETE/INSERT (function names such as INSERT() are followed by a
    // parenthesis, which keywords are not, but a CTE body is in parentheses anyway).
    if w[0].text == "WITH"
        && w.iter().any(|x| {
            x.depth == 0 && matches!(x.text.as_str(), "UPDATE" | "DELETE" | "INSERT" | "REPLACE")
        })
    {
        return Class::Write;
    }
    if w.windows(2)
        .any(|p| p[0].text == "INTO" && p[1].text.starts_with('@'))
    {
        return Class::Session;
    }
    Class::Read("select")
}

/// For `PREPARE name FROM 'sql'`: the name (lower-cased) and the statement text, if literal.
pub fn prepare_parts(sql: &str) -> Option<(String, Option<String>)> {
    let toks = sql::tokens(sql);
    let mut it = toks
        .iter()
        .filter(|t| t.kind != TokenKind::Punct || t.text(sql) != ";");
    let first = it.next()?;
    if first.kind != TokenKind::Word || !first.text(sql).eq_ignore_ascii_case("prepare") {
        return None;
    }
    let name_tok = it.next()?;
    let name = match name_tok.kind {
        TokenKind::Word => name_tok.text(sql).to_ascii_lowercase(),
        TokenKind::Quoted => unquote(name_tok.text(sql)).to_ascii_lowercase(),
        _ => return None,
    };
    let from = it.next()?;
    if from.kind != TokenKind::Word || !from.text(sql).eq_ignore_ascii_case("from") {
        return None;
    }
    let body_tok = it.next()?;
    if body_tok.kind != TokenKind::Str {
        return Some((name, None));
    }
    let rest = body_tok.text(sql);
    let q = rest.chars().next()?;
    let body = &rest[1..];
    let mut text = String::new();
    let mut chars = body.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\\' {
            if let Some(n) = chars.next() {
                text.push(n);
            }
        } else if c == q {
            if chars.peek() == Some(&q) {
                chars.next();
                text.push(q);
            } else {
                return Some((name, Some(text)));
            }
        } else {
            text.push(c);
        }
    }
    Some((name, None))
}

/// For `EXECUTE name [USING ...]`: the prepared statement name (lower-cased, unquoted).
pub fn execute_name(sql: &str) -> Option<String> {
    let toks = sql::tokens(sql);
    let mut it = toks
        .iter()
        .filter(|t| t.kind != TokenKind::Punct || t.text(sql) != ";");
    let first = it.next()?;
    if first.kind != TokenKind::Word || !first.text(sql).eq_ignore_ascii_case("execute") {
        return None;
    }
    let name_tok = it.next()?;
    match name_tok.kind {
        TokenKind::Word => Some(name_tok.text(sql).to_ascii_lowercase()),
        TokenKind::Quoted => Some(unquote(name_tok.text(sql)).to_ascii_lowercase()),
        _ => None,
    }
}

/// For `DEALLOCATE PREPARE name` / `DROP PREPARE name`: the prepared statement name (lower-cased,
/// unquoted).
pub fn deallocate_name(sql: &str) -> Option<String> {
    let toks = sql::tokens(sql);
    let mut it = toks
        .iter()
        .filter(|t| t.kind != TokenKind::Punct || t.text(sql) != ";");
    let first = it.next()?;
    if first.kind != TokenKind::Word
        || !(first.text(sql).eq_ignore_ascii_case("deallocate")
            || first.text(sql).eq_ignore_ascii_case("drop"))
    {
        return None;
    }
    let second = it.next()?;
    if second.kind != TokenKind::Word || !second.text(sql).eq_ignore_ascii_case("prepare") {
        return None;
    }
    let name_tok = it.next()?;
    match name_tok.kind {
        TokenKind::Word => Some(name_tok.text(sql).to_ascii_lowercase()),
        TokenKind::Quoted => Some(unquote(name_tok.text(sql)).to_ascii_lowercase()),
        _ => None,
    }
}

/// The session variables a session statement assigns, lower-cased without `@@session.` /
/// `SESSION`, each with whether it is set back to `DEFAULT`. `SET NAMES` / `SET CHARACTER SET`
/// assign the connection's character set variables; `USE` assigns `database`. User variables
/// (`@x`) and other statements give nothing.
pub fn session_vars(sql: &str) -> Vec<(String, bool)> {
    session_assignments(sql)
        .into_iter()
        .map(|(var, default, _)| (var, default))
        .collect()
}

/// The non-DEFAULT plain assignments of a session `SET`: variable (lower case) and the value
/// as written, without quotes (`set tidb_cost_model_version = 2`,
/// `set @@x = 'dynamic'`, `set y = on`). Expressions (`@v`, `1 + 1`, functions) and the
/// `SET NAMES` / `CHARSET` / `USE` forms are left out.
pub fn session_var_values(sql: &str) -> Vec<(String, String)> {
    session_assignments(sql)
        .into_iter()
        .filter(|(var, default, _)| !default && var != "database" && is_valid_sysvar_ident(var))
        .filter_map(|(var, _, value)| {
            let v = value?;
            let plain = if let Some(q) = v.chars().next().filter(|c| *c == '\'' || *c == '"') {
                let inner = v.strip_prefix(q)?.strip_suffix(q)?;
                (!inner.contains(q)).then(|| inner.to_string())?
            } else {
                v.chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-'))
                    .then(|| v.clone())?
            };
            Some((var, plain))
        })
        .collect()
}

/// Whether B's answer to `SELECT @@SESSION.x` (`b_value`, as `single_cell_result` gives it)
/// is the value a `SET` assigned (`assigned`, from [`session_var_values`]): then B rejecting
/// that `SET` changes nothing (#749: `set tidb_cost_model_version=2`, the default).
pub fn same_setting(b_value: &str, assigned: &str) -> bool {
    // Booleans compare by meaning; anything else as Go shows it, case included (Go keeps
    // `set mpp_version = unspecified` lower case, while tidb-rs's default is UNSPECIFIED).
    fn norm(v: &str) -> String {
        let v = v.trim().trim_matches('"');
        match v.to_ascii_uppercase().as_str() {
            "ON" | "TRUE" | "1" => "1".into(),
            "OFF" | "FALSE" | "0" => "0".into(),
            _ => v.to_string(),
        }
    }
    norm(b_value) == norm(assigned)
}

/// `session_vars` plus each assignment's value text (as written; None for SET NAMES / USE).
fn session_assignments(sql: &str) -> Vec<(String, bool, Option<String>)> {
    let w = words(sql);
    let first = w.first().map_or("", |x| x.text.as_str());
    let second = w.get(1).map_or("", |x| x.text.as_str());
    if first == "USE" {
        return vec![("database".into(), false, None)];
    }
    if first != "SET" {
        return Vec::new();
    }
    if second == "NAMES"
        || second == "CHARSET"
        || (second == "CHARACTER" && w.get(2).is_some_and(|x| x.text == "SET"))
    {
        let default = w.get(2).is_some_and(|x| x.text == "DEFAULT")
            || w.get(3).is_some_and(|x| x.text == "DEFAULT");
        return [
            "character_set_client",
            "character_set_connection",
            "character_set_results",
            "collation_connection",
        ]
        .iter()
        .map(|v| (v.to_string(), default, None))
        .collect();
    }
    // `SET a = x, @@b = y, SESSION c := z`: split at top-level commas.
    let t = sql.trim_start();
    if !t.get(..3).is_some_and(|k| k.eq_ignore_ascii_case("set")) {
        return Vec::new();
    }
    let body = t[3..].trim_end().trim_end_matches(';');
    let b = body.as_bytes();
    let mut items = Vec::new();
    let (mut depth, mut start, mut i) = (0u32, 0, 0);
    while i < b.len() {
        match b[i] {
            b'\'' | b'"' | b'`' => {
                i = skip_quoted(b, i);
                continue;
            }
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            b',' if depth == 0 => {
                items.push(&body[start..i]);
                start = i + 1;
            }
            _ => {}
        }
        i += 1;
    }
    items.push(&body[start..]);
    let mut out = Vec::new();
    for item in items {
        let Some(eq) = item.find('=') else { continue };
        let target = item[..eq].trim_end_matches(':').trim().to_ascii_lowercase();
        let raw = item[eq + 1..].trim();
        let value = raw.to_ascii_uppercase();
        let mut name = target.as_str();
        for p in ["session ", "local "] {
            if let Some(r) = name.strip_prefix(p) {
                name = r.trim_start();
            }
        }
        for p in ["@@session.", "@@local.", "@@"] {
            if let Some(r) = name.strip_prefix(p) {
                name = r;
                break;
            }
        }
        if name.is_empty() || name.starts_with('@') {
            continue;
        }
        out.push((
            name.trim_matches('`').to_string(),
            value == "DEFAULT",
            Some(raw.to_string()),
        ));
    }
    out
}

/// Whether a statement is `USE db`.
pub fn is_use(sql: &str) -> bool {
    words(sql).first().is_some_and(|w| w.text == "USE")
}

/// Whether a session variable can change what a read returns (the database, character sets
/// and collations, SQL mode, time, memory quota, snapshot / external timestamp reads, ...).
/// When tidb-rs rejects setting one of these, its session no longer answers like Go's; the
/// other variables only steer plans and execution (cost model, concurrency, chunk sizes, ...).
/// After rejecting one of those, only the reads that show the plan or the variable itself
/// differ ([`reads_plan`], [`reads_session_var`]); the other reads are still compared.
/// Variables that change the errors or warnings Go returns count as result-affecting:
/// `tidb_enable_vectorized_expression` (the vectorized and row-based builtins warn
/// differently), `tidb_enable_new_only_full_group_by_check` (a different ONLY_FULL_GROUP_BY
/// check and message), `tidb_opt_range_max_size` (warning 1105 when ranges fall back to a
/// full range) and `tidb_enable_non_prepared_plan_cache` (a cached plan does not repeat the
/// warnings of building it: `planner/core/plan_cache` TestIssue43311).
pub fn affects_results(var: &str) -> bool {
    var.starts_with("character_set_")
        || var.starts_with("collation_")
        || matches!(
            var,
            "database"
                | "sql_mode"
                | "time_zone"
                | "timestamp"
                | "default_week_format"
                | "tidb_sysdate_is_now"
                | "default_collation_for_utf8mb4"
                | "div_precision_increment"
                | "sql_select_limit"
                | "max_execution_time"
                | "group_concat_max_len"
                | "block_encryption_mode"
                | "lc_time_names"
                | "tidb_mem_quota_query"
                | "tidb_enable_external_ts_read"
                | "tidb_external_ts"
                | "tidb_snapshot"
                | "tidb_read_staleness"
                | "tidb_enable_noop_functions"
                // The seeds of RAND() without an argument (`set @@rand_seed1=..`).
                | "rand_seed1"
                | "rand_seed2"
                | "tidb_enable_vectorized_expression"
                | "tidb_enable_new_only_full_group_by_check"
                | "tidb_opt_range_max_size"
                | "tidb_enable_non_prepared_plan_cache"
                // Changes 2-stage skewed COUNT(DISTINCT) wire column NotNullFlag (0x0080 vs 0x0081).
                | "tidb_opt_skew_distinct_agg"
                // A rejected `tidb_replica_read='learner'` (R44) changes inapplicable-hint warnings
                // (`INDEX_LOOKUP_PUSHDOWN`, executor/index_lookup_pushdown:201); the 6 supported
                // modes succeed on B and never diverge here.
                | "tidb_replica_read"
                // Removing `'tikv'` (`'tiflash,tidb'`) turns reads into ERROR 1815
                // (planner/core/integration:2117).
                | "tidb_isolation_read_engines"
        )
}

/// User-defined variable names (`@x`, lower-cased, without leading `@`) assigned by a statement:
/// `SET @x = ..., @y := ...`, `SELECT ... INTO @x, @y`, or inline `@x := expr` (e.g., `DO 1, @a:=1`).
pub fn assigned_user_vars(sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    for (var, _) in user_var_assignments(sql) {
        if !out.contains(&var) {
            out.push(var);
        }
    }
    out
}

/// Ordered user-variable assignments `(target, rhs_reads)` in `sql` (lower-cased without `@`).
///
/// For `SET @a = 1, @b = @a`, yields `[("a", []), ("b", ["a"])]` in evaluation order so a caller
/// tracking diverged user variables clears `@a` before checking whether `@b`'s RHS reads a diverged
/// variable. Also extracts `SELECT ... INTO @x, @y` and inline `@x := expr` assignments (such as
/// `DO 1, @a:=1` or DML expressions).
pub fn user_var_assignments(sql: &str) -> Vec<(String, Vec<String>)> {
    let toks = sql::tokens(sql);
    let Some(first) = toks.first() else {
        return Vec::new();
    };
    if first.kind != TokenKind::Word {
        return Vec::new();
    }
    let mut out = Vec::new();
    if first.text(sql).eq_ignore_ascii_case("set") {
        let len = toks
            .iter()
            .rposition(|t| !(t.depth == 0 && t.text(sql) == ";"))
            .map_or(0, |i| i + 1);
        let body = &toks[1..len];
        for item in body.split(|t| t.depth == 0 && t.kind == TokenKind::Punct && t.text(sql) == ",")
        {
            let Some(eq) = item
                .iter()
                .position(|t| t.depth == 0 && t.kind == TokenKind::Punct && t.text(sql) == "=")
            else {
                continue;
            };
            let lhs_end = if eq > 0
                && item[eq - 1].depth == 0
                && item[eq - 1].kind == TokenKind::Punct
                && item[eq - 1].text(sql) == ":"
            {
                eq - 1
            } else {
                eq
            };
            let lhs = &item[..lhs_end];
            let rhs = &item[eq + 1..];
            let (rhs_reads, rhs_writes) = scan_inline_user_vars(rhs, sql);
            for w in rhs_writes {
                out.push((w, rhs_reads.clone()));
            }
            if let Some((name, consumed)) = parse_user_var_token(lhs, 0, sql, false)
                && consumed == lhs.len()
            {
                out.push((name, rhs_reads));
            }
        }
        return out;
    }

    let (reads, writes) = scan_inline_user_vars(&toks, sql);
    for w in writes {
        out.push((w, reads.clone()));
    }
    out
}

fn is_walrus_assign(toks: &[sql::Token], idx: usize, sql: &str) -> bool {
    let (Some(colon), Some(eq)) = (toks.get(idx), toks.get(idx + 1)) else {
        return false;
    };
    colon.kind == TokenKind::Punct
        && eq.kind == TokenKind::Punct
        && colon.text(sql) == ":"
        && eq.text(sql) == "="
        && colon.end == eq.start
}

/// Scans `toks` for non-LHS user-variable reads and inline (`@x := ...` / `INTO @x, @y`) writes.
fn scan_inline_user_vars(toks: &[sql::Token], sql: &str) -> (Vec<String>, Vec<String>) {
    let mut reads = Vec::new();
    let mut writes = Vec::new();
    let mut i = 0;
    while i < toks.len() {
        if toks[i].kind == TokenKind::Word && toks[i].text(sql).eq_ignore_ascii_case("into") {
            let mut j = i + 1;
            let mut found_into_var = false;
            while j < toks.len() {
                if let Some((name, consumed)) = parse_user_var_token(toks, j, sql, false) {
                    found_into_var = true;
                    if !writes.contains(&name) {
                        writes.push(name);
                    }
                    j += consumed;
                    if j < toks.len()
                        && toks[j].kind == TokenKind::Punct
                        && toks[j].text(sql) == ","
                    {
                        j += 1;
                        continue;
                    }
                }
                break;
            }
            if found_into_var {
                i = j;
                continue;
            }
        }
        let prev_is_user_host = i > 0
            && toks[i - 1].end == toks[i].start
            && matches!(toks[i - 1].kind, TokenKind::Str | TokenKind::Quoted);
        if let Some((name, consumed)) = parse_user_var_token(toks, i, sql, prev_is_user_host) {
            if is_walrus_assign(toks, i + consumed, sql) {
                if !writes.contains(&name) {
                    writes.push(name);
                }
                i += consumed + 2;
            } else {
                if !reads.contains(&name) {
                    reads.push(name);
                }
                i += consumed;
            }
            continue;
        }
        i += 1;
    }
    (reads, writes)
}

/// User-defined variable names (`@x`, lower-cased, without leading `@`) referenced in `sql`
/// outside string literals and comments. Skips system variables (`@@...`) and `'u'@'host'` pairs.
pub fn referenced_user_vars(sql: &str) -> Vec<String> {
    let toks = sql::tokens(sql);
    let mut out = Vec::new();
    let mut i = 0;
    while i < toks.len() {
        let prev_is_user_host = i > 0
            && toks[i - 1].end == toks[i].start
            && matches!(toks[i - 1].kind, TokenKind::Str | TokenKind::Quoted);
        if let Some((name, consumed)) = parse_user_var_token(&toks, i, sql, prev_is_user_host) {
            if !out.contains(&name) {
                out.push(name);
            }
            i += consumed;
            continue;
        }
        i += 1;
    }
    out
}

fn normalize_user_var_name(raw: &str) -> String {
    let s = raw.trim();
    let unquoted = if (s.starts_with('`') && s.ends_with('`') && s.len() >= 2)
        || (s.starts_with('\'') && s.ends_with('\'') && s.len() >= 2)
        || (s.starts_with('"') && s.ends_with('"') && s.len() >= 2)
    {
        unquote(s)
    } else {
        s.to_string()
    };
    unquoted.to_ascii_lowercase()
}

fn parse_user_var_token(
    toks: &[sql::Token],
    i: usize,
    sql: &str,
    prev_is_ident_or_str: bool,
) -> Option<(String, usize)> {
    let tok = toks.get(i)?;
    if tok.kind != TokenKind::Word {
        return None;
    }
    if prev_is_ident_or_str {
        return None;
    }
    let t = tok.text(sql);
    if t == "@" {
        let next = toks.get(i + 1)?;
        if next.start == tok.end && matches!(next.kind, TokenKind::Quoted | TokenKind::Str) {
            let name = normalize_user_var_name(next.text(sql));
            if !name.is_empty() {
                return Some((name, 2));
            }
        }
        return None;
    }
    let rest = t.strip_prefix('@')?;
    if rest.is_empty() || rest.starts_with('@') {
        return None;
    }
    Some((rest.to_ascii_lowercase(), 1))
}

/// Whether a read shows a plan (`EXPLAIN` / `DESC` of a statement, any `FORMAT`): its answer
/// follows every plan-only session variable (cost model, concurrency, `tidb_opt_*`, fix
/// controls) and session binding. `DESC t` / `EXPLAIN t` (the columns of a table) is not.
pub fn reads_plan(sql: &str) -> bool {
    let w = words(sql);
    let t = |i: usize| w.get(i).map_or("", |x| x.text.as_str());
    matches!(t(0), "EXPLAIN" | "DESC" | "DESCRIBE")
        && matches!(
            t(1),
            "FORMAT"
                | "ANALYZE"
                | "SELECT"
                | "WITH"
                | "TABLE"
                | "VALUES"
                | "INSERT"
                | "REPLACE"
                | "UPDATE"
                | "DELETE"
                | "FOR"
        )
}

/// Whether a read shows session variable `var` (lower case): `@@var`, `@@session.var` or
/// `@@local.var` (not `@@global.var`), or `SHOW [SESSION] VARIABLES` whose `LIKE` pattern
/// matches it (any other `SHOW VARIABLES` filter is taken to show it).
pub fn reads_session_var(sql: &str, var: &str) -> bool {
    // Go keeps an alias pair in step: setting one sets the other.
    let alias = match var {
        "tidb_prepared_plan_cache_size" => Some("tidb_session_plan_cache_size"),
        "tidb_session_plan_cache_size" => Some("tidb_prepared_plan_cache_size"),
        _ => None,
    };
    reads_one_session_var(sql, var) || alias.is_some_and(|a| reads_one_session_var(sql, a))
}

/// Whether a read shows variable `var` (lower case) in any scope: `@@[session.|local.|global.]var`
/// or a `SHOW [GLOBAL|SESSION] VARIABLES` whose pattern matches it.
pub fn reads_var_any_scope(sql: &str, var: &str) -> bool {
    if let Some(sv) = parse_show_variables(sql) {
        return match &sv.like_literal {
            Some(lit) => like_matches(&unquote(lit), var),
            None => true,
        };
    }
    words(sql).iter().any(|x| {
        let t = x.text.to_ascii_lowercase();
        ["@@session.", "@@local.", "@@global.", "@@"]
            .iter()
            .find_map(|p| t.strip_prefix(p))
            .is_some_and(|name| name == var)
    })
}

fn reads_one_session_var(sql: &str, var: &str) -> bool {
    if let Some(sv) = parse_show_variables(sql) {
        if sv.global {
            return false;
        }
        return match &sv.like_literal {
            Some(lit) => like_matches(&unquote(lit), var),
            None => true,
        };
    }
    words(sql).iter().any(|x| {
        let t = x.text.to_ascii_lowercase();
        ["@@session.", "@@local.", "@@"]
            .iter()
            .find_map(|p| t.strip_prefix(p))
            .is_some_and(|name| !name.starts_with("global.") && name == var)
    })
}

/// The text of a quoted SQL string literal (`'a''b'` -> `a'b`; backslash escapes kept).
fn unquote(lit: &str) -> String {
    let q = lit.chars().next().unwrap_or('\'');
    lit.get(1..lit.len().saturating_sub(1))
        .unwrap_or("")
        .replace(&format!("{q}{q}"), &q.to_string())
}

/// SQL `LIKE` (case-insensitive, `%`, `_`, backslash escape) of `pattern` against `s`.
fn like_matches(pattern: &str, s: &str) -> bool {
    fn go(p: &[char], s: &[char]) -> bool {
        match p.split_first() {
            None => s.is_empty(),
            Some(('%', rest)) => (0..=s.len()).any(|i| go(rest, &s[i..])),
            Some(('_', rest)) => !s.is_empty() && go(rest, &s[1..]),
            Some(('\\', rest)) if !rest.is_empty() => {
                s.first() == Some(&rest[0]) && go(&rest[1..], &s[1..])
            }
            Some((c, rest)) => s.first() == Some(c) && go(rest, &s[1..]),
        }
    }
    let p: Vec<char> = pattern.to_lowercase().chars().collect();
    let s: Vec<char> = s.to_lowercase().chars().collect();
    go(&p, &s)
}

/// Whether a read asks where the last plan came from (`@@last_plan_from_cache`,
/// `@@last_plan_from_binding`): its answer follows the plan-only session state too (plan
/// cache switches, fix controls, session bindings), which `affects_results` leaves out.
pub fn reads_last_plan_source(sql: &str) -> bool {
    words(sql).iter().any(|x| {
        matches!(
            x.text
                .trim_start_matches("@@SESSION.")
                .trim_start_matches("@@LOCAL.")
                .trim_start_matches("@@"),
            "LAST_PLAN_FROM_CACHE" | "LAST_PLAN_FROM_BINDING"
        )
    })
}

/// The `mysql.*` tables Go's privilege cache loads (`pkg/privilege/privileges/cache.go`
/// `LoadAll`), as [`words`] spells them.
const PRIVILEGE_TABLES: &[&str] = &[
    "MYSQL.USER",
    "MYSQL.DB",
    "MYSQL.TABLES_PRIV",
    "MYSQL.COLUMNS_PRIV",
    "MYSQL.GLOBAL_PRIV",
    "MYSQL.GLOBAL_GRANTS",
    "MYSQL.ROLE_EDGES",
    "MYSQL.DEFAULT_ROLES",
];

/// The tables a write (`INSERT` / `REPLACE` / `UPDATE` / `DELETE`) names as its target, upper
/// case, a bare name qualified with `db` (the connection's current database). `INSERT INTO t
/// SELECT .. FROM mysql.user` writes `t` only. `UPDATE` and multi-table `DELETE` list every
/// name of their table references (aliases and `ON` columns too: a superset is harmless here).
/// Backquoted parts are unquoted (`` `mysql`.`user` ``). Empty for any other statement.
fn write_targets(sql: &str, db: &str) -> Vec<String> {
    // Depth-0 names: a Word (`mysql.user`) or Quoted parts joined by `.`.
    let mut names: Vec<String> = Vec::new();
    let mut joinable = false;
    let mut after_dot = false;
    for t in sql::tokens(sql).iter().filter(|t| t.depth == 0) {
        let text = t.text(sql);
        match t.kind {
            TokenKind::Word | TokenKind::Quoted => {
                let part = if t.kind == TokenKind::Quoted {
                    unquote(text).to_ascii_uppercase()
                } else {
                    text.to_ascii_uppercase()
                };
                match names.last_mut() {
                    Some(last) if after_dot => {
                        last.push('.');
                        last.push_str(&part);
                    }
                    _ => names.push(part),
                }
                joinable = true;
                after_dot = false;
            }
            TokenKind::Punct if text == "." && joinable => after_dot = true,
            _ => {
                // A Word that is a keyword is a name too here; the callers stop at keywords.
                joinable = false;
                after_dot = false;
                if !names.last().is_some_and(String::is_empty) {
                    names.push(String::new());
                }
            }
        }
    }
    let names: Vec<String> = names.into_iter().filter(|n| !n.is_empty()).collect();
    let n = |i: usize| names.get(i).map_or("", String::as_str);
    const MODIFIERS: &[&str] = &[
        "LOW_PRIORITY",
        "DELAYED",
        "HIGH_PRIORITY",
        "IGNORE",
        "QUICK",
    ];
    let mut i = 1;
    while MODIFIERS.contains(&n(i)) {
        i += 1;
    }
    let until = |from: usize, stop: &[&str]| -> Vec<String> {
        names[from.min(names.len())..]
            .iter()
            .take_while(|x| !stop.contains(&x.as_str()))
            .cloned()
            .collect()
    };
    let targets = match n(0) {
        "INSERT" | "REPLACE" => {
            if n(i) == "INTO" {
                i += 1;
            }
            names.get(i).cloned().into_iter().collect()
        }
        "UPDATE" => until(i, &["SET"]),
        "DELETE" if n(i) == "FROM" => {
            // DELETE FROM t1, t2 USING ..: the targets are before USING.
            until(
                i + 1,
                &["USING", "WHERE", "ORDER", "LIMIT", "PARTITION", "AS"],
            )
        }
        "DELETE" => until(i, &["FROM"]),
        _ => Vec::new(),
    };
    let db = db.to_ascii_uppercase();
    targets
        .into_iter()
        .map(|t| {
            if t.contains('.') {
                t
            } else {
                format!("{db}.{t}")
            }
        })
        .collect()
}

/// For a direct write (`INSERT` / `REPLACE` / `UPDATE` / `DELETE`) whose target is a privilege
/// table ([`write_targets`]; `db` is the connection's current database): the string literals
/// it holds, lower-cased, a superset of the accounts whose rows it may change
/// (`WHERE User="testflush"`, `values ('%','r_1','%','u_1')`). None for any other statement.
/// Go's own cache does not see such a write until a reload ([`reloads_privileges`]), while
/// tidb-rs reloads its cache in the background and may load the rows after it (#749).
pub fn privilege_dml_names(sql: &str, db: &str) -> Option<std::collections::BTreeSet<String>> {
    if !write_targets(sql, db)
        .iter()
        .any(|t| PRIVILEGE_TABLES.contains(&t.as_str()))
    {
        return None;
    }
    Some(
        sql::tokens(sql)
            .iter()
            .filter(|t| t.kind == TokenKind::Str)
            .map(|t| unquote(t.text(sql)).to_lowercase())
            .collect(),
    )
}

/// The database a `USE db` switches to (lower case, unquoted).
pub fn use_target(sql: &str) -> Option<String> {
    let toks = sql::tokens(sql);
    let mut it = toks
        .iter()
        .filter(|t| t.kind != TokenKind::Punct || t.text(sql) != ";");
    let first = it.next()?;
    if first.kind != TokenKind::Word || !first.text(sql).eq_ignore_ascii_case("USE") {
        return None;
    }
    let db = it.next()?;
    Some(match db.kind {
        TokenKind::Quoted => unquote(db.text(sql)).to_lowercase(),
        _ => db.text(sql).to_lowercase(),
    })
}

/// Whether an A-only statement updates default roles (`SET DEFAULT ROLE ...`), which Go
/// propagates asynchronously via `NotifyUpdatePrivilege` and `tidb-rs` snapshots into a
/// connection's `active_roles` at handshake time.
pub fn is_set_default_role(sql: &str) -> bool {
    let w = words(sql);
    let t = |i: usize| w.get(i).map_or("", |x| x.text.as_str());
    t(0) == "SET" && t(1) == "DEFAULT" && t(2) == "ROLE"
}

/// Whether a statement makes Go reload its whole privilege cache from the tables:
/// `FLUSH PRIVILEGES` and account management (GRANT, REVOKE, CREATE / DROP / ALTER / RENAME
/// USER or ROLE, SET PASSWORD, SET DEFAULT ROLE; `domain.NotifyUpdatePrivilege`).
pub fn reloads_privileges(sql: &str) -> bool {
    let w = words(sql);
    let t = |i: usize| w.get(i).map_or("", |x| x.text.as_str());
    match t(0) {
        "FLUSH" => w.iter().skip(1).any(|x| x.text == "PRIVILEGES"),
        "GRANT" | "REVOKE" => true,
        "CREATE" | "DROP" | "ALTER" | "RENAME" => matches!(t(1), "USER" | "ROLE"),
        "SET" => t(1) == "PASSWORD" || is_set_default_role(sql),
        _ => false,
    }
}

/// Whether a statement is `ANALYZE ..` (it writes statistics on A; B loads them on its next
/// stats lease). `EXPLAIN ANALYZE` is not.
pub fn is_analyze(sql: &str) -> bool {
    words(sql).first().is_some_and(|w| w.text == "ANALYZE")
}

/// Whether a statement creates or drops a session binding (`CREATE | DROP [SESSION] BINDING
/// ..`; without a scope a binding is the session's). It is mirrored to B, which can refuse it.
pub fn changes_session_binding(sql: &str) -> bool {
    is_session_binding_change(&words(sql))
}

/// Whether a statement mutates or reloads global SQL bindings in `mysql.bind_info` on A
/// (`CREATE GLOBAL BINDING`, `DROP GLOBAL BINDING`, `SET BINDING`, `ADMIN RELOAD BINDINGS`).
/// B's background `bind_info_lease` defaults to 3s, while `SHOW GLOBAL BINDINGS` reloads
/// `mysql.bind_info` immediately (`domain.reload_and_list_global_bindings`).
pub fn mutates_global_binding(sql: &str) -> bool {
    let w = words(sql);
    let t = |i: usize| w.get(i).map_or("", |x| x.text.as_str());
    (matches!(t(0), "CREATE" | "DROP") && t(1) == "GLOBAL" && t(2) == "BINDING")
        || (t(0) == "SET" && t(1) == "BINDING")
        || (t(0) == "ADMIN" && t(1) == "RELOAD" && t(2) == "BINDINGS")
}

/// The write on A whose effect B learns about with a delay (`None`: B sees it at once, or never).
pub fn lagging_write(sql: &str) -> Option<&'static str> {
    if !global_set_vars(sql).is_empty() {
        Some("SET GLOBAL")
    } else if reloads_privileges(sql) {
        Some("a privilege change")
    } else if mutates_global_binding(sql) {
        Some("a global binding change")
    } else if is_analyze(sql) {
        Some("ANALYZE")
    } else {
        None
    }
}

/// Whether running a read a second time on both servers is safe and asks the same question: not
/// when it depends on the statements before it, or changes state itself (sequences, user locks,
/// `@x := ..`).
pub fn repeatable(sql: &str) -> bool {
    history(sql) == History::None
        && assigned_user_vars(sql).is_empty()
        && !words(sql).iter().any(|x| {
            matches!(
                x.text.as_str(),
                "NEXTVAL" | "SETVAL" | "NEXT" | "GET_LOCK" | "SLEEP"
            )
        })
}

/// Session-local SQL binding state change (`CREATE [SESSION] BINDING FOR
/// <orig> USING <bind>`, `DROP [SESSION] BINDING FOR <orig>`), keyed by `(default_db,
/// normalized_sql)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionBindingEffect {
    Create((String, String)),
    Drop((String, String)),
}

/// Extracts the `(default_db, normalized_sql)` key affected by a `CREATE [SESSION]
/// BINDING FOR <orig> USING <bind>` or `DROP [SESSION] BINDING FOR <orig>` statement.
pub fn session_binding_effect(sql: &str, db: &str) -> Option<SessionBindingEffect> {
    let toks = sql::tokens(sql);
    let is_w = |i: usize, kw: &str| toks.get(i).is_some_and(|t| t.is_word(sql, kw));
    let (is_create, after_binding) = if is_w(0, "CREATE") || is_w(0, "DROP") {
        let create = is_w(0, "CREATE");
        if is_w(1, "BINDING") {
            (create, 2)
        } else if is_w(1, "SESSION") && is_w(2, "BINDING") {
            (create, 3)
        } else {
            return None;
        }
    } else {
        return None;
    };
    if !is_w(after_binding, "FOR") {
        return None;
    }
    let orig_start = after_binding + 1;
    // `DROP BINDING FOR SQL DIGEST '...'` has no `<orig>` SQL text here.
    if is_w(orig_start, "SQL") && is_w(orig_start + 1, "DIGEST") {
        return None;
    }
    if orig_start >= toks.len() {
        return None;
    }
    let is_stmt_lead = |i: usize| {
        toks.get(i).is_some_and(|t| {
            matches!(
                t.text(sql).to_ascii_uppercase().as_str(),
                "SELECT" | "WITH" | "TABLE" | "VALUES" | "INSERT" | "REPLACE" | "UPDATE" | "DELETE"
            ) || t.text(sql) == "("
        })
    };
    let mut orig_end = toks.len();
    for i in orig_start..toks.len() {
        if toks[i].depth == 0
            && toks[i].is_word(sql, "USING")
            && (i + 1 < toks.len())
            && !toks[i + 1].text(sql).eq_ignore_ascii_case("(")
            && is_stmt_lead(i + 1)
        {
            orig_end = i;
            break;
        }
    }
    // Also handle parenthesized `USING (SELECT ...)` where token after `(` is a statement keyword.
    if orig_end == toks.len() {
        for i in orig_start..toks.len() {
            if toks[i].depth == 0
                && toks[i].is_word(sql, "USING")
                && toks.get(i + 1).is_some_and(|t| t.text(sql) == "(")
                && toks.get(i + 2).is_some_and(|t| {
                    matches!(
                        t.text(sql).to_ascii_uppercase().as_str(),
                        "SELECT" | "WITH" | "TABLE" | "VALUES"
                    )
                })
            {
                orig_end = i;
                break;
            }
        }
    }
    if is_create && orig_end == toks.len() {
        return None;
    }
    let norm = normalize_binding_tokens(&toks[orig_start..orig_end], sql, db);
    if norm.is_empty() {
        return None;
    }
    let key = (db.to_ascii_lowercase(), norm);
    Some(if is_create {
        SessionBindingEffect::Create(key)
    } else {
        SessionBindingEffect::Drop(key)
    })
}

/// Whether `sql` contains an optimizer hint comment `/*+ ... */` outside quotes and line
/// comments.
pub fn has_optimizer_hint(sql: &str) -> bool {
    has_optimizer_hint_matching(sql, |_| true)
}

/// Whether a `CREATE [SESSION] BINDING ... USING ...` statement carries an `ignore_plan_cache`
/// optimizer hint inside a `/*+ ... */` comment.
pub fn binding_ignores_plan_cache(sql: &str) -> bool {
    has_optimizer_hint_matching(sql, |body| {
        body.to_ascii_lowercase().contains("ignore_plan_cache")
    })
}

fn has_optimizer_hint_matching(sql: &str, mut pred: impl FnMut(&str) -> bool) -> bool {
    let b = sql.as_bytes();
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'\'' | b'"' | b'`' => i = skip_quoted(b, i),
            b'#' => i = sql::skip_line(b, i),
            b'-' if sql::is_dash_comment(b, i) => i = sql::skip_line(b, i),
            b'/' if b.get(i + 1) == Some(&b'*') => {
                let end = sql::skip_block(b, i);
                if b.get(i + 2) == Some(&b'+') {
                    let body_end = end.saturating_sub(2).max(i + 3);
                    if pred(&sql[i + 3..body_end]) {
                        return true;
                    }
                }
                i = end;
            }
            _ => i += 1,
        }
    }
    false
}

/// Returns the `(default_db, normalized_sql)` session-binding lookup key for a read query
/// (`SELECT` / `WITH` / `TABLE` / `VALUES` / parenthesized query, excluding `EXPLAIN`).
pub fn session_binding_key(sql: &str, db: &str) -> Option<(String, String)> {
    if reads_plan(sql) {
        return None;
    }
    let toks = sql::tokens(sql);
    let first = toks.first()?;
    if !matches!(
        first.text(sql).to_ascii_uppercase().as_str(),
        "SELECT" | "WITH" | "TABLE" | "VALUES"
    ) && first.text(sql) != "("
    {
        return None;
    }
    let norm = normalize_binding_tokens(&toks, sql, db);
    (!norm.is_empty()).then(|| (db.to_ascii_lowercase(), norm))
}

/// When `sql` is a read query carrying an optimizer hint (`/*+ ... */`), returns its
/// `(default_db, normalized_sql)` key so the runner can check if an active A-only session
/// binding overrides those hints on A (emitting Go's `Warning 1105: The system ignores the
/// hints in the current query and uses the hints specified in the bindSQL: ...`).
pub fn hinted_session_binding_key(sql: &str, db: &str) -> Option<(String, String)> {
    if !has_optimizer_hint(sql) {
        return None;
    }
    session_binding_key(sql, db)
}

fn normalize_binding_tokens(toks: &[sql::Token], sql: &str, default_db: &str) -> String {
    let mut end = toks.len();
    while end > 0 && toks[end - 1].depth == 0 && toks[end - 1].text(sql) == ";" {
        end -= 1;
    }
    let toks = &toks[..end];
    let mut items: Vec<String> = Vec::with_capacity(toks.len());
    let mut i = 0;
    while i < toks.len() {
        let tok = &toks[i];
        // Strip table index hints: `USE|FORCE|IGNORE {INDEX|KEY} [FOR {JOIN|ORDER BY|GROUP BY}] (...)`.
        if tok.kind == TokenKind::Word
            && matches!(
                tok.text(sql).to_ascii_uppercase().as_str(),
                "USE" | "FORCE" | "IGNORE"
            )
            && toks.get(i + 1).is_some_and(|n| {
                n.kind == TokenKind::Word
                    && matches!(n.text(sql).to_ascii_uppercase().as_str(), "INDEX" | "KEY")
            })
        {
            let mut j = i + 2;
            if toks.get(j).is_some_and(|t| t.is_word(sql, "FOR")) {
                j += 1;
                if toks.get(j).is_some_and(|t| t.is_word(sql, "JOIN")) {
                    j += 1;
                } else if toks
                    .get(j)
                    .is_some_and(|t| t.is_word(sql, "ORDER") || t.is_word(sql, "GROUP"))
                    && toks.get(j + 1).is_some_and(|t| t.is_word(sql, "BY"))
                {
                    j += 2;
                }
            }
            if let Some(open) = toks.get(j)
                && open.text(sql) == "("
            {
                let d = open.depth;
                j += 1;
                while j < toks.len() {
                    if toks[j].depth == d && toks[j].text(sql) == ")" {
                        j += 1;
                        break;
                    }
                    j += 1;
                }
                i = j;
                continue;
            }
        }
        // Collapse unary `+` / `-` directly preceding a numeric literal into `?`.
        if tok.kind == TokenKind::Punct
            && matches!(tok.text(sql), "+" | "-")
            && toks.get(i + 1).is_some_and(|n| n.kind == TokenKind::Number)
            && items.last().is_none_or(|prev| {
                matches!(
                    prev.as_str(),
                    "(" | ","
                        | "="
                        | "<"
                        | ">"
                        | "!"
                        | "+"
                        | "-"
                        | "*"
                        | "/"
                        | "%"
                        | "WHERE"
                        | "AND"
                        | "OR"
                        | "NOT"
                        | "IN"
                        | "LIMIT"
                        | "OFFSET"
                        | "BETWEEN"
                        | "BY"
                        | "SELECT"
                        | "VALUES"
                        | "WHEN"
                        | "THEN"
                        | "ELSE"
                        | "HAVING"
                        | "ON"
                )
            })
        {
            items.push("?".into());
            i += 2;
            continue;
        }
        match tok.kind {
            TokenKind::Number | TokenKind::Str => items.push("?".into()),
            TokenKind::Quoted => items.push(tok.ident(sql).to_ascii_uppercase()),
            TokenKind::Word => {
                for (idx, part) in tok.text(sql).split('.').enumerate() {
                    if idx > 0 {
                        items.push(".".into());
                    }
                    items.push(part.to_ascii_uppercase());
                }
            }
            TokenKind::Punct => items.push(tok.text(sql).to_string()),
        }
        i += 1;
    }
    // Collapse `IN ( ? , ? , ... )` to `IN ( ? )` and strip redundant `<default_db> .` table
    // qualifiers after `FROM` / `JOIN`, matching Go's schema-qualified binding normalization.
    let db_up = default_db.to_ascii_uppercase();
    let mut collapsed: Vec<String> = Vec::with_capacity(items.len());
    let mut k = 0;
    while k < items.len() {
        if !db_up.is_empty()
            && matches!(items[k].as_str(), "FROM" | "JOIN")
            && items.get(k + 1).map(String::as_str) == Some(db_up.as_str())
            && items.get(k + 2).map(String::as_str) == Some(".")
            && items.get(k + 3).is_some()
        {
            collapsed.push(std::mem::take(&mut items[k]));
            k += 3;
            continue;
        }
        if items[k] == "IN"
            && items.get(k + 1).map(String::as_str) == Some("(")
            && items.get(k + 2).map(String::as_str) == Some("?")
        {
            let mut m = k + 3;
            let mut all_placeholders = true;
            while m < items.len() && items[m] != ")" {
                if items[m] == "," && items.get(m + 1).map(String::as_str) == Some("?") {
                    m += 2;
                } else {
                    all_placeholders = false;
                    break;
                }
            }
            if all_placeholders && items.get(m).map(String::as_str) == Some(")") {
                collapsed.push("IN".into());
                collapsed.push("(".into());
                collapsed.push("?".into());
                collapsed.push(")".into());
                k = m + 1;
                continue;
            }
        }
        collapsed.push(std::mem::take(&mut items[k]));
        k += 1;
    }
    collapsed.join(" ")
}

/// Whether a statement lists session bindings (`SHOW [SESSION|LOCAL] BINDINGS ..`; without a
/// scope `SHOW BINDINGS` reads session bindings, whereas `SHOW GLOBAL BINDINGS` reads global
/// bindings from `mysql.bind_info`).
pub fn shows_session_bindings(sql: &str) -> bool {
    let w = words(sql);
    let t = |i: usize| w.get(i).map_or("", |x| x.text.as_str());
    t(0) == "SHOW"
        && (t(1) == "BINDINGS" || (matches!(t(1), "SESSION" | "LOCAL") && t(2) == "BINDINGS"))
}

/// Whether a statement is `SHOW STATS_HISTOGRAMS ..` (`pkg/executor/show_stats.go:265`).
/// It dumps the instance's in-memory `StatsCache` (`Load_status` includes `allEvicted` entries
/// created only on Go after Go-only DML / `ANALYZE`, and Go's `Total_mem_usage` / `Hist_mem_usage`
/// reflect nondeterministic `Bounds.CopyConstruct` slice capacities).
pub fn shows_stats_histograms(sql: &str) -> bool {
    let w = words(sql);
    let t = |i: usize| w.get(i).map_or("", |x| x.text.as_str());
    t(0) == "SHOW" && t(1) == "STATS_HISTOGRAMS"
}

/// Whether `sql` is `SHOW GRANTS ...`.
pub fn is_show_grants(sql: &str) -> bool {
    let w = words(sql);
    let t = |i: usize| w.get(i).map_or("", |x| x.text.as_str());
    t(0) == "SHOW" && t(1) == "GRANTS"
}

/// Whether `sql` is a `SHOW GRANTS` variant that defaults to the connection's session-local
/// `ActiveRoles` (`SHOW GRANTS` with no `FOR`, or `SHOW GRANTS FOR CURRENT_USER [()]` with no
/// `USING`; `pkg/executor/show.go:1922-1929`).
pub fn shows_session_active_roles(sql: &str) -> bool {
    let w = words(sql);
    let t = |i: usize| w.get(i).map_or("", |x| x.text.as_str());
    if !(t(0) == "SHOW" && t(1) == "GRANTS") {
        return false;
    }
    if t(2) != "FOR" {
        return true;
    }
    t(3) == "CURRENT_USER" && !w.iter().skip(4).any(|x| x.depth == 0 && x.text == "USING")
}

/// Active-role changes of a session: `SET ROLE ...` (mirrored to B) and `DROP ROLE ...` (A only).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SetRoleEffect {
    /// `SET ROLE DEFAULT`: restores the account's default roles (which B also loaded at login).
    Default,
    /// `SET ROLE <roles...>` / `SET ROLE NONE` / `SET ROLE ALL [EXCEPT ...]`: replaces the
    /// session's active roles on A (`"*"` for `NONE` / `ALL`).
    Set(Vec<String>),
    /// `DROP ROLE [IF EXISTS] <roles...>`: Go removes dropped roles from open sessions'
    /// `ActiveRoles` (`pkg/executor/simple.go:755-770`).
    DropRoles(Vec<String>),
}

fn parse_role_usernames(sql: &str, items_slice: &[sql::Token]) -> Vec<String> {
    let mut roles = Vec::new();
    for item in
        items_slice.split(|t| t.depth == 0 && t.kind == TokenKind::Punct && t.text(sql) == ",")
    {
        if let Some(first) = item.first() {
            let name = match first.kind {
                TokenKind::Word | TokenKind::Quoted => first.ident(sql),
                TokenKind::Str => unquote(first.text(sql)),
                _ => continue,
            };
            let lower = name.to_lowercase();
            if !lower.is_empty() && !roles.contains(&lower) {
                roles.push(lower);
            }
        }
    }
    roles
}

pub fn set_role_effect(sql: &str) -> Option<SetRoleEffect> {
    let toks = sql::tokens(sql);
    let len = toks
        .iter()
        .rposition(|t| !(t.depth == 0 && t.text(sql) == ";"))
        .map_or(0, |i| i + 1);
    let toks = &toks[..len];
    if toks.first().is_some_and(|t| t.is_word(sql, "SET"))
        && toks.get(1).is_some_and(|t| t.is_word(sql, "ROLE"))
    {
        let rest = toks.get(2..)?;
        let third = rest.first()?;
        if rest.len() == 1 && third.kind == TokenKind::Word && third.is_word(sql, "DEFAULT") {
            return Some(SetRoleEffect::Default);
        }
        if third.kind == TokenKind::Word
            && (third.is_word(sql, "NONE") || third.is_word(sql, "ALL"))
        {
            return Some(SetRoleEffect::Set(vec!["*".to_owned()]));
        }
        let roles = parse_role_usernames(sql, rest);
        if !roles.is_empty() {
            return Some(SetRoleEffect::Set(roles));
        }
        return None;
    }
    if toks.first().is_some_and(|t| t.is_word(sql, "DROP"))
        && toks.get(1).is_some_and(|t| t.is_word(sql, "ROLE"))
    {
        let mut i = 2;
        if toks.get(i).is_some_and(|t| t.is_word(sql, "IF"))
            && toks.get(i + 1).is_some_and(|t| t.is_word(sql, "EXISTS"))
        {
            i += 2;
        }
        let roles = parse_role_usernames(sql, toks.get(i..)?);
        if !roles.is_empty() {
            return Some(SetRoleEffect::DropRoles(roles));
        }
    }
    None
}

/// Transaction effect of a statement that succeeded on A.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnEffect {
    None,
    Begin,
    /// COMMIT, ROLLBACK, and statements with an implicit commit (DDL, ...).
    End,
    AutocommitOff,
    AutocommitOn,
}

pub fn txn_effect(sql: &str) -> TxnEffect {
    let w = words(sql);
    let Some(first) = w.first() else {
        return TxnEffect::None;
    };
    let second = w.get(1).map_or("", |x| x.text.as_str());
    match first.text.as_str() {
        "BEGIN" => TxnEffect::Begin,
        "START" if second == "TRANSACTION" => TxnEffect::Begin,
        // ROLLBACK TO [SAVEPOINT] s keeps the transaction open.
        "ROLLBACK" if second == "TO" => TxnEffect::None,
        "COMMIT" | "ROLLBACK" => TxnEffect::End,
        "CREATE" | "ALTER" | "DROP" | "TRUNCATE" | "RENAME" | "GRANT" | "REVOKE" | "LOCK"
        | "UNLOCK" | "FLUSH" => {
            // CREATE/DROP TEMPORARY TABLE do not commit.
            if second == "TEMPORARY" {
                TxnEffect::None
            } else {
                TxnEffect::End
            }
        }
        "SET" => {
            let i = w.iter().position(|x| {
                let t = x
                    .text
                    .trim_start_matches("@@SESSION.")
                    .trim_start_matches("@@");
                t == "AUTOCOMMIT"
            });
            match i.and_then(|i| w.get(i + 1)).map(|x| x.text.as_str()) {
                Some("0" | "OFF" | "FALSE") => TxnEffect::AutocommitOff,
                Some("1" | "ON" | "TRUE") => TxnEffect::AutocommitOn,
                _ => TxnEffect::None,
            }
        }
        _ => TxnEffect::None,
    }
}

/// Table names created by `CREATE TEMPORARY TABLE` (local temporary tables live in A's session
/// only; a read of such a name on B would see a different table or none).
pub fn local_temporary_table(sql: &str) -> Option<String> {
    let w = words(sql);
    let t: Vec<&str> = w.iter().map(|x| x.text.as_str()).collect();
    if t.len() < 4 || t[0] != "CREATE" || t[1] != "TEMPORARY" || t[2] != "TABLE" {
        return None;
    }
    let mut i = 3;
    if t.get(3..6) == Some(&["IF", "NOT", "EXISTS"][..]) {
        i = 6;
    }
    let name = w.get(i)?.text.rsplit('.').next()?.to_ascii_lowercase();
    Some(name)
}

/// Statements that would break the shared cluster for the rest of the run, with the reason.
/// They are not run. `SET GLOBAL tidb_enable_ddl = OFF` is expected to fail on a single-server
/// test cluster (error 8246), but tidb-rs registers as a TiDB server, so Go TiDB accepts it and
/// the cluster has no DDL owner any more.
pub fn cluster_hazard(sql: &str) -> Option<&'static str> {
    let w = words(sql);
    if w.first().is_none_or(|x| x.text != "SET") {
        return None;
    }
    let i = w.iter().position(|x| {
        x.text
            .trim_start_matches("@@GLOBAL.")
            .trim_start_matches("@@")
            == "TIDB_ENABLE_DDL"
    })?;
    match w.get(i + 1).map(|x| x.text.as_str()) {
        Some("0" | "OFF" | "FALSE") => {
            Some("would disable DDL on the shared cluster (tidb-rs counts as a TiDB server)")
        }
        _ => None,
    }
}

/// Whether a statement's answer depends on the session's history, which differs between A and
/// B because writes run on A only.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum History {
    None,
    /// Depends on the previous statement only (SHOW WARNINGS, @@warning_count, ROW_COUNT(),
    /// FOUND_ROWS(), @@last_plan_from_cache, ...): comparable if that one also ran on B.
    Previous,
    /// Depends on earlier statements of the session (LAST_INSERT_ID(), @@tidb_last_txn_info,
    /// @@tidb_last_query_info; LASTVAL() and RELEASE_LOCK(), whose NEXTVAL() and GET_LOCK() B
    /// refuses): never comparable.
    Session,
}

pub fn history(sql: &str) -> History {
    let w = words(sql);
    let t = |i: usize| w.get(i).map_or("", |x| x.text.as_str());
    if t(0) == "SHOW"
        && (matches!(t(1), "WARNINGS" | "ERRORS")
            || (t(1) == "COUNT" && matches!(t(2), "WARNINGS" | "ERRORS")))
    {
        return History::Previous;
    }
    let mut h = History::None;
    for x in &w {
        let v = x
            .text
            .trim_start_matches("@@SESSION.")
            .trim_start_matches("@@LOCAL.")
            .trim_start_matches("@@");
        match v {
            "LAST_INSERT_ID"
            | "TIDB_LAST_TXN_INFO"
            | "TIDB_LAST_QUERY_INFO"
            | "IDENTITY"
            | "LASTVAL"
            | "RELEASE_LOCK"
            | "RELEASE_ALL_LOCKS" => {
                return History::Session;
            }
            "WARNING_COUNT"
            | "ERROR_COUNT"
            | "ROW_COUNT"
            | "FOUND_ROWS"
            | "LAST_PLAN_FROM_CACHE"
            | "LAST_PLAN_FROM_BINDING"
            | "LAST_SQL_USE_ALLOC"
            | "TIDB_LAST_PLAN_REPLAYER_TOKEN" => h = History::Previous,
            _ => {}
        }
    }
    h
}

/// Whether `sql` mentions any of `names` (lower-case, unqualified) as a word.
pub fn mentions(sql: &str, names: &std::collections::BTreeSet<String>) -> bool {
    if names.is_empty() {
        return false;
    }
    words(sql).iter().any(|x| {
        x.text
            .split('.')
            .any(|p| names.contains(&p.to_ascii_lowercase()))
    })
}

/// A dot is part of some names (`validate_password.length`).
fn is_valid_sysvar_ident(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'.')
}

/// System variable names assigned with `GLOBAL` or `@@global.` in a `SET` statement,
/// lower-cased and deduplicated in statement order.
///
/// Per MySQL/TiDB grammar (`parser.y:10968`), `GLOBAL <var>` applies only to its own
/// comma-separated assignment item (`SET GLOBAL a = 1, b = 2` assigns `GLOBAL a` and
/// `SESSION b`), while `SET GLOBAL TRANSACTION ...` sets global transaction characteristics.
pub fn global_set_vars(sql: &str) -> Vec<String> {
    let toks = sql::tokens(sql);
    let len = toks
        .iter()
        .rposition(|t| !(t.depth == 0 && t.text(sql) == ";"))
        .map_or(0, |i| i + 1);
    let toks = &toks[..len];
    if !toks.first().is_some_and(|t| t.is_word(sql, "SET")) {
        return Vec::new();
    }
    let second = toks.get(1);
    if second.is_some_and(|t| {
        [
            "PASSWORD", "DEFAULT", "ROLE", "RESOURCE", "CONFIG", "BINDING", "NAMES", "CHARSET",
        ]
        .iter()
        .any(|kw| t.is_word(sql, kw))
    }) || (second.is_some_and(|t| t.is_word(sql, "CHARACTER"))
        && toks.get(2).is_some_and(|t| t.is_word(sql, "SET")))
    {
        return Vec::new();
    }

    let mut out = Vec::new();
    let push_var = |out: &mut Vec<String>, name: String| {
        if is_valid_sysvar_ident(&name) && !out.contains(&name) {
            out.push(name);
        }
    };

    if second.is_some_and(|t| t.is_word(sql, "GLOBAL"))
        && toks.get(2).is_some_and(|t| t.is_word(sql, "TRANSACTION"))
    {
        for t in &toks[3..] {
            if t.is_word(sql, "ISOLATION") {
                push_var(&mut out, "tx_isolation".to_owned());
            } else if t.is_word(sql, "READ") {
                push_var(&mut out, "tx_read_only".to_owned());
            }
        }
        return out;
    }

    let body = &toks[1..];
    for item in body.split(|t| t.depth == 0 && t.kind == TokenKind::Punct && t.text(sql) == ",") {
        let Some(eq) = item
            .iter()
            .position(|t| t.depth == 0 && t.kind == TokenKind::Punct && t.text(sql) == "=")
        else {
            continue;
        };
        let lhs_end = if eq > 0
            && item[eq - 1].depth == 0
            && item[eq - 1].kind == TokenKind::Punct
            && item[eq - 1].text(sql) == ":"
        {
            eq - 1
        } else {
            eq
        };
        let lhs = &item[..lhs_end];
        let name = match lhs {
            [g, v] if g.is_word(sql, "GLOBAL") => v.ident(sql).to_ascii_lowercase(),
            [v] if v.kind == TokenKind::Word => {
                let text = v.text(sql);
                let Some(rest) = text
                    .get(..9)
                    .filter(|p| p.eq_ignore_ascii_case("@@global."))
                    .map(|_| &text[9..])
                else {
                    continue;
                };
                rest.to_ascii_lowercase()
            }
            [prefix, v]
                if prefix.kind == TokenKind::Word
                    && prefix.text(sql).eq_ignore_ascii_case("@@global.")
                    && v.kind == TokenKind::Quoted =>
            {
                v.ident(sql).to_ascii_lowercase()
            }
            _ => continue,
        };
        push_var(&mut out, name);
    }
    out
}

/// Parsed `SHOW [GLOBAL|SESSION] VARIABLES` query for `Value.length` verification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShowVariablesQuery {
    pub global: bool,
    /// Raw SQL string literal after `LIKE` when `ShowBaseExtractor` extracts it.
    pub like_literal: Option<String>,
}

impl ShowVariablesQuery {
    /// Query without `WHERE` (matching the rows Go's `ShowExec.Next` sizes `Value` over).
    pub fn base_query(&self) -> String {
        let scope = if self.global { "GLOBAL " } else { "" };
        match &self.like_literal {
            Some(lit) => format!("SHOW {scope}VARIABLES LIKE {lit}"),
            None => format!("SHOW {scope}VARIABLES"),
        }
    }
}

/// Parses `SHOW [GLOBAL|SESSION] VARIABLES [LIKE <str_literal> | ...]` (`parser.y:11951`).
pub fn parse_show_variables(sql: &str) -> Option<ShowVariablesQuery> {
    let toks = sql::tokens(sql);
    let len = toks
        .iter()
        .rposition(|t| !(t.depth == 0 && t.text(sql) == ";"))
        .map_or(0, |i| i + 1);
    let toks = &toks[..len];
    if !toks.first().is_some_and(|t| t.is_word(sql, "SHOW")) {
        return None;
    }
    let (global, idx) = match toks.get(1) {
        Some(t) if t.is_word(sql, "GLOBAL") => (true, 2),
        Some(t) if t.is_word(sql, "SESSION") => (false, 2),
        _ => (false, 1),
    };
    if !toks.get(idx).is_some_and(|t| t.is_word(sql, "VARIABLES")) {
        return None;
    }
    let rest = &toks[idx + 1..];
    let like_literal = match rest {
        [kw, lit] if kw.is_word(sql, "LIKE") && lit.kind == TokenKind::Str => {
            Some(lit.text(sql).to_string())
        }
        _ => None,
    };
    Some(ShowVariablesQuery {
        global,
        like_literal,
    })
}

/// Instance-local `information_schema` statement summary tables (`pkg/infoschema/tables.go`).
/// In hybrid `ab integrationtest`, writes and DDL run on Go (`A`) only, so Go's in-memory
/// statement summary buffer records digests, counts and plan-cache hits that `tidb-rs` (`B`)
/// never executed (#911).
const STATEMENTS_SUMMARY_TABLES: &[&str] = &[
    "statements_summary",
    "statements_summary_history",
    "statements_summary_evicted",
    "cluster_statements_summary",
    "cluster_statements_summary_history",
    "cluster_statements_summary_evicted",
];

/// Dotted identifier chains (`Word` and backquoted `Quoted` parts joined by `.`), preserving
/// unquoted identifier text. Non-identifier tokens (string literals, numbers, parentheses,
/// commas, operators) and parenthesis-depth changes break chains.
fn ident_chains(sql: &str, depth_filter: Option<u32>) -> Vec<Vec<String>> {
    let mut out: Vec<Vec<String>> = Vec::new();
    let mut cur: Vec<String> = Vec::new();
    let mut joinable = false;
    let mut after_dot = false;
    let mut prev_depth: Option<u32> = None;
    let flush = |out: &mut Vec<Vec<String>>, cur: &mut Vec<String>| {
        if !cur.is_empty() {
            out.push(std::mem::take(cur));
        }
    };
    for t in sql::tokens(sql) {
        if depth_filter.is_some_and(|d| t.depth != d) {
            flush(&mut out, &mut cur);
            joinable = false;
            after_dot = false;
            prev_depth = None;
            continue;
        }
        if prev_depth != Some(t.depth) {
            flush(&mut out, &mut cur);
            joinable = false;
            after_dot = false;
            prev_depth = Some(t.depth);
        }
        let text = t.text(sql);
        match t.kind {
            TokenKind::Word => {
                if !after_dot {
                    flush(&mut out, &mut cur);
                }
                for seg in text.split('.').filter(|s| !s.is_empty()) {
                    cur.push(seg.to_string());
                }
                after_dot = text.ends_with('.');
                joinable = !after_dot && !cur.is_empty();
            }
            TokenKind::Quoted => {
                if !after_dot {
                    flush(&mut out, &mut cur);
                }
                cur.push(unquote(text));
                after_dot = false;
                joinable = true;
            }
            TokenKind::Punct if text == "." && joinable => {
                after_dot = true;
                joinable = false;
            }
            _ => {
                flush(&mut out, &mut cur);
                after_dot = false;
                joinable = false;
            }
        }
    }
    flush(&mut out, &mut cur);
    out
}

fn is_statements_summary_table(name: &str) -> bool {
    STATEMENTS_SUMMARY_TABLES
        .iter()
        .any(|t| name.eq_ignore_ascii_case(t))
}

/// Whether `sql` executes a row read of an instance-local `information_schema` statement summary
/// table (`db` is the connection's current database; #911). Static `EXPLAIN` / `DESC` (without
/// `ANALYZE`) and `SHOW` metadata reads do not inspect the summary rows and return `false`.
pub fn reads_statements_summary(sql: &str, db: &str) -> bool {
    let w = words(sql);
    let executes_rows = match w.first().map(|x| x.text.as_str()) {
        Some("SELECT" | "TABLE" | "VALUES" | "WITH") => true,
        Some("EXPLAIN" | "DESC" | "DESCRIBE") => {
            w.iter().skip(1).take(3).any(|x| x.text == "ANALYZE")
        }
        _ => false,
    };
    if !executes_rows {
        return false;
    }
    let in_info_schema = db.eq_ignore_ascii_case("information_schema");
    ident_chains(sql, None)
        .iter()
        .any(|chain| match chain.as_slice() {
            [schema, table, ..] if schema.eq_ignore_ascii_case("information_schema") => {
                is_statements_summary_table(table)
            }
            [table, ..] if in_info_schema => is_statements_summary_table(table),
            _ => false,
        })
}

/// Target of a `SPLIT [REGION FOR] [PARTITION] TABLE` statement (`pkg/parser/parser.y:3219`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SplitTarget {
    pub db: String,
    pub table: String,
    pub index: Option<String>,
}

/// Parses `SPLIT [REGION FOR] [PARTITION] TABLE [<db>.]<table> [PARTITION (...)] [INDEX <idx>]
/// (BETWEEN ... | BY ...)` (`db` is the connection's current database; #912).
pub fn split_region_target(sql: &str, db: &str) -> Option<SplitTarget> {
    let chains = ident_chains(sql, Some(0));
    let is_kw = |i: usize, kw: &str| {
        chains
            .get(i)
            .is_some_and(|c| c.len() == 1 && c[0].eq_ignore_ascii_case(kw))
    };
    if !is_kw(0, "SPLIT") {
        return None;
    }
    let mut i = 1;
    if is_kw(i, "REGION") && is_kw(i + 1, "FOR") {
        i += 2;
    }
    if is_kw(i, "PARTITION") {
        i += 1;
    }
    if !is_kw(i, "TABLE") {
        return None;
    }
    i += 1;
    let (target_db, table) = match chains.get(i)?.as_slice() {
        [t] if !db.is_empty() => (db.to_string(), t.clone()),
        [s, t] => (s.clone(), t.clone()),
        _ => return None,
    };
    i += 1;
    if is_kw(i, "PARTITION") {
        i += 1;
    }
    let index = if is_kw(i, "INDEX") {
        let idx = match chains.get(i + 1)?.as_slice() {
            [name] => name.clone(),
            _ => return None,
        };
        i += 2;
        Some(idx)
    } else {
        None
    };
    if !is_kw(i, "BETWEEN") && !is_kw(i, "BY") {
        return None;
    }
    Some(SplitTarget {
        db: target_db,
        table,
        index,
    })
}

/// Optional literal `Db_name` / `Table_name` filters on `SHOW STATS_TOPN` or `SHOW STATS_BUCKETS`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ShowStatsFilter {
    pub db_name: Option<String>,
    pub table_name: Option<String>,
}

impl ShowStatsFilter {
    pub fn matches_table(&self, db: &str, table: &str) -> bool {
        self.db_name.as_deref().is_none_or(|d| d == db)
            && self.table_name.as_deref().is_none_or(|t| t == table)
    }
}

/// Parses `SHOW STATS_TOPN` or `SHOW STATS_BUCKETS` and any top-level `db_name = '...'` /
/// `table_name = '...'` (or non-wildcard `LIKE '...'`) filters. Under `lite-init-stats = true`,
/// both statements read `StatsCache` items loaded on demand by optimizer `SyncLoad`.
pub fn shows_stats_topn_or_buckets(sql: &str) -> Option<ShowStatsFilter> {
    let w = words(sql);
    let t = |i: usize| w.get(i).map_or("", |x| x.text.as_str());
    if !(t(0) == "SHOW" && matches!(t(1), "STATS_TOPN" | "STATS_BUCKETS")) {
        return None;
    }
    let toks = sql::tokens(sql);
    let mut filter = ShowStatsFilter::default();
    for win in toks.windows(2) {
        if win[0].depth == 0
            && win[0].is_word(sql, "LIKE")
            && win[1].depth == 0
            && win[1].kind == TokenKind::Str
        {
            let pat = unquote(win[1].text(sql));
            if !pat.contains('%') && !pat.contains('_') && !pat.contains('\\') {
                filter.db_name = Some(pat.to_ascii_lowercase());
            }
        }
    }
    for win in toks.windows(3) {
        if win[0].depth != 0 || win[1].depth != 0 || win[2].depth != 0 {
            continue;
        }
        if win[1].kind != TokenKind::Punct || win[1].text(sql) != "=" {
            continue;
        }
        let pair = if matches!(win[0].kind, TokenKind::Word | TokenKind::Quoted)
            && win[2].kind == TokenKind::Str
        {
            Some((win[0].ident(sql), unquote(win[2].text(sql))))
        } else if win[0].kind == TokenKind::Str
            && matches!(win[2].kind, TokenKind::Word | TokenKind::Quoted)
        {
            Some((win[2].ident(sql), unquote(win[0].text(sql))))
        } else {
            None
        };
        if let Some((col, val)) = pair {
            if col.eq_ignore_ascii_case("db_name") {
                filter.db_name = Some(val.to_ascii_lowercase());
            } else if col.eq_ignore_ascii_case("table_name") {
                filter.table_name = Some(val.to_ascii_lowercase());
            }
        }
    }
    Some(filter)
}

/// DDL / stats statements that evict or drop in-memory `StatsCache` TopN and bucket entries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StatsCacheResetEffect {
    ClearTables(Vec<(String, String)>),
    ClearDatabase(String),
}

pub fn stats_cache_reset_effect(sql: &str, db: &str) -> Option<StatsCacheResetEffect> {
    let chains = ident_chains(sql, Some(0));
    let is_kw = |i: usize, kw: &str| {
        chains
            .get(i)
            .is_some_and(|c| c.len() == 1 && c[0].eq_ignore_ascii_case(kw))
    };
    let resolve_table = |chain: &[String]| -> Option<(String, String)> {
        match chain {
            [t] if !db.is_empty() => Some((db.to_ascii_lowercase(), t.to_ascii_lowercase())),
            [s, t] => Some((s.to_ascii_lowercase(), t.to_ascii_lowercase())),
            _ => None,
        }
    };

    if is_kw(0, "DROP") {
        let mut i = 1;
        if is_kw(i, "DATABASE") || is_kw(i, "SCHEMA") {
            i += 1;
            if is_kw(i, "IF") && is_kw(i + 1, "EXISTS") {
                i += 2;
            }
            if let Some([d]) = chains.get(i).map(Vec::as_slice) {
                return Some(StatsCacheResetEffect::ClearDatabase(d.to_ascii_lowercase()));
            }
            return None;
        }
        if is_kw(i, "TEMPORARY") {
            i += 1;
        }
        if is_kw(i, "TABLE") {
            i += 1;
            if is_kw(i, "IF") && is_kw(i + 1, "EXISTS") {
                i += 2;
            }
            let mut cleared = Vec::new();
            while let Some(c) = chains.get(i) {
                if c.len() == 1
                    && (c[0].eq_ignore_ascii_case("RESTRICT")
                        || c[0].eq_ignore_ascii_case("CASCADE"))
                {
                    break;
                }
                if let Some(pair) = resolve_table(c.as_slice()) {
                    cleared.push(pair);
                }
                i += 1;
            }
            if !cleared.is_empty() {
                return Some(StatsCacheResetEffect::ClearTables(cleared));
            }
        }
        return None;
    }

    if is_kw(0, "TRUNCATE") {
        let idx = if is_kw(1, "TABLE") { 2 } else { 1 };
        let pair = resolve_table(chains.get(idx)?.as_slice())?;
        return Some(StatsCacheResetEffect::ClearTables(vec![pair]));
    }

    if is_kw(0, "ANALYZE") {
        let mut i = 1;
        if is_kw(i, "LOCAL") || is_kw(i, "NO_WRITE_TO_BINLOG") {
            i += 1;
        }
        if is_kw(i, "TABLE") {
            i += 1;
        }
        let mut cleared = Vec::new();
        while let Some(c) = chains.get(i) {
            if c.len() == 1
                && ["PARTITION", "INDEX", "ALL", "PREDICATE", "COLUMNS", "WITH"]
                    .iter()
                    .any(|kw| c[0].eq_ignore_ascii_case(kw))
            {
                break;
            }
            if let Some(pair) = resolve_table(c.as_slice()) {
                cleared.push(pair);
            }
            i += 1;
        }
        if !cleared.is_empty() {
            return Some(StatsCacheResetEffect::ClearTables(cleared));
        }
    }

    None
}

/// Returns `(db, table)` pairs (lower-cased) referenced in `FROM`, `JOIN`, or `UPDATE` clauses of
/// a statement whose planning on Go can trigger optimizer `SyncLoad` (`SELECT`, `WITH`,
/// `EXPLAIN`/`DESC` of a query, `UPDATE`, `DELETE`, or `INSERT`/`REPLACE ... SELECT`).
pub fn stats_syncload_tables(sql: &str, db: &str) -> Vec<(String, String)> {
    let w = words(sql);
    let Some(first) = w.first() else {
        return Vec::new();
    };
    let plans_query = match first.text.as_str() {
        "SELECT" | "WITH" | "UPDATE" | "DELETE" => true,
        "INSERT" | "REPLACE" => w
            .iter()
            .skip(1)
            .any(|x| matches!(x.text.as_str(), "SELECT" | "WITH")),
        "EXPLAIN" | "DESC" | "DESCRIBE" => w.iter().skip(1).any(|x| {
            matches!(
                x.text.as_str(),
                "SELECT" | "WITH" | "TABLE" | "UPDATE" | "DELETE" | "INSERT" | "REPLACE"
            )
        }),
        _ => false,
    };
    if !plans_query {
        return Vec::new();
    }

    let toks = sql::tokens(sql);
    let mut subquery_depths = std::collections::BTreeSet::from([0u32]);
    for win in toks.windows(2) {
        if win[0].kind == TokenKind::Punct
            && win[0].text(sql) == "("
            && (win[1].is_word(sql, "SELECT")
                || win[1].is_word(sql, "WITH")
                || win[1].is_word(sql, "TABLE"))
        {
            subquery_depths.insert(win[1].depth);
        }
    }

    const CLAUSE_STOP: &[&str] = &[
        "WHERE",
        "GROUP",
        "HAVING",
        "WINDOW",
        "ORDER",
        "LIMIT",
        "UNION",
        "EXCEPT",
        "INTERSECT",
        "SET",
        "INTO",
        "FOR",
        "LOCK",
        "ON",
        "USING",
        "LEFT",
        "RIGHT",
        "INNER",
        "OUTER",
        "CROSS",
        "NATURAL",
        "JOIN",
        "STRAIGHT_JOIN",
    ];
    const TABLE_MODIFIERS: &[&str] = &["LOW_PRIORITY", "QUICK", "IGNORE", "ONLY"];

    let read_table_ref = |mut idx: usize, cur_depth: u32| -> (Option<(String, String)>, usize) {
        while let Some(t) = toks.get(idx) {
            if t.depth == cur_depth
                && t.kind == TokenKind::Word
                && TABLE_MODIFIERS
                    .iter()
                    .any(|m| t.text(sql).eq_ignore_ascii_case(m))
            {
                idx += 1;
            } else {
                break;
            }
        }
        let Some(t0) = toks.get(idx) else {
            return (None, idx);
        };
        if t0.depth != cur_depth || !matches!(t0.kind, TokenKind::Word | TokenKind::Quoted) {
            return (None, idx);
        }
        if t0.kind == TokenKind::Word
            && CLAUSE_STOP
                .iter()
                .any(|kw| t0.text(sql).eq_ignore_ascii_case(kw))
        {
            return (None, idx);
        }
        let mut parts: Vec<String> = Vec::new();
        if t0.kind == TokenKind::Word {
            for seg in t0.text(sql).split('.').filter(|s| !s.is_empty()) {
                parts.push(seg.to_string());
            }
        } else {
            parts.push(unquote(t0.text(sql)));
        }
        let mut after_dot = t0.kind == TokenKind::Word && t0.text(sql).ends_with('.');
        idx += 1;
        while let Some(t) = toks.get(idx) {
            if t.depth != cur_depth {
                break;
            }
            if !after_dot && t.kind == TokenKind::Punct && t.text(sql) == "." {
                after_dot = true;
                idx += 1;
                continue;
            }
            if after_dot && matches!(t.kind, TokenKind::Word | TokenKind::Quoted) {
                if t.kind == TokenKind::Word {
                    for seg in t.text(sql).split('.').filter(|s| !s.is_empty()) {
                        parts.push(seg.to_string());
                    }
                    after_dot = t.text(sql).ends_with('.');
                } else {
                    parts.push(unquote(t.text(sql)));
                    after_dot = false;
                }
                idx += 1;
                continue;
            }
            break;
        }
        let pair = match parts.as_slice() {
            [tbl] if !db.is_empty() => Some((db.to_ascii_lowercase(), tbl.to_ascii_lowercase())),
            [sch, tbl, ..] => Some((sch.to_ascii_lowercase(), tbl.to_ascii_lowercase())),
            _ => None,
        };
        (pair, idx)
    };

    let mut out = Vec::new();
    let mut push = |(d, t): (String, String)| {
        let pair = (d, t);
        if !out.contains(&pair) {
            out.push(pair);
        }
    };

    let mut i = 0;
    while let Some(tok) = toks.get(i) {
        let prev_word = i
            .checked_sub(1)
            .and_then(|p| toks.get(p))
            .filter(|p| p.kind == TokenKind::Word)
            .map(|p| p.text(sql));
        let is_from = tok.is_word(sql, "FROM") && subquery_depths.contains(&tok.depth);
        let is_join = tok.is_word(sql, "JOIN") || tok.is_word(sql, "STRAIGHT_JOIN");
        let is_update = tok.depth == 0
            && tok.is_word(sql, "UPDATE")
            && !prev_word
                .is_some_and(|w| w.eq_ignore_ascii_case("FOR") || w.eq_ignore_ascii_case("KEY"));

        if !(is_from || is_join || is_update) {
            i += 1;
            continue;
        }

        let cur_depth = tok.depth;
        i += 1;
        loop {
            let (pair, next_i) = read_table_ref(i, cur_depth);
            if let Some(pair) = pair {
                push(pair);
                i = next_i;
            } else if toks.get(i).is_some_and(|t| {
                t.depth > cur_depth || (t.depth == cur_depth && t.text(sql) == "(")
            }) {
                // Derived table or parenthesized join: advance until back to cur_depth past ')'.
                i += 1;
                while let Some(t) = toks.get(i) {
                    if t.depth < cur_depth {
                        break;
                    }
                    if t.depth == cur_depth && t.kind == TokenKind::Punct && t.text(sql) == ")" {
                        i += 1;
                        break;
                    }
                    i += 1;
                }
            } else {
                break;
            }

            if is_join {
                break;
            }

            // Skip optional alias / PARTITION (...) / INDEX hints until `,` or clause boundary at cur_depth.
            let mut comma = false;
            while let Some(t) = toks.get(i) {
                if t.depth < cur_depth {
                    break;
                }
                if t.depth > cur_depth {
                    i += 1;
                    continue;
                }
                if t.kind == TokenKind::Punct && t.text(sql) == "," {
                    comma = true;
                    i += 1;
                    break;
                }
                if (t.kind == TokenKind::Punct && t.text(sql) == ";")
                    || (t.kind == TokenKind::Word
                        && CLAUSE_STOP
                            .iter()
                            .any(|kw| t.text(sql).eq_ignore_ascii_case(kw)))
                {
                    break;
                }
                i += 1;
            }
            if !comma {
                break;
            }
        }
    }

    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_like_mysql_tester() {
        let src = "# comment\n--error 1146\nselect * from\n  t;\n-- plain comment\n--sorted_result\n\
                   select 1; \nconnect (conn1, localhost, root,, db1);\nconnection conn1;\n\
                   select 2\n--enable_warnings;\nselect 3;\ndisconnect conn1;\n-- error 1142\n";
        let items = parse(src);
        assert_eq!(
            items,
            vec![
                Item::Directive {
                    line: 2,
                    cmd: "error".into(),
                    arg: "1146".into()
                },
                Item::Query {
                    line: 3,
                    sql: "select * from\nt".into()
                },
                Item::Directive {
                    line: 6,
                    cmd: "sorted_result".into(),
                    arg: String::new()
                },
                Item::Query {
                    line: 7,
                    sql: "select 1".into()
                },
                Item::Connect {
                    line: 8,
                    name: "conn1".into(),
                    user: "root".into(),
                    password: String::new(),
                    db: "db1".into()
                },
                Item::Connection {
                    line: 9,
                    name: "conn1".into()
                },
                Item::Query {
                    line: 10,
                    sql: "select 2".into()
                },
                Item::Directive {
                    line: 11,
                    cmd: "enable_warnings".into(),
                    arg: String::new()
                },
                Item::Query {
                    line: 12,
                    sql: "select 3".into()
                },
                Item::Disconnect {
                    line: 13,
                    name: "conn1".into()
                },
                Item::Directive {
                    line: 14,
                    cmd: "error".into(),
                    arg: "1142".into()
                },
            ]
        );
    }

    #[test]
    fn classifies() {
        let none = |_: &str| None;
        assert_eq!(classify("select * from t", none), Class::Read("select"));
        assert_eq!(
            classify("(select 1) union (select 2)", none),
            Class::Read("select")
        );
        assert_eq!(classify("show create table t", none), Class::Read("show"));
        assert_eq!(
            classify("explain format='brief' select 1", none),
            Class::Read("explain")
        );
        assert_eq!(classify("desc t", none), Class::Read("explain"));
        assert_eq!(
            classify("explain analyze select 1", none),
            Class::Read("explain")
        );
        assert_eq!(
            classify("explain analyze insert into t values (1)", none),
            Class::Write
        );
        assert_eq!(
            classify("explain insert into t values (1)", none),
            Class::Read("explain")
        );
        assert_eq!(classify("select * from t for update", none), Class::Write);
        assert_eq!(classify("select 1 into @a", none), Class::Session);
        assert_eq!(
            classify("with x as (select 1) delete from t", none),
            Class::Write
        );
        assert_eq!(classify("set @@tidb_x = 1", none), Class::Session);
        assert_eq!(classify("set global tidb_x = 1", none), Class::Write);
        for sql in [
            "set x = 1, global y = 2",
            "set @@global.x = @@x",
            "set persist x = 1",
            "set global transaction read only",
            "set @a = @@global.x",
            "create global binding for select 1 using select 1",
            "drop global binding for select 1",
        ] {
            assert_eq!(classify(sql, none), Class::Write, "{sql}");
        }
        for sql in [
            "SET default_storage_engine = @@GLOBAL.default_storage_engine",
            "set x = @@global.x, y = 1",
            "create binding for select 1 using select 1",
            "create session binding for select 1 using select 1",
            "drop session binding for select 1",
            "drop binding for sql digest 'x'",
            "admin reload expr_pushdown_blacklist",
            "admin reload opt_rule_blacklist",
        ] {
            assert_eq!(classify(sql, none), Class::Session, "{sql}");
        }
        assert_eq!(classify("use test", none), Class::Session);
        assert_eq!(classify("prepare s from 'select 1'", none), Class::Session);
        assert_eq!(
            classify("execute s using @a", |_| Some(true)),
            Class::Read("select")
        );
        assert_eq!(classify("execute s", |_| Some(false)), Class::Write);
        assert_eq!(classify("insert into t values (1)", none), Class::Write);
        assert_eq!(classify("admin show ddl jobs", none), Class::Write);
        assert_eq!(
            classify(
                "select insert('abc', 1, 1, 'x'), replace(a, 'b', 'c') from t",
                none
            ),
            Class::Read("select")
        );
        assert_eq!(
            classify("explain analyze format='brief' select 1", none),
            Class::Read("explain")
        );
    }

    #[test]
    fn classifies_hypo_index_ddl_as_session() {
        let none = |_: &str| None;
        for sql in [
            "create index hypo_a type hypo on t (a)",
            "create unique index hypo_a type hypo on t (a)",
            "create index if not exists hypo_a using hypo on db1.t (a, b)",
            "create index hypo_a on t (a) type hypo",
            "create unique index hypo_a on t (a) comment 'c' using hypo",
            "drop hypo index hypo_a on t",
            "drop hypo index if exists hypo_a on db1.t",
        ] {
            assert_eq!(classify(sql, none), Class::Session, "{sql}");
        }
        for sql in [
            "create index idx_a on t (a)",
            "create unique index idx_a type btree on t (a)",
            "create index idx_a type hypo on t (a) using btree",
            "drop index idx_a on t",
            "alter table t set hypo tiflash replica 1",
        ] {
            assert_eq!(classify(sql, none), Class::Write, "{sql}");
        }
    }

    #[test]
    fn session_variables() {
        let v = |s: &str| session_vars(s);
        assert_eq!(v("use test"), vec![("database".to_string(), false)]);
        assert_eq!(v("set names gbk").len(), 4);
        assert!(v("SET NAMES default").iter().all(|(_, d)| *d));
        assert_eq!(v("set character set utf8")[0].0, "character_set_client");
        assert_eq!(
            v("set @@session.sql_mode = 'a,b', tidb_mem_quota_query=DEFAULT, @x = 1"),
            vec![
                ("sql_mode".to_string(), false),
                ("tidb_mem_quota_query".to_string(), true)
            ]
        );
        assert_eq!(
            v("SET SESSION time_zone := '+08:00'"),
            vec![("time_zone".to_string(), false)]
        );
        assert_eq!(v("set @@rand_seed1=1,@@rand_seed2=2").len(), 2);
        assert!(v("set @a = 1").is_empty());
        assert!(v("select 1").is_empty());
        assert!(is_use(" USE `db`"));
        assert!(!is_use("set names utf8"));
        assert!(affects_results("character_set_results"));
        assert!(affects_results("sql_mode"));
        assert!(!affects_results("tidb_cost_model_version"));
        assert!(affects_results("rand_seed1"));
        assert!(affects_results("rand_seed2"));
        assert!(!affects_results("tidb_opt_fix_control"));
        // They change Go's warnings / errors (#749).
        assert!(affects_results("tidb_enable_vectorized_expression"));
        assert!(affects_results("tidb_enable_new_only_full_group_by_check"));
        assert!(affects_results("tidb_opt_range_max_size"));
        assert!(affects_results("tidb_enable_non_prepared_plan_cache"));
        assert!(changes_session_binding(
            "create binding for select a from t using select a from t"
        ));
        assert!(changes_session_binding(
            "CREATE SESSION BINDING FOR select 1 USING select 1"
        ));
        assert!(!changes_session_binding(
            "create global binding for select * from t using select * from t"
        ));
        assert!(changes_session_binding("drop binding for select 1"));
        assert!(!changes_session_binding("drop global binding for select 1"));
        assert!(!changes_session_binding("create table t (a int)"));
    }

    #[test]
    fn prepare_and_txn() {
        assert_eq!(
            prepare_parts("prepare stmt from 'select ? from t where a=''x'''"),
            Some(("stmt".into(), Some("select ? from t where a='x'".into())))
        );
        assert_eq!(prepare_parts("PREPARE s FROM @q"), Some(("s".into(), None)));
        assert_eq!(
            prepare_parts("/* c */ PREPARE `S1` FROM 'select 1'"),
            Some(("s1".into(), Some("select 1".into())))
        );
        assert_eq!(execute_name("EXECUTE s1 USING @a"), Some("s1".into()));
        assert_eq!(
            execute_name("/* c */ execute `MyStmt`;"),
            Some("mystmt".into())
        );
        assert_eq!(execute_name("SELECT 1"), None);
        assert_eq!(deallocate_name("DEALLOCATE PREPARE s1"), Some("s1".into()));
        assert_eq!(
            deallocate_name("/* c */ DROP PREPARE `S1`;"),
            Some("s1".into())
        );
        assert_eq!(deallocate_name("DROP TABLE s1"), None);
        assert_eq!(txn_effect("begin"), TxnEffect::Begin);
        assert_eq!(txn_effect("start transaction read only"), TxnEffect::Begin);
        assert_eq!(txn_effect("commit"), TxnEffect::End);
        assert_eq!(txn_effect("rollback to s1"), TxnEffect::None);
        assert!(is_analyze("analyze table t"));
        assert!(is_analyze("ANALYZE TABLE t INDEX idx"));
        assert!(is_analyze("/* c */ analyze table t"));
        assert!(!is_analyze("explain analyze select 1"));
        assert!(!is_analyze("select 'analyze'"));
        // TiDB's ANALYZE does not commit the open transaction.
        assert_eq!(txn_effect("analyze table t"), TxnEffect::None);
        assert_eq!(txn_effect("rollback to savepoint s1"), TxnEffect::None);
        assert_eq!(txn_effect("create table t (a int)"), TxnEffect::End);
        assert_eq!(
            txn_effect("create temporary table t (a int)"),
            TxnEffect::None
        );
        assert_eq!(txn_effect("set autocommit = 0"), TxnEffect::AutocommitOff);
        assert_eq!(
            txn_effect("set @@session.autocommit=ON"),
            TxnEffect::AutocommitOn
        );
        assert_eq!(
            local_temporary_table("create temporary table if not exists tmp1 (a int)"),
            Some("tmp1".into())
        );
        assert_eq!(
            local_temporary_table("create global temporary table g (a int)"),
            None
        );
        assert!(cluster_hazard("set @@global.tidb_enable_ddl=false").is_some());
        assert!(cluster_hazard("set global tidb_enable_ddl = on").is_none());
        assert_eq!(history("show warnings"), History::Previous);
        assert_eq!(history("show count(*) errors"), History::Previous);
        assert_eq!(
            history("select @@warning_count, row_count()"),
            History::Previous
        );
        assert_eq!(history("select last_insert_id()"), History::Session);
        assert_eq!(history("select a from t"), History::None);
        let names = ["tmp1".to_string()].into_iter().collect();
        assert!(mentions("select * from test.tmp1", &names));
        assert!(!mentions("select 'tmp1' from t", &names));
    }

    #[test]
    fn parses_global_set_vars() {
        assert_eq!(
            global_set_vars("SET GLOBAL tidb_capture_plan_baselines = on;"),
            vec!["tidb_capture_plan_baselines"]
        );
        assert_eq!(
            global_set_vars("SET @@global.sql_mode = '';"),
            vec!["sql_mode"]
        );
        assert_eq!(
            global_set_vars("SET @@GLOBAL.`tidb_batch_pending_tiflash_count` := DEFAULT"),
            vec!["tidb_batch_pending_tiflash_count"]
        );
        // Per MySQL/TiDB grammar, `GLOBAL` applies only to its own assignment item.
        assert_eq!(global_set_vars("SET GLOBAL a = 1, b = 2"), vec!["a"]);
        assert_eq!(
            global_set_vars(
                "SET GLOBAL sql_mode = 'ANSI,STRICT_ALL_TABLES', GLOBAL max_execution_time = 10"
            ),
            vec!["sql_mode", "max_execution_time"]
        );
        assert_eq!(
            global_set_vars(
                "SET SESSION a = 1, @@global.b = 2, GLOBAL `c` = DEFAULT, GLOBAL b = 3"
            ),
            vec!["b", "c"]
        );
        assert!(global_set_vars("SET SESSION max_execution_time = 10").is_empty());
        assert!(global_set_vars("SET PASSWORD = 'x'").is_empty());
        assert!(global_set_vars("SET BINDING DISABLED FOR SELECT 1").is_empty());
    }

    #[test]
    fn parses_show_variables() {
        assert_eq!(
            parse_show_variables("SHOW VARIABLES").map(|q| (q.global, q.base_query())),
            Some((false, "SHOW VARIABLES".to_owned()))
        );
        assert_eq!(
            parse_show_variables("show session variables where Variable_name='x';")
                .map(|q| (q.global, q.base_query())),
            Some((false, "SHOW VARIABLES".to_owned()))
        );
        assert_eq!(
            parse_show_variables("SHOW GLOBAL VARIABLES WHERE Value='6'")
                .map(|q| (q.global, q.base_query())),
            Some((true, "SHOW GLOBAL VARIABLES".to_owned()))
        );
        assert_eq!(
            parse_show_variables("SHOW GLOBAL VARIABLES LIKE 'tidb_%'")
                .map(|q| (q.global, q.base_query())),
            Some((true, "SHOW GLOBAL VARIABLES LIKE 'tidb_%'".to_owned()))
        );
        // Non-literal LIKE falls back to Selection in Go (scans all variables).
        assert_eq!(
            parse_show_variables("SHOW VARIABLES LIKE ('tidb_%')")
                .map(|q| (q.global, q.base_query())),
            Some((false, "SHOW VARIABLES".to_owned()))
        );
        assert_eq!(parse_show_variables("SHOW WARNINGS"), None);
    }

    /// The #749 weekly shapes: EXPLAIN reads and reads of a variable B rejected setting.
    #[test]
    fn plan_and_variable_reads() {
        for q in [
            "explain format = 'brief' select a from t where b < 3",
            "EXPLAIN SELECT 1",
            "desc format='brief' select * from t1, t2",
            "explain analyze select * from t",
            "explain format = 'verbose' with c as (select 1) select * from c",
            "explain for connection 1",
        ] {
            assert!(reads_plan(q), "{q}");
        }
        for q in [
            "desc t",
            "explain t",
            "describe t a",
            "select 'explain select'",
        ] {
            assert!(!reads_plan(q), "{q}");
        }
        let v = "tidb_session_plan_cache_size";
        assert!(reads_session_var(
            "select @@session.tidb_session_plan_cache_size",
            v
        ));
        assert!(reads_session_var(
            "SELECT @@tidb_session_plan_cache_size",
            v
        ));
        assert!(reads_session_var(
            "select @@local.TIDB_SESSION_PLAN_CACHE_SIZE",
            v
        ));
        assert!(!reads_session_var(
            "select @@global.tidb_session_plan_cache_size",
            v
        ));
        assert!(!reads_session_var(
            "select @@tidb_session_plan_cache_size_x",
            v
        ));
        assert!(!reads_session_var(
            "select 'tidb_session_plan_cache_size'",
            v
        ));
        assert!(reads_session_var(
            "select @@tidb_session_plan_cache_size",
            "tidb_prepared_plan_cache_size"
        ));
        assert_eq!(history("select @@local.warning_count"), History::Previous);
        assert!(reads_var_any_scope(
            "select @@global.max_connections",
            "max_connections"
        ));
        assert!(reads_var_any_scope(
            "select @@max_connections",
            "max_connections"
        ));
        assert!(reads_var_any_scope(
            "show global variables like 'max_conn%'",
            "max_connections"
        ));
        assert!(!reads_var_any_scope(
            "select @@max_connections_x",
            "max_connections"
        ));
        let s = "tidb_sysdate_is_now";
        assert!(reads_session_var(
            "show variables like '%tidb_sysdate_is_now%'",
            s
        ));
        assert!(reads_session_var(
            "SHOW SESSION VARIABLES LIKE 'TIDB\\_SYSDATE%'",
            s
        ));
        assert!(reads_session_var(
            "show variables where variable_name = 'x'",
            s
        ));
        assert!(!reads_session_var("show variables like 'tidb_sysdate'", s));
        assert!(!reads_session_var(
            "show global variables like '%sysdate%'",
            s
        ));
        assert!(like_matches("a_c%", "abcdef"));
        assert!(!like_matches("a\\_c", "abc"));
        assert!(like_matches("a\\_c", "a_c"));
    }

    #[test]
    fn setting_values() {
        assert_eq!(
            session_var_values("set tidb_cost_model_version=2"),
            [("tidb_cost_model_version".to_string(), "2".to_string())]
        );
        assert_eq!(
            session_var_values("set @@tidb_partition_prune_mode = 'dynamic', @@x = default"),
            [(
                "tidb_partition_prune_mode".to_string(),
                "dynamic".to_string()
            )]
        );
        assert!(session_var_values("set @@sql_mode = @old_sql_mode").is_empty());
        assert!(session_var_values("set names gbk").is_empty());
        assert!(session_var_values("set a = 1 + 1").is_empty());
        assert!(same_setting("\"2\"", "2"));
        assert!(same_setting("\"dynamic\"", "dynamic"));
        assert!(!same_setting("\"UNSPECIFIED\"", "unspecified"));
        assert!(same_setting("\"ON\"", "1"));
        assert!(same_setting("1", "TRUE"));
        assert!(!same_setting("\"2\"", "1"));
    }

    #[test]
    fn privilege_table_writes() {
        let names = privilege_dml_names(
            "UPDATE mysql.User SET Select_priv='Y' WHERE User=\"testflush\" and Host=\"localhost\"",
            "test",
        )
        .unwrap();
        assert!(names.contains("testflush"));
        let names = privilege_dml_names(
            "insert into mysql.role_edges (FROM_HOST,FROM_USER,TO_HOST,TO_USER) values ('%','r_1','%','u_1')",
            "test",
        )
        .unwrap();
        assert!(names.contains("u_1") && names.contains("r_1"));
        assert_eq!(privilege_dml_names("update t set a = 'x'", "test"), None);
        assert_eq!(
            privilege_dml_names("select * from mysql.user where user = 'a'", "test"),
            None
        );
        assert_eq!(
            privilege_dml_names("update mysql.tidb set variable_value = 'x'", "test"),
            None
        );
        // Only the target counts: reading a privilege table is not a write to it.
        assert_eq!(
            privilege_dml_names(
                "insert into t select user from mysql.user where user = 'a'",
                "test"
            ),
            None
        );
        assert_eq!(
            privilege_dml_names(
                "delete from t where a in (select user from mysql.db)",
                "mysql"
            ),
            None
        );
        // A table named `user` outside mysql is not one.
        assert_eq!(privilege_dml_names("update user set a = 'x'", "test"), None);
        // After USE mysql, the bare names are; backquoted names too.
        for (q, db) in [
            (
                "update user set Select_priv = 'Y' where user = 'u1'",
                "mysql",
            ),
            (
                "UPDATE `mysql`.`user` SET Select_priv = 'Y' WHERE user = 'u1'",
                "test",
            ),
            ("insert ignore into `db` values ('%', 'd', 'u1')", "mysql"),
            ("delete from mysql.tables_priv where user = 'u1'", "test"),
            (
                "delete low_priority quick from mysql.global_priv where user = 'u1'",
                "test",
            ),
            (
                "delete mysql.user from mysql.user join t on t.a = 1 where user = 'u1'",
                "test",
            ),
            ("update t join mysql.db on t.a = 1 set t.b = 'u1'", "test"),
            (
                "replace into mysql.default_roles values ('%', 'u1', '%', 'r')",
                "test",
            ),
        ] {
            assert!(
                privilege_dml_names(q, db).is_some_and(|n| n.contains("u1")),
                "{q}"
            );
        }
        assert_eq!(use_target("use mysql"), Some("mysql".into()));
        assert_eq!(use_target("USE `MySQL`;"), Some("mysql".into()));
        assert_eq!(use_target("select 1"), None);
        for q in [
            "flush privileges",
            "FLUSH NO_WRITE_TO_BINLOG PRIVILEGES",
            "grant select on *.* to u",
            "revoke all on *.* from u",
            "create user u",
            "drop role r",
            "alter user u identified by 'x'",
            "rename user a to b",
            "set password for u = 'x'",
        ] {
            assert!(reloads_privileges(q), "{q}");
        }
        for q in ["flush tables", "create table user (a int)", "set @@x = 1"] {
            assert!(!reloads_privileges(q), "{q}");
        }
    }

    #[test]
    fn statements_summary_reads() {
        for (q, db) in [
            (
                "select exec_count from information_schema.statements_summary where digest_text like 'insert%'",
                "test",
            ),
            (
                "SELECT DIGEST_TEXT, DIGEST FROM `INFORMATION_SCHEMA`.`STATEMENTS_SUMMARY`",
                "test",
            ),
            (
                "SELECT DIGEST FROM `INFORMATION_SCHEMA`.`STATEMENTS_SUMMARY_HISTORY`",
                "test",
            ),
            (
                "select * from information_schema.`statements_summary_evicted`",
                "test",
            ),
            (
                "select * from `information_schema`.cluster_statements_summary",
                "test",
            ),
            (
                "select * from information_schema . cluster_statements_summary_history",
                "test",
            ),
            (
                "table information_schema.cluster_statements_summary_evicted",
                "test",
            ),
            (
                "select count(c1) from (select count(1) c1 from information_schema.statements_summary) dt",
                "test",
            ),
            (
                "with s as (select * from information_schema.statements_summary) select * from s",
                "test",
            ),
            (
                "explain analyze select * from information_schema.statements_summary",
                "test",
            ),
            ("select * from statements_summary", "information_schema"),
            (
                "select statements_summary_history.digest from `STATEMENTS_SUMMARY_HISTORY`",
                "INFORMATION_SCHEMA",
            ),
        ] {
            assert!(reads_statements_summary(q, db), "{q} (db={db})");
        }
        for (q, db) in [
            (
                "select table_name from information_schema.tables where table_name = 'statements_summary'",
                "test",
            ),
            ("select * from statements_summary", "test"),
            (
                "select * from test.statements_summary",
                "information_schema",
            ),
            (
                "desc format='brief' select * from information_schema.statements_summary where digest = 'abc'",
                "test",
            ),
            (
                "explain select count(1) from information_schema.statements_summary",
                "test",
            ),
            (
                "show columns from information_schema.statements_summary",
                "test",
            ),
            (
                "show index from performance_schema.events_statements_summary_by_digest",
                "test",
            ),
        ] {
            assert!(!reads_statements_summary(q, db), "{q} (db={db})");
        }
    }

    #[test]
    fn parses_split_region_targets() {
        assert_eq!(
            split_region_target("split table t between (0) and (40960) regions 30", "test"),
            Some(SplitTarget {
                db: "test".into(),
                table: "t".into(),
                index: None,
            })
        );
        assert_eq!(
            split_region_target("SPLIT TABLE `db1`.`pt` BY (5), (10)", "test"),
            Some(SplitTarget {
                db: "db1".into(),
                table: "pt".into(),
                index: None,
            })
        );
        assert_eq!(
            split_region_target(
                "split table t index idx1 by (10000,\"abcd\"),(10000000)",
                "executor__split_table"
            ),
            Some(SplitTarget {
                db: "executor__split_table".into(),
                table: "t".into(),
                index: Some("idx1".into()),
            })
        );
        assert_eq!(
            split_region_target(
                "split table t index `primary` between (0) and (1000) regions 2",
                "test"
            ),
            Some(SplitTarget {
                db: "test".into(),
                table: "t".into(),
                index: Some("primary".into()),
            })
        );
        assert_eq!(
            split_region_target(
                "split region for partition table t partition (p3,p4) between (100) and (200) regions 5",
                "test"
            ),
            Some(SplitTarget {
                db: "test".into(),
                table: "t".into(),
                index: None,
            })
        );
        assert_eq!(
            split_region_target(
                "split region for table db.`t1` partition (p0) index `ia` between (0) and (10) regions 2",
                ""
            ),
            Some(SplitTarget {
                db: "db".into(),
                table: "t1".into(),
                index: Some("ia".into()),
            })
        );
        assert_eq!(
            split_region_target("split partition table t by (1)", "test"),
            Some(SplitTarget {
                db: "test".into(),
                table: "t".into(),
                index: None,
            })
        );
        assert_eq!(split_region_target("split table t by (1)", ""), None);
        assert_eq!(split_region_target("select * from t", "test"), None);
        assert_eq!(
            split_region_target("create table split (a int)", "test"),
            None
        );
    }

    #[test]
    fn classifies_show_session_vs_global_bindings() {
        assert!(shows_session_bindings("show bindings"));
        assert!(shows_session_bindings(
            "SHOW BINDINGS WHERE default_db='bindinfo__bind'"
        ));
        assert!(shows_session_bindings(
            "show session bindings where default_db='executor__executor'"
        ));
        assert!(shows_session_bindings("SHOW LOCAL BINDINGS LIKE 'select%'"));
        assert!(!shows_session_bindings("show global bindings"));
        assert!(!shows_session_bindings(
            "SHOW GLOBAL BINDINGS WHERE original_sql LIKE '%bindinfo__bind%'"
        ));
        assert!(!shows_session_bindings("show binding_cache status"));
    }

    #[test]
    fn classifies_show_stats_and_syncload_divergence_helpers() {
        assert!(shows_stats_histograms(
            "show stats_histograms where db_name = 'explain_complext_stats'"
        ));
        assert!(shows_stats_histograms("SHOW STATS_HISTOGRAMS"));
        assert!(!shows_stats_histograms("SHOW STATS_TOPN"));
        assert!(!shows_stats_histograms("SHOW STATS_BUCKETS"));
        assert!(!shows_stats_histograms("SHOW STATS_LOCKED"));

        let f1 =
            shows_stats_topn_or_buckets("show stats_topn where table_name = 'analyze_virtual_col'")
                .unwrap();
        assert_eq!(
            f1,
            ShowStatsFilter {
                db_name: None,
                table_name: Some("analyze_virtual_col".into()),
            }
        );
        assert!(f1.matches_table("executor__analyze", "analyze_virtual_col"));
        assert!(!f1.matches_table("executor__analyze", "other_tbl"));

        let f2 = shows_stats_topn_or_buckets(
            "show stats_buckets where db_name = 'planner__cardinality__selectivity'",
        )
        .unwrap();
        assert_eq!(
            f2,
            ShowStatsFilter {
                db_name: Some("planner__cardinality__selectivity".into()),
                table_name: None,
            }
        );
        assert!(f2.matches_table("planner__cardinality__selectivity", "ct1"));
        assert!(!f2.matches_table("mysql", "stats_histograms"));
        assert!(shows_stats_topn_or_buckets("show stats_locked").is_none());

        assert_eq!(
            stats_syncload_tables(
                "select * from analyze_virtual_col where a > 1 and b > 1",
                "executor__analyze"
            ),
            vec![("executor__analyze".into(), "analyze_virtual_col".into())]
        );
        assert_eq!(
            stats_syncload_tables(
                "select stats_ver from mysql.stats_histograms where table_id in (select TIDB_TABLE_ID from information_schema.tables where TABLE_SCHEMA = 'planner__cardinality__selectivity')",
                "planner__cardinality__selectivity"
            ),
            vec![
                ("mysql".into(), "stats_histograms".into()),
                ("information_schema".into(), "tables".into()),
            ]
        );
        assert_eq!(
            stats_syncload_tables(
                "SELECT EXTRACT(YEAR FROM dt) FROM t1, db2.t2 JOIN `t3` ON t1.id = t3.id FOR UPDATE",
                "d1"
            ),
            vec![
                ("d1".into(), "t1".into()),
                ("db2".into(), "t2".into()),
                ("d1".into(), "t3".into()),
            ]
        );
        assert!(
            stats_syncload_tables(
                "INSERT INTO t1 VALUES (1, 2) ON DUPLICATE KEY UPDATE a = 3",
                "d1"
            )
            .is_empty()
        );

        assert_eq!(
            stats_cache_reset_effect("drop table t", "planner__cardinality__selectivity"),
            Some(StatsCacheResetEffect::ClearTables(vec![(
                "planner__cardinality__selectivity".into(),
                "t".into()
            )]))
        );
        assert_eq!(
            stats_cache_reset_effect(
                "analyze table ct1 all columns with 2 topn, 3 buckets",
                "planner__cardinality__selectivity"
            ),
            Some(StatsCacheResetEffect::ClearTables(vec![(
                "planner__cardinality__selectivity".into(),
                "ct1".into()
            )]))
        );
    }

    #[test]
    fn sequence_and_lock_reads_depend_on_the_session() {
        for sql in [
            "select lastval(s)",
            "SELECT RELEASE_LOCK('a')",
            "SELECT RELEASE_ALL_LOCKS()",
        ] {
            assert_eq!(history(sql), History::Session, "{sql}");
        }
        assert_eq!(history("SELECT 'lastval(s)'"), History::None);
    }

    #[test]
    fn writes_seen_with_a_delay_and_repeatable_reads() {
        for (sql, want) in [
            (
                "SET GLOBAL validate_password.length = 8",
                Some("SET GLOBAL"),
            ),
            (
                "/*!80000 SET GLOBAL information_schema_stats_expiry=0 */;",
                Some("SET GLOBAL"),
            ),
            ("GRANT r1 TO u1", Some("a privilege change")),
            (
                "drop global binding for select 1",
                Some("a global binding change"),
            ),
            ("analyze table t", Some("ANALYZE")),
            ("SET @@session.sql_mode = ''", None),
            ("INSERT INTO t VALUES (1)", None),
            ("EXPLAIN ANALYZE SELECT 1", None),
        ] {
            assert_eq!(lagging_write(sql), want, "{sql}");
        }
        for sql in ["SELECT * FROM t", "SHOW STATS_TOPN", "SELECT 'nextval(s)'"] {
            assert!(repeatable(sql), "{sql}");
        }
        for sql in [
            "SELECT @@last_plan_from_cache",
            "SHOW WARNINGS",
            "SELECT nextval(s)",
            "SELECT NEXT VALUE FOR s",
            "SELECT GET_LOCK('a', 1)",
            "SELECT @a := @a + 1",
        ] {
            assert!(!repeatable(sql), "{sql}");
        }
    }

    #[test]
    fn set_role_and_resource_group_are_session_state() {
        for sql in ["SET ROLE r1", "SET ROLE ALL", "SET RESOURCE GROUP `rg1`"] {
            assert_eq!(classify(sql, |_| None), Class::Session, "{sql}");
        }
        for sql in ["SET DEFAULT ROLE r1 TO u1", "SET PASSWORD = 'x'"] {
            assert_eq!(classify(sql, |_| None), Class::Write, "{sql}");
        }
        // A statement inside an executable comment is that statement.
        let session = "/*!80000 SET SESSION information_schema_stats_expiry=0 */;";
        assert_eq!(classify(session, |_| None), Class::Session);
        assert_eq!(
            global_set_vars("/*!80000 SET GLOBAL validate_password.enable=0 */;"),
            ["validate_password.enable"]
        );
    }

    #[test]
    fn show_grants_and_set_role_tracking() {
        assert!(is_show_grants("SHOW GRANTS"));
        assert!(is_show_grants("show grants for 'u1'@'%'"));
        assert!(!is_show_grants("SHOW PRIVILEGES"));

        assert!(shows_session_active_roles("SHOW GRANTS"));
        assert!(shows_session_active_roles("SHOW GRANTS FOR CURRENT_USER"));
        assert!(shows_session_active_roles("SHOW GRANTS FOR current_user()"));
        assert!(!shows_session_active_roles(
            "SHOW GRANTS FOR CURRENT_USER() USING otherrole"
        ));
        assert!(!shows_session_active_roles("SHOW GRANTS FOR 'tsg_u2'"));
        assert!(!shows_session_active_roles(
            "SHOW GRANTS FOR joe USING otherrole"
        ));

        assert_eq!(
            set_role_effect("SET ROLE DEFAULT;"),
            Some(SetRoleEffect::Default)
        );
        assert_eq!(
            set_role_effect("SET ROLE NONE"),
            Some(SetRoleEffect::Set(vec!["*".into()]))
        );
        assert_eq!(
            set_role_effect("SET ROLE ALL EXCEPT `r1`"),
            Some(SetRoleEffect::Set(vec!["*".into()]))
        );
        assert_eq!(
            set_role_effect("SET ROLE tsg_r1, 'r2'@'localhost';"),
            Some(SetRoleEffect::Set(vec!["tsg_r1".into(), "r2".into()]))
        );
        assert_eq!(
            set_role_effect("DROP ROLE IF EXISTS r29473, 'r2'@'%';"),
            Some(SetRoleEffect::DropRoles(vec!["r29473".into(), "r2".into()]))
        );
    }

    #[test]
    fn session_binding_hint_matching() {
        let db = "planner__core__integration";
        let create_sql = "create session binding for select * from t where a > 1 and a < 10 order by b \
            using select /*+ use_index(t, idx_a) */ * from t where a > 1 and a < 10 order by b";
        let Some(SessionBindingEffect::Create(key)) = session_binding_effect(create_sql, db) else {
            panic!("expected SessionBindingEffect::Create");
        };
        // Unhinted query does not get skipped (its result rows and 0 warnings agree).
        assert_eq!(
            hinted_session_binding_key("select * from t where a > 1 and a < 10 order by b", db),
            None
        );
        // Same normalized query carrying an optimizer hint matches (Go emits Warning 1105),
        // including when qualified with the current default database (`FROM <db>.t`).
        assert_eq!(
            hinted_session_binding_key(
                "select /*+ use_index(t, idx_b) */ * from t where a > 5 and a < 20 order by b",
                db
            ),
            Some(key.clone())
        );
        assert_eq!(
            hinted_session_binding_key(
                "select /*+ use_index(t, idx_b) */ * from planner__core__integration.t where a > 5 and a < 20 order by b",
                db
            ),
            Some(key.clone())
        );
        // Unrelated hinted query on the same connection does NOT match.
        let other_hinted = hinted_session_binding_key(
            "select /*+ hash_join(t1) merge_join(t2) */ * from t t1 join t t2 join t t3 where t1.a = t2.a and t2.a=t3.a",
            db,
        )
        .unwrap();
        assert_ne!(other_hinted, key);
        // DROP SESSION BINDING produces the matching Drop key; GLOBAL bindings are ignored.
        assert_eq!(
            session_binding_effect(
                "drop session binding for select * from t where a > 0 and a < 99 order by b",
                db
            ),
            Some(SessionBindingEffect::Drop(key))
        );
        assert_eq!(
            session_binding_effect(
                "create global binding for select * from t using select /*+ use_index(t, idx_a) */ * from t",
                db
            ),
            None
        );
        // IN-list normalization and JOIN ... USING (col) before binding USING clause.
        let Some(SessionBindingEffect::Create(in_key)) = session_binding_effect(
            "create binding for select * from t1 join t2 using (id) where t1.a in (1) \
             using select /*+ hash_join(t1) */ * from t1 join t2 using (id) where t1.a in (1)",
            db,
        ) else {
            panic!("expected Create for JOIN USING + IN-list");
        };
        assert_eq!(
            session_binding_effect(
                "drop binding for select * from t1 use index (idx_a) join t2 using (id) where t1.a in (1, 2, 3)",
                db
            ),
            Some(SessionBindingEffect::Drop(in_key.clone()))
        );
        assert_eq!(
            hinted_session_binding_key(
                "select /*+ merge_join(t1) */ * from `t1` join `t2` using (`id`) where `t1`.`a` in (4, 5)",
                db
            ),
            Some(in_key)
        );
        // Quoted `/*+ ... */` inside a string literal is not an optimizer hint.
        assert!(!has_optimizer_hint(
            "select '/*+ use_index(t, idx_b) */' from t"
        ));
    }

    #[test]
    fn user_vars_and_skew_distinct_agg() {
        assert!(affects_results("tidb_opt_skew_distinct_agg"));

        assert_eq!(assigned_user_vars("SET @x := NOW()"), vec!["x"]);
        assert_eq!(
            assigned_user_vars("set @A = 1, @@tidb_x = 2, @`my_var` := 'hi'"),
            vec!["a", "my_var"]
        );
        assert_eq!(
            assigned_user_vars("SELECT a, b INTO @u1, @`U2` FROM t"),
            vec!["u1", "u2"]
        );
        assert!(assigned_user_vars("SET @@session.time_zone = '+00:00'").is_empty());

        assert_eq!(
            referenced_user_vars("SELECT DATE_FORMAT(@X, '%Y-%m-%d'), @@time_zone, 'a@b.c'"),
            vec!["x"]
        );
        assert_eq!(
            referenced_user_vars("SELECT @`MyVar` + @'other'"),
            vec!["myvar", "other"]
        );
        assert!(referenced_user_vars("SHOW GRANTS FOR 'u'@'localhost'").is_empty());
        assert!(referenced_user_vars("SHOW GRANTS FOR 'u'@localhost").is_empty());

        // Inline `:=` assignments in A-only statements (`DO`, DML, `SELECT`) and chained `SET`.
        assert_eq!(assigned_user_vars("do 1, @a:=1"), vec!["a"]);
        assert_eq!(
            assigned_user_vars("do @a := (select * from t where i = 1)"),
            vec!["a"]
        );
        assert_eq!(
            assigned_user_vars("INSERT INTO t VALUES (@x := 1, @`Y` := @x + 1)"),
            vec!["x", "y"]
        );
        assert_eq!(
            user_var_assignments("SET @a = 1, @b = @a + @c"),
            vec![
                ("a".to_string(), Vec::new()),
                ("b".to_string(), vec!["a".to_string(), "c".to_string()]),
            ]
        );
        assert_eq!(
            user_var_assignments("SET @@session.sql_mode = (@z := '')"),
            vec![("z".to_string(), Vec::new())]
        );

        // Global binding mutations (trigger immediate B reload via `SHOW GLOBAL BINDINGS`).
        assert!(mutates_global_binding(
            "create global binding for select * from t using select /*+ use_index(t) */ * from t"
        ));
        assert!(mutates_global_binding(
            "drop global binding for select * from t"
        ));
        assert!(mutates_global_binding(
            "set binding disabled for sql digest 'abc'"
        ));
        assert!(mutates_global_binding("admin reload bindings"));
        assert!(!mutates_global_binding(
            "create binding for select * from t using select * from t"
        ));
        assert!(!mutates_global_binding(
            "drop session binding for select * from t"
        ));
        assert!(!mutates_global_binding("show global bindings"));
    }

    #[test]
    fn replica_read_isolation_default_role_and_ignore_plan_cache_binding() {
        assert!(affects_results("tidb_replica_read"));
        assert!(affects_results("tidb_isolation_read_engines"));

        assert!(reloads_privileges(
            "SET DEFAULT ROLE tsg_r1 TO tsg_u1@localhost"
        ));
        assert!(is_set_default_role(
            "SET DEFAULT ROLE tsg_r1 TO tsg_u1@localhost"
        ));
        assert!(reloads_privileges("set default role all to u1"));
        assert!(reloads_privileges("set default role none to u1"));
        assert!(!is_set_default_role("set role tsg_r1"));

        let db = "executor__explainfor";
        let create_ignore =
            "create binding for select * from t using select /*+ ignore_plan_cache() */ * from t";
        let Some(SessionBindingEffect::Create(key)) = session_binding_effect(create_ignore, db)
        else {
            panic!("expected SessionBindingEffect::Create");
        };
        assert!(binding_ignores_plan_cache(create_ignore));
        assert!(!binding_ignores_plan_cache(
            "create binding for select * from t using select /*+ use_index(t, idx_a) */ * from t"
        ));
        assert!(!binding_ignores_plan_cache(
            "create binding for select * from t using select '/*+ ignore_plan_cache() */' from t"
        ));
        // Prepared statement text with trailing semicolon matches the binding key.
        assert_eq!(session_binding_key("select * from t;", db), Some(key));

        let create_lt = "create binding for select * from t where a<1 using select /*+ ignore_plan_cache() */ * from t where a<1";
        let Some(SessionBindingEffect::Create(lt_key)) = session_binding_effect(create_lt, db)
        else {
            panic!("expected Create for a<1");
        };
        assert_eq!(
            session_binding_key("select * from t where a<?", db),
            Some(lt_key)
        );
    }
}
