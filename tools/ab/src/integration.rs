//! `ab integrationtest`: TiDB's integration tests (mysql-tester `.test` files) in hybrid mode.
//!
//! Every statement of a file runs on Go TiDB (A) in that file's sessions, as mysql-tester would
//! run it. Read statements also run on tidb-rs (B), in B sessions that follow A's current
//! database and session statements, and B's answer is compared with A's (same cluster, same
//! data, same moment). See tools/ab/README.md, "Integration tests".

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use regex::Regex;
use serde_json::json;

use crate::census::{self, Census, CensusPath, Control, Record, RouteProbe};
use crate::compare::{
    ER_NOT_SUPPORTED_YET, Observed, StmtClass, Verdict, b_not_implemented, classify, compare,
    compare_status_only, is_show_variables_value_len_only_diff, mismatch_kind, needs_warnings,
    strip_limit, verify_show_variables_value_lengths,
};
use crate::exec::{Outcome, Side, TlsMode};
use crate::mysqltest::{self, Class, Item, TxnEffect};
use crate::outcome_json;
use crate::rulings::Ledger;

/// Connection settings shared by all sessions.
pub struct Endpoints {
    pub a: String,
    pub b: String,
    pub user: String,
    pub password: String,
    pub tls: TlsMode,
    pub timeout: Duration,
}

pub struct Options {
    /// `tests/integrationtest/t` of a TiDB checkout.
    pub dir: PathBuf,
    /// Test names (`executor/aggregate`) or prefixes (`executor/`); empty = all.
    pub only: Vec<String>,
    pub out_dir: PathBuf,
    pub report_rows: usize,
    pub verbose: bool,
    /// Wait after an ANALYZE that succeeded on A, for B's stats lease (zero: no wait).
    pub analyze_wait: Duration,
}

/// Outcome of one statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum StmtOutcome {
    Match,
    Mismatch,
    /// A mismatch (or `b_error`) an approved ruling covers: `ruled:<id>` (not equal, counted).
    Ruled,
    Unsupported,
    BError,
    AError,
    Write,
    Skipped,
}

impl StmtOutcome {
    fn name(self) -> &'static str {
        match self {
            StmtOutcome::Match => "match",
            StmtOutcome::Mismatch => "mismatch",
            StmtOutcome::Ruled => "ruled",
            StmtOutcome::Unsupported => "unsupported",
            StmtOutcome::BError => "b_error",
            StmtOutcome::AError => "a_error",
            StmtOutcome::Write => "write",
            StmtOutcome::Skipped => "skipped",
        }
    }
}

/// Per-file counts (one row of files.tsv).
#[derive(Debug, Default, Clone)]
struct FileCounts {
    statements: u64,
    reads: u64,
    by: BTreeMap<&'static str, u64>,
    b_set_rejected: u64,
    retried: u64,
    /// Reads that differed right after a write on A and agreed when repeated (`repeat_read`).
    repeated: u64,
}

impl FileCounts {
    fn get(&self, k: &str) -> u64 {
        self.by.get(k).copied().unwrap_or(0)
    }
}

/// One session pair: A and B connected as the same user to the same database.
struct Conn {
    /// The account both sides logged in as (lower case).
    user: String,
    /// The current database on A (lower case; `USE` changes it): a bare table name in a write
    /// resolves against it (`mysqltest::privilege_dml_names`).
    db: String,
    a: Side,
    b: Side,
    /// Why B could not log in, if it could not.
    b_login: Option<String>,
    in_txn: bool,
    autocommit_off: bool,
    /// Prepared statement name -> whether it is a read.
    prepared: BTreeMap<String, bool>,
    /// Prepared statement name -> its text, when literal (an EXECUTE is classified by it).
    prepared_text: BTreeMap<String, String>,
    /// Prepared statement names whose latest `PREPARE` succeeded on A but was rejected by B:
    /// `name -> (line, sql)`. While present, `EXECUTE <name>` is skipped (`REJECTED_PREPARE`)
    /// so B does not run against a missing (`8111`) or stale prior (`8112` / wrong-query)
    /// prepared statement. Cleared when a subsequent `PREPARE <name>` succeeds on both sides
    /// or `DEALLOCATE PREPARE` / `DROP PREPARE <name>` succeeds on A.
    prepared_diverged: BTreeMap<String, (usize, String)>,
    /// User-defined variable names (`@x`, lower-cased without `@`) whose value on A may differ
    /// from B: either B rejected a session assignment (`SET @x =/ := ...` / `SELECT ... INTO @x`,
    /// `a_only = false`, skipped as `REJECTED_USER_VAR`), or an A-only statement assigned `@x`
    /// (`DO @x:=1`, DML, or a skipped/rejected read, `a_only = true`, skipped as
    /// `A_ONLY_USER_VAR`). Cleared when a later session assignment to `@x` succeeds on both sides
    /// without reading any diverged user variable.
    user_vars_diverged: BTreeMap<String, UserVarDivergence>,
    /// Local temporary tables created in this session.
    temp_tables: BTreeSet<String>,
    /// Roles of the last `SET ROLE ...` that ran on both sides (`"*"` for `ALL` / `NONE`).
    mirrored_roles: Vec<String>,
    /// Active roles that differ on B (`role -> (line, sql)`): of a `SET ROLE ...` that B
    /// rejected, or dropped by this session's `DROP ROLE ...`, which runs on A only (Go takes
    /// the role out of that session's active roles).
    set_roles: BTreeMap<String, (usize, String)>,
    /// Active A-only session SQL bindings (`(default_db, normalized_sql) -> (line, sql)`).
    session_bindings: BTreeMap<(String, String), (usize, String)>,
    /// Session statements B rejected (still possibly in effect on A).
    rejected: Vec<String>,
    /// Result-affecting session variables (`mysqltest::affects_results`) that A has set and B
    /// rejected, with the statement: while any is in effect, B's session does not answer like
    /// A's, so reads are not sent to B (skipped, "session diverged"). Value: the statement's
    /// line and text.
    diverged: BTreeMap<String, (usize, String)>,
    /// The same for the session state that only steers plans: plan-only variables B rejected
    /// (`tidb_opt_fix_control`, cost model, concurrency, ...) and session
    /// bindings A created (B never runs them). Reads of where the last plan came from
    /// (`@@last_plan_from_cache`, `@@last_plan_from_binding`) are skipped as "session
    /// diverged" while any is in effect (#510); EXPLAIN reads and reads of such a variable's
    /// value as "rejected setting in effect" (#749); other reads are still compared.
    plan_diverged: BTreeMap<String, (usize, String)>,
    /// The previous statement ran on B too (so SHOW WARNINGS etc. are comparable).
    last_on_both: bool,
}

/// Directives that apply to the next statement only.
#[derive(Default)]
struct Pending {
    error: Option<String>,
    sorted: bool,
    replace_regex: Vec<(Regex, String)>,
    replace_column: Vec<(usize, String)>,
    bad_directive: Option<String>,
}

struct Writers {
    statements: BufWriter<File>,
    mismatches: BufWriter<File>,
    files: BufWriter<File>,
    /// Every read compared on B, in the format of the other workloads' results.jsonl (one
    /// line per statement: template = test file, protocol, verdict, query), plus the line and
    /// B's error for `unsupported` / `b_error` (for the weekly report, `tools/weekly`).
    results: BufWriter<File>,
}

/// Escapes a TSV field (backslash, tab, newline, carriage return).
fn tsv(s: &str) -> String {
    let mut o = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\\' => o.push_str("\\\\"),
            '\t' => o.push_str("\\t"),
            '\n' => o.push_str("\\n"),
            '\r' => o.push_str("\\r"),
            c => o.push(c),
        }
    }
    o
}

fn truncate(s: &str, n: usize) -> String {
    if s.chars().count() <= n {
        return s.to_string();
    }
    let mut t: String = s.chars().take(n).collect();
    t.push('…');
    t
}

/// mysql-tester's database for a test: the name with `/` replaced by `__`.
pub fn db_name(test: &str) -> String {
    test.replace('/', "__")
}

/// Test names (relative path without `.test`) under `dir`, sorted.
pub fn list_tests(dir: &Path) -> Result<Vec<String>, String> {
    fn walk(base: &Path, d: &Path, out: &mut Vec<String>) -> std::io::Result<()> {
        for e in std::fs::read_dir(d)? {
            let p = e?.path();
            if p.is_dir() {
                walk(base, &p, out)?;
            } else if p.extension().is_some_and(|x| x == "test")
                && let Ok(rel) = p.strip_prefix(base)
            {
                let s = rel.with_extension("").to_string_lossy().replace('\\', "/");
                out.push(s);
            }
        }
        Ok(())
    }
    let mut v = Vec::new();
    walk(dir, dir, &mut v).map_err(|e| format!("{}: {e}", dir.display()))?;
    v.sort();
    Ok(v)
}

/// Parses `--replace_regex /a/b/ /c/d/`.
fn parse_replace_regex(arg: &str) -> Result<Vec<(Regex, String)>, String> {
    let mut out = Vec::new();
    let mut rest = arg.trim();
    while !rest.is_empty() {
        let mut chars = rest.char_indices();
        let Some((_, delim)) = chars.next() else {
            break;
        };
        let mut parts = Vec::new();
        let mut cur = String::new();
        let mut end = rest.len();
        let mut escaped = false;
        for (i, c) in chars {
            if escaped {
                if c != delim {
                    cur.push('\\');
                }
                cur.push(c);
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == delim {
                parts.push(std::mem::take(&mut cur));
                if parts.len() == 2 {
                    end = i + c.len_utf8();
                    break;
                }
            } else {
                cur.push(c);
            }
        }
        if parts.len() != 2 {
            return Err(format!("bad replace_regex {arg:?}"));
        }
        let re = Regex::new(&parts[0]).map_err(|e| format!("replace_regex {:?}: {e}", parts[0]))?;
        out.push((re, parts[1].clone()));
        rest = rest[end..].trim_start();
    }
    Ok(out)
}

/// Parses `--replace_column 1 <x> 3 <y>`.
fn parse_replace_column(arg: &str) -> Result<Vec<(usize, String)>, String> {
    let f: Vec<&str> = arg.split_whitespace().collect();
    if !f.len().is_multiple_of(2) {
        return Err(format!("bad replace_column {arg:?}"));
    }
    f.chunks(2)
        .map(|c| {
            let n: usize = c[0]
                .parse()
                .map_err(|_| format!("bad replace_column {arg:?}"))?;
            Ok((n, c[1].to_string()))
        })
        .collect()
}

/// Applies the result rewrites to rendered values (in place).
fn rewrite(o: &mut Outcome, p: &Pending) {
    let Outcome::Rows { rows, .. } = o else {
        return;
    };
    for row in rows {
        for (re, to) in &p.replace_regex {
            for v in row.iter_mut() {
                *v = re.replace_all(v, to.as_str()).into_owned();
            }
        }
        for (n, to) in &p.replace_column {
            if let Some(v) = n.checked_sub(1).and_then(|i| row.get_mut(i)) {
                *v = to.clone();
            }
        }
    }
}

fn error_code(o: &Outcome) -> Option<u16> {
    match o {
        Outcome::Error { code, .. } => Some(*code),
        _ => None,
    }
}

/// Whether an error names something tidb-rs does not have at all (system schemas,
/// `_tidb_rowid` of a table with an integer handle), so retrying for schema lag is pointless.
fn names_system_object(o: &Outcome) -> bool {
    let Outcome::Error { message, .. } = o else {
        return false;
    };
    let m = message.to_ascii_lowercase();
    [
        "'information_schema.",
        "'mysql.",
        "'performance_schema.",
        "'metrics_schema.",
        "'sys.",
        "_tidb_rowid",
    ]
    .iter()
    .any(|x| m.contains(x))
}

fn brief(o: &Outcome) -> String {
    match o {
        Outcome::Rows { columns, rows, .. } => {
            format!("{} cols, {} rows", columns.len(), rows.len())
        }
        Outcome::Ok { affected_rows, .. } => format!("OK ({affected_rows})"),
        Outcome::Error { code, message, .. } => format!("{code}: {message}"),
        Outcome::Client(m) => format!("client: {m}"),
    }
}

/// Judges a read through the comparator: (verdict, kind, detail, diff_lines). `status_only`:
/// tolerance T4 (`--disable_result_log`).
fn judge_with_diffs(
    class: &StmtClass,
    a: Observed<'_>,
    b: Observed<'_>,
    a_full: Option<&[Vec<String>]>,
    status_only: bool,
) -> (StmtOutcome, String, String, Vec<String>) {
    let (oa, ob) = (a.outcome, b.outcome);
    if let Outcome::Error { message, .. } = ob
        && b_not_implemented(oa, ob)
    {
        return (
            StmtOutcome::Unsupported,
            String::new(),
            message.clone(),
            Vec::new(),
        );
    }
    match (oa, ob) {
        (_, Outcome::Client(m)) => {
            return (StmtOutcome::BError, "client".into(), m.clone(), Vec::new());
        }
        (Outcome::Error { .. }, Outcome::Error { .. }) => {}
        (Outcome::Error { .. }, _) => {
            return (
                StmtOutcome::Mismatch,
                "error".into(),
                format!("A {} vs B {}", brief(oa), brief(ob)),
                Vec::new(),
            );
        }
        // T1 does not cover it: a 1235 where A answered is a wrong answer, not "not yet".
        (_, Outcome::Error { code, .. }) if *code == ER_NOT_SUPPORTED_YET => {
            return (
                StmtOutcome::Mismatch,
                "error".into(),
                format!("A {} vs B {}", brief(oa), brief(ob)),
                Vec::new(),
            );
        }
        (_, Outcome::Error { code, message, .. }) => {
            return (
                StmtOutcome::BError,
                code.to_string(),
                message.clone(),
                Vec::new(),
            );
        }
        _ => {}
    }
    let v = if status_only {
        compare_status_only(oa, ob)
    } else {
        compare(class, a, b, a_full)
    };
    match v {
        Verdict::Match | Verdict::BothError => {
            (StmtOutcome::Match, String::new(), String::new(), Vec::new())
        }
        Verdict::Unsupported => (
            StmtOutcome::Unsupported,
            String::new(),
            String::new(),
            Vec::new(),
        ),
        // `compare` never rules; the runner applies the ledger afterwards.
        Verdict::Mismatch(d) | Verdict::Ruled { diff: d, .. } => (
            StmtOutcome::Mismatch,
            mismatch_kind(oa, ob, &d).into(),
            d.join("; "),
            d,
        ),
    }
}

#[cfg(test)]
fn judge(
    class: &StmtClass,
    a: Observed<'_>,
    b: Observed<'_>,
    a_full: Option<&[Vec<String>]>,
    status_only: bool,
) -> (StmtOutcome, String, String) {
    let (v, kind, detail, _) = judge_with_diffs(class, a, b, a_full, status_only);
    (v, kind, detail)
}

/// The divergence ledger on a judged read (docs/testing/rulings.md): a mismatch or `b_error`
/// an approved ruling covers becomes `ruled:<id>`; a pending ruling only names itself in the
/// kind (the read stays a mismatch).
fn apply_ledger(
    ledger: &mut Ledger,
    test: &str,
    line: usize,
    sql: &str,
    v: StmtOutcome,
    kind: String,
    detail: &str,
) -> (StmtOutcome, String) {
    if !matches!(v, StmtOutcome::Mismatch | StmtOutcome::BError) {
        return (v, kind);
    }
    let plane = if v == StmtOutcome::BError {
        "b_error"
    } else {
        kind.as_str()
    };
    match ledger.rule_at("integrationtest", test, Some(line), sql, plane, detail) {
        Some(hit) if hit.approved => (StmtOutcome::Ruled, hit.kind(&kind)),
        Some(hit) => (v, hit.kind(&kind)),
        None => (v, kind),
    }
}

const GLOBAL_SYNC_TIMEOUT: Duration = Duration::from_secs(3);
const GLOBAL_SYNC_POLL_INTERVAL: Duration = Duration::from_millis(20);

/// B reloads `mysql.bind_info` once per bind-info lease (3 s by default).
const BINDING_SYNC_TIMEOUT: Duration = Duration::from_secs(4);
const BINDING_SYNC_POLL_INTERVAL: Duration = Duration::from_millis(100);

/// How long after a write on A that B sees with a delay (`mysqltest::lagging_write`) a differing
/// read is repeated on both servers, and how often.
const REPEAT_WINDOW: Duration = Duration::from_secs(5);
const REPEAT_INTERVAL: Duration = Duration::from_millis(250);

/// Settle window and bounded retry budget after an A-only privilege reload statement (`GRANT`,
/// `REVOKE`, `FLUSH PRIVILEGES`, `CREATE`/`DROP`/`ALTER`/`RENAME` `USER`/`ROLE`, `SET PASSWORD`):
/// B's `PrivilegeSync` coalesces `/tidb/privilege` etcd watch bursts for 5 ms (`domain.go:1928`)
/// before scanning `mysql.*` from TiKV.
const PRIVILEGE_SYNC_SETTLE: Duration = Duration::from_millis(30);
const PRIVILEGE_SYNC_TIMEOUT: Duration = Duration::from_millis(500);
const PRIVILEGE_SYNC_RETRY_STEP: Duration = Duration::from_millis(40);

fn is_privilege_denied_error(code: Option<u16>) -> bool {
    matches!(
        code,
        Some(1044 | 1045 | 1141 | 1142 | 1143 | 1227 | 1370 | 3530)
    )
}

/// Whether `oa` and `ob` disagree in a way caused by `B`'s background privilege reload not having
/// swapped in `A`'s latest `GRANT` (`A` succeeded, `B` denied) or `REVOKE` (`A` denied, `B`
/// still allowed). Does not match `1235` (`ER_NOT_SUPPORTED_YET`) or `1146` missing tables.
fn privilege_outcome_lagged(oa: &Outcome, ob: &Outcome) -> bool {
    let a_err = error_code(oa);
    let b_err = error_code(ob);
    (a_err.is_none() && is_privilege_denied_error(b_err))
        || (is_privilege_denied_error(a_err) && b_err.is_none())
}

fn show_grants_outcome_lagged(is_show_grants: bool, oa: &Outcome, ob: &Outcome) -> bool {
    is_show_grants && oa != ob && error_code(ob) != Some(1235)
}

/// Whether a judged read under an active A-only session binding should be downgraded from
/// `Mismatch` to `Skipped` (`REJECTED_SETTING`): rows, columns, order, and errors must have
/// already agreed (`kind == "warnings"`), and the sole warning difference between `wa` and `wb`
/// must be Go's `Warning 1105: The system ignores the hints in the current query and uses the
/// hints specified in the bindSQL: ...`.
fn should_downgrade_hinted_session_binding_warning(
    verdict: StmtOutcome,
    kind: &str,
    has_hinted_binding: bool,
    wa: Option<&[Vec<String>]>,
    wb: Option<&[Vec<String>]>,
) -> bool {
    if verdict != StmtOutcome::Mismatch || kind != "warnings" || !has_hinted_binding {
        return false;
    }
    let (Some(wa), Some(wb)) = (wa, wb) else {
        return false;
    };
    let is_bind_hint_warn = |row: &Vec<String>| {
        row.get(1).is_some_and(|c| c.trim_matches('"') == "1105")
            && row.get(2).is_some_and(|m| {
                m.trim_matches('"')
                    .starts_with("The system ignores the hints in the current query")
            })
    };
    let mut stripped_any = false;
    let wa_rest: Vec<&Vec<String>> = wa
        .iter()
        .filter(|r| {
            if is_bind_hint_warn(r) {
                stripped_any = true;
                false
            } else {
                true
            }
        })
        .collect();
    stripped_any
        && wa_rest.len() == wb.len()
        && wa_rest.into_iter().zip(wb.iter()).all(|(a, b)| a == b)
}

/// Returns `true` when an `EXECUTE` mismatch is solely caused by Go honouring an A-only
/// `CREATE [SESSION] BINDING ... USING ... /*+ ignore_plan_cache() */ ...` session binding
/// (one that `tidb-rs` refused).
///
/// Go exits the prepared plan cache early with `Warning 1105: skip prepared plan-cache: ignore
/// plan cache by binding`, whereas B still enters the prepared plan cache path and therefore
/// either emits no warning (cache hit/fill) or emits a downstream `skip prepared plan-cache: ...`
/// warning (e.g. `'1' may be converted to INT`) that Go never reached. Any row/shape/error diff
/// or any non-plan-cache warning diff remains a `Mismatch`.
fn should_downgrade_ignore_plan_cache_session_binding_warning(
    verdict: StmtOutcome,
    kind: &str,
    has_ignore_plan_cache_binding: bool,
    wa: Option<&[Vec<String>]>,
    wb: Option<&[Vec<String>]>,
) -> bool {
    if verdict != StmtOutcome::Mismatch || kind != "warnings" || !has_ignore_plan_cache_binding {
        return false;
    }
    let (Some(wa), Some(wb)) = (wa, wb) else {
        return false;
    };
    let is_ignore_pc_bind_warn = |row: &Vec<String>| {
        row.get(1).is_some_and(|c| c.trim_matches('"') == "1105")
            && row.get(2).is_some_and(|m| {
                m.trim_matches('"') == "skip prepared plan-cache: ignore plan cache by binding"
            })
    };
    let is_skip_pc_warn = |row: &Vec<String>| {
        row.get(1).is_some_and(|c| c.trim_matches('"') == "1105")
            && row.get(2).is_some_and(|m| {
                let msg = m.trim_matches('"');
                msg.starts_with("skip prepared plan-cache: ")
                    || msg.starts_with("skip plan-cache: ")
            })
    };
    let mut stripped_a = false;
    let wa_rest: Vec<&Vec<String>> = wa
        .iter()
        .filter(|r| {
            if is_ignore_pc_bind_warn(r) {
                stripped_a = true;
                false
            } else {
                true
            }
        })
        .collect();
    if !stripped_a {
        return false;
    }
    let wb_rest: Vec<&Vec<String>> = wb.iter().filter(|r| !is_skip_pc_warn(r)).collect();
    wa_rest.len() == wb_rest.len() && wa_rest.into_iter().zip(wb_rest).all(|(a, b)| a == b)
}

fn single_cell_result(o: &Outcome) -> Result<String, ()> {
    match o {
        Outcome::Rows { rows, .. } if rows.len() == 1 && rows[0].len() == 1 => {
            Ok(rows[0][0].clone())
        }
        _ => Err(()),
    }
}

/// What identifies the global bindings of a `SHOW GLOBAL BINDINGS` answer: original and bind SQL,
/// status and update time, sorted. `None`: not rows.
fn binding_set(o: &Outcome) -> Option<Vec<Vec<String>>> {
    let Outcome::Rows { rows, .. } = o else {
        return None;
    };
    let mut v: Vec<Vec<String>> = rows
        .iter()
        .map(|r| {
            [0, 1, 3, 5]
                .iter()
                .filter_map(|&i| r.get(i).cloned())
                .collect()
        })
        .collect();
    v.sort();
    Some(v)
}

/// Polls `probe(state)` at `interval` until it returns `Some(true)` (synced), `None`
/// (unreadable/unsupported — returns `false` immediately without sleeping), or `timeout` elapses.
async fn wait_until_global_synced<S, F>(
    state: &mut S,
    timeout: Duration,
    interval: Duration,
    mut probe: F,
) -> bool
where
    F: AsyncFnMut(&mut S) -> Option<bool>,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        match probe(state).await {
            Some(true) => return true,
            None => return false,
            Some(false) => {}
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return false;
        }
        tokio::time::sleep(interval.min(deadline - now)).await;
    }
}

struct Runner<'a> {
    ep: &'a Endpoints,
    opts: &'a Options,
    w: Writers,
    /// A session for creating/dropping the per-file databases and reading global state.
    admin: Side,
    /// B session for polling propagated globals and measuring `SHOW VARIABLES` raw lengths
    /// without mutating test connection session state.
    b_admin: Side,
    /// Cached `(a_max_value_bytes, b_max_value_bytes)` for `SHOW [GLOBAL|SESSION] VARIABLES [LIKE ...]`.
    show_vars_cache: BTreeMap<String, Option<(usize, usize)>>,
    totals: FileCounts,
    /// B's route trace and the census records so far.
    probe: &'a RouteProbe,
    census: Vec<Record>,
    /// The divergence ledger: mismatches it covers become `ruled:<id>`.
    ledger: &'a mut Ledger,
    /// String literals of direct writes to privilege tables since Go last reloaded its
    /// privilege cache (`mysqltest::privilege_dml_names`): a connection whose user is one of
    /// them may see different privileges on B, which reloads in the background (#749).
    privilege_dml: BTreeSet<String>,
    /// INSTANCE-scope variables a `SET GLOBAL` changed on A only (`max_connections`): B's
    /// instance keeps its own value, so reads of them are skipped until A's matches B's again.
    instance_set: BTreeSet<String>,
    /// Timestamp of the last A-only statement that triggered an etcd `/tidb/privilege` reload
    /// (`mysqltest::reloads_privileges`).
    last_privilege_reload: Option<tokio::time::Instant>,
    /// Timestamp of the last A-only `SET DEFAULT ROLE` statement. Because `tidb-rs` snapshots
    /// `default_roles` into a connection's `active_roles` once at handshake time, a subsequent
    /// `connect` must wait until B's privilege cache has finished reloading `mysql.default_roles`
    /// before opening the test connection (retrying `SHOW GRANTS` on an already-open connection
    /// cannot observe newly reloaded default roles).
    last_default_role_reload: Option<tokio::time::Instant>,
    /// Tables `(db, table)` whose optimizer `SyncLoad` ran on A only (either via an A-only query
    /// write or a read that B skipped / rejected): `SHOW STATS_TOPN` and `SHOW STATS_BUCKETS`
    /// inspect `StatsCache` items populated by `SyncLoad`, so reads covering such a table cannot
    /// agree until the table is re-analyzed, truncated, or dropped.
    stats_syncload_diverged: BTreeMap<(String, String), (usize, String)>,
    /// The last write on A that B sees with a delay, and what it was
    /// (`mysqltest::lagging_write`).
    last_lagging_write: Option<(tokio::time::Instant, &'static str)>,
}

impl Runner<'_> {
    /// Ensures at least [`PRIVILEGE_SYNC_SETTLE`] has elapsed since A's last privilege reload
    /// before B opens a connection or executes a session/read statement.
    async fn await_privilege_settle(&self) {
        if let Some(t) = self.last_privilege_reload {
            let elapsed = t.elapsed();
            if elapsed < PRIVILEGE_SYNC_SETTLE {
                tokio::time::sleep(PRIVILEGE_SYNC_SETTLE - elapsed).await;
            }
        }
    }

    fn privilege_reload_recent(&self) -> bool {
        self.last_privilege_reload
            .is_some_and(|t| t.elapsed() < PRIVILEGE_SYNC_TIMEOUT)
    }

    /// After an A-only `SET DEFAULT ROLE` succeeds on Go, waits (bounded by
    /// `GLOBAL_SYNC_TIMEOUT`) until a fresh login as `(user, password, db)` on B observes the
    /// same `SHOW GRANTS` set as A, using throwaway probe connections so the real test
    /// connections start with untouched session state (`FOUND_ROWS()`, warnings).
    async fn await_default_role_sync(&self, user: &str, password: &str, db: Option<&str>) {
        if !self
            .last_default_role_reload
            .is_some_and(|t| t.elapsed() < GLOBAL_SYNC_TIMEOUT)
        {
            return;
        }
        let mut probe_a = match Side::new(
            "A",
            &self.ep.a,
            user,
            password,
            db,
            self.ep.tls,
            self.ep.timeout,
        ) {
            Ok(s) => s,
            Err(e) => {
                eprintln!(
                    "ab: default-role sync probe skipped for {user}: probe A setup failed: {e}"
                );
                return;
            }
        };
        if let Err(e) = probe_a.ensure_connected().await {
            eprintln!(
                "ab: default-role sync probe skipped for {user}: probe A connect failed: {e}"
            );
            return;
        }
        let oa = probe_a.query("SHOW GRANTS").await;
        probe_a.disconnect().await;
        let Outcome::Rows {
            rows: mut a_rows, ..
        } = oa
        else {
            eprintln!(
                "ab: default-role sync probe skipped for {user}: probe A SHOW GRANTS did not return rows"
            );
            return;
        };
        a_rows.sort();

        let mut last_reason: Option<String> = None;
        let synced = wait_until_global_synced(
            &mut last_reason,
            GLOBAL_SYNC_TIMEOUT,
            GLOBAL_SYNC_POLL_INTERVAL,
            async |reason| {
                let mut probe_b = match Side::new(
                    "B",
                    &self.ep.b,
                    user,
                    password,
                    db,
                    self.ep.tls,
                    self.ep.timeout,
                ) {
                    Ok(s) => s,
                    Err(e) => {
                        *reason = Some(format!("probe B setup failed: {e}"));
                        return None;
                    }
                };
                if let Err(e) = probe_b.ensure_connected().await {
                    *reason = Some(format!("probe B connect failed: {e}"));
                    return Some(false);
                }
                let ob = probe_b.query("SHOW GRANTS").await;
                probe_b.disconnect().await;
                match ob {
                    Outcome::Rows {
                        rows: mut b_rows, ..
                    } => {
                        b_rows.sort();
                        if b_rows == a_rows {
                            Some(true)
                        } else {
                            *reason = Some("probe B SHOW GRANTS still differs from A".into());
                            Some(false)
                        }
                    }
                    Outcome::Error { code: 1235, .. } => {
                        *reason = Some("probe B SHOW GRANTS unsupported (1235)".into());
                        None
                    }
                    other => {
                        *reason = Some(format!("probe B SHOW GRANTS returned {other:?}"));
                        Some(false)
                    }
                }
            },
        )
        .await;
        if !synced {
            eprintln!(
                "ab: default-role sync probe did not converge for {user} within {:?} ({}); continuing",
                GLOBAL_SYNC_TIMEOUT,
                last_reason.as_deref().unwrap_or("unknown reason")
            );
        }
    }

    /// After an A-only `SET GLOBAL` succeeds on A, waits until B observes A's new global value
    /// (polling briefly up to `GLOBAL_SYNC_TIMEOUT`), skipping instance-only or unsupported vars.
    async fn sync_global_vars(&mut self, sql: &str) {
        let vars = mysqltest::global_set_vars(sql);
        if vars.is_empty() {
            return;
        }
        self.show_vars_cache.clear();
        for var in vars {
            let q = format!("SELECT @@global.{var}");
            let Ok(a_val) = single_cell_result(&self.admin.query(&q).await) else {
                continue;
            };
            match single_cell_result(&self.b_admin.query(&q).await) {
                Ok(b_val) if b_val == a_val => {
                    self.instance_set.remove(&var);
                    continue;
                }
                Err(()) => continue,
                Ok(_) => {}
            }
            let scope_q = format!(
                "SELECT VARIABLE_SCOPE FROM INFORMATION_SCHEMA.VARIABLES_INFO \
                 WHERE VARIABLE_NAME = '{var}'"
            );
            if let Ok(scope) = single_cell_result(&self.admin.query(&scope_q).await)
                && scope.trim_matches('"').eq_ignore_ascii_case("INSTANCE")
            {
                // Only A's instance changed (`max_connections`): B keeps its own value.
                self.instance_set.insert(var);
                continue;
            }
            let _ = wait_until_global_synced(
                &mut self.b_admin,
                GLOBAL_SYNC_TIMEOUT,
                GLOBAL_SYNC_POLL_INTERVAL,
                async |b| match single_cell_result(&b.query(&q).await) {
                    Ok(v) => Some(v == a_val),
                    Err(()) => None,
                },
            )
            .await;
        }
    }

    /// After an A-only `CREATE/DROP GLOBAL BINDING`, `SET BINDING`, or `ADMIN RELOAD BINDINGS`
    /// succeeds on Go, waits until B's background loader has read `mysql.bind_info`: until both
    /// list the same bindings, at most [`BINDING_SYNC_TIMEOUT`] (reached while a binding is there
    /// that B refuses to list: one for DML). A read after the next statement
    /// (`@@last_plan_from_binding`) could not be repeated, so waiting here is the only way.
    async fn sync_global_bindings(&mut self) {
        const Q: &str = "SHOW GLOBAL BINDINGS";
        let Some(want) = binding_set(&self.admin.query(Q).await) else {
            return;
        };
        let synced = wait_until_global_synced(
            &mut self.b_admin,
            BINDING_SYNC_TIMEOUT,
            BINDING_SYNC_POLL_INTERVAL,
            async |b| Some(binding_set(&b.query(Q).await).as_ref() == Some(&want)),
        )
        .await;
        if !synced {
            eprintln!("ab: B does not list A's global bindings within {BINDING_SYNC_TIMEOUT:?}");
        }
    }

    /// Repeats a read that differed on both servers until the answers agree, for the rest of
    /// [`REPEAT_WINDOW`] after the last write on A that B sees with a delay. Returns that write
    /// when they agreed; the first answers stay the reported ones otherwise. It judges like the
    /// first comparison, without the special cases that need A's full result.
    async fn repeat_read(
        &mut self,
        conn: &mut Conn,
        sql: &str,
        class_sql: &str,
        p: &Pending,
        result_log: bool,
    ) -> Option<&'static str> {
        let (at, write) = self.last_lagging_write?;
        if !mysqltest::repeatable(sql) || !mysqltest::repeatable(class_sql) {
            return None;
        }
        while at.elapsed() < REPEAT_WINDOW {
            tokio::time::sleep(REPEAT_INTERVAL).await;
            let mut oa = conn.a.query(sql).await;
            let mut ob = conn.b.query(sql).await;
            let (wa, wb) = if needs_warnings(&oa, &ob) && result_log {
                (conn.a.warnings().await, conn.b.warnings().await)
            } else {
                (None, None)
            };
            rewrite(&mut oa, p);
            rewrite(&mut ob, p);
            let cols = match &oa {
                Outcome::Rows { columns, .. } => columns.clone(),
                _ => Vec::new(),
            };
            let (v, ..) = judge_with_diffs(
                &classify(class_sql, &cols, p.sorted),
                Observed::new(&oa, wa.as_deref()),
                Observed::new(&ob, wb.as_deref()),
                None,
                !result_log,
            );
            if v == StmtOutcome::Match {
                return Some(write);
            }
        }
        None
    }

    async fn show_variables_max_bytes(
        &mut self,
        sv: &mysqltest::ShowVariablesQuery,
    ) -> Option<(usize, usize)> {
        let key = sv.base_query();
        if let Some(cached) = self.show_vars_cache.get(&key) {
            return *cached;
        }
        let a = self.admin.show_variables_max_value_bytes(&key).await;
        let b = self.b_admin.show_variables_max_value_bytes(&key).await;
        let res = match (a, b) {
            (Some((a_max, true)), Some((b_max, true))) => Some((a_max, b_max)),
            _ => None,
        };
        self.show_vars_cache.insert(key, res);
        res
    }

    /// After an A-only `SPLIT TABLE` / `SPLIT REGION` succeeds on Go, TiKV splits the regions
    /// while `tidb-rs`'s shared `RegionCache` keeps the pre-split 1-region entry until a scan
    /// hits `EpochNotMatch` (#912). Touching the table (and split secondary index, if any) via
    /// `b_admin` refreshes `B`'s `RegionCache` without mutating the test connection's session
    /// state, warnings or plan-cache metrics.
    async fn warm_split_regions(&mut self, split: &mysqltest::SplitTarget) {
        let tbl = format!(
            "{}.{}",
            backquote_ident(&split.db),
            backquote_ident(&split.table)
        );
        self.warm_split_query(&format!("SELECT COUNT(*) FROM {tbl}"))
            .await;
        if let Some(idx) = &split.index
            && !idx.eq_ignore_ascii_case("primary")
        {
            let q = format!(
                "SELECT COUNT(*) FROM {tbl} FORCE INDEX ({})",
                backquote_ident(idx)
            );
            self.warm_split_query(&q).await;
        }
    }

    async fn warm_split_query(&mut self, sql: &str) {
        let out = self.b_admin.query(sql).await;
        if matches!(error_code(&out), Some(1146 | 1049)) {
            tokio::time::sleep(Duration::from_millis(500)).await;
            let _ = self.b_admin.query(sql).await;
        }
    }

    fn apply_stats_cache_reset(&mut self, sql: &str, db: &str) {
        match mysqltest::stats_cache_reset_effect(sql, db) {
            Some(mysqltest::StatsCacheResetEffect::ClearTables(tables)) => {
                for key in tables {
                    self.stats_syncload_diverged.remove(&key);
                }
            }
            Some(mysqltest::StatsCacheResetEffect::ClearDatabase(d)) => {
                self.stats_syncload_diverged.retain(|(db, _), _| db != &d);
            }
            None => {}
        }
    }

    fn record_a_only_syncload(&mut self, class_sql: &str, db: &str, line: usize, raw_sql: &str) {
        for key in mysqltest::stats_syncload_tables(class_sql, db) {
            self.stats_syncload_diverged
                .entry(key)
                .or_insert_with(|| (line, raw_sql.to_string()));
        }
    }
}

fn backquote_ident(ident: &str) -> String {
    format!("`{}`", ident.replace('`', "``"))
}

/// One statement's record.
struct Rec<'a> {
    file: &'a str,
    line: usize,
    conn: &'a str,
    class: &'a str,
    verdict: StmtOutcome,
    kind: String,
    detail: String,
    sql: &'a str,
    ms: u128,
    /// A results.jsonl record for a statement that is not a compared read: its verdict there
    /// and extra fields (a session statement B rejected, a read skipped as "session diverged").
    result: Option<(&'static str, &'a serde_json::Value)>,
    /// Census path and reason when B ran it (`None`: skipped).
    census: Option<(CensusPath, String)>,
}

impl Runner<'_> {
    fn write_stmt(&mut self, r: &Rec<'_>, counts: &mut FileCounts) {
        let (path, reason) = r.census.clone().unwrap_or_else(|| {
            let why = match r.verdict {
                StmtOutcome::Write => "write or not compared (A only)".to_string(),
                StmtOutcome::AError => "A failed unexpectedly (not run on B)".to_string(),
                _ if r.kind.is_empty() => format!("{} (not run on B)", r.verdict.name()),
                _ => r.kind.clone(),
            };
            (CensusPath::Skipped, why)
        });
        self.census.push(Record {
            unit: r.file.to_string(),
            line: r.line,
            protocol: "text",
            path,
            reason,
            verdict: r.verdict.name().to_string(),
        });
        counts.statements += 1;
        *counts.by.entry(r.verdict.name()).or_default() += 1;
        let _ = writeln!(
            self.w.statements,
            "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
            tsv(r.file),
            r.line,
            tsv(r.conn),
            r.class,
            r.verdict.name(),
            tsv(&r.kind),
            tsv(&truncate(&r.detail, 300)),
            r.ms,
            tsv(&truncate(r.sql, 1000)),
        );
        if matches!(
            r.verdict,
            StmtOutcome::Match
                | StmtOutcome::Mismatch
                | StmtOutcome::Ruled
                | StmtOutcome::Unsupported
                | StmtOutcome::BError
        ) {
            let mut rec = json!({
                "template": r.file,
                "protocol": "text",
                "verdict": r.verdict.name(),
                "query": r.sql,
                "line": r.line,
            });
            if r.verdict != StmtOutcome::Match {
                rec["kind"] = json!(r.kind);
                rec["detail"] = json!(truncate(&r.detail, 300));
            } else if let (Some(rec), Some(extra)) = (
                rec.as_object_mut(),
                r.result.and_then(|(_, extra)| extra.as_object()),
            ) {
                // A read that agreed only when repeated (`repeat_read`).
                rec.extend(extra.clone());
            }
            let _ = writeln!(self.w.results, "{rec}");
        } else if let Some((verdict, extra)) = r.result {
            let mut rec = json!({
                "template": r.file,
                "protocol": "text",
                "verdict": verdict,
                "query": r.sql,
                "line": r.line,
            });
            if let (Some(rec), Some(extra)) = (rec.as_object_mut(), extra.as_object()) {
                rec.extend(extra.clone());
            }
            let _ = writeln!(self.w.results, "{rec}");
        }
        if self.opts.verbose && matches!(r.verdict, StmtOutcome::Mismatch) {
            eprintln!(
                "MISMATCH {}:{} [{}] {}\n    {}",
                r.file,
                r.line,
                r.kind,
                truncate(r.sql, 200),
                truncate(&r.detail, 500)
            );
        }
    }

    /// A statement that did not run at all (the rest of an aborted file).
    fn skip_stmt(
        &mut self,
        test: &str,
        line: usize,
        sql: &str,
        why: &str,
        counts: &mut FileCounts,
    ) {
        let rec = Owned {
            class: "skipped",
            verdict: StmtOutcome::Skipped,
            kind: why.to_string(),
            detail: String::new(),
            result: None,
            census: None,
        };
        self.write_stmt(&rec.as_rec(test, line, "-", sql, 0), counts);
    }

    async fn new_conn(&self, user: &str, password: &str, db: Option<&str>) -> Result<Conn, String> {
        let mk = |label, ep: &str| {
            Side::new(label, ep, user, password, db, self.ep.tls, self.ep.timeout)
        };
        let mut a = mk("A", &self.ep.a)?;
        a.ensure_connected().await?;
        let mut b = mk("B", &self.ep.b)?;
        // B learns about a new database through schema sync; give it a moment.
        let mut b_login = None;
        for attempt in 0..3 {
            match b.ensure_connected().await {
                Ok(()) => {
                    b_login = None;
                    break;
                }
                Err(e) => {
                    b_login = Some(e);
                    if attempt < 2 {
                        tokio::time::sleep(Duration::from_millis(500)).await;
                    }
                }
            }
        }
        Ok(Conn {
            user: user.to_lowercase(),
            db: db.unwrap_or_default().to_lowercase(),
            a,
            b,
            b_login,
            in_txn: false,
            autocommit_off: false,
            prepared: BTreeMap::new(),
            prepared_text: BTreeMap::new(),
            prepared_diverged: BTreeMap::new(),
            user_vars_diverged: BTreeMap::new(),
            temp_tables: BTreeSet::new(),
            mirrored_roles: Vec::new(),
            set_roles: BTreeMap::new(),
            session_bindings: BTreeMap::new(),
            rejected: Vec::new(),
            diverged: BTreeMap::new(),
            plan_diverged: BTreeMap::new(),
            last_on_both: false,
        })
    }

    async fn run_file(&mut self, test: &str) -> Result<FileCounts, String> {
        let path = self.opts.dir.join(format!("{test}.test"));
        let src = std::fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
        let items = mysqltest::parse(&src);
        let db = db_name(test);
        self.stats_syncload_diverged.clear();
        self.last_default_role_reload = None;
        let mut counts = FileCounts::default();
        for sql in [
            format!("DROP DATABASE IF EXISTS `{db}`"),
            format!("CREATE DATABASE `{db}`"),
        ] {
            if let o @ (Outcome::Error { .. } | Outcome::Client(_)) = self.admin.query(&sql).await {
                return Err(format!("{sql}: {}", brief(&o)));
            }
        }
        let mut conns: BTreeMap<String, Conn> = BTreeMap::new();
        conns.insert(
            "default".into(),
            self.new_conn(&self.ep.user, &self.ep.password, Some(&db))
                .await?,
        );
        let mut cur = "default".to_string();
        let mut pending = Pending::default();
        let mut result_log = true;
        // Set when the rest of the file cannot run: its statements are recorded as skipped.
        let mut aborted: Option<String> = None;

        for item in items {
            if let Some(why) = &aborted {
                if let Item::Query { line, sql } = &item {
                    self.skip_stmt(test, *line, sql, why, &mut counts);
                }
                continue;
            }
            match item {
                Item::Directive { line, cmd, arg } => match cmd.as_str() {
                    "error" => pending.error = Some(arg),
                    "sorted_result" => pending.sorted = true,
                    "replace_regex" => match parse_replace_regex(&arg) {
                        Ok(mut v) => pending.replace_regex.append(&mut v),
                        Err(e) => pending.bad_directive = Some(format!("line {line}: {e}")),
                    },
                    "replace_column" => match parse_replace_column(&arg) {
                        Ok(mut v) => pending.replace_column.append(&mut v),
                        Err(e) => pending.bad_directive = Some(format!("line {line}: {e}")),
                    },
                    // Warnings are always compared (result-comparison spec §4).
                    "enable_result_log" => result_log = true,
                    "disable_result_log" => result_log = false,
                    // echo, enable/disable_info (affected-rows info of writes), remove_file,
                    // sleep: no effect on what is compared.
                    _ => {}
                },
                Item::Connect {
                    line,
                    name,
                    user,
                    password,
                    db: cdb,
                } => {
                    self.await_privilege_settle().await;
                    let cdb = (!cdb.is_empty()).then_some(cdb);
                    self.await_default_role_sync(&user, &password, cdb.as_deref())
                        .await;
                    match self.new_conn(&user, &password, cdb.as_deref()).await {
                        Ok(c) => {
                            conns.insert(name.clone(), c);
                            cur = name;
                        }
                        Err(e) => {
                            // mysql-tester would abort the file here.
                            eprintln!(
                                "{test}:{line}: connect {name} failed on A: {e}; rest of file skipped"
                            );
                            aborted =
                                Some(format!("rest of file skipped: connect failed on A: {e}"));
                        }
                    }
                }
                Item::Connection { line, name } => {
                    if conns.contains_key(&name) {
                        cur = name;
                    } else {
                        eprintln!("{test}:{line}: unknown connection {name}; rest of file skipped");
                        aborted = Some(format!("rest of file skipped: unknown connection {name}"));
                    }
                }
                Item::Disconnect { name, .. } => {
                    if let Some(mut c) = conns.remove(&name) {
                        c.a.disconnect().await;
                        c.b.disconnect().await;
                    }
                    // mysql-tester falls back to the default connection.
                    if cur == name {
                        cur = "default".into();
                    }
                }
                Item::Query { line, sql } => {
                    let p = std::mem::take(&mut pending);
                    let Some(conn) = conns.get_mut(&cur) else {
                        eprintln!("{test}:{line}: no current connection; rest of file skipped");
                        let why = "rest of file skipped: no current connection".to_string();
                        self.skip_stmt(test, line, &sql, &why, &mut counts);
                        aborted = Some(why);
                        continue;
                    };
                    let t0 = Instant::now();
                    let rec = self
                        .run_stmt(test, line, &cur, conn, &sql, &p, result_log, &mut counts)
                        .await;
                    let ms = t0.elapsed().as_millis();
                    self.write_stmt(&rec.as_rec(test, line, &cur, &sql, ms), &mut counts);
                }
            }
        }
        for (_, mut c) in conns {
            c.a.disconnect().await;
            c.b.disconnect().await;
        }
        let _ = self
            .admin
            .query(&format!("DROP DATABASE IF EXISTS `{db}`"))
            .await;
        Ok(counts)
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_stmt(
        &mut self,
        test: &str,
        line: usize,
        conn_name: &str,
        conn: &mut Conn,
        sql: &str,
        p: &Pending,
        result_log: bool,
        counts: &mut FileCounts,
    ) -> Owned {
        let class = mysqltest::classify(sql, |n| conn.prepared.get(n).copied());
        let class_name = match &class {
            Class::Read(t) => *t,
            Class::Session => "session",
            Class::Write => "write",
        };
        let mut out = Owned {
            class: class_name,
            verdict: StmtOutcome::Write,
            kind: String::new(),
            detail: String::new(),
            result: None,
            census: None,
        };
        if matches!(class, Class::Read(_)) {
            counts.reads += 1;
        }
        let expect_error = p.error.is_some();
        // An EXECUTE depends on what its text depends on (`PREPARE s FROM 'SELECT ROW_COUNT()'`).
        let history = match mysqltest::history(sql) {
            mysqltest::History::None => mysqltest::execute_name(sql)
                .and_then(|n| conn.prepared_text.get(&n))
                .map_or(mysqltest::History::None, |t| mysqltest::history(t)),
            h => h,
        };
        let prev_on_both = std::mem::replace(&mut conn.last_on_both, false);

        if let Some(why) = mysqltest::cluster_hazard(sql) {
            out.verdict = StmtOutcome::Skipped;
            out.kind = why.into();
            return out;
        }
        let oa = conn.a.query(sql).await;
        let a_failed = matches!(oa, Outcome::Error { .. } | Outcome::Client(_));
        if !a_failed {
            match mysqltest::txn_effect(sql) {
                TxnEffect::Begin => conn.in_txn = true,
                TxnEffect::End => conn.in_txn = false,
                TxnEffect::AutocommitOff => conn.autocommit_off = true,
                TxnEffect::AutocommitOn => {
                    conn.autocommit_off = false;
                    conn.in_txn = false;
                }
                TxnEffect::None => {}
            }
            if let Some(t) = mysqltest::local_temporary_table(sql) {
                conn.temp_tables.insert(t);
            }
        }
        if a_failed && !expect_error {
            out.verdict = StmtOutcome::AError;
            out.detail = brief(&oa);
            return out;
        }

        if !a_failed && let Some(db) = mysqltest::use_target(sql) {
            conn.db = db;
        }
        let exec_text = mysqltest::execute_name(sql)
            .and_then(|n| conn.prepared_text.get(&n))
            .cloned();
        let class_sql_for_stats = exec_text.as_deref().unwrap_or(sql);

        let res = self
            .run_stmt_after_a(
                test,
                line,
                conn_name,
                conn,
                sql,
                class_sql_for_stats,
                &class,
                p,
                result_log,
                counts,
                out,
                oa,
                a_failed,
                history,
                prev_on_both,
            )
            .await;

        if !a_failed {
            self.apply_stats_cache_reset(class_sql_for_stats, &conn.db);
            if matches!(class, Class::Write)
                || matches!(
                    res.verdict,
                    StmtOutcome::Skipped | StmtOutcome::Unsupported | StmtOutcome::BError
                )
            {
                self.record_a_only_syncload(class_sql_for_stats, &conn.db, line, sql);
            }
            if matches!(class, Class::Read(_))
                && matches!(
                    res.verdict,
                    StmtOutcome::Skipped | StmtOutcome::Unsupported | StmtOutcome::BError
                )
            {
                track_a_only_user_vars(&mut conn.user_vars_diverged, line, class_sql_for_stats);
            }
        }
        res
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_stmt_after_a(
        &mut self,
        test: &str,
        line: usize,
        conn_name: &str,
        conn: &mut Conn,
        sql: &str,
        class_sql_for_stats: &str,
        class: &Class,
        p: &Pending,
        result_log: bool,
        counts: &mut FileCounts,
        mut out: Owned,
        oa: Outcome,
        a_failed: bool,
        history: mysqltest::History,
        prev_on_both: bool,
    ) -> Owned {
        match class {
            Class::Write => {
                if !a_failed {
                    if let Some(names) = mysqltest::privilege_dml_names(sql, &conn.db) {
                        self.privilege_dml.extend(names);
                    } else if mysqltest::reloads_privileges(sql) {
                        self.privilege_dml.clear();
                        let now = tokio::time::Instant::now();
                        self.last_privilege_reload = Some(now);
                        if mysqltest::is_set_default_role(sql) {
                            self.last_default_role_reload = Some(now);
                        }
                    }
                    if let Some(mysqltest::SetRoleEffect::DropRoles(roles)) =
                        mysqltest::set_role_effect(sql)
                    {
                        for r in roles {
                            if conn.mirrored_roles.iter().any(|m| *m == r || m == "*") {
                                conn.set_roles.insert(r, (line, sql.to_string()));
                            } else {
                                conn.set_roles.remove(&r);
                            }
                        }
                    }
                    track_a_only_user_vars(&mut conn.user_vars_diverged, line, sql);
                    if mysqltest::mutates_global_binding(sql) {
                        self.sync_global_bindings().await;
                    }
                    if conn.b_login.is_none() {
                        self.sync_global_vars(sql).await;
                        if let Some(split) = mysqltest::split_region_target(sql, &conn.db) {
                            self.warm_split_regions(&split).await;
                        }
                    }
                    // B loads the statistics A's ANALYZE wrote on its next stats lease (#811):
                    // give it that time before the next statement reads them.
                    if mysqltest::is_analyze(sql) && !self.opts.analyze_wait.is_zero() {
                        tokio::time::sleep(self.opts.analyze_wait).await;
                    }
                    if let Some(what) = mysqltest::lagging_write(sql) {
                        self.last_lagging_write = Some((tokio::time::Instant::now(), what));
                    }
                }
                out
            }
            Class::Session => {
                out.kind = "session".into();
                if a_failed {
                    return out;
                }
                if let Some((name, text)) = mysqltest::prepare_parts(sql) {
                    let is_read = text.as_ref().is_some_and(|t| {
                        matches!(mysqltest::classify(t, |_| None), Class::Read(_))
                    });
                    conn.prepared.insert(name.clone(), is_read);
                    match text {
                        Some(t) => conn.prepared_text.insert(name, t),
                        None => conn.prepared_text.remove(&name),
                    };
                } else if let Some(name) = mysqltest::deallocate_name(sql) {
                    conn.prepared.remove(&name);
                    conn.prepared_text.remove(&name);
                }
                conn.a.log_session(sql);
                if conn.b_login.is_some() {
                    return out;
                }
                self.await_privilege_settle().await;
                let mark = self.probe.mark(&conn.b).await;
                let mut ob = conn.b.query(sql).await;
                let mut route = self.probe.route(&conn.b, mark).await;
                while self.privilege_reload_recent() && is_privilege_denied_error(error_code(&ob)) {
                    tokio::time::sleep(PRIVILEGE_SYNC_RETRY_STEP).await;
                    let mark = self.probe.mark(&conn.b).await;
                    ob = conn.b.query(sql).await;
                    route = self.probe.route(&conn.b, mark).await;
                }
                if matches!(error_code(&ob), Some(1146 | 1049 | 1054 | 1051 | 1046))
                    && !names_system_object(&ob)
                {
                    tokio::time::sleep(Duration::from_millis(1500)).await;
                    let mark = self.probe.mark(&conn.b).await;
                    let again = conn.b.query(sql).await;
                    route = self.probe.route(&conn.b, mark).await;
                    if error_code(&again) != error_code(&ob) {
                        counts.retried += 1;
                    }
                    ob = again;
                }
                out.census = Some(route.path(&ob));
                let b_failed = matches!(ob, Outcome::Error { .. } | Outcome::Client(_));
                // A rejected SET of the value B already has changes nothing (#749:
                // `set tidb_cost_model_version=2`, the default): ask B (whose previous
                // statement already failed, so no history read is affected).
                let mut agree = BTreeSet::new();
                if b_failed {
                    for (var, value) in mysqltest::session_var_values(sql) {
                        let q = format!("SELECT @@SESSION.{var}");
                        if single_cell_result(&conn.b.query(&q).await)
                            .is_ok_and(|b| mysqltest::same_setting(&b, &value))
                        {
                            agree.insert(var);
                        }
                    }
                }
                track_divergence(
                    &mut conn.diverged,
                    &mut conn.plan_diverged,
                    line,
                    sql,
                    b_failed,
                    &agree,
                );
                if b_failed && mysqltest::changes_session_binding(sql) {
                    conn.plan_diverged
                        .insert(SESSION_BINDING.into(), (line, sql.to_string()));
                }
                match mysqltest::session_binding_effect(sql, &conn.db) {
                    // Only one of the two has the binding: A if B refused the `CREATE`, B if it
                    // refused the `DROP`.
                    Some(
                        mysqltest::SessionBindingEffect::Create(key)
                        | mysqltest::SessionBindingEffect::Drop(key),
                    ) if b_failed => {
                        conn.session_bindings.insert(key, (line, sql.to_string()));
                    }
                    // Both have the new binding, or neither has the dropped one.
                    Some(
                        mysqltest::SessionBindingEffect::Create(key)
                        | mysqltest::SessionBindingEffect::Drop(key),
                    ) => {
                        conn.session_bindings.remove(&key);
                    }
                    None => {}
                }
                track_prepared_divergence(&mut conn.prepared_diverged, line, sql, b_failed);
                track_user_var_divergence(&mut conn.user_vars_diverged, line, sql, b_failed);
                if let Some(eff) = mysqltest::set_role_effect(sql) {
                    let roles = match eff {
                        mysqltest::SetRoleEffect::Set(roles) => roles,
                        _ => Vec::new(),
                    };
                    if b_failed {
                        let cause = (line, sql.to_string());
                        conn.set_roles = roles.into_iter().map(|r| (r, cause.clone())).collect();
                    } else {
                        conn.set_roles.clear();
                        conn.mirrored_roles = roles;
                    }
                }
                if b_failed {
                    counts.b_set_rejected += 1;
                    if mysqltest::is_use(sql) {
                        // A database A has: tidb-rs has no reason to reject it, so a defect
                        // (the reads after it are still skipped, "session diverged").
                        out.verdict = StmtOutcome::BError;
                        out.kind = "use rejected".into();
                        out.detail = brief(&ob);
                    } else {
                        out.detail = format!("B rejected: {}", brief(&ob));
                        out.result = Some((
                            "b_set_rejected",
                            json!({"kind": "session", "detail": truncate(&brief(&ob), 300)}),
                        ));
                    }
                    conn.rejected.push(truncate(sql, 120));
                } else {
                    conn.b.log_session(sql);
                    conn.last_on_both = true;
                }
                out
            }
            Class::Read(_) => {
                if let Some(why) = &p.bad_directive {
                    out.verdict = StmtOutcome::Skipped;
                    out.kind = "directive".into();
                    out.detail = why.clone();
                    return out;
                }
                if conn.in_txn || conn.autocommit_off {
                    out.verdict = StmtOutcome::Skipped;
                    out.kind = "in transaction".into();
                    return out;
                }
                let why = match history {
                    mysqltest::History::Session => Some("depends on session history"),
                    mysqltest::History::Previous if !prev_on_both => {
                        Some("depends on a previous statement that ran on A only")
                    }
                    _ => None,
                };
                if let Some(why) = why {
                    out.verdict = StmtOutcome::Skipped;
                    out.kind = why.into();
                    return out;
                }
                let reads_stmt_summary =
                    mysqltest::reads_statements_summary(class_sql_for_stats, &conn.db);
                if reads_stmt_summary {
                    out.verdict = StmtOutcome::Skipped;
                    out.kind = "instance-local statements summary".into();
                    return out;
                }
                if mysqltest::shows_stats_histograms(class_sql_for_stats) {
                    out.verdict = StmtOutcome::Skipped;
                    out.kind = "instance-local stats cache".into();
                    return out;
                }
                if mysqltest::shows_session_active_roles(class_sql_for_stats)
                    && let Some((_, (at, stmt))) = conn.set_roles.iter().next()
                {
                    out.verdict = StmtOutcome::Skipped;
                    out.kind = "session-local active roles".into();
                    out.detail = format!("A only: `{}` (line {at})", truncate(stmt, 120));
                    return out;
                }
                if let Some(filter) = mysqltest::shows_stats_topn_or_buckets(class_sql_for_stats)
                    && let Some(((d, t), (at, stmt))) = self
                        .stats_syncload_diverged
                        .iter()
                        .find(|((d, t), _)| filter.matches_table(d, t))
                {
                    out.verdict = StmtOutcome::Skipped;
                    out.kind = "instance-local stats cache".into();
                    out.detail = format!(
                        "A-only query sync-loaded `{d}.{t}`: `{}` (line {at})",
                        truncate(stmt, 120)
                    );
                    return out;
                }
                // Plan-only state B lacks hides the reads that show it: where the last plan
                // came from ("session diverged", #510), and the plan itself or the variable's
                // own value ("rejected setting in effect", #749), counted apart in the report.
                let plan_last_source = conn
                    .plan_diverged
                    .iter()
                    .next()
                    .filter(|_| mysqltest::reads_last_plan_source(sql));
                let plan_shown = conn.plan_diverged.iter().find(|(var, _)| {
                    mysqltest::reads_plan(sql)
                        || (*var == SESSION_BINDING && mysqltest::shows_session_bindings(sql))
                        || (*var != SESSION_BINDING && mysqltest::reads_session_var(sql, var))
                });
                let (hit, kind) = match conn.diverged.iter().next().or(plan_last_source) {
                    Some(h) => (Some(h), SESSION_DIVERGED),
                    None => (plan_shown, REJECTED_SETTING),
                };
                if let Some(var) = self
                    .instance_set
                    .iter()
                    .find(|v| mysqltest::reads_var_any_scope(sql, v))
                {
                    out.verdict = StmtOutcome::Skipped;
                    out.kind = INSTANCE_SET.into();
                    out.detail = format!("instance variable `{var}` set on A only");
                    out.result = Some((
                        "skipped",
                        json!({"kind": INSTANCE_SET, "detail": out.detail}),
                    ));
                    return out;
                }
                if self.privilege_dml.contains(&conn.user) {
                    out.verdict = StmtOutcome::Skipped;
                    out.kind = PRIVILEGES_DIVERGED.into();
                    out.detail = format!(
                        "privilege tables of `{}` written directly since the last FLUSH PRIVILEGES",
                        conn.user
                    );
                    out.result = Some((
                        "skipped",
                        json!({"kind": PRIVILEGES_DIVERGED, "detail": out.detail}),
                    ));
                    return out;
                }
                if let Some((var, (at, stmt))) = hit {
                    out.verdict = StmtOutcome::Skipped;
                    out.kind = kind.into();
                    out.detail = if var == SESSION_BINDING {
                        format!("A only: `{}` ({var}, line {at})", truncate(stmt, 120))
                    } else {
                        format!("B rejected `{}` ({var}, line {at})", truncate(stmt, 120))
                    };
                    out.result = Some((
                        "skipped",
                        json!({
                            "kind": kind,
                            "detail": out.detail,
                            "cause": {"line": at, "sql": stmt, "var": var},
                        }),
                    ));
                    return out;
                }
                if mysqltest::mentions(sql, &conn.temp_tables) {
                    out.verdict = StmtOutcome::Skipped;
                    out.kind = "local temporary table".into();
                    return out;
                }
                if let Some(name) = mysqltest::execute_name(sql)
                    && let Some((at, stmt)) = conn.prepared_diverged.get(&name)
                {
                    out.verdict = StmtOutcome::Skipped;
                    out.kind = REJECTED_PREPARE.into();
                    out.detail = format!(
                        "B rejected PREPARE `{name}`: `{}` (line {at})",
                        truncate(stmt, 120)
                    );
                    out.result = Some((
                        "skipped",
                        json!({
                            "kind": REJECTED_PREPARE,
                            "detail": out.detail,
                            "cause": {"line": at, "sql": stmt, "stmt": name},
                        }),
                    ));
                    return out;
                }
                let diverged_user_var = mysqltest::referenced_user_vars(sql)
                    .into_iter()
                    .chain(
                        (class_sql_for_stats != sql)
                            .then(|| mysqltest::referenced_user_vars(class_sql_for_stats))
                            .into_iter()
                            .flatten(),
                    )
                    .find_map(|v| conn.user_vars_diverged.get(&v).map(|entry| (v, entry)));
                if let Some((var, div)) = diverged_user_var {
                    out.verdict = StmtOutcome::Skipped;
                    if div.a_only {
                        out.kind = A_ONLY_USER_VAR.into();
                        out.detail = format!(
                            "A only assignment to `@{var}`: `{}` (line {})",
                            truncate(&div.sql, 120),
                            div.line
                        );
                    } else {
                        out.kind = REJECTED_USER_VAR.into();
                        out.detail = format!(
                            "B rejected assignment to `@{var}`: `{}` (line {})",
                            truncate(&div.sql, 120),
                            div.line
                        );
                        out.result = Some((
                            "skipped",
                            json!({
                                "kind": REJECTED_USER_VAR,
                                "detail": out.detail,
                                "cause": {"line": div.line, "sql": &div.sql, "var": format!("@{var}")},
                            }),
                        ));
                    }
                    return out;
                }
                if let Some(e) = &conn.b_login {
                    out.verdict = StmtOutcome::Unsupported;
                    out.kind = "login".into();
                    out.detail = format!("B login as this connection's user failed: {e}");
                    return out;
                }
                let mut oa = oa;
                self.await_privilege_settle().await;
                let mark = self.probe.mark(&conn.b).await;
                let mut ob = conn.b.query(sql).await;
                let mut route = self.probe.route(&conn.b, mark).await;
                let is_grants = mysqltest::is_show_grants(class_sql_for_stats);
                while self.privilege_reload_recent()
                    && (privilege_outcome_lagged(&oa, &ob)
                        || show_grants_outcome_lagged(is_grants, &oa, &ob))
                {
                    tokio::time::sleep(PRIVILEGE_SYNC_RETRY_STEP).await;
                    let mark = self.probe.mark(&conn.b).await;
                    ob = conn.b.query(sql).await;
                    route = self.probe.route(&conn.b, mark).await;
                }
                // A read right after DDL: B's schema sync should already have the new schema
                // (the DDL owner waits for it). Retry once to detect lag.
                if !a_failed
                    && matches!(error_code(&ob), Some(1146 | 1049 | 1054 | 1051 | 1046))
                    && !names_system_object(&ob)
                {
                    tokio::time::sleep(Duration::from_millis(1500)).await;
                    let mark = self.probe.mark(&conn.b).await;
                    let again = conn.b.query(sql).await;
                    route = self.probe.route(&conn.b, mark).await;
                    if error_code(&again) != error_code(&ob) {
                        counts.retried += 1;
                        eprintln!(
                            "{test}:{line}: B answered {} then {} (schema lag?)",
                            brief(&ob),
                            brief(&again)
                        );
                        out.kind = "retried".into();
                    }
                    ob = again;
                }
                out.census = Some(route.path(&ob));
                // Warnings right after the statement, on both sides (spec §4).
                let (wa, wb) = if needs_warnings(&oa, &ob) && result_log {
                    (conn.a.warnings().await, conn.b.warnings().await)
                } else {
                    (None, None)
                };
                rewrite(&mut oa, p);
                rewrite(&mut ob, p);
                // An EXECUTE is classified by its prepared text.
                let exec_text =
                    mysqltest::execute_name(sql).and_then(|n| conn.prepared_text.get(&n));
                let class_sql = exec_text.map_or(sql, String::as_str);
                let cols = match &oa {
                    Outcome::Rows { columns, .. } => columns.clone(),
                    _ => Vec::new(),
                };
                let class = classify(class_sql, &cols, p.sorted);
                let obs_a = Observed::new(&oa, wa.as_deref());
                let obs_b = Observed::new(&ob, wb.as_deref());
                let (mut v, mut kind, mut detail, diff_lines) =
                    judge_with_diffs(&class, obs_a, obs_b, None, !result_log);
                if v == StmtOutcome::Mismatch
                    && result_log
                    && let Some(sv) = mysqltest::parse_show_variables(class_sql)
                    && is_show_variables_value_len_only_diff(&oa, &ob, &diff_lines)
                    && let Some((a_max_bytes, b_max_bytes)) =
                        self.show_variables_max_bytes(&sv).await
                {
                    match verify_show_variables_value_lengths(
                        &oa,
                        &ob,
                        &diff_lines,
                        a_max_bytes,
                        b_max_bytes,
                    ) {
                        Verdict::Match => {
                            v = StmtOutcome::Match;
                            kind.clear();
                            detail.clear();
                        }
                        Verdict::Mismatch(new_d) => {
                            kind = mismatch_kind(&oa, &ob, &new_d).into();
                            detail = new_d.join("; ");
                        }
                        _ => {}
                    }
                }
                let mut fetched_full = false;
                if v == StmtOutcome::Mismatch
                    && result_log
                    && class.wants_full()
                    && exec_text.is_none()
                    && let Some(full_sql) = strip_limit(sql)
                {
                    // A's result without the LIMIT (spec §2.4). It changes A's "previous
                    // statement" state, so the next history-dependent read is not compared.
                    fetched_full = true;
                    let mut full = conn.a.query(&full_sql).await;
                    rewrite(&mut full, p);
                    if let Outcome::Rows { rows, .. } = &full {
                        (v, kind, detail, _) =
                            judge_with_diffs(&class, obs_a, obs_b, Some(rows), false);
                    }
                }
                let hinted_binding = mysqltest::hinted_session_binding_key(class_sql, &conn.db)
                    .and_then(|k| conn.session_bindings.get(&k));
                let ignore_pc_binding = exec_text.and_then(|_| {
                    mysqltest::session_binding_key(class_sql, &conn.db)
                        .and_then(|k| conn.session_bindings.get(&k))
                        .filter(|(_, stmt)| mysqltest::binding_ignores_plan_cache(stmt))
                });
                let binding_skip = hinted_binding
                    .filter(|_| {
                        should_downgrade_hinted_session_binding_warning(
                            v,
                            &kind,
                            true,
                            wa.as_deref(),
                            wb.as_deref(),
                        )
                    })
                    .or_else(|| {
                        ignore_pc_binding.filter(|_| {
                            should_downgrade_ignore_plan_cache_session_binding_warning(
                                v,
                                &kind,
                                true,
                                wa.as_deref(),
                                wb.as_deref(),
                            )
                        })
                    });
                if let Some((at, stmt)) = binding_skip {
                    conn.last_on_both = false;
                    out.verdict = StmtOutcome::Skipped;
                    out.kind = REJECTED_SETTING.into();
                    out.detail = format!(
                        "A only: `{}` ({SESSION_BINDING}, line {at})",
                        truncate(stmt, 120)
                    );
                    out.census = None;
                    out.result = Some((
                        "skipped",
                        json!({
                            "kind": REJECTED_SETTING,
                            "detail": out.detail,
                            "cause": {"line": at, "sql": stmt, "var": SESSION_BINDING},
                        }),
                    ));
                    return out;
                }
                let (mut v, mut kind) =
                    apply_ledger(self.ledger, test, line, sql, v, kind, &detail);
                let class_sql = class_sql.to_string();
                let mut repeated = false;
                if matches!(v, StmtOutcome::Mismatch | StmtOutcome::BError)
                    && let Some(write) =
                        self.repeat_read(conn, sql, &class_sql, p, result_log).await
                {
                    eprintln!("{test}:{line}: differs right after {write}, equal when repeated");
                    counts.repeated += 1;
                    repeated = true;
                    v = StmtOutcome::Match;
                    kind = format!("repeated after {write}");
                    // Goes to results.jsonl, so that the weekly report can count these.
                    out.result = Some((
                        "match",
                        json!({"kind": kind, "detail": truncate(&detail, 300), "repeated": true}),
                    ));
                }
                let kind = if out.kind.is_empty() {
                    kind
                } else {
                    format!("{kind} retried")
                };
                let ordered = class.to_string();
                if matches!(
                    v,
                    StmtOutcome::Mismatch | StmtOutcome::BError | StmtOutcome::Ruled
                ) {
                    let rec = json!({
                        "file": test,
                        "line": line,
                        "conn": conn_name,
                        "verdict": v.name(),
                        "kind": kind,
                        "sql": sql,
                        "class": ordered,
                        "detail": detail,
                        "b_rejected_session_statements": conn.rejected,
                        "a": outcome_json(&oa, self.opts.report_rows),
                        "b": outcome_json(&ob, self.opts.report_rows),
                    });
                    let _ = writeln!(self.w.mismatches, "{rec}");
                }
                // Only an identical answer leaves the same warnings behind (B keeps none after
                // an error, A keeps the error).
                conn.last_on_both = v == StmtOutcome::Match && !fetched_full && !repeated;
                out.verdict = v;
                out.kind = kind;
                out.detail = detail;
                out
            }
        }
    }
}

/// A statement's result before it is written.
struct Owned {
    class: &'static str,
    verdict: StmtOutcome,
    kind: String,
    detail: String,
    /// See `Rec::result`.
    result: Option<(&'static str, serde_json::Value)>,
    /// See `Rec::census`.
    census: Option<(CensusPath, String)>,
}

impl Owned {
    fn as_rec<'a>(
        &'a self,
        file: &'a str,
        line: usize,
        conn: &'a str,
        sql: &'a str,
        ms: u128,
    ) -> Rec<'a> {
        Rec {
            file,
            line,
            conn,
            class: self.class,
            verdict: self.verdict,
            kind: self.kind.clone(),
            detail: self.detail.clone(),
            sql,
            ms,
            result: self.result.as_ref().map(|(v, x)| (*v, x)),
            census: self.census.clone(),
        }
    }
}

const FILE_COLUMNS: &str = "file\tstatements\treads\tmatch\tmismatch\tunsupported\tb_error\ta_error\tskipped\twrite\tb_set_rejected\tretried\tseconds\truled\trepeated";

/// The statements (line, text) of a test file, as the runner sees them.
fn file_queries(dir: &Path, test: &str) -> Result<Vec<(usize, String)>, String> {
    let path = dir.join(format!("{test}.test"));
    let src = std::fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
    Ok(mysqltest::parse(&src)
        .into_iter()
        .filter_map(|i| match i {
            Item::Query { line, sql } => Some((line, sql)),
            _ => None,
        })
        .collect())
}

/// Runs the selected test files; returns whether there were no mismatches. Every statement
/// gets a census record in `census`, whose expected total is counted from the files first.
pub async fn run(
    ep: &Endpoints,
    opts: &Options,
    probe: &RouteProbe,
    census: &mut Census,
    ledger: &mut Ledger,
) -> Result<bool, String> {
    let mut tests = list_tests(&opts.dir)?;
    if !opts.only.is_empty() {
        tests.retain(|t| {
            opts.only
                .iter()
                .any(|o| t == o || (o.ends_with('/') && t.starts_with(o.as_str())))
        });
    }
    if tests.is_empty() {
        return Err(format!(
            "no .test files selected under {}",
            opts.dir.display()
        ));
    }
    std::fs::create_dir_all(&opts.out_dir)
        .map_err(|e| format!("{}: {e}", opts.out_dir.display()))?;
    let open = |name: &str| {
        let p = opts.out_dir.join(name);
        File::create(&p)
            .map(BufWriter::new)
            .map_err(|e| format!("{}: {e}", p.display()))
    };
    let mut w = Writers {
        statements: open("statements.tsv")?,
        mismatches: open("mismatches.jsonl")?,
        files: open("files.tsv")?,
        results: open("results.jsonl")?,
    };
    writeln!(
        w.statements,
        "file\tline\tconn\tclass\toutcome\tkind\tdetail\tms\tsql"
    )
    .map_err(|e| e.to_string())?;
    writeln!(w.files, "{FILE_COLUMNS}").map_err(|e| e.to_string())?;

    let mut admin = Side::new("A", &ep.a, &ep.user, &ep.password, None, ep.tls, ep.timeout)?;
    admin
        .ensure_connected()
        .await
        .map_err(|e| format!("cannot connect to A: {e}"))?;
    let mut b_admin = Side::new("B", &ep.b, &ep.user, &ep.password, None, ep.tls, ep.timeout)?;
    b_admin
        .ensure_connected()
        .await
        .map_err(|e| format!("cannot connect to B: {e}"))?;

    census.expected = 0;
    for t in &tests {
        census.expected += file_queries(&opts.dir, t)?.len() as u64;
    }
    let mut r = Runner {
        ep,
        opts,
        w,
        admin,
        b_admin,
        show_vars_cache: BTreeMap::new(),
        privilege_dml: BTreeSet::new(),
        instance_set: BTreeSet::new(),
        last_privilege_reload: None,
        last_default_role_reload: None,
        stats_syncload_diverged: BTreeMap::new(),
        last_lagging_write: None,
        totals: FileCounts::default(),
        probe,
        census: Vec::new(),
        ledger,
    };
    let started = Instant::now();
    let n = tests.len();
    for (i, t) in tests.iter().enumerate() {
        let t0 = Instant::now();
        let c = match r.run_file(t).await {
            Ok(c) => c,
            Err(e) => {
                eprintln!("{t}: {e}");
                // Its statements stay in the census, as skipped.
                let mut c = FileCounts::default();
                for (line, sql) in file_queries(&opts.dir, t)? {
                    r.skip_stmt(t, line, &sql, &format!("file not run: {e}"), &mut c);
                }
                c
            }
        };
        let secs = t0.elapsed().as_secs_f64();
        let _ = writeln!(
            r.w.files,
            "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{:.1}\t{}\t{}",
            t,
            c.statements,
            c.reads,
            c.get("match"),
            c.get("mismatch"),
            c.get("unsupported"),
            c.get("b_error"),
            c.get("a_error"),
            c.get("skipped"),
            c.get("write"),
            c.b_set_rejected,
            c.retried,
            secs,
            c.get("ruled"),
            c.repeated,
        );
        let _ = r.w.files.flush();
        let _ = r.w.statements.flush();
        let _ = r.w.mismatches.flush();
        let _ = r.w.results.flush();
        println!(
            "[{}/{n}] {t}: {} stmts, {} reads: match {} mismatch {} ruled {} unsupported {} b_error {} a_error {} skipped {} ({secs:.1}s)",
            i + 1,
            c.statements,
            c.reads,
            c.get("match"),
            c.get("mismatch"),
            c.get("ruled"),
            c.get("unsupported"),
            c.get("b_error"),
            c.get("a_error"),
            c.get("skipped"),
        );
        // A dead cluster turns every later statement into an error: stop instead.
        if let o @ (Outcome::Error { .. } | Outcome::Client(_)) = r
            .admin
            .query("SELECT COUNT(*) FROM mysql.tidb WHERE variable_name = 'bootstrapped'")
            .await
        {
            return Err(format!(
                "cluster unhealthy after {t} (A: {}); stopping. Results so far are in {}",
                brief(&o),
                opts.out_dir.display()
            ));
        }
        r.totals.statements += c.statements;
        r.totals.reads += c.reads;
        r.totals.b_set_rejected += c.b_set_rejected;
        r.totals.retried += c.retried;
        r.totals.repeated += c.repeated;
        for (k, v) in c.by {
            *r.totals.by.entry(k).or_default() += v;
        }
    }
    census.records.append(&mut r.census);
    // The negative control: B's answer falsified, judged like any read.
    if !census.fault("skip-negative-control") {
        let mut b = Side::new("B", &ep.b, &ep.user, &ep.password, None, ep.tls, ep.timeout)?;
        let oa = r.admin.query(census::CONTROL_SQL).await;
        let mut ob = b.query(census::CONTROL_SQL).await;
        b.disconnect().await;
        census::tamper(&mut ob, census.fault("untampered-negative-control"));
        let cols = match &oa {
            Outcome::Rows { columns, .. } => columns.clone(),
            _ => Vec::new(),
        };
        let class = classify(census::CONTROL_SQL, &cols, false);
        let (v, _, _, _) = judge_with_diffs(
            &class,
            Observed::new(&oa, None),
            Observed::new(&ob, None),
            None,
            false,
        );
        census.control = Control::Judged(v.name().to_string());
    }
    r.admin.disconnect().await;
    r.b_admin.disconnect().await;
    let t = &r.totals;
    println!(
        "TOTAL {n} files, {} statements, {} reads: match {} mismatch {} ruled {} unsupported {} b_error {} | a_error {} skipped {} write {} | B rejected {} session statements, {} schema-lag retries, {} reads equal only when repeated; {:.0}s",
        t.statements,
        t.reads,
        t.get("match"),
        t.get("mismatch"),
        t.get("ruled"),
        t.get("unsupported"),
        t.get("b_error"),
        t.get("a_error"),
        t.get("skipped"),
        t.get("write"),
        t.b_set_rejected,
        t.retried,
        t.repeated,
        started.elapsed().as_secs_f64()
    );
    Ok(t.get("mismatch") == 0)
}

/// The `plan_diverged` key of a session binding A created (a write, never run on B).
const SESSION_BINDING: &str = "session binding";

/// Skip kind of an `EXECUTE <name>` whose latest `PREPARE <name>` succeeded on A but was rejected
/// by B (so B either lacks `<name>` or still holds an older statement under that name).
const REJECTED_PREPARE: &str = "rejected prepare";

/// Skip kind of a read that references a user variable (`@x`) whose latest `SET @x =/ := ...`
/// or `SELECT ... INTO @x` succeeded on A but was rejected by B.
const REJECTED_USER_VAR: &str = "rejected user variable";

/// Skip kind of a read that references a user variable (`@x`) assigned by an A-only statement
/// (`DO @a:=1`, DML, or a skipped/rejected read), so B never executed the assignment.
const A_ONLY_USER_VAR: &str = "user variable set on A";

#[derive(Debug, Clone, PartialEq, Eq)]
struct UserVarDivergence {
    line: usize,
    sql: String,
    a_only: bool,
}

/// Skip kind of a read B's session would answer differently (a result-affecting setting B
/// rejected, or a plan-source read after plan-only state B lacks).
const SESSION_DIVERGED: &str = "session diverged";

/// Skip kind of a read that shows a plan (EXPLAIN) or a plan-only variable's value while a
/// setting of it that B rejected is in effect (#749).
const REJECTED_SETTING: &str = "rejected setting in effect";

/// Skip kind of a read on a connection whose account's privilege rows were written directly
/// (no FLUSH PRIVILEGES since): Go's cache predates the write, B's background reload may not
/// (#749, executor/simple TestFlushPrivileges).
const PRIVILEGES_DIVERGED: &str = "privileges diverged";

/// Skip kind of a read of an INSTANCE-scope variable that a `SET GLOBAL` changed on A only.
const INSTANCE_SET: &str = "instance variable set on A";

/// After a session statement A ran: records in `diverged` the result-affecting variables it
/// set that B rejected, and forgets those it set on both sides or to the value B already has
/// (`agree`). Set back to DEFAULT on A, a
/// variable agrees again even if B rejected that too (B never changed it). The other
/// (plan-only) variables go to `plan_diverged` the same way: they change only where the last
/// plan came from. `SET GLOBAL` / `@@global.x` are not session statements
/// (`mysqltest::classify`): B rejecting one shows up as mismatches of later connections, not as
/// hidden reads.
fn track_divergence(
    diverged: &mut BTreeMap<String, (usize, String)>,
    plan_diverged: &mut BTreeMap<String, (usize, String)>,
    line: usize,
    sql: &str,
    b_failed: bool,
    agree: &BTreeSet<String>,
) {
    for (var, default) in mysqltest::session_vars(sql) {
        let map = if mysqltest::affects_results(&var) {
            &mut *diverged
        } else {
            &mut *plan_diverged
        };
        if b_failed && !default && !agree.contains(&var) {
            map.insert(var, (line, sql.to_string()));
        } else {
            map.remove(&var);
        }
    }
}

/// After a session statement A succeeded on: records a prepared statement name when B rejected its
/// `PREPARE`, and forgets it once a later `PREPARE` succeeds on both sides or `DEALLOCATE PREPARE`
/// / `DROP PREPARE` removes it on A.
fn track_prepared_divergence(
    prepared_diverged: &mut BTreeMap<String, (usize, String)>,
    line: usize,
    sql: &str,
    b_failed: bool,
) {
    if let Some((name, _)) = mysqltest::prepare_parts(sql) {
        if b_failed {
            prepared_diverged.insert(name, (line, sql.to_string()));
        } else {
            prepared_diverged.remove(&name);
        }
    } else if let Some(name) = mysqltest::deallocate_name(sql) {
        prepared_diverged.remove(&name);
    }
}

/// After a session statement A succeeded on: records user-defined variables (`@x`) whose
/// assignment (`SET @x =/ := ...` or `SELECT ... INTO @x`) B rejected or whose RHS read an
/// already-diverged user variable, and clears them once a later assignment succeeds on both sides
/// without reading any diverged user variable.
fn track_user_var_divergence(
    user_vars_diverged: &mut BTreeMap<String, UserVarDivergence>,
    line: usize,
    sql: &str,
    b_failed: bool,
) {
    for (var, rhs_reads) in mysqltest::user_var_assignments(sql) {
        if b_failed {
            user_vars_diverged.insert(
                var,
                UserVarDivergence {
                    line,
                    sql: sql.to_string(),
                    a_only: false,
                },
            );
        } else if let Some(src) = rhs_reads.iter().find_map(|r| user_vars_diverged.get(r)) {
            let a_only = src.a_only;
            user_vars_diverged.insert(
                var,
                UserVarDivergence {
                    line,
                    sql: sql.to_string(),
                    a_only,
                },
            );
        } else {
            user_vars_diverged.remove(&var);
        }
    }
}

/// After an A-only statement (`DO 1, @a:=1`, DML, or a skipped/rejected read) succeeded on A:
/// records every user variable it assigned as diverged (`a_only = true`).
fn track_a_only_user_vars(
    user_vars_diverged: &mut BTreeMap<String, UserVarDivergence>,
    line: usize,
    sql: &str,
) {
    for var in mysqltest::assigned_user_vars(sql) {
        user_vars_diverged.insert(
            var,
            UserVarDivergence {
                line,
                sql: sql.to_string(),
                a_only: true,
            },
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rows(v: &[&str]) -> Outcome {
        Outcome::Rows {
            columns: Vec::new(),
            rows: v.iter().map(|s| vec![s.to_string()]).collect(),
            warnings: 0,
        }
    }

    fn err(code: u16) -> Outcome {
        Outcome::Error {
            code,
            state: "HY000".into(),
            message: "m".into(),
        }
    }

    #[test]
    fn divergence() {
        let (mut d, mut p) = (BTreeMap::new(), BTreeMap::new());
        // Rejected plan-only setting: no result divergence, a plan-source one.
        track_divergence(
            &mut d,
            &mut p,
            1,
            "set tidb_cost_model_version = 2",
            true,
            &BTreeSet::new(),
        );
        assert!(d.is_empty());
        assert_eq!(p.keys().collect::<Vec<_>>(), ["tidb_cost_model_version"]);
        track_divergence(&mut d, &mut p, 1, "set names gbk", true, &BTreeSet::new());
        track_divergence(
            &mut d,
            &mut p,
            1,
            "set sql_mode = ''",
            true,
            &BTreeSet::new(),
        );
        assert_eq!(d.len(), 5);
        // Set on both sides again / back to DEFAULT (even if B rejects that too).
        track_divergence(
            &mut d,
            &mut p,
            1,
            "set names utf8mb4",
            false,
            &BTreeSet::new(),
        );
        assert_eq!(d.keys().collect::<Vec<_>>(), ["sql_mode"]);
        track_divergence(
            &mut d,
            &mut p,
            1,
            "set @@sql_mode = default",
            true,
            &BTreeSet::new(),
        );
        assert!(d.is_empty());
        track_divergence(&mut d, &mut p, 7, "use db1", true, &BTreeSet::new());
        assert_eq!(d["database"], (7, "use db1".to_string()));
        track_divergence(&mut d, &mut p, 1, "use db2", false, &BTreeSet::new());
        assert!(d.is_empty());
        track_divergence(
            &mut d,
            &mut p,
            1,
            "set tidb_cost_model_version = default",
            true,
            &BTreeSet::new(),
        );
        assert!(p.is_empty());
    }

    /// The W48 weekly (the week-48 run) shapes of #510: a plan-only variable B rejects hides
    /// the plan-source reads after it until it is set back; `rand_seed1/2` change results.
    #[test]
    fn plan_source_divergence() {
        let (mut d, mut p) = (BTreeMap::new(), BTreeMap::new());
        let sql = "set session tidb_opt_fix_control = '44262:ON'";
        track_divergence(&mut d, &mut p, 7, sql, true, &BTreeSet::new());
        assert!(d.is_empty());
        assert_eq!(p["tidb_opt_fix_control"], (7, sql.to_string()));
        assert!(mysqltest::reads_last_plan_source(
            "select @@last_plan_from_cache"
        ));
        assert!(mysqltest::reads_last_plan_source(
            "select @@session.last_plan_from_binding"
        ));
        assert!(!mysqltest::reads_last_plan_source("select * from t"));
        track_divergence(
            &mut d,
            &mut p,
            14,
            "set session tidb_opt_fix_control=DEFAULT",
            false,
            &BTreeSet::new(),
        );
        assert!(p.is_empty());
        track_divergence(
            &mut d,
            &mut p,
            201,
            "set @@rand_seed1=10000000,@@rand_seed2=1000000",
            true,
            &BTreeSet::new(),
        );
        assert_eq!(d.keys().collect::<Vec<_>>(), ["rand_seed1", "rand_seed2"]);
        assert!(p.is_empty());
    }

    /// #749: plan-only settings B rejects stay plan-only (EXPLAIN reads and the variable's
    /// own reads are skipped by the read path), the warning / error ones diverge results.
    #[test]
    fn warning_settings_diverge_results() {
        let (mut d, mut p) = (BTreeMap::new(), BTreeMap::new());
        track_divergence(
            &mut d,
            &mut p,
            3,
            "set tidb_cost_model_version=1",
            true,
            &BTreeSet::new(),
        );
        track_divergence(
            &mut d,
            &mut p,
            4,
            "set @@tidb_enable_vectorized_expression = off",
            true,
            &BTreeSet::new(),
        );
        assert_eq!(p.keys().collect::<Vec<_>>(), ["tidb_cost_model_version"]);
        assert_eq!(
            d.keys().collect::<Vec<_>>(),
            ["tidb_enable_vectorized_expression"]
        );
        track_divergence(
            &mut d,
            &mut p,
            5,
            "set @@tidb_enable_vectorized_expression = default",
            true,
            &BTreeSet::new(),
        );
        assert!(d.is_empty());
        // B already has the value A set (`set tidb_cost_model_version=2`, the default).
        let agree: BTreeSet<String> = ["tidb_cost_model_version".to_string()].into();
        track_divergence(
            &mut d,
            &mut p,
            6,
            "set tidb_cost_model_version=2",
            true,
            &agree,
        );
        assert!(p.is_empty());
    }

    fn j(
        a: &Outcome,
        b: &Outcome,
        ordered: bool,
        status_only: bool,
    ) -> (StmtOutcome, String, String) {
        let class = if ordered {
            StmtClass::Exact
        } else {
            StmtClass::Unordered
        };
        judge(
            &class,
            Observed::new(a, None),
            Observed::new(b, None),
            None,
            status_only,
        )
    }

    #[test]
    fn judges() {
        assert_eq!(
            j(&rows(&["1"]), &rows(&["1"]), true, false).0,
            StmtOutcome::Match
        );
        let (v, k, _) = j(&rows(&["1"]), &rows(&["2"]), false, false);
        assert_eq!((v, k.as_str()), (StmtOutcome::Mismatch, "rows"));
        let (v, k, _) = j(&rows(&["1", "2"]), &rows(&["2", "1"]), true, false);
        assert_eq!((v, k.as_str()), (StmtOutcome::Mismatch, "order"));
        assert_eq!(
            j(&rows(&["1"]), &rows(&["2"]), false, true).0,
            StmtOutcome::Match
        );
        // An unmarked 1235 is not "unsupported" (T1): A answered, so it is a mismatch.
        assert_eq!(
            j(&rows(&[]), &err(1235), false, false).0,
            StmtOutcome::Mismatch
        );
        let stub = Outcome::Error {
            code: 1235,
            state: "42000".into(),
            message: "This version of TiDB doesn't yet support 'x (blocked-by:D05.3)'".into(),
        };
        assert_eq!(
            j(&rows(&[]), &stub, false, false).0,
            StmtOutcome::Unsupported
        );
        assert_eq!(
            j(&rows(&[]), &err(1105), false, false).0,
            StmtOutcome::BError
        );
        assert_eq!(
            j(&err(1146), &err(1146), false, false).0,
            StmtOutcome::Match
        );
        let (v, k, _) = j(&err(1146), &err(1105), false, false);
        assert_eq!((v, k.as_str()), (StmtOutcome::Mismatch, "error"));
        let (v, k, _) = j(&err(1146), &rows(&[]), false, false);
        assert_eq!((v, k.as_str()), (StmtOutcome::Mismatch, "error"));
        // Same code, other message: different (the spec compares code, SQLSTATE and message).
        let other = Outcome::Error {
            code: 1146,
            state: "HY000".into(),
            message: "other".into(),
        };
        let (v, k, _) = j(&err(1146), &other, false, false);
        assert_eq!((v, k.as_str()), (StmtOutcome::Mismatch, "error"));
        // Even with the result log off (T4) errors compare in full.
        assert_eq!(j(&err(1146), &other, false, true).0, StmtOutcome::Mismatch);
        // Warnings: a different count is a mismatch of kind "warnings".
        let w = Outcome::Rows {
            columns: Vec::new(),
            rows: vec![vec!["1".into()]],
            warnings: 1,
        };
        let (v, k, _) = j(&rows(&["1"]), &w, false, false);
        assert_eq!((v, k.as_str()), (StmtOutcome::Mismatch, "warnings"));
    }

    #[test]
    fn ledger_rules_reads() {
        let mut l = Ledger::parse(
            "[[ruling]]\nid = \"R1\"\nplane = \"error\"\nlayer = \"integrationtest\"\n\
             unit = '^t$'\nstmt = '^select 1$'\napprover = \"zhigang-du\"\n\
             [[ruling]]\nid = \"R2\"\nplane = \"columns\"\nlayer = \"integrationtest\"\n\
             unit = '^t$'\nstmt = '^select 2$'\napprover = \"pending-owner\"\n\
             [[ruling]]\nid = \"R3\"\nplane = \"b_error\"\nlayer = \"integrationtest\"\n\
             unit = '^t$'\nstmt = '^select 3$'\ndetail = 'Unknown'\napprover = \"zhigang-du\"\n",
        )
        .unwrap();
        let mut a = |sql: &str, v: StmtOutcome, kind: &str, detail: &str| {
            apply_ledger(&mut l, "t", 1, sql, v, kind.to_string(), detail)
        };
        // Approved: ruled, still not a match.
        assert_eq!(
            a("select 1", StmtOutcome::Mismatch, "error", ""),
            (StmtOutcome::Ruled, "ruled:R1".to_string())
        );
        // Pending: suppresses nothing, but names itself.
        assert_eq!(
            a("select 2", StmtOutcome::Mismatch, "columns", ""),
            (
                StmtOutcome::Mismatch,
                "columns (pending ruling R2)".to_string()
            )
        );
        // Another plane: not covered.
        assert_eq!(
            a("select 1", StmtOutcome::Mismatch, "rows", "").0,
            StmtOutcome::Mismatch
        );
        // b_error, by message.
        assert_eq!(
            a(
                "select 3",
                StmtOutcome::BError,
                "1193",
                "Unknown system variable"
            )
            .0,
            StmtOutcome::Ruled
        );
        assert_eq!(
            a("select 3", StmtOutcome::BError, "1105", "other").0,
            StmtOutcome::BError
        );
        // A match is never touched.
        assert_eq!(
            a("select 1", StmtOutcome::Match, "", "").0,
            StmtOutcome::Match
        );
        assert_eq!((l.hits("R1"), l.hits("R2"), l.hits("R3")), (1, 1, 1));
    }

    #[test]
    fn rewrites() {
        let p = Pending {
            replace_regex: parse_replace_regex(r"/[0-9]+ Bytes/<num> Bytes/ /a\/b/c/").unwrap(),
            replace_column: parse_replace_column("2 <x>").unwrap(),
            ..Pending::default()
        };
        let mut o = Outcome::Rows {
            columns: Vec::new(),
            rows: vec![vec!["\"12 Bytes a/b\"".into(), "\"y\"".into()]],
            warnings: 0,
        };
        rewrite(&mut o, &p);
        let Outcome::Rows { rows, .. } = o else {
            panic!()
        };
        assert_eq!(
            rows[0],
            vec!["\"<num> Bytes c\"".to_string(), "<x>".to_string()]
        );
        assert_eq!(db_name("executor/aggregate"), "executor__aggregate");
        assert_eq!(tsv("a\tb\nc\\"), "a\\tb\\nc\\\\");
    }

    #[test]
    fn global_bindings_compare_by_content() {
        let row = |orig: &str, update: &str| {
            ["o", "b", "db", "enabled", "create", "u"]
                .iter()
                .map(|c| match *c {
                    "o" => orig.to_string(),
                    "u" => update.to_string(),
                    c => c.to_string(),
                })
                .collect::<Vec<_>>()
        };
        let answer = |rows: Vec<Vec<String>>| Outcome::Rows {
            columns: Vec::new(),
            rows,
            warnings: 0,
        };
        let a = binding_set(&answer(vec![row("q1", "t1"), row("q2", "t1")]));
        assert!(a.is_some());
        // The order does not matter; a replaced or missing binding does.
        assert_eq!(
            a,
            binding_set(&answer(vec![row("q2", "t1"), row("q1", "t1")]))
        );
        assert_ne!(
            a,
            binding_set(&answer(vec![row("q2", "t2"), row("q1", "t1")]))
        );
        assert_ne!(a, binding_set(&answer(vec![row("q1", "t1")])));
        assert_eq!(binding_set(&err(1235)), None);
    }

    #[test]
    fn bounded_global_sync_poll_helper() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        rt.block_on(async {
            // 1. Immediate sync returns true after 1 probe with no extra delay.
            let mut calls = 0usize;
            assert!(
                wait_until_global_synced(
                    &mut calls,
                    Duration::from_secs(1),
                    Duration::from_millis(50),
                    async |c| {
                        *c += 1;
                        Some(true)
                    },
                )
                .await
            );
            assert_eq!(calls, 1);

            // 2. Converges after transient false probes within timeout.
            let mut calls = 0usize;
            assert!(
                wait_until_global_synced(
                    &mut calls,
                    Duration::from_secs(1),
                    Duration::from_millis(5),
                    async |c| {
                        *c += 1;
                        Some(*c >= 3)
                    },
                )
                .await
            );
            assert_eq!(calls, 3);

            // 3. Unsupported / unreadable var (None) exits immediately without waiting.
            let mut calls = 0usize;
            let t0 = Instant::now();
            assert!(
                !wait_until_global_synced(
                    &mut calls,
                    Duration::from_secs(5),
                    Duration::from_millis(50),
                    async |c| {
                        *c += 1;
                        None
                    },
                )
                .await
            );
            assert_eq!(calls, 1);
            assert!(t0.elapsed() < Duration::from_secs(1));

            // 4. Never syncing stops once timeout elapses.
            let mut calls = 0usize;
            assert!(
                !wait_until_global_synced(
                    &mut calls,
                    Duration::from_millis(25),
                    Duration::from_millis(5),
                    async |c| {
                        *c += 1;
                        Some(false)
                    },
                )
                .await
            );
            assert!(calls >= 2);
        });
    }

    #[test]
    fn privilege_lag_detection() {
        let ok_rows = rows(&["1"]);
        let denied_1142 = err(1142);
        let denied_1044 = err(1044);
        let unsupported_1235 = err(1235);
        let missing_1146 = err(1146);

        // GRANT lag: A succeeded, B still denied -> retryable privilege lag.
        assert!(privilege_outcome_lagged(&ok_rows, &denied_1142));
        assert!(privilege_outcome_lagged(&ok_rows, &denied_1044));
        assert!(privilege_outcome_lagged(&ok_rows, &err(1141)));
        // REVOKE / DROP USER lag: A denied, B still succeeded on stale grant -> retryable privilege lag.
        assert!(privilege_outcome_lagged(&denied_1142, &ok_rows));
        assert!(privilege_outcome_lagged(&err(1141), &ok_rows));
        // SHOW GRANTS row-set lag right after GRANT/REVOKE, excluding 1235 unsupported.
        assert!(show_grants_outcome_lagged(
            true,
            &rows(&["g1", "g2"]),
            &rows(&["g1"])
        ));
        assert!(!show_grants_outcome_lagged(true, &ok_rows, &ok_rows));
        assert!(!show_grants_outcome_lagged(
            true,
            &ok_rows,
            &unsupported_1235
        ));
        assert!(!show_grants_outcome_lagged(
            false,
            &rows(&["g1", "g2"]),
            &rows(&["g1"])
        ));
        // Non-privilege errors (1235 unsupported, 1146 missing virtual table) and matching denials -> not lag.
        assert!(!privilege_outcome_lagged(&ok_rows, &unsupported_1235));
        assert!(!privilege_outcome_lagged(&ok_rows, &missing_1146));
        assert!(!privilege_outcome_lagged(&denied_1142, &denied_1142));
        assert!(!privilege_outcome_lagged(&ok_rows, &ok_rows));
    }

    #[test]
    fn hinted_session_binding_compares_rows_and_only_downgrades_1105_warning() {
        let bind_warn = vec![
            "\"Warning\"".to_string(),
            "\"1105\"".to_string(),
            "\"The system ignores the hints in the current query and uses the hints specified in the bindSQL: select /*+ use_index(`t` `idx_a`)*/ * from `test`.`t` where `a` > 1 and `a` < 10 order by `b`\"".to_string(),
        ];
        let other_warn = vec![
            "\"Warning\"".to_string(),
            "\"1292\"".to_string(),
            "\"Truncated incorrect DOUBLE value: 'x'\"".to_string(),
        ];
        let rows_with_warn = |v: &[&str], w: u16| Outcome::Rows {
            columns: Vec::new(),
            rows: v.iter().map(|s| vec![s.to_string()]).collect(),
            warnings: w,
        };

        // 1. Identical rows + Go's 1105 bindSQL hint warning under a matched A-only session binding
        //    -> downgraded to Skipped (`REJECTED_SETTING`).
        let oa_same = rows_with_warn(&["1", "2"], 1);
        let ob_same = rows_with_warn(&["1", "2"], 0);
        let wa_bind = vec![bind_warn.clone()];
        let wb_empty: Vec<Vec<String>> = Vec::new();
        let (v, kind, _, _) = judge_with_diffs(
            &StmtClass::Exact,
            Observed::new(&oa_same, Some(&wa_bind)),
            Observed::new(&ob_same, Some(&wb_empty)),
            None,
            false,
        );
        assert_eq!((v, kind.as_str()), (StmtOutcome::Mismatch, "warnings"));
        assert!(should_downgrade_hinted_session_binding_warning(
            v,
            &kind,
            true,
            Some(&wa_bind),
            Some(&wb_empty),
        ));

        // 2. Different rows under a matched A-only session binding (even with Go's 1105 warning!)
        //    -> MUST stay a `"rows"` Mismatch and never be hidden by the skip.
        let ob_diff_rows = rows_with_warn(&["1", "999"], 0);
        let (v_rows, kind_rows, _, _) = judge_with_diffs(
            &StmtClass::Exact,
            Observed::new(&oa_same, Some(&wa_bind)),
            Observed::new(&ob_diff_rows, Some(&wb_empty)),
            None,
            false,
        );
        assert_eq!(
            (v_rows, kind_rows.as_str()),
            (StmtOutcome::Mismatch, "rows")
        );
        assert!(!should_downgrade_hinted_session_binding_warning(
            v_rows,
            &kind_rows,
            true,
            Some(&wa_bind),
            Some(&wb_empty),
        ));

        // 3. Different warning (not 1105 bindSQL) under a matched binding -> stays Mismatch.
        let wa_other = vec![other_warn];
        assert!(!should_downgrade_hinted_session_binding_warning(
            StmtOutcome::Mismatch,
            "warnings",
            true,
            Some(&wa_other),
            Some(&wb_empty),
        ));

        // 4. Unmatched binding (`has_hinted_binding = false`) -> stays Mismatch.
        assert!(!should_downgrade_hinted_session_binding_warning(
            StmtOutcome::Mismatch,
            "warnings",
            false,
            Some(&wa_bind),
            Some(&wb_empty),
        ));
    }

    #[test]
    fn ignore_plan_cache_session_binding_warning_downgrade_only_hides_plan_cache_warn_diffs() {
        let ignore_pc_warn = vec![
            "\"Warning\"".to_string(),
            "\"1105\"".to_string(),
            "\"skip prepared plan-cache: ignore plan cache by binding\"".to_string(),
        ];
        let b_skip_pc_warn = vec![
            "\"Warning\"".to_string(),
            "\"1105\"".to_string(),
            "\"skip prepared plan-cache: '1' may be converted to INT\"".to_string(),
        ];
        let real_warn = vec![
            "\"Warning\"".to_string(),
            "\"1292\"".to_string(),
            "\"Truncated incorrect INTEGER value: 'x'\"".to_string(),
        ];

        // 1. A emits ignore_plan_cache binding warning, B emits 0 warnings (explainfor:404).
        assert!(should_downgrade_ignore_plan_cache_session_binding_warning(
            StmtOutcome::Mismatch,
            "warnings",
            true,
            Some(std::slice::from_ref(&ignore_pc_warn)),
            Some(&[]),
        ));

        // 2. A exits early with ignore_plan_cache binding warning; B enters plan cache and
        //    emits a downstream skip prepared plan-cache warning (plan_cache:832).
        assert!(should_downgrade_ignore_plan_cache_session_binding_warning(
            StmtOutcome::Mismatch,
            "warnings",
            true,
            Some(std::slice::from_ref(&ignore_pc_warn)),
            Some(std::slice::from_ref(&b_skip_pc_warn)),
        ));

        // 3. Same extra non-plan-cache warning on both A and B -> still downgraded.
        assert!(should_downgrade_ignore_plan_cache_session_binding_warning(
            StmtOutcome::Mismatch,
            "warnings",
            true,
            Some(&[ignore_pc_warn.clone(), real_warn.clone()]),
            Some(std::slice::from_ref(&real_warn)),
        ));

        // 4. B has an extra non-plan-cache warning -> MUST stay Mismatch.
        assert!(!should_downgrade_ignore_plan_cache_session_binding_warning(
            StmtOutcome::Mismatch,
            "warnings",
            true,
            Some(std::slice::from_ref(&ignore_pc_warn)),
            Some(std::slice::from_ref(&real_warn)),
        ));

        // 5. Row diff (kind != "warnings") -> MUST stay Mismatch.
        assert!(!should_downgrade_ignore_plan_cache_session_binding_warning(
            StmtOutcome::Mismatch,
            "rows",
            true,
            Some(std::slice::from_ref(&ignore_pc_warn)),
            Some(&[]),
        ));

        // 6. A did not emit the ignore_plan_cache binding warning -> MUST stay Mismatch.
        assert!(!should_downgrade_ignore_plan_cache_session_binding_warning(
            StmtOutcome::Mismatch,
            "warnings",
            true,
            Some(std::slice::from_ref(&b_skip_pc_warn)),
            Some(&[]),
        ));

        // 7. No active ignore_plan_cache binding -> MUST stay Mismatch.
        assert!(!should_downgrade_ignore_plan_cache_session_binding_warning(
            StmtOutcome::Mismatch,
            "warnings",
            false,
            Some(std::slice::from_ref(&ignore_pc_warn)),
            Some(&[]),
        ));
    }

    #[test]
    fn prepared_divergence_tracks_rejected_reprepare_and_deallocate() {
        let mut div = BTreeMap::new();

        // 1. PREPARE succeeds on both A and B -> not diverged.
        track_prepared_divergence(&mut div, 10, "PREPARE s1 FROM 'SELECT ?'", false);
        assert!(div.is_empty());

        // 2. Re-PREPARE of the same name fails on B (leaving stale s1 on B) -> marked diverged.
        track_prepared_divergence(&mut div, 20, "PREPARE `S1` FROM 'SELECT IF(?, 1, 0)'", true);
        assert_eq!(
            div.get("s1"),
            Some(&(20, "PREPARE `S1` FROM 'SELECT IF(?, 1, 0)'".to_string()))
        );

        // 3. Another prepared statement succeeding on both sides does not clear s1.
        track_prepared_divergence(&mut div, 25, "PREPARE s2 FROM 'SELECT 1'", false);
        assert!(div.contains_key("s1"));
        assert!(!div.contains_key("s2"));

        // 4. Later PREPARE of s1 succeeding on both sides clears the divergence.
        track_prepared_divergence(&mut div, 30, "PREPARE s1 FROM 'SELECT ? + 1'", false);
        assert!(div.is_empty());

        // 5. Rejected PREPARE followed by DEALLOCATE PREPARE / DROP PREPARE clears the entry
        //    even when B returns 8111 (b_failed = true) because s3 was never registered on B.
        track_prepared_divergence(&mut div, 40, "PREPARE s3 FROM 'SELECT SLEEP(?)'", true);
        assert!(div.contains_key("s3"));
        track_prepared_divergence(&mut div, 45, "DEALLOCATE PREPARE s3", true);
        assert!(div.is_empty());

        track_prepared_divergence(&mut div, 50, "PREPARE s4 FROM 'SELECT SLEEP(?)'", true);
        assert!(div.contains_key("s4"));
        track_prepared_divergence(&mut div, 55, "DROP PREPARE `S4`", true);
        assert!(div.is_empty());
    }

    #[test]
    fn user_var_divergence_tracks_rejected_set_and_select_into() {
        let mut div = BTreeMap::new();

        // 1. SET @x succeeds on both A and B -> not diverged.
        track_user_var_divergence(&mut div, 10, "SET @x = 1", false);
        assert!(div.is_empty());

        // 2. SET @x := NOW() fails on B -> marked diverged (case-insensitive, a_only = false).
        track_user_var_divergence(&mut div, 20, "SET @X := NOW()", true);
        assert_eq!(
            div.get("x"),
            Some(&UserVarDivergence {
                line: 20,
                sql: "SET @X := NOW()".to_string(),
                a_only: false,
            })
        );

        // 3. SELECT ... INTO @y failing on B marks @y too without clearing @x.
        track_user_var_divergence(&mut div, 25, "SELECT NOW() INTO @y", true);
        assert!(div.contains_key("x"));
        assert!(div.contains_key("y"));

        // 4. Subsequent SET @x = 2 succeeding on both sides clears @x only.
        track_user_var_divergence(&mut div, 30, "SET @x = 2", false);
        assert!(!div.contains_key("x"));
        assert!(div.contains_key("y"));

        // 5. A-only `DO 1, @a:=1` marks @a as diverged (`a_only = true`), propagating to
        //    `SET @b = @a` and clearing on `SET @a = 3, @b = @a`.
        track_a_only_user_vars(&mut div, 289, "do 1, @a:=1");
        assert_eq!(
            div.get("a"),
            Some(&UserVarDivergence {
                line: 289,
                sql: "do 1, @a:=1".to_string(),
                a_only: true,
            })
        );
        track_user_var_divergence(&mut div, 291, "SET @b = @a + 1", false);
        assert_eq!(
            div.get("b"),
            Some(&UserVarDivergence {
                line: 291,
                sql: "SET @b = @a + 1".to_string(),
                a_only: true,
            })
        );
        track_user_var_divergence(&mut div, 292, "SET @a = 3, @b = @a", false);
        assert!(!div.contains_key("a"));
        assert!(!div.contains_key("b"));
    }
}
