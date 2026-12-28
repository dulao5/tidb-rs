//! The divergence ledger (`docs/testing/rulings.toml`, spec `docs/testing/rulings.md`).
//!
//! A ruling is an accepted, user-visible difference between tidb-rs and Go TiDB. A comparator
//! mismatch (or a `b_error`) that a ruling's match rule covers is recorded as `ruled:<id>`:
//! still written to mismatches.jsonl and counted, never turned into a match. A ruling whose
//! approver is `pending-owner` suppresses nothing (the statement stays a mismatch, marked with
//! the ruling it would fall under). Every run writes `rulings-hits.tsv`, the hit count of each
//! matched ruling; the weekly audit (`scripts/check_rulings.py --audit`) fails a ruling with no
//! hit in the last N full runs.
//!
//! The file is read with a small parser for the TOML subset the ledger uses (tables
//! `[audit]` / `[[ruling]]`, `key = "basic string"`, `key = 'literal string'`, `key = 123`,
//! comments). `scripts/check_rulings.py` checks the schema with a full TOML parser and refuses
//! anything outside this subset, so both read the same thing.

use std::collections::BTreeMap;
use std::io::Write;
use std::path::Path;

use regex::Regex;

/// The ledger shipped with the repository.
pub const DEFAULT_PATH: &str = "docs/testing/rulings.toml";

/// The ledger as of this build (the default; `ab --rulings` reads another file).
pub const BUILT_IN: &str = include_str!("../../../docs/testing/rulings.toml");

/// The per-run hit counts, in the run's output directory.
pub const HITS_FILE: &str = "rulings-hits.tsv";

/// Approver value of a ruling that waits for the owner: it suppresses nothing.
pub const PENDING: &str = "pending-owner";

/// Planes the comparator reports (the integrationtest mismatch kinds, plus `b_error`, plus
/// `explain`: a rows / order / columns / metadata mismatch of an EXPLAIN / DESC statement).
pub const MATCHED_PLANES: &[&str] = &[
    "rows",
    "order",
    "columns",
    "metadata",
    "error",
    "warnings",
    "affected_rows",
    "shape",
    "b_error",
    "explain",
];

/// Test layers whose statements the runners match against the ledger.
pub const LAYERS: &[&str] = &["integrationtest", "workload", "tiflash"];

/// Maps a `--census-layer` name to the ruling ledger layer used by `Report::rule`.
pub fn ruling_layer_for_census(census_layer: &str) -> &'static str {
    if matches!(census_layer, "tiflash-fallback" | "tiflash-strict") {
        "tiflash"
    } else {
        "workload"
    }
}

/// One ruling the comparator can match.
#[derive(Debug)]
pub struct Ruling {
    pub id: String,
    pub plane: String,
    pub layer: String,
    unit: Regex,
    stmt: Regex,
    lines: Option<Vec<usize>>,
    detail: Option<Regex>,
    pub approved: bool,
}

impl Ruling {
    fn covers(
        &self,
        layer: &str,
        unit: &str,
        line: Option<usize>,
        sql: &str,
        kind: &str,
        detail: &str,
    ) -> bool {
        let plane_ok = match self.plane.as_str() {
            "explain" => {
                matches!(kind, "rows" | "order" | "columns" | "metadata") && is_explain(sql)
            }
            p => p == kind,
        };
        let line_ok = self
            .lines
            .as_ref()
            .is_none_or(|ls| line.is_some_and(|l| ls.contains(&l)));
        plane_ok
            && self.layer == layer
            && self.unit.is_match(unit)
            && line_ok
            && self.stmt.is_match(sql)
            && self.detail.as_ref().is_none_or(|d| d.is_match(detail))
    }
}

fn is_explain(sql: &str) -> bool {
    let head = sql
        .trim_start_matches(|c: char| c.is_whitespace() || c == '(')
        .split(|c: char| !c.is_ascii_alphabetic())
        .next()
        .unwrap_or("")
        .to_ascii_uppercase();
    matches!(head.as_str(), "EXPLAIN" | "DESC" | "DESCRIBE")
}

/// A ruling's match on one statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hit {
    pub id: String,
    /// Approved: the statement is `ruled:<id>`. Pending: it stays a mismatch.
    pub approved: bool,
}

impl Hit {
    /// The mismatch kind to record: `ruled:<id>`, or the kind with the pending ruling named.
    pub fn kind(&self, kind: &str) -> String {
        if self.approved {
            format!("ruled:{}", self.id)
        } else {
            format!("{kind} (pending ruling {})", self.id)
        }
    }
}

/// The ledger's matched rulings and their hit counts in this run.
#[derive(Debug, Default)]
pub struct Ledger {
    rulings: Vec<Ruling>,
    /// Ids of every ruling in the file (also those no test layer sees), for the hits file.
    pub all_ids: Vec<String>,
    hits: BTreeMap<String, u64>,
}

impl Ledger {
    pub fn load(path: &Path) -> Result<Ledger, String> {
        let src = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
        Ledger::parse(&src).map_err(|e| format!("{}: {e}", path.display()))
    }

    pub fn parse(src: &str) -> Result<Ledger, String> {
        let mut ledger = Ledger::default();
        for (n, t) in parse_tables(src)?.into_iter().enumerate() {
            if t.name != "ruling" {
                continue;
            }
            let get = |k: &str| t.fields.get(k).map(String::as_str);
            let id = get("id").ok_or(format!("ruling #{} has no id", n + 1))?;
            ledger.all_ids.push(id.to_string());
            let layer = get("layer").unwrap_or("none");
            if layer == "none" {
                continue;
            }
            if !LAYERS.contains(&layer) {
                return Err(format!("{id}: unknown layer {layer:?}"));
            }
            let plane = get("plane").ok_or(format!("{id}: no plane"))?;
            if !MATCHED_PLANES.contains(&plane) {
                return Err(format!(
                    "{id}: plane {plane:?} is not one the comparator reports"
                ));
            }
            let re = |k: &str| -> Result<Option<Regex>, String> {
                get(k)
                    .map(|p| Regex::new(p).map_err(|e| format!("{id}: {k}: {e}")))
                    .transpose()
            };
            let lines = match get("lines") {
                Some(raw) => {
                    if layer != "integrationtest" {
                        return Err(format!(
                            "{id}: lines is only allowed for layer = 'integrationtest'"
                        ));
                    }
                    Some(parse_lines(raw).map_err(|e| format!("{id}: lines: {e}"))?)
                }
                None => None,
            };
            let approver = get("approver").ok_or(format!("{id}: no approver"))?;
            ledger.rulings.push(Ruling {
                id: id.to_string(),
                plane: plane.to_string(),
                layer: layer.to_string(),
                unit: re("unit")?.ok_or(format!("{id}: no unit"))?,
                stmt: re("stmt")?.ok_or(format!("{id}: no stmt"))?,
                lines,
                detail: re("detail")?,
                approved: approver != PENDING,
            });
        }
        Ok(ledger)
    }

    /// The first ruling covering a mismatch (`kind` = the integrationtest mismatch kind, or
    /// `b_error`) of `sql` in `unit` (test file or workload template) of `layer`; counts the
    /// hit.
    pub fn rule(
        &mut self,
        layer: &str,
        unit: &str,
        sql: &str,
        kind: &str,
        detail: &str,
    ) -> Option<Hit> {
        self.rule_at(layer, unit, None, sql, kind, detail)
    }

    /// Like [`Self::rule`], passing the statement's 1-based line number in `unit` so rulings
    /// with a `lines = [...]` restriction match only those exact lines.
    pub fn rule_at(
        &mut self,
        layer: &str,
        unit: &str,
        line: Option<usize>,
        sql: &str,
        kind: &str,
        detail: &str,
    ) -> Option<Hit> {
        let r = self
            .rulings
            .iter()
            .find(|r| r.covers(layer, unit, line, sql, kind, detail))?;
        *self.hits.entry(r.id.clone()).or_default() += 1;
        Some(Hit {
            id: r.id.clone(),
            approved: r.approved,
        })
    }

    pub fn hits(&self, id: &str) -> u64 {
        self.hits.get(id).copied().unwrap_or(0)
    }

    /// `rulings-hits.tsv`: one row per matched ruling (`id`, `status`, `layer`, `hits`), zero
    /// hits included, so the audit can tell "no hit" from "not in the ledger then".
    pub fn write_hits(&self, path: &Path) -> Result<(), String> {
        let mut out = String::from("id\tstatus\tlayer\thits\n");
        for r in &self.rulings {
            let status = if r.approved { "approved" } else { PENDING };
            out.push_str(&format!(
                "{}\t{status}\t{}\t{}\n",
                r.id,
                r.layer,
                self.hits(&r.id)
            ));
        }
        std::fs::File::create(path)
            .and_then(|mut f| f.write_all(out.as_bytes()))
            .map_err(|e| format!("{}: {e}", path.display()))
    }
}

/// One `[name]` / `[[name]]` table of the file.
struct Table {
    name: String,
    fields: BTreeMap<String, String>,
}

/// The TOML subset of the ledger. Values are kept as strings (integers as written).
fn parse_tables(src: &str) -> Result<Vec<Table>, String> {
    let mut tables: Vec<Table> = Vec::new();
    for (i, raw) in src.lines().enumerate() {
        let n = i + 1;
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some(name) = line
            .strip_prefix("[[")
            .and_then(|l| l.strip_suffix("]]"))
            .or_else(|| line.strip_prefix('[').and_then(|l| l.strip_suffix(']')))
        {
            tables.push(Table {
                name: name.trim().to_string(),
                fields: BTreeMap::new(),
            });
            continue;
        }
        let (key, rest) = line
            .split_once('=')
            .ok_or(format!("line {n}: expected key = value"))?;
        let key = key.trim();
        if key.is_empty() || !key.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return Err(format!("line {n}: bad key {key:?}"));
        }
        let value = parse_value(rest.trim()).map_err(|e| format!("line {n}: {e}"))?;
        let t = tables
            .last_mut()
            .ok_or(format!("line {n}: key outside a table"))?;
        if t.fields.insert(key.to_string(), value).is_some() {
            return Err(format!("line {n}: duplicate key {key}"));
        }
    }
    Ok(tables)
}

fn parse_value(v: &str) -> Result<String, String> {
    if let Some(body) = v.strip_prefix('\'') {
        let end = body.find('\'').ok_or("unterminated literal string")?;
        trailing(&body[end + 1..])?;
        return Ok(body[..end].to_string());
    }
    if let Some(body) = v.strip_prefix('"') {
        let mut out = String::new();
        let mut chars = body.chars();
        while let Some(c) = chars.next() {
            match c {
                '"' => {
                    trailing(chars.as_str())?;
                    return Ok(out);
                }
                '\\' => match chars.next() {
                    Some('"') => out.push('"'),
                    Some('\\') => out.push('\\'),
                    Some('n') => out.push('\n'),
                    Some('t') => out.push('\t'),
                    other => return Err(format!("unsupported escape \\{other:?}")),
                },
                c => out.push(c),
            }
        }
        return Err("unterminated string".into());
    }
    if let Some(body) = v.strip_prefix('[') {
        let end = body.find(']').ok_or("unterminated array")?;
        trailing(&body[end + 1..])?;
        let inner = &body[..end];
        let _ = parse_lines(&format!("[{inner}]"))?;
        return Ok(format!("[{inner}]"));
    }
    let (num, rest) = v.split_once('#').unwrap_or((v, ""));
    let _ = rest;
    let num = num.trim();
    if !num.is_empty() && num.chars().all(|c| c.is_ascii_digit()) {
        return Ok(num.to_string());
    }
    Err(format!(
        "unsupported value {v:?} (strings, integers and positive integer arrays only)"
    ))
}

fn parse_lines(raw: &str) -> Result<Vec<usize>, String> {
    let inner = raw
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .ok_or_else(|| format!("expected integer array, got {raw:?}"))?;
    let mut out = Vec::new();
    for part in inner.split(',') {
        let s = part.trim();
        if s.is_empty() || !s.chars().all(|c| c.is_ascii_digit()) {
            return Err(format!("expected positive integer, got {s:?}"));
        }
        let n: usize = s
            .parse()
            .map_err(|e| format!("bad line number {s:?}: {e}"))?;
        if n == 0 {
            return Err("line numbers must be >= 1".into());
        }
        if out.contains(&n) {
            return Err(format!("duplicate line number {n}"));
        }
        out.push(n);
    }
    if out.is_empty() {
        return Err("array must not be empty".into());
    }
    Ok(out)
}

fn trailing(rest: &str) -> Result<(), String> {
    let rest = rest.trim();
    if rest.is_empty() || rest.starts_with('#') {
        Ok(())
    } else {
        Err(format!("unexpected text after the value: {rest:?}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LEDGER: &str = r#"
[audit]
runs = 4

[[ruling]]
id = "R90"
class = "divergence"
plane = "error"
layer = "integrationtest"
unit = '^executor/foo$'
stmt = '(?i)^select @@x'
detail = 'code A=1238 B=1193'
approver = "zhigang-du"

[[ruling]]
id = "R91"
plane = "columns"
layer = "integrationtest"
unit = '.'
stmt = "(?i)^select \\+"
approver = "pending-owner"   # waits for the owner

[[ruling]]
id = "R92"
plane = "explain"
layer = "workload"
unit = '^t$'
stmt = '.'
approver = "maintainer"

[[ruling]]
id = "R93"
plane = "behaviour"
layer = "none"
approver = "pending-owner"
"#;

    #[test]
    fn rules_and_counts() {
        let mut l = Ledger::parse(LEDGER).unwrap();
        assert_eq!(l.rulings.len(), 3);
        assert_eq!(l.all_ids, ["R90", "R91", "R92", "R93"]);
        let d = "error: code A=1238 B=1193; error: message ...";
        let hit = l.rule("integrationtest", "executor/foo", "SELECT @@x", "error", d);
        assert_eq!(
            hit.as_ref().map(|h| h.kind("error")).as_deref(),
            Some("ruled:R90")
        );
        // Another file, another plane, another detail, another layer: no ruling.
        assert_eq!(
            l.rule("integrationtest", "executor/bar", "SELECT @@x", "error", d),
            None
        );
        assert_eq!(
            l.rule("integrationtest", "executor/foo", "SELECT @@x", "rows", d),
            None
        );
        assert_eq!(
            l.rule(
                "integrationtest",
                "executor/foo",
                "SELECT @@x",
                "error",
                "x"
            ),
            None
        );
        assert_eq!(
            l.rule("workload", "executor/foo", "SELECT @@x", "error", d),
            None
        );
        // Pending: matched and counted, but it suppresses nothing.
        let p = l
            .rule("integrationtest", "a", "select +1", "columns", "")
            .unwrap();
        assert!(!p.approved);
        assert_eq!(p.kind("columns"), "columns (pending ruling R91)");
        // explain: only rows-like kinds of EXPLAIN / DESC statements.
        assert!(
            l.rule("workload", "t", "EXPLAIN SELECT 1", "rows", "")
                .is_some()
        );
        assert!(l.rule("workload", "t", "SELECT 1", "rows", "").is_none());
        assert!(l.rule("workload", "t", "desc t", "error", "").is_none());
        assert_eq!((l.hits("R90"), l.hits("R91"), l.hits("R92")), (1, 1, 1));
        let dir = std::env::temp_dir().join(format!("ab-rulings-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("rulings-hits.tsv");
        l.write_hits(&p).unwrap();
        assert_eq!(
            std::fs::read_to_string(&p).unwrap(),
            "id\tstatus\tlayer\thits\nR90\tapproved\tintegrationtest\t1\n\
             R91\tpending-owner\tintegrationtest\t1\nR92\tapproved\tworkload\t1\n"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn refuses_what_it_cannot_read() {
        for bad in [
            "[[ruling]]\nid = \"R1\"\nlayer = \"integrationtest\"\nplane = \"rows\"\nunit = '('\nstmt = 'x'\napprover = \"x\"",
            "[[ruling]]\nid = \"R1\"\nlayer = \"integrationtest\"\nplane = \"session\"\nunit = 'a'\nstmt = 'x'\napprover = \"x\"",
            "[[ruling]]\nid = \"R1\"\nlayer = \"unknown-layer\"\n",
            "[[ruling]]\nid = \"R1\"\nid = \"R2\"\n",
            "id = \"R1\"\n",
            "[[ruling]]\nid = [\"R1\"]\n",
            "[[ruling]]\nid = \"R1\" x\n",
        ] {
            assert!(Ledger::parse(bad).is_err(), "{bad}");
        }
    }

    /// The shipped ledger parses and every regex compiles (its schema is checked by
    /// scripts/check_rulings.py in CI).
    #[test]
    fn shipped_ledger_parses() {
        let l = Ledger::parse(BUILT_IN).unwrap();
        assert!(!l.all_ids.is_empty());
    }

    #[test]
    fn shipped_r48_and_r49_match_only_their_scoped_go_bugs() {
        let mut l = Ledger::parse(BUILT_IN).unwrap();

        // R48 (#665): exact Go SessionPlanCache unsafe-range warning on prepared BETWEEN ? AND ?
        let r48_detail = "warnings: count A=1 B=0; warnings: first differing row #0: \
            A=\"Warning\", \"1105\", \"skip plan-cache: plan rebuild failed, rebuild to get an unsafe range\" B=(none)";
        for (unit, sql) in [
            (
                "prepared_range",
                "SELECT c FROM sbtest1 WHERE id BETWEEN ? AND ?",
            ),
            (
                "prepared_pk_only",
                "SELECT id FROM sbtest1 WHERE id BETWEEN ? AND ?",
            ),
            (
                "simple_range",
                "SELECT c FROM sbtest1 WHERE id BETWEEN ? AND ?",
            ),
            (
                "sum_range",
                "SELECT SUM(k) FROM sbtest1 WHERE id BETWEEN ? AND ?",
            ),
            (
                "order_range",
                "SELECT c FROM sbtest1 WHERE id BETWEEN ? AND ? ORDER BY c",
            ),
            (
                "distinct_range",
                "SELECT DISTINCT c FROM sbtest1 WHERE id BETWEEN ? AND ? ORDER BY c",
            ),
        ] {
            let hit = l.rule("workload", unit, sql, "warnings", r48_detail);
            assert_eq!(
                hit.as_ref().map(|h| h.kind("warnings")).as_deref(),
                Some("ruled:R48"),
                "{unit}: {sql}"
            );
        }

        // Negative cases for R48: other warning text, count != 1/0, unfetched warnings,
        // non-range template, or wrong plane must NOT match.
        for bad_detail in [
            "warnings: count A=1 B=0; warnings: first differing row #0: A=\"Warning\", \"1292\", \"Truncated incorrect INTEGER value: '1x'\" B=(none)",
            "warnings: count A=1 B=0; warnings: first differing row #0: A=\"Warning\", \"1105\", \"skip prepared plan-cache: get a TableDual plan\" B=(none)",
            "warnings: count A=2 B=0; warnings: first differing row #0: A=\"Warning\", \"1105\", \"skip plan-cache: plan rebuild failed, rebuild to get an unsafe range\" B=(none)",
            "warnings: count A=0 B=1; warnings: first differing row #0: A=(none) B=\"Warning\", \"1105\", \"skip plan-cache: plan rebuild failed, rebuild to get an unsafe range\"",
            "warnings: count A=1 B=0; warnings: contents not fetched (a runner bug)",
            "warnings: count A=1 B=0",
        ] {
            assert_eq!(
                l.rule(
                    "workload",
                    "prepared_range",
                    "SELECT c FROM sbtest1 WHERE id BETWEEN ? AND ?",
                    "warnings",
                    bad_detail,
                ),
                None,
                "{bad_detail}"
            );
        }
        assert_eq!(
            l.rule(
                "workload",
                "point_select",
                "SELECT c FROM sbtest1 WHERE id=?",
                "warnings",
                r48_detail,
            ),
            None
        );
        assert_eq!(
            l.rule(
                "workload",
                "prepared_range",
                "SELECT c FROM sbtest1 WHERE id BETWEEN ? AND ?",
                "rows",
                r48_detail,
            ),
            None
        );

        // R49 (#666): Go DumpBinaryRow 1105 panic on prepared_type_change.sql:50
        let r49_detail = "B execute vs its prepare: col[0].type: prepare=VAR_STRING(253) execute=LONGLONG(8); \
            B execute vs its prepare: col[0].length: prepare=5 execute=20; \
            B execute vs its prepare: col[0].decimals: prepare=31 execute=0; \
            B execute vs its prepare: col[0].flags: prepare=0x0001[NOT_NULL] execute=0x0081[NOT_NULL|BINARY]; \
            B execute vs its prepare: col[0].charset: prepare=46(utf8mb4_bin) execute=63(binary); \
            A error 1105 (runtime error: index out of range [0] with length 0) vs B result set (1 cols, 1 rows)";
        let hit = l.rule(
            "workload",
            "prepared_type_change",
            "SELECT ? FROM DUAL ORDER BY RAND()",
            "shape",
            r49_detail,
        );
        assert_eq!(
            hit.as_ref().map(|h| h.kind("shape")).as_deref(),
            Some("ruled:R49")
        );

        // Negative cases for R49: other 1105 error, B failing instead of A, or other query.
        for bad_detail in [
            "A error 1105 (some other runtime error) vs B result set (1 cols, 1 rows)",
            "A result set (1 cols, 1 rows) vs B error 1105 (runtime error: index out of range [0] with length 0)",
        ] {
            assert_eq!(
                l.rule(
                    "workload",
                    "prepared_type_change",
                    "SELECT ? FROM DUAL ORDER BY RAND()",
                    "shape",
                    bad_detail,
                ),
                None,
                "{bad_detail}"
            );
        }
        assert_eq!(
            l.rule(
                "workload",
                "prepared_type_change",
                "SELECT ?, c FROM sbtest1 WHERE id=?",
                "shape",
                r49_detail,
            ),
            None
        );
    }

    /// R56 (#789, #756): Go's SessionPlanCache keeps a prepared batch point get's deduplicated
    /// handles in the cached plan, so the next EXECUTE warns "Handles length diff"; approved by
    /// the owner 2026-12-08, so the covered mismatches are `ruled:R56`. R48 and R56 do not match
    /// each other's warning text.
    #[test]
    fn shipped_r56_names_only_the_batch_point_get_handles_length_warning() {
        let mut l = Ledger::parse(BUILT_IN).unwrap();
        let r56_detail = "warnings: count A=1 B=0; warnings: first differing row #0: \
            A=\"Warning\", \"1105\", \"skip plan-cache: plan rebuild failed, rebuild to get an unsafe range, Handles length diff\" B=(none)";
        let r48_detail = "warnings: count A=1 B=0; warnings: first differing row #0: \
            A=\"Warning\", \"1105\", \"skip plan-cache: plan rebuild failed, rebuild to get an unsafe range\" B=(none)";
        let no_item_batch = |n: usize| {
            format!(
                "SELECT i_price, i_name, i_data, i_id FROM item WHERE i_id IN ({})",
                vec!["?"; n].join(", ")
            )
        };
        let mut covered = vec![(
            "prepared_range",
            "SELECT id, k FROM sbtest1 WHERE id IN (?, ?, ?)".to_string(),
        )];
        covered.extend((5..=15).map(|n| ("no_item_batch", no_item_batch(n))));
        for (unit, sql) in &covered {
            let hit = l.rule("workload", unit, sql, "warnings", r56_detail);
            assert_eq!(
                hit.as_ref().map(|h| h.kind("warnings")).as_deref(),
                Some("ruled:R56"),
                "{unit}: {sql}"
            );
            assert!(hit.unwrap().approved, "{unit}: approved by the owner");
            assert_eq!(
                l.rule("workload", unit, sql, "warnings", r48_detail),
                None,
                "{unit}: {sql}: R48's text without the suffix"
            );
        }
        assert_eq!(l.hits("R56"), covered.len() as u64);

        // Not covered: another arity or template, another plane, another warning or count.
        for (unit, sql) in [
            ("no_item_batch", no_item_batch(4)),
            ("no_item_batch", no_item_batch(16)),
            (
                "prepared_pk_only",
                "SELECT id FROM sbtest1 WHERE id IN (?, ?, ?)".to_string(),
            ),
            (
                "prepared_range",
                "SELECT c FROM sbtest1 WHERE id BETWEEN ? AND ?".to_string(),
            ),
        ] {
            assert_eq!(
                l.rule("workload", unit, &sql, "warnings", r56_detail),
                None,
                "{unit}: {sql}"
            );
        }
        let sql = "SELECT id, k FROM sbtest1 WHERE id IN (?, ?, ?)";
        assert_eq!(
            l.rule("workload", "prepared_range", sql, "rows", r56_detail),
            None
        );
        for bad_detail in [
            "warnings: count A=2 B=0; warnings: first differing row #0: A=\"Warning\", \"1105\", \"skip plan-cache: plan rebuild failed, rebuild to get an unsafe range, Handles length diff\" B=(none)",
            "warnings: count A=1 B=0; warnings: first differing row #0: A=\"Warning\", \"1105\", \"skip plan-cache: plan rebuild failed, rebuild to get an unsafe range, IndexValue length diff\" B=(none)",
            "warnings: count A=0 B=1; warnings: first differing row #0: A=(none) B=\"Warning\", \"1105\", \"skip plan-cache: plan rebuild failed, rebuild to get an unsafe range, Handles length diff\"",
        ] {
            assert_eq!(
                l.rule("workload", "prepared_range", sql, "warnings", bad_detail),
                None,
                "{bad_detail}"
            );
        }
        // R48's own statements keep R48.
        let hit = l.rule(
            "workload",
            "prepared_range",
            "SELECT c FROM sbtest1 WHERE id BETWEEN ? AND ?",
            "warnings",
            r48_detail,
        );
        assert_eq!(
            hit.as_ref().map(|h| h.kind("warnings")).as_deref(),
            Some("ruled:R48")
        );
    }

    #[test]
    fn shipped_r30_covers_only_the_table_denied_integrationtest_statements() {
        let mut l = Ledger::parse(BUILT_IN).unwrap();
        // Go answers 1143 (first column) or 1356 (inner view invalid), tidb-rs 1142 (table/view read checked first, R30).
        let d = "error: code A=1143 B=1142; error: message A=\"SELECT command denied ... for column 'user' in table 'user'\" B=\"...\"";
        let d_view = "error: code A=1356 B=1142; error: sqlstate A=HY000 B=42000; error: message A=\"View 'privilege__privileges.selectviewsecurity' references invalid table(s) or column(s) or function(s) or definer/invoker of view lack rights to use them\" B=\"SELECT command denied to user 'selectusr'@'localhost' for table 'selectviewsecurity'\"";
        for (unit, sql) in [
            (
                "executor/simple",
                "SELECT authentication_string FROM mysql.User WHERE User=\"testflush\" and Host=\"localhost\";",
            ),
            (
                "executor/simple",
                "SELECT user, host, user_attributes FROM mysql.user ORDER BY user;",
            ),
            (
                "privilege/privileges",
                "select * from privilege__privileges.t where id = 1;",
            ),
            (
                "privilege/privileges",
                "select * from privilege__privileges.selectviewsecurity;",
            ),
        ] {
            let hit = l.rule("integrationtest", unit, sql, "error", d);
            assert_eq!(
                hit.as_ref().map(|h| h.kind("error")).as_deref(),
                Some("ruled:R30"),
                "{unit}: {sql}"
            );
        }
        for view_sql in [
            "select * from privilege__privileges.selectviewsecurity",
            "select * from privilege__privileges.selectviewsecurity;",
        ] {
            let hit = l.rule(
                "integrationtest",
                "privilege/privileges",
                view_sql,
                "error",
                d_view,
            );
            assert_eq!(
                hit.as_ref().map(|h| h.kind("error")).as_deref(),
                Some("ruled:R30"),
                "{view_sql}"
            );
        }
        let sql = "select * from privilege__privileges.t where id = 1;";
        // Another code pair, another plane, another file or statement: not R30.
        for bad in [
            "error: code A=1143 B=1105; error: message ...",
            "error: code A=1142 B=1143; error: message ...",
            "error: code A=11430 B=1142",
            "error: code A=1356 B=1105; error: message ...",
            "error: code A=1142 B=1356; error: message ...",
            "error: code A=13560 B=1142",
        ] {
            assert_eq!(
                l.rule("integrationtest", "privilege/privileges", sql, "error", bad),
                None,
                "{bad}"
            );
        }
        assert_eq!(
            l.rule(
                "integrationtest",
                "privilege/privileges",
                "select * from privilege__privileges.selectviewsecurity where c = 1;",
                "error",
                d_view
            ),
            None
        );
        assert_eq!(
            l.rule("integrationtest", "privilege/privileges", sql, "rows", d),
            None
        );
        assert_eq!(
            l.rule("integrationtest", "executor/other", sql, "error", d),
            None
        );
        // Root reads of mysql.user pass today; a wrong denial there must not hide as R30.
        for (unit, sql) in [
            (
                "executor/simple",
                "SELECT authentication_string FROM mysql.User WHERE User=\"issue28534\";",
            ),
            (
                "privilege/privileges",
                "select authentication_string from mysql.user where user='test_encode_u';",
            ),
        ] {
            assert_eq!(
                l.rule("integrationtest", unit, sql, "error", d),
                None,
                "{unit}: {sql}"
            );
        }
        assert_eq!(
            l.rule(
                "integrationtest",
                "privilege/privileges",
                "update privilege__privileges.t set v = 2 where id = 1;",
                "error",
                d
            ),
            None
        );
    }

    #[test]
    fn shipped_r14_covers_only_prepare_last_plan_from_cache_hit_vs_miss() {
        let mut l = Ledger::parse(BUILT_IN).unwrap();
        let d = "1 row(s) only in A, e.g. (\"0\"); 1 row(s) only in B, e.g. (\"1\")";
        // Only the exact DEALLOCATE (31) and ADMIN FLUSH SESSION PLAN_CACHE (63, 65, 67) lines
        // match R14.
        for line in [31usize, 63, 65, 67] {
            let hit = l.rule_at(
                "integrationtest",
                "planner/core/tests/prepare/prepare",
                Some(line),
                "select @@last_plan_from_cache",
                "rows",
                d,
            );
            assert_eq!(
                hit.as_ref().map(|h| h.kind("rows")).as_deref(),
                Some("ruled:R14"),
                "line {line}"
            );
        }
        // Unlisted lines in the same file (plan-cache-disabled lines 92-120 such as 104,
        // charset/schema/uncacheable sections 144+/316+/461+, or missing line) must NOT be hidden.
        for line in [
            None,
            Some(27),
            Some(92),
            Some(104),
            Some(144),
            Some(316),
            Some(461),
        ] {
            assert_eq!(
                l.rule_at(
                    "integrationtest",
                    "planner/core/tests/prepare/prepare",
                    line,
                    "select @@last_plan_from_cache",
                    "rows",
                    d,
                ),
                None,
                "line {line:?}"
            );
        }
        // Reverse direction (cache miss on B when Go hit), other planes, other statements, and
        // other files must not be hidden by R14 even on a listed line.
        assert_eq!(
            l.rule_at(
                "integrationtest",
                "planner/core/tests/prepare/prepare",
                Some(31),
                "select @@last_plan_from_cache",
                "rows",
                "1 row(s) only in A, e.g. (\"1\"); 1 row(s) only in B, e.g. (\"0\")",
            ),
            None
        );
        assert_eq!(
            l.rule_at(
                "integrationtest",
                "planner/core/tests/prepare/prepare",
                Some(31),
                "select @@last_plan_from_cache",
                "metadata",
                d,
            ),
            None
        );
        assert_eq!(
            l.rule_at(
                "integrationtest",
                "planner/core/tests/prepare/prepare",
                Some(31),
                "select @@last_plan_from_binding",
                "rows",
                d,
            ),
            None
        );
        assert_eq!(
            l.rule_at(
                "integrationtest",
                "planner/core/plan_cache",
                Some(31),
                "select @@last_plan_from_cache",
                "rows",
                d,
            ),
            None
        );
    }

    #[test]
    fn shipped_r85_and_r117_match_only_their_line() {
        let mut l = Ledger::parse(BUILT_IN).unwrap();
        for (id, unit, line, sql, a, b) in [
            (
                "ruled:R85",
                "expression/builtin",
                1387,
                "select password(a) from t",
                "\"\"",
                "NULL",
            ),
            (
                "ruled:R117",
                "executor/explainfor",
                385,
                "select @@last_plan_from_cache",
                "\"1\"",
                "\"0\"",
            ),
        ] {
            let d = format!("1 row(s) only in A, e.g. ({a}); 1 row(s) only in B, e.g. ({b})");
            let swapped = format!("1 row(s) only in A, e.g. ({b}); 1 row(s) only in B, e.g. ({a})");
            let mut kind = |unit: &str, line, detail: &str| {
                l.rule_at("integrationtest", unit, line, sql, "rows", detail)
                    .map(|h| h.kind("rows"))
            };
            assert_eq!(kind(unit, Some(line), &d).as_deref(), Some(id));
            assert_eq!(kind(unit, Some(line + 1), &d), None);
            assert_eq!(kind(unit, None, &d), None);
            assert_eq!(kind("executor/other", Some(line), &d), None);
            assert_eq!(kind(unit, Some(line), &swapped), None);
        }
    }

    #[test]
    fn shipped_r121_matches_only_the_repeated_warning() {
        let mut l = Ledger::parse(BUILT_IN).unwrap();
        let sql = "execute stmt using @a1, @a2, @a3, @a4";
        let detail = |a, b, warning: &str| {
            format!(
                "warnings: count A={a} B={b}; warnings: first differing row #10: \
                 A=\"Warning\", \"1292\", \"{warning}\" B=(none)"
            )
        };
        let w = "Truncated incorrect DOUBLE value: 'JuvkBX7ykVux20zQlkwDK2DFelgn7'";
        let mut kind = |line, plane: &str, detail: &str| {
            l.rule_at(
                "integrationtest",
                "expression/plan_cache",
                Some(line),
                sql,
                plane,
                detail,
            )
            .map(|h| h.kind(plane))
        };
        let d = detail(9, 8, w);
        assert_eq!(kind(199, "warnings", &d).as_deref(), Some("ruled:R121"));
        assert_eq!(kind(200, "warnings", &d), None);
        assert_eq!(kind(199, "rows", &d), None);
        // Fewer warnings than today, or another warning missing, is a new difference.
        assert_eq!(kind(199, "warnings", &detail(9, 7, w)), None);
        let other = "Truncated incorrect DOUBLE value: 'x'";
        assert_eq!(kind(199, "warnings", &detail(9, 8, other)), None);
    }

    #[test]
    fn shipped_r122_matches_only_the_plan_made_again() {
        let mut l = Ledger::parse(BUILT_IN).unwrap();
        let sql = "select @@last_plan_from_cache";
        let mut kind = |line, a: &str, b: &str| {
            let d =
                format!("1 row(s) only in A, e.g. (\"{a}\"); 1 row(s) only in B, e.g. (\"{b}\")");
            l.rule_at(
                "integrationtest",
                "planner/core/plan_cache",
                Some(line),
                sql,
                "rows",
                &d,
            )
            .map(|h| h.kind("rows"))
        };
        assert_eq!(kind(589, "1", "0").as_deref(), Some("ruled:R122"));
        assert_eq!(kind(589, "0", "1"), None);
        assert_eq!(kind(590, "1", "0"), None);
    }

    #[test]
    fn shipped_r124_matches_only_the_length_go_lowers() {
        let mut l = Ledger::parse(BUILT_IN).unwrap();
        let sql = "select to_base64(title), to_base64(content) from papers";
        let mut kind = |line, detail: &str| {
            l.rule_at(
                "integrationtest",
                "expression/issues",
                Some(line),
                sql,
                "metadata",
                detail,
            )
            .map(|h| h.kind("metadata"))
        };
        let d = "col[1].length: A=67108864 B=1733056972";
        assert_eq!(kind(739, d).as_deref(), Some("ruled:R124"));
        assert_eq!(kind(741, d).as_deref(), Some("ruled:R124"));
        assert_eq!(kind(740, d), None);
        assert_eq!(kind(739, "col[1].length: A=67108864 B=1"), None);
        assert_eq!(kind(739, "col[0].length: A=67108864 B=1733056972"), None);
    }

    #[test]
    fn shipped_r75_matches_prepare_506_only() {
        let mut l = Ledger::parse(BUILT_IN).unwrap();
        let d = "warnings: count A=1 B=0; warnings: first differing row #0: \
            A=\"Warning\", \"1105\", \"skip plan-cache: plan rebuild failed, rebuild to get an unsafe range\" B=(none)";

        let hit = l.rule_at(
            "integrationtest",
            "planner/core/tests/prepare/prepare",
            Some(506),
            "execute s4 using @a4,@b4",
            "warnings",
            d,
        );
        assert_eq!(
            hit.as_ref().map(|h| h.kind("warnings")).as_deref(),
            Some("ruled:R75")
        );

        // Missing line or any other line in the same file must NOT match.
        for line in [None, Some(500), Some(504), Some(507)] {
            assert_eq!(
                l.rule_at(
                    "integrationtest",
                    "planner/core/tests/prepare/prepare",
                    line,
                    "execute s4 using @a4,@b4",
                    "warnings",
                    d,
                ),
                None,
                "line {line:?}"
            );
        }
        // Other statement, plane, detail, or unit must NOT match.
        assert_eq!(
            l.rule_at(
                "integrationtest",
                "planner/core/tests/prepare/prepare",
                Some(506),
                "execute s3 using @a4,@b4",
                "warnings",
                d,
            ),
            None
        );
        assert_eq!(
            l.rule_at(
                "integrationtest",
                "planner/core/tests/prepare/prepare",
                Some(506),
                "execute s4 using @a4,@b4",
                "rows",
                d,
            ),
            None
        );
        assert_eq!(
            l.rule_at(
                "integrationtest",
                "planner/core/tests/prepare/prepare",
                Some(506),
                "execute s4 using @a4,@b4",
                "warnings",
                "warnings: count A=0 B=1; warnings: first differing row #0: A=(none) B=\"Warning\", \"1105\", \"skip plan-cache: plan rebuild failed, rebuild to get an unsafe range\"",
            ),
            None
        );
        assert_eq!(
            l.rule_at(
                "integrationtest",
                "planner/core/plan_cache",
                Some(506),
                "execute s4 using @a4,@b4",
                "warnings",
                d,
            ),
            None
        );
    }

    #[test]
    fn shipped_r76_covers_only_tiflash_tpch_q22_triple_decimal_warning() {
        use crate::compare::{Observed, StmtClass, Verdict, compare, mismatch_kind};
        use crate::exec::{ColumnMeta, Outcome};

        assert_eq!(ruling_layer_for_census("tiflash-fallback"), "tiflash");
        assert_eq!(ruling_layer_for_census("tiflash-strict"), "tiflash");
        assert_eq!(ruling_layer_for_census("tpch-fallback"), "workload");
        assert_eq!(ruling_layer_for_census("tpch"), "workload");
        assert_eq!(ruling_layer_for_census("workload"), "workload");

        let mut l = Ledger::parse(BUILT_IN).unwrap();
        let q22 = "\
select cntrycode, count(*) as numcust, sum(c_acctbal) as totacctbal
from (
    select substring(c_phone from 1 for 2) as cntrycode, c_acctbal
    from customer
    where substring(c_phone from 1 for 2) in ('20', '40', '22', '30', '39', '42', '21')
      and c_acctbal > (
          select avg(c_acctbal) from customer
          where c_acctbal > 0.00
            and substring(c_phone from 1 for 2) in ('20', '40', '22', '30', '39', '42', '21')
      )
      and not exists (select * from orders where o_custkey = c_custkey)
) as custsale
group by cntrycode order by cntrycode";

        let col = ColumnMeta {
            name: "cntrycode".into(),
            org_name: String::new(),
            schema: "tpch".into(),
            table: "custsale".into(),
            org_table: String::new(),
            column_type: 253,
            length: 60,
            decimals: 31,
            flags: 0,
            charset: 46,
        };
        let rows_outcome = |rows: Vec<Vec<String>>, warnings: u16| Outcome::Rows {
            columns: vec![col.clone()],
            rows,
            warnings,
        };
        let dec_w = vec![
            "\"Warning\"".to_string(),
            "\"1292\"".to_string(),
            "\"Truncated incorrect DECIMAL value: '5001.433377'\"".to_string(),
        ];
        let same_rows = vec![vec!["\"20\"".to_string()]];

        // Positive: identical columns & rows, A has 3 copies of 1292 DECIMAL truncation, B has 1,
        // on both tiflash-strict and tiflash-fallback layers.
        let a_ok = rows_outcome(same_rows.clone(), 3);
        let b_ok = rows_outcome(same_rows.clone(), 1);
        let wa3 = vec![dec_w.clone(), dec_w.clone(), dec_w.clone()];
        let wb1 = vec![dec_w.clone()];
        let Verdict::Mismatch(diff_ok) = compare(
            &StmtClass::Ordered(vec![0]),
            Observed::new(&a_ok, Some(&wa3)),
            Observed::new(&b_ok, Some(&wb1)),
            None,
        ) else {
            panic!("expected warning mismatch");
        };
        let kind_ok = mismatch_kind(&a_ok, &b_ok, &diff_ok);
        assert_eq!(kind_ok, "warnings");
        let detail_ok = diff_ok.join("; ");
        for census_layer in ["tiflash-fallback", "tiflash-strict"] {
            let hit = l.rule(
                ruling_layer_for_census(census_layer),
                "select",
                q22,
                kind_ok,
                &detail_ok,
            );
            assert_eq!(
                hit.as_ref().map(|h| h.kind(kind_ok)).as_deref(),
                Some("ruled:R76"),
                "{census_layer}: {detail_ok}"
            );
        }

        // The prepared protocol: the same with the plan cache's warning in front (A=4 B=2). Go's two
        // extra warnings must both repeat the DECIMAL warning of B.
        let skip_w = vec![
            "\"Warning\"".to_string(),
            "\"1105\"".to_string(),
            "\"skip prepared plan-cache: query has uncorrelated sub-queries is un-cacheable\""
                .to_string(),
        ];
        let other_dec_w = vec![
            "\"Warning\"".to_string(),
            "\"1292\"".to_string(),
            "\"Truncated incorrect DECIMAL value: '1.5'\"".to_string(),
        ];
        let (s, w, o) = (&skip_w, &dec_w, &other_dec_w);
        for (wa, wb, want) in [
            (vec![s, w, w, w], vec![s, w], Some("ruled:R76")),
            (vec![s, w, w, s], vec![s, w], None),
            (vec![s, w, w, o], vec![s, w], None),
            (vec![s, w, o, o], vec![s, w], None),
            (vec![s, w, s, s], vec![s, w], None),
            (vec![w, w, w, w], vec![s, w], None),
            (vec![s, w, w], vec![s, w], None),
            (vec![s, w, w, w, w], vec![s, w], None),
        ] {
            let wa: Vec<_> = wa.into_iter().cloned().collect();
            let wb: Vec<_> = wb.into_iter().cloned().collect();
            let a = rows_outcome(same_rows.clone(), wa.len() as u16);
            let b = rows_outcome(same_rows.clone(), wb.len() as u16);
            let Verdict::Mismatch(d) = compare(
                &StmtClass::Ordered(vec![0]),
                Observed::new(&a, Some(&wa)),
                Observed::new(&b, Some(&wb)),
                None,
            ) else {
                panic!();
            };
            let k = mismatch_kind(&a, &b, &d);
            let detail = d.join("; ");
            for (layer, want) in [("tiflash", want), ("workload", None)] {
                let hit = l.rule(layer, "select", q22, k, &detail);
                assert_eq!(
                    hit.as_ref().map(|h| h.kind(k)).as_deref(),
                    want,
                    "{layer}: {detail}"
                );
            }
        }

        // Negative 1: non-tiflash layers (e.g. tpch without TiFlash, workload, integrationtest).
        for layer in ["workload", "integrationtest"] {
            assert_eq!(
                l.rule(layer, "select", q22, kind_ok, &detail_ok),
                None,
                "{layer}"
            );
        }

        // Negative 2: other queries (different TPC-H query or unrelated customer select).
        for other_sql in [
            "select l_returnflag, count(*) from lineitem group by l_returnflag",
            "select c_acctbal from customer where c_acctbal > 5001.433377",
        ] {
            assert_eq!(
                l.rule("tiflash", "select", other_sql, kind_ok, &detail_ok),
                None,
                "{other_sql}"
            );
        }

        // Negative 3: wrong unit.
        assert_eq!(l.rule("tiflash", "insert", q22, kind_ok, &detail_ok), None);

        // Negative 4: wrong repeat counts (2 vs 1, 4 vs 1, 3 vs 0, 3 vs 2, 1 vs 3).
        for (na, nb) in [(2u16, 1u16), (4, 1), (3, 0), (3, 2), (1, 3)] {
            let a = rows_outcome(same_rows.clone(), na);
            let b = rows_outcome(same_rows.clone(), nb);
            let wa = vec![dec_w.clone(); na as usize];
            let wb = vec![dec_w.clone(); nb as usize];
            let Verdict::Mismatch(d) = compare(
                &StmtClass::Ordered(vec![0]),
                Observed::new(&a, Some(&wa)),
                Observed::new(&b, Some(&wb)),
                None,
            ) else {
                panic!();
            };
            let k = mismatch_kind(&a, &b, &d);
            assert_eq!(
                l.rule("tiflash", "select", q22, k, &d.join("; ")),
                None,
                "count A={na} B={nb}"
            );
        }

        // Negative 5: different warning code/text (even repeated 3x vs 1x).
        for bad_w in [
            vec![
                "\"Warning\"".to_string(),
                "\"1292\"".to_string(),
                "\"Truncated incorrect DOUBLE value: 'abc'\"".to_string(),
            ],
            vec![
                "\"Warning\"".to_string(),
                "\"1105\"".to_string(),
                "\"other warning\"".to_string(),
            ],
        ] {
            let wa = vec![bad_w.clone(); 3];
            let wb = vec![bad_w];
            let Verdict::Mismatch(d) = compare(
                &StmtClass::Ordered(vec![0]),
                Observed::new(&a_ok, Some(&wa)),
                Observed::new(&b_ok, Some(&wb)),
                None,
            ) else {
                panic!();
            };
            let k = mismatch_kind(&a_ok, &b_ok, &d);
            assert_eq!(l.rule("tiflash", "select", q22, k, &d.join("; ")), None);
        }

        // Negative 6: A's 3rd warning differs from the first two (not uniform repetition).
        let other_w = vec![
            "\"Warning\"".to_string(),
            "\"1265\"".to_string(),
            "\"Data truncated\"".to_string(),
        ];
        let wa_mixed = vec![dec_w.clone(), dec_w.clone(), other_w];
        let Verdict::Mismatch(d_mixed) = compare(
            &StmtClass::Ordered(vec![0]),
            Observed::new(&a_ok, Some(&wa_mixed)),
            Observed::new(&b_ok, Some(&wb1)),
            None,
        ) else {
            panic!();
        };
        let k_mixed = mismatch_kind(&a_ok, &b_ok, &d_mixed);
        assert_eq!(
            l.rule("tiflash", "select", q22, k_mixed, &d_mixed.join("; ")),
            None
        );

        // Negative 7: rows also differ alongside the 3x vs 1x warning -> plane is "rows", not "warnings".
        let b_bad_rows = rows_outcome(vec![vec!["\"21\"".to_string()]], 1);
        let Verdict::Mismatch(d_rows) = compare(
            &StmtClass::Ordered(vec![0]),
            Observed::new(&a_ok, Some(&wa3)),
            Observed::new(&b_bad_rows, Some(&wb1)),
            None,
        ) else {
            panic!();
        };
        let k_rows = mismatch_kind(&a_ok, &b_bad_rows, &d_rows);
        assert_eq!(k_rows, "rows");
        assert_eq!(
            l.rule("tiflash", "select", q22, k_rows, &d_rows.join("; ")),
            None
        );
    }
}
