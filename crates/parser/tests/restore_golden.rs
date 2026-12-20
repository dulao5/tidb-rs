//! Restore-golden test: every case of TiDB's parser_test.go that falls fully inside the
//! hand-ported subset must restore byte-identically to the expected `Restore()` text, and (as in
//! Go's `RunRestoreTest`) the restored text must parse again and restore to the same text.
mod common;

use tidb_parser::{ParseOptions, ast::Stmt, parse};

/// Known mismatches, by source text. Each needs a reason.
const ALLOWLIST: &[(&str, &str)] = &[(
    // parser_test.go:2468 `{"select 111 as \xd6\xf7", true, "SELECT 111 AS `??`"}`
    "select 111 as \u{d6}\u{f7}",
    "the Go case feeds the raw latin1 bytes D6 F7 (invalid UTF-8), which TiDB restores as `??`; \
     a &str cannot hold them, so the corpus carries the code points U+00D6 U+00F7 instead, \
     which we restore unchanged",
)];

/// Number of cases fully inside the ported subset at the time of the port; it may only grow as
/// more actions are ported.
const MIN_COVERED: usize = 1176;

fn restore_all(stmts: &[Stmt]) -> Result<String, String> {
    let mut out = String::new();
    for (i, s) in stmts.iter().enumerate() {
        if i != 0 {
            out.push_str("; ");
        }
        s.restore(&mut out)?;
    }
    Ok(out)
}

#[test]
fn restore_matches_tidb() {
    let cases: Vec<_> = common::default_mode()
        .into_iter()
        .filter(|c| c.ok && c.restore.is_some())
        .collect();
    let (mut covered, mut unported) = (0, 0);
    let mut mismatches = Vec::new();
    let mut unstable = Vec::new();
    // First unported production hit by each uncovered case, to prioritise the porting work.
    let mut buckets: std::collections::BTreeMap<String, usize> = Default::default();
    for c in &cases {
        let opts = ParseOptions {
            window_functions: c.window,
            ..Default::default()
        };
        let out = parse(&c.src, &opts).unwrap_or_else(|e| panic!("{:?}: {e}", c.src));
        // Err = the statement touches a production that is still a placeholder.
        let got = match restore_all(&out.stmts) {
            Ok(got) => got,
            Err(why) => {
                unported += 1;
                *buckets.entry(why).or_default() += 1;
                continue;
            }
        };
        covered += 1;
        let want = c.restore.as_deref().unwrap();
        if got != want {
            mismatches.push((c.src.clone(), want.to_string(), got));
            continue;
        }
        // Round trip: the restored text parses and restores to itself.
        let again = parse(&got, &opts)
            .map_err(|e| e.to_string())
            .and_then(|o| restore_all(&o.stmts));
        if again.as_deref() != Ok(got.as_str()) {
            unstable.push(format!(
                "src : {}
restored: {got}
again   : {again:?}",
                c.src
            ));
        }
    }
    eprintln!(
        "cases with expected restore: {}, inside ported subset: {covered}, \
         touching unported productions: {unported}, mismatches: {}",
        cases.len(),
        mismatches.len()
    );
    let mut top: Vec<_> = buckets.into_iter().collect();
    top.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    for (why, n) in top.iter().take(40) {
        eprintln!("  {n:>4}  {why}");
    }
    let unexpected: Vec<_> = mismatches
        .iter()
        .filter(|(src, ..)| !ALLOWLIST.iter().any(|(a, _)| a == src))
        .map(|(src, want, got)| format!("src : {src}\nwant: {want}\ngot : {got}"))
        .collect();
    assert!(
        unexpected.is_empty(),
        "restore mismatches:\n{}",
        unexpected.join("\n\n")
    );
    assert!(
        unstable.is_empty(),
        "restored text does not round-trip:\n{}",
        unstable.join("\n\n")
    );
    for (src, _) in ALLOWLIST {
        assert!(
            mismatches.iter().any(|(s, ..)| s == src),
            "allowlisted case now restores correctly (or vanished), remove it: {src:?}"
        );
    }
    assert!(
        covered >= MIN_COVERED,
        "only {covered} cases inside the ported subset"
    );
}

#[test]
fn admin_show_parse_and_restore() {
    let cases = [
        ("admin show ddl", "ADMIN SHOW DDL"),
        ("admin show ddl jobs", "ADMIN SHOW DDL JOBS"),
        ("admin show ddl jobs 20", "ADMIN SHOW DDL JOBS 20"),
        (
            "admin show ddl jobs where job_id > 1",
            "ADMIN SHOW DDL JOBS WHERE `job_id`>1",
        ),
        (
            "admin show ddl jobs 5 where job_type = 'create table'",
            "ADMIN SHOW DDL JOBS 5 WHERE `job_type`=_UTF8MB4'create table'",
        ),
        (
            "admin show ddl job queries 1, 2, 3",
            "ADMIN SHOW DDL JOB QUERIES 1, 2, 3",
        ),
        (
            "admin show ddl job queries limit 5",
            "ADMIN SHOW DDL JOB QUERIES LIMIT 0, 5",
        ),
        (
            "admin show ddl job queries limit 5, 10",
            "ADMIN SHOW DDL JOB QUERIES LIMIT 5, 10",
        ),
        (
            "admin show ddl job queries limit 3 offset 2",
            "ADMIN SHOW DDL JOB QUERIES LIMIT 2, 3",
        ),
        ("admin show bdr role", "ADMIN SHOW BDR ROLE"),
    ];
    let opts = ParseOptions::default();
    for (src, want) in cases {
        let out = parse(src, &opts).unwrap_or_else(|e| panic!("{src}: {e}"));
        assert_eq!(out.stmts.len(), 1, "{src}");
        assert!(
            matches!(out.stmts[0], Stmt::Admin(_)),
            "expected Stmt::Admin for {src}, got {:?}",
            out.stmts[0]
        );
        let got = restore_all(&out.stmts).unwrap_or_else(|e| panic!("{src}: {e}"));
        assert_eq!(got, want, "restore mismatch for {src}");
    }
    // Non-read-only ADMIN statements must stay Stmt::Unported so existing callers are unaffected.
    for unported in [
        "ADMIN FLUSH SESSION PLAN_CACHE",
        "ADMIN CANCEL DDL JOBS 1",
        "ADMIN CHECKSUM TABLE t",
    ] {
        let out = parse(unported, &opts).unwrap_or_else(|e| panic!("{unported}: {e}"));
        assert!(
            matches!(out.stmts[0], Stmt::Unported { .. }),
            "expected Stmt::Unported for {unported}, got {:?}",
            out.stmts[0]
        );
    }
}
