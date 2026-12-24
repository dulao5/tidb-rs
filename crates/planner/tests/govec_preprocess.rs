//! Replays the govec `preprocess` vectors (tidb-rs-tracker `govec/domains/preprocess.go`):
//! block D09.0, the VS1-10 part of `preprocess.go` — the SELECT checks of
//! `preprocess_test.go` `TestValidator` and more — against Go TiDB v8.5.8.
//!
//! Records whose Rust result is a boundary stub (`blocked-by:<block>`: the InfoSchema here
//! has no tables, and a table that is not found needs the privilege check of D04.1) are
//! counted as blocked
//! (constitution §7.3); the count per block is pinned below, so a stub that starts answering
//! for records it should not cannot stay green. A record Go parses must parse in Rust. Every
//! other record must match Go's error code and message (or Go's success).

use std::collections::BTreeMap;
use std::io::Read;

use serde_json::{Value, json};
use std::sync::Arc;
use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_parser::{ParseOptions, parse};

use tidb_model::TableInfo;
use tidb_parser::model::CIStr;
use tidb_planner::core::plan_cache_utils::InfoSchemaLookup;
use tidb_planner::core::preprocess::{
    InfoSchemaHandle, PreprocessOpt, PreprocessorReturn, in_prepare, preprocess,
    with_preprocessor_return,
};
use tidb_planner::core::resolve::new_node_w;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};

/// The number of records answered by each boundary stub (the 4 TABLESAMPLE records,
/// blocked by D02.2 before the table sample was ported, now match Go).
const EXPECTED_BLOCKED: [(&str, usize); 0] = [];

const GO_TARGET: &str = if cfg!(target_arch = "x86_64") {
    "amd64"
} else if cfg!(target_arch = "aarch64") {
    "arm64"
} else {
    "unsupported"
};

/// The generator's InfoSchema by name only: `test.t` and `test.person` exist and are public
/// (the preprocessor reads no columns; its InfoSchema version is 0, so the metadata lock is
/// skipped as in Go); a table that is not found stops at the privilege check (D04.1).
struct GeneratorTables;

impl InfoSchemaLookup for GeneratorTables {
    fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
        if schema.l == "test" && (table.l == "t" || table.l == "person") {
            return Ok(Arc::new(TableInfo {
                name: table.clone(),
                state: tidb_model::StatePublic,
                ..Default::default()
            }));
        }
        Err(
            tidb_infoschema::error::ErrTableNotExists.fast_gen_by_args(vec![
                tidb_base::gofmt::Arg::from(schema.o.clone()),
                tidb_base::gofmt::Arg::from(table.o.clone()),
            ]),
        )
    }
    fn table_by_id(&self, _: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        Ok(None)
    }
    fn schema_name_by_id(&self, _: i64) -> Option<CIStr> {
        None
    }
    fn schema_meta_version(&self) -> i64 {
        0
    }
    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(GeneratorTables)
    }
}

struct Acc;

impl GlobalVarAccessor for Acc {
    fn get_global_sys_var(&self, _: &str) -> Result<String, Error> {
        Ok(String::new())
    }
    fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
        Ok(())
    }
    fn get_tidb_table_value(&self, _: &str) -> Result<String, Error> {
        Ok(String::new())
    }
    fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
        Ok(())
    }
}

enum Outcome {
    Value(Value),
    Unparsed,
    Blocked(String),
}

fn run(sql: &str, prepare: bool) -> Outcome {
    let Ok(out) = parse(sql, &ParseOptions::default()) else {
        return Outcome::Unparsed;
    };
    let Some(mut stmt) = out.stmts.into_iter().next() else {
        return Outcome::Unparsed;
    };
    let mut vars = SessionVars::new(Box::new(Acc));
    vars.current_db = "test".to_string();
    let mut node = new_node_w(&mut stmt);
    let mut opts: Vec<PreprocessOpt> = Vec::new();
    if prepare {
        opts.push(Box::new(in_prepare));
    }
    opts.push(with_preprocessor_return(PreprocessorReturn {
        info_schema: Some(InfoSchemaHandle(Arc::new(GeneratorTables))),
        ..Default::default()
    }));
    let (_, res) = preprocess(&mut vars, &mut node, opts);
    match res {
        Ok(()) => Outcome::Value(Value::Null),
        Err(e) => {
            if let Some(b) = blocked_by(&e) {
                return Outcome::Blocked(b.to_string());
            }
            Outcome::Value(json!({"code": e.code(), "msg": String::from_utf8_lossy(&e.error())}))
        }
    }
}

#[test]
fn govec_preprocess() {
    let path = format!(
        "{}/tests/vectors/v8.5.8/{GO_TARGET}/preprocess.jsonl.gz",
        env!("CARGO_MANIFEST_DIR")
    );
    let mut gz = flate2::read::GzDecoder::new(std::fs::File::open(&path).expect("vectors"));
    let mut text = String::new();
    gz.read_to_string(&mut text).unwrap();
    let mut lines = text.lines();
    let header: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(header["domain"], "preprocess");
    let (mut matched, mut unparsed, mut fails) = (0, Vec::new(), Vec::new());
    let mut blocked: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut n = 0;
    for line in lines {
        n += 1;
        let rec: Value = serde_json::from_str(line).unwrap();
        let sql = rec["args"][0].as_str().unwrap();
        if rec["out"].get("parse").is_some() {
            // Go does not parse it either: nothing to compare.
            continue;
        }
        match run(sql, rec["args"][1].as_bool().unwrap()) {
            Outcome::Unparsed => unparsed.push(sql.to_string()),
            Outcome::Blocked(b) => blocked.entry(b).or_default().push(sql.to_string()),
            Outcome::Value(got) if got == rec["out"] => matched += 1,
            Outcome::Value(got) => fails.push(format!("{line}\n    got {got}")),
        }
    }
    assert_eq!(n as u64, header["records"].as_u64().unwrap());
    eprintln!(
        "preprocess: {matched} matched, {} blocked ({}), {} not parsed by the Rust parser",
        blocked.values().map(Vec::len).sum::<usize>(),
        blocked
            .iter()
            .map(|(b, v)| format!("{b}: {}", v.len()))
            .collect::<Vec<_>>()
            .join(", "),
        unparsed.len()
    );
    assert!(
        fails.is_empty(),
        "{} of {n} records differ:\n{}",
        fails.len(),
        fails.join("\n")
    );
    assert!(
        unparsed.is_empty(),
        "Go parses, Rust does not: {unparsed:?}"
    );
    // The records each boundary stub answers today; change with the stub (and the vectors).
    let counts: BTreeMap<&str, usize> =
        blocked.iter().map(|(b, v)| (b.as_str(), v.len())).collect();
    assert_eq!(
        counts,
        BTreeMap::from(EXPECTED_BLOCKED),
        "blocked records: {blocked:?}"
    );
}

#[test]
fn preprocess_lock_clause_tables() {
    use tidb_base::dbterror::plannererrors::ErrUnknownTable;
    use tidb_parser::ast::Stmt;

    let run_lock = |sql: &str| {
        let mut stmts = parse(sql, &ParseOptions::default()).expect("parse");
        let mut stmt = stmts.stmts.pop().unwrap();
        let mut vars = SessionVars::new(Box::new(Acc));
        vars.current_db = "test".into();
        let mut node_w = new_node_w(&mut stmt);
        let ctx = node_w.get_resolve_context();
        let opt = with_preprocessor_return(PreprocessorReturn {
            info_schema: Some(InfoSchemaHandle(Arc::new(GeneratorTables))),
            ..Default::default()
        });
        let (_ret, res) = preprocess(&mut vars, &mut node_w, vec![opt]);
        let warnings: Vec<String> = vars
            .stmt_ctx()
            .get_warnings()
            .into_iter()
            .map(|w| w.err.to_string())
            .collect();
        (res, warnings, stmt, ctx)
    };

    // 1. Unaliased table in FOR UPDATE OF
    let (res, warns, stmt, ctx) = run_lock("SELECT * FROM t FOR UPDATE OF t");
    assert!(res.is_ok(), "unexpected err: {res:?}");
    assert!(warns.is_empty(), "unexpected warnings: {warns:?}");
    if let Stmt::Select(sel) = &stmt {
        let lock_tn = &sel.lock_info.as_ref().unwrap().tables[0];
        assert!(!lock_tn.is_alias);
        let tw = ctx.lock().get_table_name(lock_tn).cloned().unwrap();
        assert_eq!(tw.table_info.name.l, "t");
    } else {
        panic!("expected Select");
    }

    // 2. Aliased table referenced by alias
    let (res, warns, stmt, ctx) = run_lock("SELECT * FROM t AS a FOR UPDATE OF a");
    assert!(res.is_ok(), "unexpected err: {res:?}");
    assert!(warns.is_empty(), "unexpected warnings: {warns:?}");
    if let Stmt::Select(sel) = &stmt {
        let lock_tn = &sel.lock_info.as_ref().unwrap().tables[0];
        assert!(lock_tn.is_alias);
        let tw = ctx.lock().get_table_name(lock_tn).cloned().unwrap();
        assert_eq!(tw.table_info.name.l, "t");
    }

    // 3. Qualified alias (`OF test.a`)
    let (res, warns, stmt, _) = run_lock("SELECT * FROM test.t AS a FOR UPDATE OF test.a");
    assert!(res.is_ok(), "unexpected err: {res:?}");
    assert!(warns.is_empty(), "unexpected warnings: {warns:?}");
    if let Stmt::Select(sel) = &stmt {
        assert!(sel.lock_info.as_ref().unwrap().tables[0].is_alias);
    }

    // 4. Backward-compatibility fallback to base name on aliased table emits deduplicated warning
    let (res, warns, stmt, _) = run_lock("SELECT * FROM t AS a FOR UPDATE OF t, t");
    assert!(res.is_ok(), "unexpected err: {res:?}");
    assert_eq!(warns.len(), 1, "expected 1 deduplicated warning: {warns:?}");
    assert!(
        warns[0].contains("Use the alias 'a' in OF"),
        "unexpected warning: {}",
        warns[0]
    );
    if let Stmt::Select(sel) = &stmt {
        assert!(!sel.lock_info.as_ref().unwrap().tables[0].is_alias);
    }

    // 5. Exact unaliased match wins over aliased entry with same base name
    let (res, warns, stmt, _) = run_lock("SELECT * FROM t AS a, t FOR UPDATE OF t");
    assert!(res.is_ok(), "unexpected err: {res:?}");
    assert!(warns.is_empty(), "unexpected warnings: {warns:?}");
    if let Stmt::Select(sel) = &stmt {
        assert!(!sel.lock_info.as_ref().unwrap().tables[0].is_alias);
    }

    // 6. Unknown table in locking clause (unqualified and qualified)
    let (res, _, _, _) = run_lock("SELECT * FROM t FOR UPDATE OF missing");
    let err = res.expect_err("expected ErrUnknownTable");
    assert!(ErrUnknownTable.equal(&err), "got {err}");
    assert!(
        err.to_string()
            .contains("Unknown table 'missing' in locking clause"),
        "got {err}"
    );
    let (res, _, _, _) = run_lock("SELECT * FROM t FOR UPDATE OF other.t");
    let err = res.expect_err("expected ErrUnknownTable");
    assert!(ErrUnknownTable.equal(&err), "got {err}");
    assert!(
        err.to_string()
            .contains("Unknown table 'other.t' in locking clause"),
        "got {err}"
    );

    // 7. CTE in FOR UPDATE OF is accepted without error (skipped in resolve_ctx)
    let (res, warns, _, _) = run_lock("WITH c AS (SELECT 1) SELECT * FROM c FOR UPDATE OF c");
    assert!(res.is_ok(), "unexpected err: {res:?}");
    assert!(warns.is_empty(), "unexpected warnings: {warns:?}");

    // 8. Nested subquery lock contexts are isolated per SELECT
    let (res, _, _, _) = run_lock(
        "SELECT * FROM t WHERE EXISTS (SELECT 1 FROM person FOR UPDATE OF person) FOR UPDATE OF t",
    );
    assert!(res.is_ok(), "unexpected err: {res:?}");
    let (res, _, _, _) = run_lock(
        "SELECT * FROM t WHERE EXISTS (SELECT 1 FROM person FOR UPDATE OF t) FOR UPDATE OF t",
    );
    let err = res.expect_err("inner SELECT must not see outer FROM table");
    assert!(ErrUnknownTable.equal(&err), "got {err}");
}
