//! Replays the govec `staleread_asof` vectors (tidb-rs-tracker `govec/domains/staleread.go`):
//! `staleread.CalculateAsOfTsExpr` (D05.4 stale read spec §5.3) of random `AS OF`
//! expressions (literals with fractions and offsets, NULL, `now()` arithmetic,
//! `TIDB_BOUNDED_STALENESS`, numbers, invalid values) in random time zones, evaluated by
//! the planner over the session's expression context, as the session does for an `AS OF`.
//! The oracle's `GetStaleTimestamp` (the statement time of `now()`), the `timestamp`
//! variable and the store's min safe ts are fixed per record. It lives in the session
//! crate because the evaluation needs the planner (above tidb-sessiontxn).

use std::io::Read;
use std::sync::Arc;

use serde_json::{Value, json};
use tidb_base::Error;
use tidb_kv::kv::{Client, KvFuture, Snapshot, Storage, Transaction, TxnOption};
use tidb_kv::version::{Version, new_version};
use tidb_parser::ast;
use tidb_sessionctx::variable::session::GlobalVarAccessor;
use tidb_sessiontxn::sctx::{Oracle, TsFuture};
use tidb_sessiontxn::staleread::calculate_as_of_ts_expr;

use crate::{Dialect, Session};

/// The store of a record: `GetStaleTimestamp` and `GetMinSafeTS` are fixed.
struct StaleStore {
    stale_ts: u64,
    min_safe_ts: u64,
}

impl Oracle for StaleStore {
    fn get_timestamp_async(&self, _: &str) -> TsFuture {
        unreachable!()
    }
    fn get_low_resolution_timestamp_async(&self, _: &str) -> TsFuture {
        unreachable!()
    }
    fn get_stale_timestamp(&self, _: &str, _: u64) -> Result<u64, Error> {
        Ok(self.stale_ts)
    }
}

impl Storage for StaleStore {
    fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
        unreachable!()
    }
    fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
        unreachable!()
    }
    fn get_client(&self) -> Arc<dyn Client> {
        unreachable!()
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
    fn uuid(&self) -> String {
        "mock".to_owned()
    }
    fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
        Box::pin(async { Ok(new_version(1)) })
    }
    fn name(&self) -> String {
        "mock".to_owned()
    }
    fn describe(&self) -> String {
        "mock".to_owned()
    }
    fn get_min_safe_ts(&self, _: &str) -> u64 {
        self.min_safe_ts
    }
}

struct Defaults;

impl GlobalVarAccessor for Defaults {
    fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
        Ok(tidb_sessionctx::variable::get_sys_var(name)
            .map(|v| v.value.clone())
            .unwrap_or_default())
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

const GO_TARGET: &str = if cfg!(target_arch = "x86_64") {
    "amd64"
} else if cfg!(target_arch = "aarch64") {
    "arm64"
} else {
    "unsupported"
};

/// The `as_of_ts` op: a fresh session (Go: a fresh `mock.Context`, UTC) in the record's
/// time zone (the statement context's too) with its `timestamp` variable.
fn as_of_ts(cfg: &Value, expr: &str) -> Value {
    let store = Arc::new(StaleStore {
        stale_ts: cfg["stale_ts"].as_u64().unwrap_or(0),
        min_safe_ts: cfg["min_safe_ts"].as_u64().unwrap_or(0),
    });
    let mut s = Session::with_store(
        Dialect::MySQL,
        Box::new(Defaults),
        Arc::clone(&store) as Arc<dyn Storage>,
        store,
    );
    let vars = s.vars_mut();
    vars.set_system_var("time_zone", "UTC").unwrap();
    if let Some(tz) = cfg["tz"].as_str() {
        vars.set_system_var("time_zone", tz).unwrap();
    }
    let loc = vars.location();
    vars.stmt_ctx_mut().set_time_zone(loc);
    vars.set_system_var("timestamp", cfg["now"].as_str().unwrap())
        .unwrap();
    let sql = format!("SELECT * FROM t AS OF TIMESTAMP {expr}");
    let ast::Stmt::Select(sel) = tidb_parser::parse(&sql, &Default::default())
        .unwrap()
        .stmts
        .remove(0)
    else {
        unreachable!()
    };
    let Some(ast::ResultSetNode::TableSource(ts)) = sel.from.unwrap().table_refs.left else {
        unreachable!()
    };
    let ast::ResultSetNode::TableName(tn) = ts.source else {
        unreachable!()
    };
    match calculate_as_of_ts_expr(&mut s.core.sctx, &tn.as_of.unwrap().ts_expr) {
        Ok(ts) => json!([ts, null]),
        Err(e) => json!([null, e.to_string()]),
    }
}

#[test]
fn govec_staleread_asof() {
    let path = format!(
        "{}/tests/vectors/v8.5.8/{GO_TARGET}/staleread_asof.jsonl.gz",
        env!("CARGO_MANIFEST_DIR")
    );
    let mut gz = flate2::read::GzDecoder::new(std::fs::File::open(&path).expect("vectors"));
    let mut text = String::new();
    gz.read_to_string(&mut text).unwrap();
    let mut lines = text.lines();
    let header: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(header["domain"], "staleread_asof");
    let mut n = 0;
    let mut failures = vec![];
    for line in lines {
        n += 1;
        let rec: Value = serde_json::from_str(line).unwrap();
        assert_eq!(rec["op"], "as_of_ts");
        assert!(rec["err"].is_null());
        let a = rec["args"].as_array().unwrap();
        let got = as_of_ts(&a[0], a[1].as_str().unwrap());
        if got != rec["out"] {
            failures.push(format!("{line}\n  got: {got}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    assert_eq!(n as u64, header["records"].as_u64().unwrap());
}
