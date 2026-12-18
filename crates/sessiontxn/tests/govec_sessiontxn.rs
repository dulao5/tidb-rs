//! Replays the govec `sessiontxn` vectors (tidb-rs-tracker `govec/domains/sessiontxn.go`):
//! the pure functions of block D05.4 part 1 (`ErrorAction`, `RetryReady`, `NoIdea`,
//! `ConstantFuture.Wait`), and the read-ts sources of random statement sequences (`read_ts`,
//! N11 §4.4): per read, the provider's `ReadTsSource` and the TSO requests of the statement
//! must be Go's, replayed on the mock session of `providers.rs`. The stale read ops (D05.4
//! stale read spec §5.3): `read_staleness_ts` (`CalculateTsWithReadStaleness`) and
//! `processor` (one statement's `OnSelectTable` / `OnExecutePreparedStmt` calls on a
//! `staleReadProcessor`), with the values prefetched for the processor by the session's
//! `prefetch_stale_read_inputs` (spec §2.7). The `AS OF` expressions of `processor` are
//! literals (their evaluation is the literal); `CalculateAsOfTsExpr` over arbitrary
//! expressions is the `staleread_asof` domain, replayed in tidb-session.
#![expect(
    clippy::disallowed_methods,
    reason = "test code: blocking waits on the test thread are fine"
)]

mod common;

use std::io::Read;
use std::sync::Arc;
use std::sync::atomic::Ordering::SeqCst;

use futures::executor::block_on;
use serde_json::{Value, json};
use tidb_parser::ast::{self, AsOfClause, TableName};
use tidb_sessionctx::variable::session_state::{TxnInfoSchema, TxnReadTS};
use tidb_sessiontxn::isolation::{
    BaseTxnContextProvider, new_pessimistic_rc_txn_context_provider,
    new_pessimistic_rr_txn_context_provider,
};
use tidb_sessiontxn::sctx::ReadTsSource;
use tidb_sessiontxn::staleread::{
    Processor, ProcessorCalls, StalenessTSEvaluator, calculate_ts_with_read_staleness,
    new_stale_read_processor, parse_and_validate_as_of, prefetch_stale_read_inputs,
};
use tidb_sessiontxn::{
    ConstantFuture, EnterNewTxnType, TxnContextProvider, error_action, no_idea, retry_ready,
};

use common::{MockSession, PointGet, ReadOnlyStmt};

/// The govec `read_ts` op: the session's steps over the isolation providers.
fn read_ts(cfg: &Value, steps: &[Value]) -> Value {
    let mut s = MockSession::new();
    s.vars.set_status_flag(
        tidb_base::mysql::ServerStatusAutocommit,
        cfg["autocommit"].as_bool().unwrap(),
    );
    s.vars.low_resolution_tso = cfg["low_res"].as_bool().unwrap();
    if cfg["snapshot"].as_bool().unwrap() {
        s.vars.snapshot_ts = 400_000;
    }
    let mode = cfg["mode"].as_str().unwrap().to_owned();
    let new_provider = |s: &MockSession, explicit: bool| -> BaseTxnContextProvider {
        let mode = if !explicit && s.vars.is_autocommit() {
            "optimistic"
        } else {
            mode.as_str()
        };
        match mode {
            "rr" => new_pessimistic_rr_txn_context_provider(false),
            "rc" => new_pessimistic_rc_txn_context_provider(false),
            _ => BaseTxnContextProvider::reset_for_new_txn(false),
        }
    };
    let mut p: Option<BaseTxnContextProvider> = None;
    let mut out = vec![];
    for step in steps {
        match step.as_str().unwrap() {
            "begin" => {
                let mut np = new_provider(&s, true);
                block_on(np.on_initialize(&mut s, EnterNewTxnType::EnterNewTxnWithBeginStmt))
                    .unwrap();
                p = Some(np);
            }
            "commit" => {
                s.end_txn();
                p = None;
            }
            step => {
                if p.is_none() {
                    let mut np = new_provider(&s, false);
                    block_on(np.on_initialize(&mut s, EnterNewTxnType::EnterNewTxnBeforeStmt))
                        .unwrap();
                    p = Some(np);
                }
                let pr = p.as_mut().unwrap();
                pr.on_stmt_start(&mut s, Some(&ReadOnlyStmt)).unwrap();
                if step == "point" {
                    pr.advise_optimize_with_plan(&mut s, Some(&PointGet))
                        .unwrap();
                }
                pr.advise_warmup(&mut s).unwrap();
                block_on(pr.get_stmt_read_ts(&mut s)).unwrap();
                let src = match pr.read_ts_source(&s) {
                    ReadTsSource::Tso => "Tso",
                    ReadTsSource::LowResolution => "LowResolution",
                    ReadTsSource::MaxTs => "MaxTs",
                    ReadTsSource::TxnStart(_) => "TxnStart",
                    ReadTsSource::Stale(_) => "Stale",
                    ReadTsSource::Snapshot(_) => "Snapshot",
                    ReadTsSource::External(_) => "External",
                };
                out.push(json!([src, pr.stmt_tso_requests()]));
                if !s.vars.in_txn() {
                    s.end_txn();
                    p = None;
                }
            }
        }
    }
    if out.is_empty() {
        Value::Null
    } else {
        Value::Array(out)
    }
}

/// The `timestamp` variable as Go's `getStmtTimestamp` reads it: a float, split by
/// `math.Modf`, the fraction times 1e9 truncated to nanoseconds.
fn stmt_now(now: &str) -> tidb_base::gostd::time::Time {
    let f: f64 = now.parse().unwrap();
    let secs = f.trunc();
    #[allow(clippy::cast_possible_truncation)]
    tidb_base::gostd::time::unix(secs as i64, ((f - secs) * 1e9) as i64)
}

/// A mock session with the statement time, the store's min safe ts and the oracle's
/// current ts of a record (Go: a fresh `mock.Context` over the stale store, UTC).
fn stale_session(cfg: &Value) -> MockSession {
    let mut s = MockSession::new();
    s.vars.set_system_var("time_zone", "UTC").unwrap();
    s.stmt_now = stmt_now(cfg["now"].as_str().unwrap());
    s.store
        .min_safe_ts
        .store(cfg["min_safe_ts"].as_u64().unwrap(), SeqCst);
    s.oracle
        .current_ts
        .store(cfg["current_ts"].as_u64().unwrap_or(0), SeqCst);
    s
}

fn result(r: Result<u64, tidb_base::Error>) -> Value {
    match r {
        Ok(ts) => json!([ts, null]),
        Err(e) => json!([null, e.to_string()]),
    }
}

/// `SELECT * FROM t [AS OF TIMESTAMP <expr>]`'s table name.
fn table_name(as_of: &str) -> TableName {
    let mut sql = "SELECT * FROM t".to_owned();
    if !as_of.is_empty() {
        sql += " AS OF TIMESTAMP ";
        sql += as_of;
    }
    let ast::Stmt::Select(sel) = tidb_parser::parse(&sql, &Default::default())
        .unwrap()
        .stmts
        .remove(0)
    else {
        unreachable!()
    };
    let from = sel.from.unwrap();
    let Some(ast::ResultSetNode::TableSource(ts)) = from.table_refs.left else {
        unreachable!()
    };
    let ast::ResultSetNode::TableName(tn) = ts.source else {
        unreachable!()
    };
    *tn
}

/// `parseAndValidateAsOf` of a literal `AS OF`: the planner's evaluation of a literal is
/// its value.
fn eval_as_of(s: &mut MockSession, as_of: &AsOfClause) -> Result<u64, tidb_base::Error> {
    let ast::Expr::Value(v) = &as_of.ts_expr else {
        unreachable!("a literal AS OF")
    };
    s.eval_result = Some(Ok(match &v.datum {
        ast::Datum::Str(lit) => tidb_types::datum::new_string_datum(lit.as_str()),
        _ => tidb_types::datum::Datum::default(),
    }));
    block_on(parse_and_validate_as_of(
        &tidb_kv::Context::background(),
        &mut *s,
        Some(as_of),
    ))
}

/// The govec `processor` op.
fn processor(cfg: &Value, events: &[Value]) -> Value {
    use tidb_sessionctx::variable::hook_state::GetExternalTimestamp;
    let mut s = stale_session(cfg);
    let ctx = tidb_kv::Context::background();
    s.vars.set_in_txn(cfg["in_txn"].as_bool().unwrap());
    if cfg["txn_stale"].as_bool().unwrap() {
        let tc = &mut s.vars.state.txn_ctx;
        tc.is_staleness = true;
        tc.start_ts = cfg["txn_start_ts"].as_u64().unwrap();
        tc.info_schema = Some(TxnInfoSchema(s.snapshot_is.clone()));
    }
    let tx_read_ts = cfg["tx_read_ts"].as_u64().unwrap();
    if tx_read_ts != 0 {
        s.vars.state.txn_read_ts = Some(TxnReadTS::new(tx_read_ts));
    }
    s.vars.read_staleness = cfg["read_staleness"].as_i64().unwrap() * 1_000_000_000;
    s.vars.enable_external_ts_read = cfg["external"].as_bool().unwrap();
    let external_err = cfg["external_err"].as_str().unwrap().to_owned();
    let external_ts = cfg["external_ts"].as_u64().unwrap();
    *GetExternalTimestamp.write() = Some(Arc::new(move || {
        if external_err.is_empty() {
            Ok(external_ts)
        } else {
            Err(tidb_base::Error::plain(external_err.clone()))
        }
    }));

    let tables: Vec<TableName> = events
        .iter()
        .filter(|e| e["kind"] == "table")
        .map(|e| table_name(e["as_of"].as_str().unwrap()))
        .collect();
    let exec_as_of = events
        .iter()
        .find(|e| e["kind"] == "execute")
        .map(|e| table_name(e["as_of"].as_str().unwrap()));
    // The prepared evaluator of an EXECUTE.
    let evaluator_of = |e: &Value| match e["evaluator"].as_str().unwrap() {
        "as_of" => Some(StalenessTSEvaluator::AsOf { table_ordinal: 0 }),
        "staleness" => Some(StalenessTSEvaluator::ReadStaleness(
            e["staleness"].as_i64().unwrap() * 1_000_000_000,
        )),
        "ts" => Some(StalenessTSEvaluator::Constant(e["ts"].as_u64().unwrap())),
        _ => None,
    };

    // The session's prefetch (spec §2.7) over the calls of this `Preprocess` run.
    let calls = match events.iter().find(|e| e["kind"] == "execute") {
        Some(e) => ProcessorCalls::ExecutePrepared {
            evaluator: evaluator_of(e),
            as_of: exec_as_of.as_ref().and_then(|tn| tn.as_of.as_deref()),
        },
        None => ProcessorCalls::SelectTables(tables.iter().collect()),
    };
    let inputs = block_on(prefetch_stale_read_inputs(&ctx, &mut s, calls));

    // The preprocessor's calls. Go's preprocessor stops walking at the first error
    // (`p.err`); the govec op goes on calling the processor, which a statement never does,
    // so the replay compares the events up to the first error and, when there is one before
    // the last event, not the final evaluator (it depends on the calls after the error).
    let mut p = new_stale_read_processor(inputs);
    let mut out = vec![];
    let mut tables_iter = tables.iter();
    let mut stopped = false;
    for e in events {
        let r = if e["kind"] == "table" {
            p.on_select_table(&mut s.vars, tables_iter.next().unwrap())
        } else {
            p.on_execute_prepared_stmt(&mut s.vars, evaluator_of(e).as_ref())
        };
        let failed = r.is_err();
        out.push(json!([
            p.is_staleness(),
            p.get_staleness_read_ts(),
            p.get_staleness_ts_evaluator_for_prepare().is_some(),
            p.get_staleness_info_schema().is_some(),
            r.err().map(|e| e.to_string()),
        ]));
        if failed {
            stopped = out.len() < events.len();
            break;
        }
    }
    out.push(if stopped {
        Value::Null
    } else {
        match p.get_staleness_ts_evaluator_for_prepare() {
            None => Value::Null,
            Some(StalenessTSEvaluator::AsOf { table_ordinal }) => result(eval_as_of(
                &mut s,
                tables[table_ordinal].as_of.as_deref().unwrap(),
            )),
            Some(ev) => result(block_on(ev.evaluate(&ctx, &mut s, None))),
        }
    });
    *GetExternalTimestamp.write() = None;
    Value::Array(out)
}

/// A `processor` record's output as a statement sees it: the events up to the first error
/// (Go's preprocessor stops there), then the final evaluator's result, or null when an
/// error came before the last event.
fn processor_until_first_error(out: &Value) -> Value {
    let out = out.as_array().unwrap();
    let (events, last) = out.split_at(out.len() - 1);
    match events.iter().position(|e| !e[4].is_null()) {
        Some(i) if i + 1 < events.len() => {
            let mut v = events[..=i].to_vec();
            v.push(Value::Null);
            Value::Array(v)
        }
        _ => Value::Array(events.iter().chain(last).cloned().collect()),
    }
}

const GO_TARGET: &str = if cfg!(target_arch = "x86_64") {
    "amd64"
} else if cfg!(target_arch = "aarch64") {
    "arm64"
} else {
    "unsupported"
};

fn exec(op: &str, a: &[Value]) -> Value {
    match op {
        "action" => {
            let (action, err) = match a[0].as_str().unwrap() {
                "error" => error_action(tidb_base::errors::new(a[1].as_str().unwrap().to_owned())),
                "retry" => retry_ready(),
                _ => no_idea(),
            };
            let msg = match err {
                Ok(()) => Value::Null,
                Err(e) => json!(String::from_utf8_lossy(&e.error())),
            };
            json!([action as i64, msg])
        }
        "constant_future" => json!(ConstantFuture(a[0].as_u64().unwrap()).wait().unwrap()),
        "read_ts" => read_ts(&a[0], a[1].as_array().unwrap()),
        "read_staleness_ts" => {
            let mut s = stale_session(&a[0]);
            result(block_on(calculate_ts_with_read_staleness(
                &tidb_kv::Context::background(),
                &mut s,
                a[1].as_i64().unwrap(),
            )))
        }
        "processor" => processor(&a[0], a[1].as_array().unwrap()),
        _ => panic!("unknown op {op}"),
    }
}

#[test]
fn govec_sessiontxn() {
    let path = format!(
        "{}/tests/vectors/v8.5.8/{GO_TARGET}/sessiontxn.jsonl.gz",
        env!("CARGO_MANIFEST_DIR")
    );
    let mut gz = flate2::read::GzDecoder::new(std::fs::File::open(&path).expect("vectors"));
    let mut text = String::new();
    gz.read_to_string(&mut text).unwrap();
    let mut lines = text.lines();
    let header: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(header["domain"], "sessiontxn");
    let mut n = 0;
    for line in lines {
        n += 1;
        let rec: Value = serde_json::from_str(line).unwrap();
        let got = exec(rec["op"].as_str().unwrap(), rec["args"].as_array().unwrap());
        let want = if rec["op"] == "processor" {
            processor_until_first_error(&rec["out"])
        } else {
            rec["out"].clone()
        };
        assert_eq!(got, want, "{line}");
        assert!(rec["err"].is_null());
    }
    assert_eq!(n as u64, header["records"].as_u64().unwrap());
}
