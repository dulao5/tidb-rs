//! Scenario tests of `pkg/sessiontxn/staleread` (the D05.4 stale read spec, part SR1) on the
//! mock session, store and TSO: the shapes of Go's `processor_test.go`
//! (`TestStaleReadProcessorWithSelectTable`, `...WithExecutePreparedStmt`, `...InTxn`,
//! `TestConsistentCalculateAsOfTsExpr`) and `provider_test.go`, without a testkit store.
//! The processor reads the values the session prefetched (`StaleReadInputs`, spec §2.7).

#![expect(
    clippy::disallowed_methods,
    reason = "test code: drives futures from plain test threads"
)]

use std::sync::Arc;
use std::sync::atomic::Ordering::SeqCst;

use futures::executor::block_on;
use parking_lot::Mutex;
use tidb_base::contextutil::SQLWarn;
use tidb_base::dbterror::plannererrors::ErrInternal;
use tidb_kv::option::{IsStalenessReadOnly, TxnScope};
use tidb_parser::ast::{AsOfClause, Expr, TableName};
use tidb_sessionctx::variable::session_state::{TxnInfoSchema, TxnReadTS};
use tidb_sessiontxn::sctx::{InfoSchemaRef, ReadTsSource};
use tidb_sessiontxn::staleread::{
    Processor, ProcessorCalls, ProcessorSite, StaleReadInputs, StalenessTSEvaluator,
    assert_stmt_staleness, calculate_as_of_ts_expr, calculate_ts_with_read_staleness,
    get_external_timestamp, get_ts_from_external_ts, new_stale_read_processor,
    new_staleness_txn_context_provider, parse_and_validate_as_of, prefetch_stale_read_inputs,
};
use tidb_sessiontxn::{EnterNewTxnType, StmtErrorAction, StmtErrorHandlePoint, TxnContextProvider};
use tidb_types::datum::{Datum, new_string_datum};

mod common;

use common::*;

/// `oracle.GoTimeToTS(2021-04-27 12:00:00.123 UTC)`.
const TS_123: u64 = 1619524800123 << 18;

fn table(as_of: bool) -> TableName {
    TableName {
        as_of: as_of.then(|| {
            Box::new(AsOfClause {
                ts_expr: Expr::Column(Box::default()),
            })
        }),
        ..Default::default()
    }
}

fn utc_session() -> MockSession {
    let mut s = MockSession::new();
    s.vars.set_system_var("time_zone", "+00:00").unwrap();
    s
}

fn new_is() -> InfoSchemaRef {
    Arc::new(tidb_infoschema::infoschema_v2::new_info_schema_v2(
        None,
        None,
        tidb_infoschema::new_data(),
    ))
}

fn ctx() -> tidb_kv::Context {
    tidb_kv::Context::background()
}

// ---------------------------------------------------------------- util.go

/// `CalculateAsOfTsExpr`: NULL is 8135; a value is converted to TIMESTAMP(3) in the
/// session's time zone (milliseconds kept, the rest truncated); the stale TSO provider of
/// the statement is registered from the oracle's `GetStaleTimestamp`.
#[test]
fn calculate_as_of_ts_expr_null_time_zone_and_millis() {
    let mut s = utc_session();
    s.oracle.stale_ts.store(77, SeqCst);
    s.eval_result = Some(Ok(Datum::default()));
    let err = calculate_as_of_ts_expr(&mut s, &Expr::Column(Box::default())).unwrap_err();
    assert_eq!(
        err.to_string(),
        "[planner:8135]invalid as of timestamp: as of timestamp cannot be NULL"
    );
    assert_eq!(s.vars.stmt_ctx().get_stale_tso().unwrap(), 77);

    s.eval_result = Some(Ok(new_string_datum("2021-04-27 12:00:00.123456")));
    let ts = calculate_as_of_ts_expr(&mut s, &Expr::Column(Box::default())).unwrap();
    assert_eq!(ts, TS_123);

    // The same wall time in +08:00 is 8 hours earlier.
    let mut s = MockSession::new();
    s.vars.set_system_var("time_zone", "+08:00").unwrap();
    s.eval_result = Some(Ok(new_string_datum("2021-04-27 20:00:00.123")));
    let ts = calculate_as_of_ts_expr(&mut s, &Expr::Column(Box::default())).unwrap();
    assert_eq!(ts, TS_123);
}

/// `parseAndValidateAsOf`: no clause is 0 with no validation; a clause is validated as a
/// stale read, and a future ts is the oracle's error.
#[test]
fn parse_and_validate_as_of_validates_stale_read() {
    let mut s = utc_session();
    assert_eq!(
        block_on(parse_and_validate_as_of(&ctx(), &mut s, None)).unwrap(),
        0
    );
    assert!(s.oracle.validated.lock().is_empty());

    let as_of = AsOfClause {
        ts_expr: Expr::Column(Box::default()),
    };
    s.eval_result = Some(Ok(new_string_datum("2021-04-27 12:00:00.123")));
    let ts = block_on(parse_and_validate_as_of(&ctx(), &mut s, Some(&as_of))).unwrap();
    assert_eq!(ts, TS_123);
    assert_eq!(*s.oracle.validated.lock(), vec![(TS_123, true)]);

    s.oracle.current_ts.store(TS_123 - 1, SeqCst);
    s.eval_result = Some(Ok(new_string_datum("2021-04-27 12:00:00.123")));
    let err = block_on(parse_and_validate_as_of(&ctx(), &mut s, Some(&as_of))).unwrap_err();
    assert_eq!(
        err.to_string(),
        format!(
            "cannot set read timestamp to a future time, readTS: {TS_123}, currentTS: {}",
            TS_123 - 1
        )
    );
}

/// `CalculateTsWithReadStaleness`: the three cases of `CalAppropriateTime` (min safe ts
/// before `now + staleness`, between, after `now`), validated only when the result is
/// after the min safe ts (the first case only).
#[test]
fn calculate_ts_with_read_staleness_cal_appropriate_time() {
    let now_ms: i64 = 1619524800123;
    let staleness_ns: i64 = -5_000_000_000; // -5s
    let run = |min_safe_ms: i64| {
        let mut s = utc_session();
        s.stmt_now = tidb_base::gostd::time::unix(now_ms / 1000, (now_ms % 1000) * 1_000_000);
        s.store
            .min_safe_ts
            .store((min_safe_ms as u64) << 18, SeqCst);
        let ts = block_on(calculate_ts_with_read_staleness(
            &ctx(),
            &mut s,
            staleness_ns,
        ));
        let validated = s.oracle.validated.lock().clone();
        (ts.unwrap(), validated)
    };
    // Min safe ts before now-5s: now-5s, after the min safe ts, so validated.
    let (ts, v) = run(now_ms - 10_000);
    assert_eq!(ts, ((now_ms - 5_000) as u64) << 18);
    assert_eq!(v, vec![(ts, true)]);
    // Between: the min safe ts itself, not validated.
    let (ts, v) = run(now_ms - 2_000);
    assert_eq!(ts, ((now_ms - 2_000) as u64) << 18);
    assert!(v.is_empty());
    // After now: now, not after the min safe ts, so not validated.
    let (ts, v) = run(now_ms + 2_000);
    assert_eq!(ts, (now_ms as u64) << 18);
    assert!(v.is_empty());
}

/// The registered `variable.GetExternalTimestamp` is global: the tests that set it hold this.
static EXTERNAL_TS_HOOK: Mutex<()> = Mutex::new(());

/// `GetExternalTimestamp`: read once per statement (the statement cache), an error is 8135
/// with the cause's text; `getTSFromExternalTS` reads it only when the variable is on and the
/// statement is not internal.
#[test]
fn external_timestamp_is_cached_per_statement() {
    use tidb_sessionctx::variable::hook_state::GetExternalTimestamp;
    let _g = EXTERNAL_TS_HOOK.lock();
    let prev = GetExternalTimestamp.write().take();
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let c = calls.clone();
    *GetExternalTimestamp.write() = Some(Arc::new(move || {
        c.fetch_add(1, SeqCst);
        Ok(4242)
    }));

    let mut s = MockSession::new();
    assert_eq!(get_ts_from_external_ts(&s.vars).unwrap(), 0);
    assert_eq!(calls.load(SeqCst), 0);
    s.vars.enable_external_ts_read = true;
    assert_eq!(get_ts_from_external_ts(&s.vars).unwrap(), 4242);
    assert_eq!(get_external_timestamp(s.vars.stmt_ctx()).unwrap(), 4242);
    assert_eq!(calls.load(SeqCst), 1, "cached for the statement");
    s.vars.in_restricted_sql = true;
    assert_eq!(get_ts_from_external_ts(&s.vars).unwrap(), 0);

    *GetExternalTimestamp.write() = Some(Arc::new(|| Err(tidb_base::Error::plain("pd down"))));
    let s = MockSession::new();
    let err = get_external_timestamp(s.vars.stmt_ctx()).unwrap_err();
    assert_eq!(
        err.to_string(),
        "[planner:8135]invalid as of timestamp: pd down"
    );

    *GetExternalTimestamp.write() = prev;
}

// ---------------------------------------------------------------- processor.go

/// No stale read state: every table is a normal read.
#[test]
fn processor_without_stale_state_is_a_normal_read() {
    let mut s = MockSession::new();
    let mut p = new_stale_read_processor(StaleReadInputs::default());
    p.on_select_table(&mut s.vars, &table(false)).unwrap();
    p.on_select_table(&mut s.vars, &table(false)).unwrap();
    assert!(!p.is_staleness());
    assert_eq!(p.get_staleness_read_ts(), 0);
    assert!(p.get_staleness_info_schema().is_none());
    assert_eq!(p.get_staleness_ts_evaluator_for_prepare(), None);
}

/// `OnSelectTable` with `AS OF`: the ts, the InfoSchema at the ts and an evaluator that
/// re-evaluates the clause; a second table with the same ts is fine, a different one is
/// "can not set different time in the as of" (no prefix: `GenWithStack`).
#[test]
fn processor_select_table_as_of() {
    let mut s = MockSession::new();
    let t1 = table(true);
    let t2 = table(true);
    let t3 = table(true);
    let is = new_is();
    let mut inputs = StaleReadInputs::default();
    inputs.set_as_of(0, &t1, Ok(100), vec![]);
    inputs.set_as_of(1, &t2, Ok(100), vec![]);
    inputs.set_as_of(2, &t3, Ok(101), vec![]);
    inputs.set_info_schema(100, Ok(is.clone()));
    let mut p = new_stale_read_processor(inputs);
    p.on_select_table(&mut s.vars, &t1).unwrap();
    assert!(p.is_staleness());
    assert_eq!(p.get_staleness_read_ts(), 100);
    assert!(Arc::ptr_eq(&p.get_staleness_info_schema().unwrap(), &is));
    assert_eq!(
        p.get_staleness_ts_evaluator_for_prepare(),
        Some(StalenessTSEvaluator::AsOf { table_ordinal: 0 })
    );
    // A table without AS OF after a stale one: 0 != 100.
    p.on_select_table(&mut s.vars, &t2).unwrap();
    let err = p.on_select_table(&mut s.vars, &t3).unwrap_err();
    assert_eq!(
        err.to_string(),
        "[planner:8135]can not set different time in the as of"
    );

    let mut inputs = StaleReadInputs::default();
    inputs.set_as_of(0, &t1, Ok(100), vec![]);
    inputs.set_info_schema(100, Ok(is));
    let mut p = new_stale_read_processor(inputs);
    p.on_select_table(&mut s.vars, &t1).unwrap();
    let err = p.on_select_table(&mut s.vars, &table(false)).unwrap_err();
    assert_eq!(
        err.to_string(),
        "[planner:8135]can not set different time in the as of"
    );
}

/// The `AS OF` evaluation's error is returned as is; its warnings are appended only when the
/// processor consumes the entry (a table Go never reaches adds none).
#[test]
fn processor_as_of_error_and_warnings_on_consumption() {
    let mut s = MockSession::new();
    let t1 = table(true);
    let t2 = table(true);
    let w = |m: &str| SQLWarn {
        level: "Warning".into(),
        err: tidb_base::Error::plain(m.to_owned()),
    };
    let mut inputs = StaleReadInputs::default();
    inputs.set_as_of(
        0,
        &t1,
        Err(tidb_base::Error::plain("mock error")),
        vec![w("first")],
    );
    inputs.set_as_of(1, &t2, Ok(100), vec![w("second")]);
    let mut p = new_stale_read_processor(inputs);
    let err = p.on_select_table(&mut s.vars, &t1).unwrap_err();
    assert_eq!(err.to_string(), "mock error");
    let warns = s.vars.stmt_ctx().get_warnings();
    assert_eq!(warns.len(), 1);
    assert_eq!(warns[0].err.to_string(), "first");
}

/// A value the processor needs that the session did not prefetch (or that belongs to
/// another node) is an internal error, never a normal read.
#[test]
fn processor_missing_input_is_internal_error() {
    let mut s = MockSession::new();
    let t1 = table(true);
    let mut p = new_stale_read_processor(StaleReadInputs::default());
    let err = p.on_select_table(&mut s.vars, &t1).unwrap_err();
    assert!(ErrInternal.equal(&err), "{err}");
    assert!(!p.is_staleness());

    // An entry recorded for another clause node.
    let other = table(true);
    let mut inputs = StaleReadInputs::default();
    inputs.set_as_of(0, &other, Ok(100), vec![]);
    let mut p = new_stale_read_processor(inputs);
    let err = p.on_select_table(&mut s.vars, &t1).unwrap_err();
    assert!(ErrInternal.equal(&err), "{err}");

    // The InfoSchema at the ts was not loaded.
    let mut inputs = StaleReadInputs::default();
    inputs.set_as_of(0, &t1, Ok(100), vec![]);
    let mut p = new_stale_read_processor(inputs);
    let err = p.on_select_table(&mut s.vars, &t1).unwrap_err();
    assert!(ErrInternal.equal(&err), "{err}");
}

/// `tx_read_ts`: with `AS OF` it is 8135; alone it is the stale ts with a constant evaluator,
/// and it is used (`UseTxnReadTS`).
#[test]
fn processor_txn_read_ts() {
    let mut s = MockSession::new();
    let t1 = table(true);
    s.vars.state.txn_read_ts = Some(TxnReadTS::new(200));
    let mut inputs = StaleReadInputs::default();
    inputs.set_as_of(0, &t1, Ok(100), vec![]);
    let mut p = new_stale_read_processor(inputs);
    let err = p.on_select_table(&mut s.vars, &t1).unwrap_err();
    assert_eq!(
        err.to_string(),
        "[planner:8135]invalid as of timestamp: can't use select as of while already set transaction as of"
    );
    assert!(s.vars.state.txn_read_ts.as_ref().unwrap().used());

    s.vars.state.txn_read_ts = Some(TxnReadTS::new(200));
    let mut inputs = StaleReadInputs::default();
    inputs.set_info_schema(200, Ok(new_is()));
    let mut p = new_stale_read_processor(inputs);
    p.on_select_table(&mut s.vars, &table(false)).unwrap();
    assert_eq!(p.get_staleness_read_ts(), 200);
    assert_eq!(
        p.get_staleness_ts_evaluator_for_prepare(),
        Some(StalenessTSEvaluator::Constant(200))
    );
    assert!(s.vars.state.txn_read_ts.as_ref().unwrap().used());
}

/// `tidb_read_staleness`: the evaluator keeps the staleness; external ts: no evaluator (a
/// prepared statement reads the switch at execution); a failed external ts is wrapped again.
#[test]
fn processor_read_staleness_and_external_ts() {
    let mut s = MockSession::new();
    s.vars.read_staleness = -5_000_000_000;
    let t = table(false);
    let mut inputs = StaleReadInputs::default();
    inputs.set_read_staleness_ts(ProcessorSite::table(0, &t), Ok(300), vec![]);
    inputs.set_info_schema(300, Ok(new_is()));
    let mut p = new_stale_read_processor(inputs);
    p.on_select_table(&mut s.vars, &t).unwrap();
    assert_eq!(p.get_staleness_read_ts(), 300);
    assert_eq!(
        p.get_staleness_ts_evaluator_for_prepare(),
        Some(StalenessTSEvaluator::ReadStaleness(-5_000_000_000))
    );

    let mut s = MockSession::new();
    s.vars.enable_external_ts_read = true;
    let mut inputs = StaleReadInputs::default();
    inputs.set_external_ts(ProcessorSite::table(0, &t), Ok(400));
    inputs.set_info_schema(400, Ok(new_is()));
    let mut p = new_stale_read_processor(inputs);
    p.on_select_table(&mut s.vars, &t).unwrap();
    assert_eq!(p.get_staleness_read_ts(), 400);
    assert_eq!(p.get_staleness_ts_evaluator_for_prepare(), None);

    let mut inputs = StaleReadInputs::default();
    inputs.set_external_ts(
        ProcessorSite::table(0, &t),
        Err(tidb_base::dbterror::plannererrors::ErrAsOf
            .fast_gen_with_cause(tidb_base::go_args!["pd down"])),
    );
    let mut p = new_stale_read_processor(inputs);
    let err = p.on_select_table(&mut s.vars, &t).unwrap_err();
    assert_eq!(
        err.to_string(),
        "[planner:8135]invalid as of timestamp: [planner:8135]invalid as of timestamp: pd down"
    );
    // Go's preprocessor stops walking at the error (`p.err`), so there is no next
    // `OnSelectTable`: the value was taken, and a call Go never makes finds nothing.
    let err = p.on_select_table(&mut s.vars, &table(false)).unwrap_err();
    assert!(ErrInternal.equal(&err), "{err}");
}

/// `OnExecutePreparedStmt`: the prepared evaluator's result is the stmt ts (and keeps no
/// evaluator); a second call is "already evaluated"; an error is returned as is.
#[test]
fn processor_execute_prepared_stmt() {
    let mut s = MockSession::new();
    let mut inputs = StaleReadInputs::default();
    inputs.set_prepared_ts(Ok(500), vec![]);
    inputs.set_info_schema(500, Ok(new_is()));
    let mut p = new_stale_read_processor(inputs);
    let ev = StalenessTSEvaluator::Constant(500);
    p.on_execute_prepared_stmt(&mut s.vars, Some(&ev)).unwrap();
    assert_eq!(p.get_staleness_read_ts(), 500);
    assert_eq!(
        p.get_staleness_ts_evaluator_for_prepare(),
        Some(StalenessTSEvaluator::Constant(500))
    );
    let err = p
        .on_execute_prepared_stmt(&mut s.vars, Some(&ev))
        .unwrap_err();
    assert_eq!(err.to_string(), "already evaluated");

    let mut inputs = StaleReadInputs::default();
    inputs.set_prepared_ts(Err(tidb_base::Error::plain("mock error")), vec![]);
    let mut p = new_stale_read_processor(inputs);
    let err = p
        .on_execute_prepared_stmt(&mut s.vars, Some(&ev))
        .unwrap_err();
    assert_eq!(err.to_string(), "mock error");

    // No evaluator and no session state: a normal read.
    let mut p = new_stale_read_processor(StaleReadInputs::default());
    p.on_execute_prepared_stmt(&mut s.vars, None).unwrap();
    assert!(!p.is_staleness());
}

/// In a transaction: `AS OF` (or a prepared evaluator) is 8135; a stale transaction reads at
/// its start ts with its InfoSchema; a normal one is a normal read (external ts turned on
/// during the transaction is ignored).
#[test]
fn processor_in_txn() {
    let mut s = MockSession::new();
    s.vars.set_in_txn(true);
    let mut p = new_stale_read_processor(StaleReadInputs::default());
    let err = p.on_select_table(&mut s.vars, &table(true)).unwrap_err();
    assert_eq!(
        err.to_string(),
        "[planner:8135]invalid as of timestamp: as of timestamp can't be set in transaction."
    );
    let err = p
        .on_execute_prepared_stmt(&mut s.vars, Some(&StalenessTSEvaluator::Constant(1)))
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "[planner:8135]invalid as of timestamp: as of timestamp can't be set in transaction."
    );

    s.vars.enable_external_ts_read = true;
    let mut p = new_stale_read_processor(StaleReadInputs::default());
    p.on_select_table(&mut s.vars, &table(false)).unwrap();
    assert!(!p.is_staleness());

    let is = new_is();
    s.vars.state.txn_ctx.is_staleness = true;
    s.vars.state.txn_ctx.start_ts = 600;
    s.vars.state.txn_ctx.info_schema = Some(TxnInfoSchema(is.clone()));
    let mut p = new_stale_read_processor(StaleReadInputs::default());
    p.on_select_table(&mut s.vars, &table(false)).unwrap();
    p.on_select_table(&mut s.vars, &table(false)).unwrap();
    assert_eq!(p.get_staleness_read_ts(), 600);
    assert!(Arc::ptr_eq(&p.get_staleness_info_schema().unwrap(), &is));
    assert_eq!(p.get_staleness_ts_evaluator_for_prepare(), None);
    let mut p = new_stale_read_processor(StaleReadInputs::default());
    p.on_execute_prepared_stmt(&mut s.vars, None).unwrap();
    assert_eq!(p.get_staleness_read_ts(), 600);
}

/// The evaluators a prepared statement keeps, called at `EXECUTE`.
#[test]
fn evaluators_evaluate() {
    let mut s = utc_session();
    assert_eq!(
        block_on(StalenessTSEvaluator::Constant(7).evaluate(&ctx(), &mut s, None)).unwrap(),
        7
    );
    let as_of = AsOfClause {
        ts_expr: Expr::Column(Box::default()),
    };
    s.eval_result = Some(Ok(new_string_datum("2021-04-27 12:00:00.123")));
    let ev = StalenessTSEvaluator::AsOf { table_ordinal: 0 };
    assert_eq!(
        block_on(ev.evaluate(&ctx(), &mut s, Some(&as_of))).unwrap(),
        TS_123
    );
    let err = block_on(ev.evaluate(&ctx(), &mut s, None)).unwrap_err();
    assert!(ErrInternal.equal(&err), "{err}");
}

// ---------------------------------------------------------------- the prefetch (spec §2.7)

/// `SELECT * FROM t [AS OF TIMESTAMP '<lit>']`'s table name (the mock evaluates a string
/// literal to itself).
fn lit_table(lit: &str) -> TableName {
    let mut sql = "SELECT * FROM t".to_owned();
    if !lit.is_empty() {
        sql += &format!(" AS OF TIMESTAMP '{lit}'");
    }
    let tidb_parser::ast::Stmt::Select(sel) = tidb_parser::parse(&sql, &Default::default())
        .unwrap()
        .stmts
        .remove(0)
    else {
        unreachable!()
    };
    let Some(tidb_parser::ast::ResultSetNode::TableSource(ts)) = sel.from.unwrap().table_refs.left
    else {
        unreachable!()
    };
    let tidb_parser::ast::ResultSetNode::TableName(tn) = ts.source else {
        unreachable!()
    };
    *tn
}

const LIT_123: &str = "2021-04-27 12:00:00.123";
const LIT_124: &str = "2021-04-27 12:00:00.124";

fn warning_texts(s: &MockSession) -> Vec<String> {
    s.vars
        .stmt_ctx()
        .get_warnings()
        .iter()
        .map(|w| w.err.to_string())
        .collect()
}

/// One `Preprocess` run: the prefetch over the table names the walk visits, then the
/// processor's `OnSelectTable` calls on the same nodes, stopping at the first error as the
/// preprocessor does. Returns the processor and the error.
fn select(
    s: &mut MockSession,
    tables: &[&TableName],
) -> (
    tidb_sessiontxn::staleread::StaleReadProcessor,
    Option<String>,
) {
    let inputs = block_on(prefetch_stale_read_inputs(
        &ctx(),
        s,
        ProcessorCalls::SelectTables(tables.to_vec()),
    ));
    let mut p = new_stale_read_processor(inputs);
    for tn in tables {
        if let Err(err) = p.on_select_table(&mut s.vars, tn) {
            return (p, Some(err.to_string()));
        }
    }
    (p, None)
}

/// The `AS OF` clauses are evaluated in walk order and only up to where Go stops: the first
/// ts different from the evaluated one ("can not set different time in the as of"). Each
/// evaluation's warnings reach the statement when the processor takes it, in Go's order; the
/// table Go never reaches is not evaluated and adds no warning.
#[test]
fn prefetch_as_of_in_walk_order_stops_where_go_stops() {
    let mut s = utc_session();
    s.eval_warning = true;
    let (t1, t2, t3, t4) = (
        lit_table(LIT_123),
        lit_table(LIT_123),
        lit_table(LIT_124),
        lit_table("2021-04-27 12:00:00.125"),
    );
    let (p, err) = select(&mut s, &[&t1, &t2, &t3, &t4]);
    assert_eq!(
        err.as_deref(),
        Some("[planner:8135]can not set different time in the as of")
    );
    assert_eq!(
        *s.eval_log.lock(),
        vec![
            format!("as of {LIT_123}"),
            format!("as of {LIT_123}"),
            format!("as of {LIT_124}"),
        ]
    );
    assert_eq!(
        warning_texts(&s),
        vec![
            format!("evaluated {LIT_123}"),
            format!("evaluated {LIT_123}"),
            format!("evaluated {LIT_124}"),
        ]
    );
    assert_eq!(p.get_staleness_read_ts(), TS_123);
    assert_eq!(*s.snapshot_is_requests.lock(), vec![TS_123]);

    // An evaluation error stops the walk: nothing after it is evaluated.
    let mut s = utc_session();
    s.oracle.current_ts.store(TS_123 - 1, SeqCst);
    let (p, err) = select(&mut s, &[&t1, &t2]);
    assert_eq!(
        err.unwrap(),
        format!(
            "cannot set read timestamp to a future time, readTS: {TS_123}, currentTS: {}",
            TS_123 - 1
        )
    );
    assert_eq!(*s.eval_log.lock(), vec![format!("as of {LIT_123}")]);
    assert!(!p.is_staleness());
}

/// `tidb_read_staleness` is evaluated where Go evaluates it: at the first `OnSelectTable`
/// outside a transaction when that table has no `AS OF` and no `tx_read_ts` is set, before
/// a later table's `AS OF`. Not at all when the first table has `AS OF`, or `tx_read_ts`
/// is set (the statement time is then never read for it).
#[test]
fn prefetch_read_staleness_where_go_evaluates_it() {
    let now_ms: i64 = 1619524800123;
    let session = || {
        let mut s = utc_session();
        s.vars.read_staleness = -5_000_000_000;
        s.stmt_now = tidb_base::gostd::time::unix(now_ms / 1000, (now_ms % 1000) * 1_000_000);
        s.store
            .min_safe_ts
            .store(((now_ms - 10_000) as u64) << 18, SeqCst);
        s
    };
    let stale_ts = ((now_ms - 5_000) as u64) << 18;

    // A table without AS OF first: read staleness at it, then the AS OF of the second
    // table (a different ts: Go's error).
    let mut s = session();
    let (plain, as_of) = (lit_table(""), lit_table(LIT_123));
    let (p, err) = select(&mut s, &[&plain, &as_of]);
    assert_eq!(
        err.as_deref(),
        Some("[planner:8135]can not set different time in the as of")
    );
    let log = s.eval_log.lock().clone();
    let first_as_of = log.iter().position(|e| e.starts_with("as of")).unwrap();
    assert!(
        first_as_of > 0 && log[..first_as_of].iter().all(|e| e == "now"),
        "{log:?}"
    );
    assert_eq!(log.len(), first_as_of + 1, "{log:?}");
    assert_eq!(p.get_staleness_read_ts(), stale_ts);
    assert_eq!(
        p.get_staleness_ts_evaluator_for_prepare(),
        Some(StalenessTSEvaluator::ReadStaleness(-5_000_000_000))
    );

    // AS OF on the first table: read staleness is never evaluated.
    let mut s = session();
    let (t1, t2) = (lit_table(LIT_123), lit_table(LIT_123));
    let (p, err) = select(&mut s, &[&t1, &t2]);
    assert_eq!(err, None);
    assert_eq!(
        *s.eval_log.lock(),
        vec![format!("as of {LIT_123}"), format!("as of {LIT_123}")]
    );
    assert_eq!(p.get_staleness_read_ts(), TS_123);

    // tx_read_ts set: it wins, read staleness is never evaluated; the prefetch does not use
    // tx_read_ts, the processor does.
    let mut s = session();
    s.vars.state.txn_read_ts = Some(TxnReadTS::new(200));
    let plain = lit_table("");
    let (p, err) = select(&mut s, &[&plain]);
    assert_eq!(err, None);
    assert!(s.eval_log.lock().is_empty());
    assert_eq!(p.get_staleness_read_ts(), 200);
    assert!(s.vars.state.txn_read_ts.as_ref().unwrap().used());

    // In a transaction nothing is evaluated.
    let mut s = session();
    s.vars.set_in_txn(true);
    let (as_of, plain) = (lit_table(LIT_123), lit_table(""));
    let (_, err) = select(&mut s, &[&plain, &as_of]);
    assert_eq!(
        err.as_deref(),
        Some("[planner:8135]invalid as of timestamp: as of timestamp can't be set in transaction.")
    );
    assert!(s.eval_log.lock().is_empty());
}

/// `EXECUTE`: the prepared evaluator is evaluated only outside a transaction (inside one
/// Go returns 8135 without calling it), and its warnings reach the statement when the
/// processor takes the value.
#[test]
fn prefetch_execute_evaluator_and_its_warnings() {
    let as_of = lit_table(LIT_123);
    let execute = |s: &mut MockSession| {
        let ev = StalenessTSEvaluator::AsOf { table_ordinal: 0 };
        let inputs = block_on(prefetch_stale_read_inputs(
            &ctx(),
            s,
            ProcessorCalls::ExecutePrepared {
                evaluator: Some(ev.clone()),
                as_of: as_of.as_of.as_deref(),
            },
        ));
        let warnings_before_processor = warning_texts(s);
        let mut p = new_stale_read_processor(inputs);
        let r = p.on_execute_prepared_stmt(&mut s.vars, Some(&ev));
        (p, r, warnings_before_processor)
    };

    let mut s = utc_session();
    s.eval_warning = true;
    let (p, r, before) = execute(&mut s);
    r.unwrap();
    assert!(
        before.is_empty(),
        "warnings wait for the processor: {before:?}"
    );
    assert_eq!(warning_texts(&s), vec![format!("evaluated {LIT_123}")]);
    assert_eq!(*s.eval_log.lock(), vec![format!("as of {LIT_123}")]);
    assert_eq!(p.get_staleness_read_ts(), TS_123);

    let mut s = utc_session();
    s.eval_warning = true;
    s.vars.set_in_txn(true);
    let (_, r, _) = execute(&mut s);
    assert_eq!(
        r.unwrap_err().to_string(),
        "[planner:8135]invalid as of timestamp: as of timestamp can't be set in transaction."
    );
    assert!(s.eval_log.lock().is_empty());
    assert!(warning_texts(&s).is_empty());
}

/// The processor checks the node the value was evaluated for: a prefetch over a copy of
/// the AST (an equal tree, not the nodes the preprocessor walks) is an internal error, for an
/// `AS OF` and for a session source evaluated at a table name.
#[test]
fn prefetch_over_a_copy_of_the_ast_is_an_internal_error() {
    let mut s = utc_session();
    let t = lit_table(LIT_123);
    let copy = lit_table(LIT_123);
    let inputs = block_on(prefetch_stale_read_inputs(
        &ctx(),
        &mut s,
        ProcessorCalls::SelectTables(vec![&copy]),
    ));
    let mut p = new_stale_read_processor(inputs);
    let err = p.on_select_table(&mut s.vars, &t).unwrap_err();
    assert!(ErrInternal.equal(&err), "{err}");

    let mut s = utc_session();
    s.vars.read_staleness = -5_000_000_000;
    let t = lit_table("");
    let copy = lit_table("");
    let inputs = block_on(prefetch_stale_read_inputs(
        &ctx(),
        &mut s,
        ProcessorCalls::SelectTables(vec![&copy]),
    ));
    let mut p = new_stale_read_processor(inputs);
    let err = p.on_select_table(&mut s.vars, &t).unwrap_err();
    assert!(ErrInternal.equal(&err), "{err}");
}

/// Every `Preprocess` run has its own processor and prefetch (Go: `NewStaleReadProcessor`
/// per `Preprocess`): `PREPARE`, and `EXECUTE` after a schema change re-preprocessing the
/// prepared AST in place (`planCachePreprocess`), each evaluate the `AS OF` again over the
/// same nodes; the values of one run are taken by it and cannot serve the next.
#[test]
fn prefetch_per_preprocess_run_over_the_same_ast() {
    let mut s = utc_session();
    let prepared = lit_table(LIT_123);
    // PREPARE.
    let (p, err) = select(&mut s, &[&prepared]);
    assert_eq!(err, None);
    assert_eq!(p.get_staleness_read_ts(), TS_123);
    // EXECUTE after a schema change: the same AST, preprocessed again.
    let inputs = block_on(prefetch_stale_read_inputs(
        &ctx(),
        &mut s,
        ProcessorCalls::SelectTables(vec![&prepared]),
    ));
    let mut p = new_stale_read_processor(inputs);
    p.on_select_table(&mut s.vars, &prepared).unwrap();
    assert_eq!(p.get_staleness_read_ts(), TS_123);
    assert_eq!(
        *s.eval_log.lock(),
        vec![format!("as of {LIT_123}"), format!("as of {LIT_123}")]
    );
    // A second processor without its own prefetch finds nothing.
    let mut p2 = new_stale_read_processor(StaleReadInputs::default());
    let err = p2.on_select_table(&mut s.vars, &prepared).unwrap_err();
    assert!(ErrInternal.equal(&err), "{err}");
}

// ---------------------------------------------------------------- provider.go

/// `START TRANSACTION READ ONLY AS OF` (`EnterNewTxnWithBeginStmt`): commits the old
/// transaction, activates one at the stale ts with the staleness options, sets the stale
/// transaction context with the InfoSchema at the ts, and clears `tidb_snapshot`.
#[test]
fn provider_begin_activates_stale_txn() {
    let mut s = MockSession::new();
    s.txn.valid = true; // an old transaction
    s.vars.snapshot_ts = 5;
    let mut p = new_staleness_txn_context_provider(700, None);
    block_on(p.on_initialize(&mut s, EnterNewTxnType::EnterNewTxnWithBeginStmt)).unwrap();
    assert_eq!(s.commits, 1);
    assert!(s.txn.valid);
    assert_eq!(s.txn.start_ts, 700);
    assert_eq!(s.txn.options, vec![IsStalenessReadOnly, TxnScope]);
    assert_eq!(*s.snapshot_is_requests.lock(), vec![700]);
    let tc = &s.vars.state.txn_ctx;
    assert!(tc.is_staleness);
    assert_eq!(tc.start_ts, 700);
    assert_eq!(tc.txn_scope, "global");
    assert!(tc.create_time.is_some());
    assert!(tc.info_schema.is_some());
    assert_eq!(s.vars.snapshot_ts, 0, "tidb_snapshot cleared");
    assert!(Arc::ptr_eq(
        &p.get_txn_info_schema(&mut s).unwrap(),
        &s.snapshot_is.clone()
    ));
    assert_eq!(block_on(p.get_stmt_read_ts(&mut s)).unwrap(), 700);
    assert_eq!(p.read_ts_source(&s), ReadTsSource::Stale(700));
    assert_eq!(s.oracle.requests.load(SeqCst), 0, "no TSO");
    // The transaction is valid: its own snapshot.
    let _ = block_on(p.get_snapshot_with_stmt_read_ts(&mut s)).unwrap();
    assert!(s.store.snapshots.lock().is_empty());
}

/// `SELECT ... AS OF` (`EnterNewTxnWithReplaceProvider`): only the transaction context
/// changes (no transaction); the InfoSchema handed over is kept, else loaded at the ts.
/// Reads take a store snapshot at the ts marked as a stale read.
#[test]
fn provider_replace_provider_and_snapshot() {
    let mut s = MockSession::new();
    let is = new_is();
    let mut p = new_staleness_txn_context_provider(800, Some(is.clone()));
    block_on(p.on_initialize(&mut s, EnterNewTxnType::EnterNewTxnWithReplaceProvider)).unwrap();
    assert!(!s.txn.valid);
    assert!(s.snapshot_is_requests.lock().is_empty());
    let tc = &s.vars.state.txn_ctx;
    assert!(tc.is_staleness);
    assert_eq!(tc.txn_scope, "global");
    assert_eq!(tc.info_schema, Some(TxnInfoSchema(is.clone())));
    p.on_stmt_start(&mut s, None).unwrap();

    let _ = block_on(p.get_snapshot_with_stmt_read_ts(&mut s)).unwrap();
    assert_eq!(*s.store.snapshots.lock(), vec![800]);
    let snap = s.store.snapshot_objs.lock()[0].clone();
    assert_eq!(*snap.options.lock(), vec![IsStalenessReadOnly]);
    s.vars
        .set_system_var("tidb_replica_read", "follower")
        .unwrap();
    s.vars.stmt_ctx_mut().is_read_only = true;
    let _ = block_on(p.get_snapshot_with_stmt_read_ts(&mut s)).unwrap();
    let snap = s.store.snapshot_objs.lock()[1].clone();
    assert_eq!(
        *snap.options.lock(),
        vec![tidb_kv::option::ReplicaRead, IsStalenessReadOnly]
    );

    let mut s = MockSession::new();
    let mut p = new_staleness_txn_context_provider(900, None);
    block_on(p.on_initialize(&mut s, EnterNewTxnType::EnterNewTxnWithReplaceProvider)).unwrap();
    assert_eq!(*s.snapshot_is_requests.lock(), vec![900]);
}

/// `ActivateTxn` activates once; the hooks Go makes no-ops; the unsupported entry type.
#[test]
fn provider_activate_once_and_hooks() {
    let mut s = MockSession::new();
    let mut p = new_staleness_txn_context_provider(1000, None);
    block_on(p.activate_txn(&mut s)).unwrap();
    block_on(p.activate_txn(&mut s)).unwrap();
    assert_eq!(*s.snapshot_is_requests.lock(), vec![1000]);
    assert_eq!(s.txn.start_ts, 1000);

    let (action, r) = p.on_stmt_error_for_next_action(
        &mut s,
        StmtErrorHandlePoint::StmtErrAfterQuery,
        tidb_base::Error::plain("x"),
    );
    assert_eq!(action, StmtErrorAction::StmtActionNoIdea);
    assert!(r.is_ok());
    p.on_stmt_retry(&mut s).unwrap();
    p.on_local_temporary_table_created(&mut s).unwrap();
    assert_eq!(
        p.get_stmt_for_update_ts().unwrap_err().to_string(),
        "GetForUpdateTS not supported for stalenessTxnProvider"
    );
    assert_eq!(
        p.get_snapshot_with_stmt_for_update_ts()
            .err()
            .unwrap()
            .to_string(),
        "GetSnapshotWithStmtForUpdateTS not supported for stalenessTxnProvider"
    );

    let err =
        block_on(p.on_initialize(&mut s, EnterNewTxnType::EnterNewTxnBeforeStmt)).unwrap_err();
    assert_eq!(err.to_string(), "Unsupported type: 2");
}

/// `AssertStmtStaleness`.
#[test]
fn assert_stmt_staleness_checks_flag_and_provider() {
    let mut s = MockSession::new();
    assert_stmt_staleness(&s, None, false);
    s.vars.stmt_ctx_mut().is_staleness = true;
    let p = new_staleness_txn_context_provider(1, None);
    assert_stmt_staleness(&s, Some(&p), true);
    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        assert_stmt_staleness(&s, None, false)
    }));
    assert!(r.is_err());
}
