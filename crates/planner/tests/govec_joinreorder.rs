//! Replays the govec `joinreorder` vectors (VSJ-02, specs/D09.10-join-reorder/spec.md §7.2):
//! the join reorder of the new framework (D09.10: `JoinReOrderSolver` with
//! `tidb_opt_enable_advanced_join_reorder` ON, the conflict detector, the greedy and DP orders,
//! LEADING hints), the `OuterJoinEliminator`, and the join paths of the aggregation rules
//! (D09.9 Part 2) against Go TiDB v8.5.8 (tracker `govec/domains/joinreorder.go`, which
//! documents the record format).
//!
//! Each record rebuilds Go's input plan (after Go's `pre` rules: the join builder's column
//! pruning and predicate push down are not ported, so the replay starts from Go's plan), runs
//! the record's rules and compares, after each rule, the plan with the row counts of the
//! derived statistics and the trace; then the warnings the rules appended and the Warn+ log
//! lines they wrote.

mod govec_plan;

use std::collections::BTreeMap;
use std::io::Read;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex, OnceLock};

use govec_plan::{Acc, MockClient, build, dump_rows, first_diff, gs};
use serde_json::{Value, json};
use tidb_base::blocked::blocked_by;
use tidb_base::structured_log::{
    LogLevel, LogRecord, LogTarget, LogValue, StructuredLogger, register_logger,
};
use tidb_execdetails::tracing::opt_trace::{LogicalOptimizeTracer, PlanTrace};
use tidb_planner::core::rule_aggregation_push_down::AggregationPushDownSolver;
use tidb_planner::core::rule_join_elimination::OuterJoinEliminator;
use tidb_planner::core::rule_join_reorder::JoinReOrderSolver;
use tidb_planner::core::rule_max_min_eliminate::MaxMinEliminator;
use tidb_planner::util::optimizetrace::LogicalOptimizeOp;
use tidb_planner::{LogicalOptRule, PlanCtx};
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::variable::session::SessionVars;
use tidb_types::collate;

const GO_TARGET: &str = if cfg!(target_arch = "x86_64") {
    "amd64"
} else if cfg!(target_arch = "aarch64") {
    "arm64"
} else {
    "unsupported"
};

/// Pinned boundary counts per `rule:block` (D09.10 spec §5, §7.2). A boundary that starts
/// answering, or a new one, fails here: update the pin in the same PR. Set
/// `GOVEC_JOINREORDER_BLOCKED=1` to list the statements.
/// - `join_reorder:EXC.B`: `tidb_opt_enable_advanced_join_reorder` OFF runs the legacy framework,
///   which is not ported (record `sys/legacy`).
const EXPECTED_BLOCKED: &[(&str, usize)] = &[("join_reorder:EXC.B", 1)];

fn vectors() -> String {
    format!(
        "{}/tests/vectors/v8.5.8/{GO_TARGET}/joinreorder.jsonl.gz",
        env!("CARGO_MANIFEST_DIR")
    )
}

// ---------------------------------------------------------------- logs

/// Captures the Warn+ log lines (Go's observer core at `zapcore.WarnLevel`) as
/// `[level, msg, [[key, value]]]`.
struct LogCapture {
    lines: Mutex<Vec<Value>>,
}

impl StructuredLogger for LogCapture {
    fn enabled(&self, _: LogTarget, level: LogLevel) -> bool {
        level >= LogLevel::Warn
    }
    fn level(&self) -> LogLevel {
        LogLevel::Warn
    }
    fn log(&self, record: &LogRecord<'_>) {
        if record.level < LogLevel::Warn {
            return;
        }
        let fields: Vec<Value> = record
            .fields
            .iter()
            .map(|f| {
                let v = match &f.value {
                    LogValue::I64(v) => json!(v),
                    LogValue::Bool(v) => json!(v),
                    LogValue::Str(v) => gs(v.as_bytes()),
                    other => panic!("log field {}: {other:?}", f.key),
                };
                json!([f.key, v])
            })
            .collect();
        self.lines
            .lock()
            .unwrap()
            .push(json!([record.level.as_lower_str(), record.msg, fields]));
    }
    fn sync(&self) -> std::io::Result<()> {
        Ok(())
    }
}

fn log_capture() -> &'static LogCapture {
    static LOGGER: OnceLock<LogCapture> = OnceLock::new();
    let logger = LOGGER.get_or_init(|| LogCapture {
        lines: Mutex::new(Vec::new()),
    });
    let _ = register_logger(logger);
    logger
}

// ---------------------------------------------------------------- replay

fn rule_of(name: &str) -> Box<dyn LogicalOptRule> {
    match name {
        "max_min_eliminate" => Box::new(MaxMinEliminator),
        "outer_join_eliminate" => Box::new(OuterJoinEliminator),
        "aggregation_push_down" => Box::new(AggregationPushDownSolver),
        "join_reorder" => Box::new(JoinReOrderSolver),
        n => panic!("rule {n}"),
    }
}

enum StepGot {
    Plan(Value),
    Blocked(String),
}

struct Got {
    steps: Vec<(String, StepGot, Value)>,
    warns: Vec<Value>,
    logs: Vec<Value>,
}

/// Populate `SessionVars.planner_select_block_as_name` from the SQL AST for records that
/// replay Go's serialized logical plan directly (without running `PlanBuilder`).
fn populate_select_block_as_names(vars: &mut SessionVars, sql: &str) {
    let Ok(out) = tidb_parser::parse(sql, &tidb_parser::ParseOptions::default()) else {
        return;
    };
    let Some(stmt) = out.stmts.first() else {
        return;
    };
    let mut hp = tidb_planner::hint::new_qb_hint_handler();
    if hp.accept(stmt, None).is_err() {
        return;
    }
    let max_off = hp.max_select_stmt_offset().max(0) as usize;
    let mut block_names = vec![tidb_parser::ast::HintTable::default(); max_off + 1];
    fn walk_rsn(
        rsn: &tidb_parser::ast::ResultSetNode,
        hp: &tidb_planner::hint::QBHintHandler,
        db: &str,
        out: &mut [tidb_parser::ast::HintTable],
    ) {
        match rsn {
            tidb_parser::ast::ResultSetNode::Join(j) => {
                if let Some(l) = j.left.as_ref() {
                    walk_rsn(l, hp, db, out);
                }
                if let Some(r) = j.right.as_ref() {
                    walk_rsn(r, hp, db, out);
                }
            }
            tidb_parser::ast::ResultSetNode::TableSource(ts) => {
                if let tidb_parser::ast::ResultSetNode::Select(sel) = &ts.source {
                    let off = hp.query_block_offset(sel);
                    if off > 0 && (off as usize) < out.len() && !ts.as_name.o.is_empty() {
                        out[off as usize] = tidb_parser::ast::HintTable {
                            db_name: tidb_parser::model::CIStr::new(db),
                            table_name: tidb_parser::model::CIStr::new(&ts.as_name.o),
                            ..Default::default()
                        };
                    }
                    walk_sel(sel, hp, db, out);
                } else {
                    walk_rsn(&ts.source, hp, db, out);
                }
            }
            tidb_parser::ast::ResultSetNode::Select(sel) => walk_sel(sel, hp, db, out),
            _ => {}
        }
    }
    fn walk_sel(
        sel: &tidb_parser::ast::SelectStmt,
        hp: &tidb_planner::hint::QBHintHandler,
        db: &str,
        out: &mut [tidb_parser::ast::HintTable],
    ) {
        if let Some(from) = &sel.from {
            if let Some(l) = from.table_refs.left.as_ref() {
                walk_rsn(l, hp, db, out);
            }
            if let Some(r) = from.table_refs.right.as_ref() {
                walk_rsn(r, hp, db, out);
            }
        }
    }
    if let tidb_parser::ast::Stmt::Select(sel) = stmt {
        walk_sel(sel, &hp, &vars.current_db, &mut block_names);
    }
    vars.planner_select_block_as_name = Some(block_names);
}

fn replay(args: &[Value], out: &Value) -> Got {
    collate::set_new_collation_enabled_for_test(true);
    let logs = log_capture();
    logs.lines.lock().unwrap().clear();
    let mut vars = SessionVars::new(Box::new(Acc));
    let opts = &args[4];
    vars.current_db = "test".to_owned();
    if let Some(sql) = args[1].as_str() {
        populate_select_block_as_names(&mut vars, sql);
    }
    vars.tidb_opt_enable_advanced_join_reorder = opts["advanced"].as_bool().unwrap();
    vars.enable_outer_join_reorder = opts["outer"].as_bool().unwrap();
    vars.tidb_opt_join_reorder_through_sel = opts["through_sel"].as_bool().unwrap();
    vars.enable_advanced_join_hint = opts["adv_hint"].as_bool().unwrap();
    vars.tidb_opt_join_reorder_threshold = opts["threshold"].as_i64().unwrap();
    vars.allow_agg_push_down = opts["agg_push_down"].as_bool().unwrap();
    let mut ctx = PlanCtx::new(&mut vars, es::new_expr_context(vec![]));
    ctx.client = Some(Arc::new(MockClient));
    let mut p = build(&mut ctx, &out["in"]);
    ctx.vars.state.plan_id.0.store(
        out["plan_id"].as_i64().unwrap() as i32,
        std::sync::atomic::Ordering::SeqCst,
    );
    ctx.vars.state.plan_column_id.0.store(
        out["col_id"].as_i64().unwrap(),
        std::sync::atomic::Ordering::SeqCst,
    );
    let tracer = Arc::new(parking_lot::Mutex::new(LogicalOptimizeTracer::default()));
    let mut opt = LogicalOptimizeOp::default();
    opt.with_enable_optimize_tracer(Some(Arc::clone(&tracer)));
    let mut steps = Vec::new();
    for (i, name) in args[3].as_array().unwrap().iter().enumerate() {
        let rule = rule_of(name.as_str().unwrap());
        let rname = rule.name().to_owned();
        opt.append_before_rule_optimize(i as isize, &rname, PlanTrace::default);
        match rule.optimize(&mut ctx, p, &opt) {
            Ok((np, _)) => {
                p = np;
                let t = tracer.lock();
                let trace: Vec<Value> = t
                    .steps()
                    .unwrap()
                    .last()
                    .unwrap()
                    .steps
                    .iter()
                    .map(|s| json!([s.id, s.tp, gs(s.action.as_bytes()), gs(s.reason.as_bytes())]))
                    .collect();
                drop(t);
                steps.push((
                    rname,
                    StepGot::Plan(dump_rows(&ctx, p)),
                    Value::Array(trace),
                ));
            }
            Err(e) => {
                let got = match blocked_by(&e) {
                    Some(b) => StepGot::Blocked(b.to_string()),
                    None => StepGot::Plan(json!({"err": e.to_string()})),
                };
                steps.push((rname, got, Value::Null));
                break;
            }
        }
    }
    let warns = ctx
        .vars
        .stmt_ctx()
        .get_warnings()
        .iter()
        .map(|w| json!([w.level, gs(&w.err.error())]))
        .collect();
    let logs = logs.lines.lock().unwrap().clone();
    Got { steps, warns, logs }
}

#[test]
fn govec_joinreorder() {
    let mut s = String::new();
    flate2::read::GzDecoder::new(std::fs::File::open(vectors()).expect("vectors"))
        .read_to_string(&mut s)
        .unwrap();
    let mut lines = s.lines();
    let header: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(header["domain"], "joinreorder");
    let list_blocked = std::env::var_os("GOVEC_JOINREORDER_BLOCKED").is_some();
    let (mut records, mut steps_equal, mut traces_equal) = (0usize, 0usize, 0usize);
    let (mut records_equal, mut with_logs) = (0usize, 0usize);
    let mut blocked: BTreeMap<String, usize> = BTreeMap::new();
    let mut diffs = Vec::new();
    for line in lines {
        let rec: Value = serde_json::from_str(line).unwrap();
        records += 1;
        let args = rec["args"].as_array().unwrap();
        let out = &rec["out"];
        let want = out["steps"].as_array().unwrap();
        let got = match catch_unwind(AssertUnwindSafe(|| replay(args, out))) {
            Ok(g) => g,
            Err(e) => {
                if want.iter().any(|w| w.get("panic").is_some()) {
                    steps_equal += 1;
                    continue;
                }
                let msg = e
                    .downcast_ref::<String>()
                    .cloned()
                    .or_else(|| e.downcast_ref::<&str>().map(|s| s.to_string()))
                    .unwrap_or_default();
                diffs.push(format!("{}: panic {msg}", args[1]));
                continue;
            }
        };
        let mut all_equal = true;
        let mut stopped = false;
        for (i, (rname, g, trace)) in got.steps.iter().enumerate() {
            let Some(w) = want.get(i) else {
                diffs.push(format!(
                    "{}: Go stopped after {} steps: {}",
                    args[1],
                    want.len(),
                    want[want.len() - 1]
                ));
                all_equal = false;
                break;
            };
            assert_eq!(rname, w["rule"].as_str().unwrap(), "rule name mismatch");
            if w.get("panic").is_some() {
                diffs.push(format!(
                    "{} {} step {i} {rname}: Go panicked ({}), rust did not panic",
                    args[1], args[3], w["panic"]
                ));
                all_equal = false;
                break;
            }
            match g {
                StepGot::Blocked(b) => {
                    if list_blocked {
                        eprintln!("blocked {rname}:{b}: {} {}", args[1], args[4]);
                    }
                    *blocked.entry(format!("{rname}:{b}")).or_default() += 1;
                    stopped = true;
                }
                StepGot::Plan(plan) => {
                    if let Some(e) = w.get("err") {
                        if plan.get("err") != Some(e) {
                            diffs.push(format!(
                                "{} {} step {i} {rname}: Go error {e}, rust {plan}",
                                args[1], args[3]
                            ));
                            all_equal = false;
                        }
                        break;
                    }
                    if plan == &w["plan"] {
                        steps_equal += 1;
                    } else {
                        diffs.push(format!(
                            "{} {} {} step {i} {rname}: {}",
                            args[1],
                            args[3],
                            args[4],
                            first_diff(&w["plan"], plan, String::new()).unwrap_or_default()
                        ));
                        all_equal = false;
                        break;
                    }
                    if trace == &w["trace"] {
                        traces_equal += 1;
                    } else {
                        diffs.push(format!(
                            "{} {} step {i} {rname} trace: {}",
                            args[1],
                            args[3],
                            first_diff(&w["trace"], trace, String::new()).unwrap_or_default()
                        ));
                        all_equal = false;
                    }
                }
            }
        }
        if stopped || !all_equal {
            continue;
        }
        if got.steps.len() != want.len() {
            diffs.push(format!(
                "{}: {} steps in rust, {} in Go",
                args[1],
                got.steps.len(),
                want.len()
            ));
            continue;
        }
        let want_warns = out["w"].as_array().unwrap();
        if &got.warns != want_warns {
            diffs.push(format!(
                "{} {}: warnings\n    go:   {:?}\n    rust: {:?}",
                args[1], args[4], want_warns, got.warns
            ));
            continue;
        }
        let want_logs = out["logs"].as_array().unwrap();
        if &got.logs != want_logs {
            diffs.push(format!(
                "{}: logs\n    go:   {:?}\n    rust: {:?}",
                args[1], want_logs, got.logs
            ));
            continue;
        }
        if !want_logs.is_empty() {
            with_logs += 1;
        }
        records_equal += 1;
    }
    eprintln!(
        "joinreorder: {records} records, {records_equal} equal to Go (plans, traces, warnings, logs; {with_logs} with log lines), {steps_equal} rule steps equal ({traces_equal} traces), blocked {blocked:?}, {} differences",
        diffs.len()
    );
    for d in diffs.iter().take(20) {
        eprintln!("{d}");
    }
    let pinned: BTreeMap<String, usize> = EXPECTED_BLOCKED
        .iter()
        .map(|(k, v)| (k.to_string(), *v))
        .collect();
    assert!(diffs.is_empty(), "{} differences", diffs.len());
    assert_eq!(blocked, pinned, "boundary counts changed");
}
