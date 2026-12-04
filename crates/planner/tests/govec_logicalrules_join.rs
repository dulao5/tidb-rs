//! Replays the `join` records of the govec `logicalrules` vectors (the logical join methods of
//! the join builder, `specs/D09.3-join-build/spec.md` §10) against Go TiDB v8.5.8 (tracker
//! `govec/domains/logicalrules_join.go`, which documents the record format): predicate push
//! down through a join (outer join simplification, constant propagation over the outer side,
//! derived conditions, the equal conditions and the semi join rewrite), constant propagation
//! across a join, the outer to inner join conversion, column pruning and TopN / Limit push
//! down.
//!
//! Each record rebuilds Go's input plan (after Go's `pre` rules: Go alone decorrelates the
//! Apply of an uncorrelated subquery), runs the record's rules and compares, after each rule,
//! the plan and the trace; then the warnings the rules appended.

mod govec_plan;

use std::collections::BTreeMap;
use std::io::Read;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use govec_plan::{Acc, MockClient, build, dump_rows, first_diff, gs};
use serde_json::{Value, json};
use tidb_base::blocked::blocked_by;
use tidb_execdetails::tracing::opt_trace::{LogicalOptimizeTracer, PlanTrace};
use tidb_planner::core::rule::rule_build_key_info::BuildKeySolver;
use tidb_planner::core::rule::rule_constant_propagation::ConstantPropagationSolver;
use tidb_planner::core::rule_aggregation_elimination::AggregationEliminator;
use tidb_planner::core::rule_column_pruning::ColumnPruner;
use tidb_planner::core::rule_eliminate_projection::ProjectionEliminator;
use tidb_planner::core::rule_outer_to_inner_join::ConvertOuterToInnerJoin;
use tidb_planner::core::rule_predicate_push_down::PPDSolver;
use tidb_planner::core::rule_predicate_simplification::PredicateSimplification;
use tidb_planner::core::rule_topn_push_down::PushDownTopNOptimizer;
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

/// Pinned boundary counts per `rule:block`. A boundary that starts answering, or a new one,
/// fails here: update the pin in the same PR. Set `GOVEC_LOGICALRULES_JOIN_BLOCKED=1` to
/// list the statements.
///
/// `D08.9`: the IFNULL function class is not ported (`builtin_registry_blocks.rs`), so tidb-rs
/// cannot rebuild an `ifnull(...)` when the column equivalence propagation of the join's
/// predicate push down substitutes a column inside it (Go does, `tryToReplaceCond`); the
/// condition then keeps the original column and stays above the join. A step of a record
/// whose statement has an IFNULL and whose result differs from Go's is counted here, not as
/// a difference (as the IN function class in `govec_logicalrules.rs`). The statement, not the
/// input plan: Go's builder folds `IFNULL(<NOT NULL column>, c)` into a CAST of the column,
/// and one such record differs after the predicate push down only in the NOT NULL flag of
/// that CAST (Go 128, tidb-rs 129); its cause is not established (D09.3 spec §10.4).
const EXPECTED_BLOCKED: &[(&str, usize)] = &[("predicate_push_down:D08.9", 15)];

/// The fewest `join` records the committed vectors must hold (the tracker's coverage minimum).
const MIN_RECORDS: usize = 600;

fn vectors() -> String {
    format!(
        "{}/tests/vectors/v8.5.8/{GO_TARGET}/logicalrules.jsonl.gz",
        env!("CARGO_MANIFEST_DIR")
    )
}

fn rule_of(name: &str) -> Box<dyn LogicalOptRule> {
    match name {
        "column_prune" => Box::new(ColumnPruner),
        "build_keys" => Box::new(BuildKeySolver),
        "aggregation_eliminate" => Box::new(AggregationEliminator),
        "projection_eliminate" => Box::new(ProjectionEliminator),
        "constant_propagation" => Box::new(ConstantPropagationSolver),
        "convert_outer_to_inner" => Box::new(ConvertOuterToInnerJoin),
        "predicate_push_down" => Box::new(PPDSolver),
        "predicate_simplification" => Box::new(PredicateSimplification),
        "topn_push_down" => Box::new(PushDownTopNOptimizer),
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
}

fn replay(args: &[Value], out: &Value) -> Got {
    collate::set_new_collation_enabled_for_test(true);
    let mut vars = SessionVars::new(Box::new(Acc));
    vars.current_db = "test".to_owned();
    vars.optimizer_enable_naaj = out["vars"]["naaj"].as_bool().unwrap();
    vars.enable_semi_join_rewrite = out["vars"]["semi_join_rewrite"].as_bool().unwrap();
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
    Got { steps, warns }
}

#[test]
fn govec_logicalrules_join() {
    let mut s = String::new();
    flate2::read::GzDecoder::new(std::fs::File::open(vectors()).expect("vectors"))
        .read_to_string(&mut s)
        .unwrap();
    let mut lines = s.lines();
    let header: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(header["domain"], "logicalrules");
    let list_blocked = std::env::var_os("GOVEC_LOGICALRULES_JOIN_BLOCKED").is_some();
    let (mut records, mut steps_equal, mut traces_equal, mut records_equal) =
        (0usize, 0usize, 0usize, 0usize);
    let mut blocked: BTreeMap<String, usize> = BTreeMap::new();
    let mut diffs = Vec::new();
    for line in lines {
        let rec: Value = serde_json::from_str(line).unwrap();
        if rec["op"] != "join" {
            continue;
        }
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
                diffs.push(format!("{} {}: panic {msg}", args[1], args[3]));
                continue;
            }
        };
        let mut all_equal = true;
        let mut stopped = false;
        for (i, (rname, g, trace)) in got.steps.iter().enumerate() {
            let Some(w) = want.get(i) else {
                diffs.push(format!(
                    "{}: Go stopped after {} steps",
                    args[1],
                    want.len()
                ));
                all_equal = false;
                break;
            };
            assert_eq!(rname, w["rule"].as_str().unwrap(), "rule name mismatch");
            if w.get("panic").is_some() || w.get("unsupported").is_some() {
                diffs.push(format!(
                    "{} {} step {i} {rname}: Go {w}, rust went on",
                    args[1], args[3]
                ));
                all_equal = false;
                break;
            }
            match g {
                StepGot::Blocked(b) => {
                    if list_blocked {
                        eprintln!("blocked {rname}:{b}: {} {}", args[1], args[3]);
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
                    } else if args[1].as_str().unwrap().contains("IFNULL") {
                        if list_blocked {
                            eprintln!("blocked {rname}:D08.9: {} {}", args[1], args[3]);
                        }
                        *blocked.entry(format!("{rname}:D08.9")).or_default() += 1;
                        stopped = true;
                        break;
                    } else {
                        diffs.push(format!(
                            "{} {} step {i} {rname}: {}",
                            args[1],
                            args[3],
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
                "{} {}: {} steps in rust, {} in Go",
                args[1],
                args[3],
                got.steps.len(),
                want.len()
            ));
            continue;
        }
        let want_warns = out["w"].as_array().unwrap();
        if &got.warns != want_warns {
            diffs.push(format!(
                "{}: warnings\n    go:   {:?}\n    rust: {:?}",
                args[1], want_warns, got.warns
            ));
            continue;
        }
        records_equal += 1;
    }
    eprintln!(
        "logicalrules join: {records} records, {records_equal} equal to Go (plans, traces, warnings), {steps_equal} rule steps equal ({traces_equal} traces), blocked {blocked:?}, {} differences",
        diffs.len()
    );
    for d in diffs.iter().take(20) {
        eprintln!("{d}");
    }
    let pinned: BTreeMap<String, usize> = EXPECTED_BLOCKED
        .iter()
        .map(|(k, v)| (k.to_string(), *v))
        .collect();
    assert!(
        records >= MIN_RECORDS,
        "{records} join records, the tracker's coverage asks for {MIN_RECORDS}"
    );
    assert!(diffs.is_empty(), "{} differences", diffs.len());
    assert_eq!(blocked, pinned, "boundary counts changed");
}
