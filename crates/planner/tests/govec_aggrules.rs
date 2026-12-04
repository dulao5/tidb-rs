//! Replays the govec `aggrules` vectors (VS2-01: BuildKeySolver D09.13, DataSource &
//! LogicalSelection BuildKeyInfo D09.14, and D09.9 Part 1 aggregation rules:
//! AggregationEliminator, SkewDistinctAggRewriter, MaxMinEliminator, AggregationPushDownSolver)
//! against Go TiDB v8.5.8 (tracker `govec/domains/aggrules.go`).

mod govec_plan;

use std::collections::BTreeMap;
use std::io::Read;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use govec_plan::{Acc, MockClient, build, dump, first_diff, gs};
use serde_json::{Value, json};
use tidb_base::blocked::blocked_by;
use tidb_execdetails::tracing::opt_trace::{LogicalOptimizeTracer, PlanTrace};
use tidb_planner::core::rule::rule_build_key_info::BuildKeySolver;
use tidb_planner::core::rule_aggregation_elimination::AggregationEliminator;
use tidb_planner::core::rule_aggregation_push_down::AggregationPushDownSolver;
use tidb_planner::core::rule_aggregation_skew_rewrite::SkewDistinctAggRewriter;
use tidb_planner::core::rule_column_pruning::ColumnPruner;
use tidb_planner::core::rule_eliminate_projection::ProjectionEliminator;
use tidb_planner::core::rule_max_min_eliminate::MaxMinEliminator;
use tidb_planner::core::rule_predicate_push_down::PPDSolver;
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

/// Pinned boundary counts per `rule:block` for Part 1 (D09.9 spec §5, §7.2):
/// - `aggregation_eliminate:D08.9` / `aggregation_push_down:D08.9`: `rewriteCount` (`if`) and
///   `rewriteBitFunc` (`ifnull`) wait for D08.9 control-flow builtins.
/// - `max_min_eliminate:D08.9`: `WHERE a IN (...)` hits `points2EqOrInCond` (`in`, D08.9).
///
/// The multi max/min composition by inner joins (D09.9 Part 2, ported with the join reorder
/// D09.10) gives a plan with joins, which this domain's Go dump does not cover (Go records
/// "unsupported"): the Rust plan must contain the join and the trace must equal Go's; the
/// plans themselves are compared by the joinreorder domain (`govec_joinreorder.rs`).
const EXPECTED_BLOCKED: &[(&str, usize)] = &[
    ("aggregation_eliminate:D08.9", 24),
    ("aggregation_push_down:D08.9", 1),
];

fn vectors() -> String {
    format!(
        "{}/tests/vectors/v8.5.8/{GO_TARGET}/aggrules.jsonl.gz",
        env!("CARGO_MANIFEST_DIR")
    )
}

/// Whether the light dump `plan` has an operator of type `tp`.
fn contains_tp(plan: &Value, tp: &str) -> bool {
    plan["tp"] == tp
        || plan["children"]
            .as_array()
            .is_some_and(|cs| cs.iter().any(|c| contains_tp(c, tp)))
}

// ---------------------------------------------------------------- replay

fn rule_of(name: &str) -> Box<dyn LogicalOptRule> {
    match name {
        "column_prune" => Box::new(ColumnPruner),
        "build_keys" => Box::new(BuildKeySolver),
        "aggregation_eliminate" => Box::new(AggregationEliminator),
        "skew_distinct_agg_rewrite" => Box::new(SkewDistinctAggRewriter),
        "projection_eliminate" => Box::new(ProjectionEliminator),
        "max_min_eliminate" => Box::new(MaxMinEliminator),
        "predicate_push_down" => Box::new(PPDSolver),
        "aggregation_push_down" => Box::new(AggregationPushDownSolver),
        "topn_push_down" => Box::new(PushDownTopNOptimizer),
        n => panic!("rule {n}"),
    }
}

enum StepGot {
    Plan(Value),
    Blocked(String),
}

fn replay(args: &[Value], out: &Value) -> Vec<(String, StepGot, Value)> {
    collate::set_new_collation_enabled_for_test(true);
    let mut vars = SessionVars::new(Box::new(Acc));
    let opts = &args[4];
    vars.enable_skew_distinct_agg = opts["skew"].as_bool().unwrap();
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
    let mut got = Vec::new();
    for (i, name) in args[3].as_array().unwrap().iter().enumerate() {
        let name = name.as_str().unwrap();
        let rule = rule_of(name);
        let rname = rule.name().to_owned();
        opt.append_before_rule_optimize(i as isize, &rname, PlanTrace::default);
        match rule.optimize(&mut ctx, p, &opt) {
            Ok((np, _)) => {
                p = np;
                let t = tracer.lock();
                let steps = t.steps().unwrap();
                let trace: Vec<Value> = steps
                    .last()
                    .unwrap()
                    .steps
                    .iter()
                    .map(|s| json!([s.id, s.tp, gs(s.action.as_bytes()), gs(s.reason.as_bytes())]))
                    .collect();
                drop(t);
                got.push((rname, StepGot::Plan(dump(&ctx, p)), Value::Array(trace)));
            }
            Err(e) => match blocked_by(&e) {
                Some(b) => {
                    got.push((rname, StepGot::Blocked(b.to_string()), Value::Null));
                    break;
                }
                None => {
                    got.push((
                        rname,
                        StepGot::Plan(json!({"err": e.to_string()})),
                        Value::Null,
                    ));
                    break;
                }
            },
        }
    }
    got
}

#[test]
fn govec_aggrules() {
    let mut s = String::new();
    flate2::read::GzDecoder::new(std::fs::File::open(vectors()).expect("vectors"))
        .read_to_string(&mut s)
        .unwrap();
    let mut lines = s.lines();
    let header: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(header["domain"], "aggrules");
    let (mut records, mut steps_equal, mut traces_equal) = (0usize, 0usize, 0usize);
    let mut unsupported_equal = 0usize;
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
        for (i, (rname, g, trace)) in got.iter().enumerate() {
            let w = &want[i];
            assert_eq!(rname, w["rule"].as_str().unwrap(), "rule name mismatch");
            if w.get("panic").is_some() {
                diffs.push(format!(
                    "{} {} step {i} {rname}: Go panicked ({}), rust did not panic",
                    args[1], args[3], w["panic"]
                ));
                break;
            }
            match g {
                StepGot::Blocked(b) => {
                    *blocked.entry(format!("{rname}:{b}")).or_default() += 1;
                }
                StepGot::Plan(plan) => {
                    if let Some(tp) = w.get("unsupported").and_then(Value::as_str) {
                        if !contains_tp(plan, tp) {
                            diffs.push(format!(
                                "{} {} step {i} {rname}: Go unsupported {tp}, rust plan has none",
                                args[1], args[3]
                            ));
                        } else if trace == &w["trace"] {
                            unsupported_equal += 1;
                            traces_equal += 1;
                        } else {
                            diffs.push(format!(
                                "{} {} step {i} {rname} trace: {}",
                                args[1],
                                args[3],
                                first_diff(&w["trace"], trace, String::new()).unwrap_or_default()
                            ));
                        }
                        break;
                    }
                    if plan == &w["plan"] {
                        steps_equal += 1;
                    } else {
                        diffs.push(format!(
                            "{} {} step {i} {rname}: {}",
                            args[1],
                            args[3],
                            first_diff(&w["plan"], plan, String::new()).unwrap_or_default()
                        ));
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
                    }
                }
            }
        }
    }
    eprintln!(
        "aggrules: {records} records, {steps_equal} rule steps equal to Go ({traces_equal} traces), {unsupported_equal} steps with an operator outside the Go dump (trace equal), blocked {blocked:?}, {} differences",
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
