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
/// input plan: Go's builder folds `IFNULL(<NOT NULL column>, c)` into a CAST of the column.
/// Each such step is also pinned by statement in `IFNULL_BOUNDARY`.
///
/// `cast-not-null`: one record whose only difference after the predicate push down is the
/// NOT NULL flag of such a CAST (Go 128, tidb-rs 129). Go's `tryToReplaceCond` rebuilds the
/// function with the original function's own type pointer
/// (`pkg/expression/constant_propagation.go:206`, `GetType` returns `RetType` itself), and
/// `BuildCastFunctionWithCheck` clears `NotNullFlag` on it in place when the substituted
/// argument is nullable (`pkg/expression/builtin_cast.go:2466-2471`), so the original CAST,
/// still kept on the DataSource, loses NOT NULL too; tidb-rs's `try_to_replace_cond` clones
/// the type. Expression layer, not this block; issue #747 decides between porting the
/// aliasing and a ruling (D09.3 spec §10.4). Pinned by statement in `CAST_NOT_NULL_ALIAS`.
const EXPECTED_BLOCKED: &[(&str, usize)] = &[
    ("predicate_push_down:D08.9", IFNULL_BOUNDARY.len()),
    (
        "predicate_push_down:cast-not-null",
        CAST_NOT_NULL_ALIAS.len(),
    ),
];

/// The steps of `predicate_push_down:D08.9`, as `<rules> <statement>` (the record's rule list
/// as JSON, a space, the statement), in vector order.
const IFNULL_BOUNDARY: &[&str] = &[
    r#"["column_prune","build_keys","aggregation_eliminate","projection_eliminate","constant_propagation","convert_outer_to_inner","predicate_push_down","predicate_simplification","topn_push_down","column_prune"] SELECT * FROM tn x0 JOIN t3 x1 ON x0.c = x1.b AND IFNULL(x1.b, 2) = 0 JOIN t4 x2 ON x0.c = x2.b AND (x0.b = 6 OR x1.c + 1 > 8) WHERE x1.b >= 5 AND x0.b IS NULL ORDER BY x2.c LIMIT 1"#,
    r#"["column_prune","build_keys","aggregation_eliminate","projection_eliminate","constant_propagation","convert_outer_to_inner","predicate_push_down","predicate_simplification","topn_push_down","column_prune"] SELECT * FROM t1 x0 JOIN t3 x1 ON x0.b = x1.b WHERE x1.c = 2 AND (x1.a = 2 OR IFNULL(x0.b, 2) = 1)"#,
    r#"["column_prune","build_keys","aggregation_eliminate","projection_eliminate","constant_propagation","convert_outer_to_inner","predicate_push_down","predicate_simplification","topn_push_down","column_prune"] SELECT x1.a, x0.b FROM t1 x0 LEFT JOIN t2 x1 ON x0.a = x1.c WHERE IFNULL(x1.b, 0) = 1 AND x1.a >= 2 AND x1.b = 2 ORDER BY x1.a LIMIT 1"#,
    r#"["column_prune","build_keys","aggregation_eliminate","projection_eliminate","constant_propagation","convert_outer_to_inner","predicate_push_down","predicate_simplification","topn_push_down","column_prune"] SELECT x1.d FROM t3 x0 RIGHT JOIN tn x1 ON x0.c = x1.a AND x0.b IS NOT NULL LEFT JOIN t4 x2 ON x1.b = x2.b WHERE x0.b >= 1 AND IFNULL(x1.a, 2) = 1 ORDER BY x2.c LIMIT 2"#,
    r#"["constant_propagation","convert_outer_to_inner","predicate_push_down","topn_push_down","column_prune"] SELECT * FROM t3 x0 JOIN t1 x1 ON x0.b = x1.a AND (IFNULL(x0.b, 2) = 2 AND x0.b IS NULL) OR (x1.d > 3 AND x0.a IS NOT NULL) LEFT JOIN tn x2 ON x1.b = x2.b WHERE x1.b > 3 AND (x2.c IS NULL AND x0.c IS NOT NULL) OR (x0.d + 0 > 8 AND x2.a >= 9)"#,
    r#"["constant_propagation","convert_outer_to_inner","predicate_push_down","topn_push_down","column_prune"] SELECT x2.d, x1.a, x2.b FROM t1 x0 LEFT JOIN t4 x1 ON x0.a = x1.c AND x0.b > x1.d JOIN t1 x2 ON x0.a = x2.b AND (x1.c != 6 OR x1.b != x1.c) WHERE (IFNULL(x0.b, 1) = 0 OR x2.c = 6) AND x2.b != 9 AND (IFNULL(x0.d, 1) = 0 OR IFNULL(x2.b, 1) = 0) LIMIT 1"#,
    r#"["column_prune","build_keys","aggregation_eliminate","projection_eliminate","constant_propagation","convert_outer_to_inner","predicate_push_down","predicate_simplification","topn_push_down","column_prune"] SELECT x1.d, x0.d, x0.a FROM t1 x0 RIGHT JOIN t1 x1 ON x0.c = x1.c AND IFNULL(x1.c, 2) = 0 WHERE x0.d IS NOT NULL AND x1.a > 6 AND (x1.b != 3 OR IFNULL(x1.b, 0) = 2)"#,
    r#"["column_prune","build_keys","aggregation_eliminate","projection_eliminate","constant_propagation","convert_outer_to_inner","predicate_push_down","predicate_simplification","topn_push_down","column_prune"] SELECT x2.c, x2.b, x0.a FROM t3 x0 LEFT JOIN tn x1 ON x0.a = x1.c JOIN t1 x2 ON x0.c = x2.c WHERE (IFNULL(x0.c, 2) = 1 AND x0.a != x0.a) OR (x2.a > 7 AND x2.b != x2.a) AND x2.c + 0 > 7 ORDER BY x2.c LIMIT 2"#,
    r#"["column_prune","build_keys","aggregation_eliminate","projection_eliminate","constant_propagation","convert_outer_to_inner","predicate_push_down","predicate_simplification","topn_push_down","column_prune"] SELECT x1.a, x0.b FROM t3 x0 RIGHT JOIN tn x1 ON x0.b = x1.b AND (x0.c < 9 OR IFNULL(x0.b, 1) = 1) LEFT JOIN tn x2 ON x0.a = x2.b WHERE (x2.a >= 9 AND x2.d + 1 > 4) OR (x0.d >= 6 AND x2.a = 9) AND x1.a IS NOT NULL AND (x1.d < 7 AND x2.b > 2) OR (x2.c + 2 > 3 AND x2.d IS NOT NULL) LIMIT 2"#,
    r#"["column_prune","build_keys","aggregation_eliminate","projection_eliminate","constant_propagation","convert_outer_to_inner","predicate_push_down","predicate_simplification","topn_push_down","column_prune"] SELECT * FROM tn x0 RIGHT JOIN t1 x1 ON x0.c = x1.a AND (x0.a < 7 OR IFNULL(x0.c, 0) = 0) JOIN t1 x2 ON x0.a = x2.a"#,
    r#"["column_prune","build_keys","aggregation_eliminate","projection_eliminate","constant_propagation","convert_outer_to_inner","predicate_push_down","predicate_simplification","topn_push_down","column_prune"] SELECT * FROM t1 x0 JOIN t3 x1 ON x0.a = x1.b AND x1.b = 3 JOIN tn x2 ON x1.b = x2.b AND x0.d != 5 WHERE (x2.c > 7 AND x2.a = 8) OR (x0.c IS NULL AND IFNULL(x1.a, 1) = 1) AND IFNULL(x0.a, 1) = 0 AND (IFNULL(x2.b, 2) = 1 OR x1.d IS NOT NULL)"#,
    r#"["column_prune","build_keys","aggregation_eliminate","projection_eliminate","constant_propagation","convert_outer_to_inner","predicate_push_down","predicate_simplification","topn_push_down","column_prune"] SELECT * FROM t2 x0 LEFT JOIN t1 x1 ON x0.b = x1.a AND IFNULL(x0.b, 0) = 2 RIGHT JOIN t1 x2 ON x0.a = x2.b WHERE x1.a >= 7 AND (x0.d IS NOT NULL OR x2.b < 4)"#,
    r#"["constant_propagation","convert_outer_to_inner","predicate_push_down","topn_push_down","column_prune"] SELECT x0.a, x0.c, x2.a FROM t2 x0 JOIN t2 x1 ON x0.b = x1.c RIGHT JOIN t3 x2 ON x1.a = x2.b AND x2.d > x0.d WHERE x0.a = x1.c AND (x2.b != 4 AND x0.d + 1 > 5) OR (x0.d != 5 AND IFNULL(x2.b, 1) = 1)"#,
    r#"["column_prune","build_keys","aggregation_eliminate","projection_eliminate","constant_propagation","convert_outer_to_inner","predicate_push_down","predicate_simplification","topn_push_down","column_prune"] SELECT x0.d, x2.d, x2.a FROM t3 x0 JOIN t4 x1 ON x0.c = x1.b LEFT JOIN t4 x2 ON x1.a = x2.b AND x1.d > 6 WHERE x2.b + 2 > 9 AND (x0.b < 1 OR IFNULL(x0.c, 0) = 1) ORDER BY x1.a LIMIT 4"#,
];

/// The steps of `predicate_push_down:cast-not-null` (#747), in the same form.
const CAST_NOT_NULL_ALIAS: &[&str] = &[
    r#"["constant_propagation","convert_outer_to_inner","predicate_push_down","topn_push_down","column_prune"] SELECT x1.b, x1.a, x0.b FROM t1 x0 JOIN t4 x1 ON x0.a = x1.c AND IFNULL(x0.a, 0) = 0 RIGHT JOIN t4 x2 ON x0.c = x2.a AND (x2.c != 1 AND x1.c IS NOT NULL) OR (x2.b > x2.b AND x2.c IS NOT NULL)"#,
];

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
    let mut pinned_steps: Vec<String> = Vec::new();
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
                        let key = format!("{} {}", args[3], args[1].as_str().unwrap());
                        let bucket = if CAST_NOT_NULL_ALIAS.contains(&key.as_str()) {
                            "cast-not-null"
                        } else {
                            "D08.9"
                        };
                        if list_blocked {
                            eprintln!("blocked {rname}:{bucket}: {key}");
                        }
                        *blocked.entry(format!("{rname}:{bucket}")).or_default() += 1;
                        pinned_steps.push(key);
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
    let mut want_sorted: Vec<&str> = IFNULL_BOUNDARY
        .iter()
        .chain(CAST_NOT_NULL_ALIAS)
        .copied()
        .collect();
    want_sorted.sort_unstable();
    let mut got_sorted: Vec<&str> = pinned_steps.iter().map(String::as_str).collect();
    got_sorted.sort_unstable();
    assert_eq!(
        got_sorted, want_sorted,
        "the statements at the IFNULL / CAST NOT NULL boundaries changed"
    );
}
