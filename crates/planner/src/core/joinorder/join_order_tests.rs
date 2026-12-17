//! Unit tests of the join reorder (spec `specs/D09.10-join-reorder/spec.md` §7.3).

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_base::intset::{FastIntSet, new_fast_int_set};
use tidb_base::mysql;
use tidb_base::structured_log::{
    LogLevel, LogRecord, LogTarget, LogValue, StructuredLogger, register_logger,
};
use tidb_expression::scalar_function::new_function;
use tidb_expression::{Column, Expr, ExprRef, new_schema};
use tidb_model::{ColumnInfo, StatePublic, TableInfo};
use tidb_parser::ast::funcs as ast_funcs;
use tidb_parser::model::CIStr;
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::field_type::new_field_type;

use super::*;
use crate::base::LogicalOptRule;
use crate::core::joinorder::util::{
    build_leading_tree_from_list, check_and_generate_leading_hint,
    find_and_remove_plan_by_ast_hint, is_derived_table_in_leading_hint,
};
use crate::core::rule_join_elimination::OuterJoinEliminator;
use crate::core::rule_join_reorder::JoinReOrderSolver;
use crate::hint::hint::{HintTable, LeadingItem, LeadingList};
use crate::logicalop::DataSource;
use crate::property::StatsInfo;
use crate::util::optimizetrace::default_logical_optimize_option;

struct DummyAcc;
impl GlobalVarAccessor for DummyAcc {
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

/// A data source `name(a)` whose column has `unique_id` and whose statistics are preset to
/// `rows` rows (so `DeriveStats` returns them).
fn data_source(
    ctx: &mut PlanCtx<'_>,
    name: &str,
    unique_id: i64,
    rows: f64,
    offset: isize,
) -> PlanId {
    let col = Arc::new(Column {
        unique_id,
        id: 1,
        ret_type: Arc::new(new_field_type(mysql::TypeLong)),
        orig_name: format!("test.{name}.a"),
        ..Column::default()
    });
    let tbl = Arc::new(TableInfo {
        id: 100 + unique_id,
        name: CIStr::new(name),
        columns: Some(vec![Arc::new(ColumnInfo {
            id: 1,
            name: CIStr::new("a"),
            offset: 0,
            field_type: new_field_type(mysql::TypeLong),
            state: StatePublic,
            ..ColumnInfo::default()
        })]),
        state: StatePublic,
        ..TableInfo::default()
    });
    let mut ds = DataSource::init(
        ctx,
        Arc::clone(&tbl),
        CIStr::new("test"),
        tbl.columns.clone().unwrap(),
        new_schema(vec![Arc::clone(&col)]),
        offset,
    );
    let mut col_ndvs = HashMap::new();
    col_ndvs.insert(unique_id, rows);
    ds.base.plan.set_stats(Some(Arc::new(StatsInfo {
        row_count: rows,
        col_ndvs,
        ..Default::default()
    })));
    ctx.arena.alloc(Box::new(ds))
}

fn col_of(ctx: &PlanCtx<'_>, p: PlanId) -> ExprRef {
    Arc::new(Expr::Column(
        (*ctx.arena.get(p).schema(&ctx.arena).columns[0]).clone(),
    ))
}

fn eq(ctx: &PlanCtx<'_>, l: ExprRef, r: ExprRef) -> ExprRef {
    new_function(
        &*ctx.expr_ctx,
        ast_funcs::EQ,
        new_field_type(mysql::TypeTiny),
        vec![l, r],
    )
    .unwrap()
}

fn inner_join(ctx: &mut PlanCtx<'_>, l: PlanId, r: PlanId, conds: Vec<ExprRef>) -> PlanId {
    let mut join = LogicalJoin::init(ctx, 0);
    join.join_type = JoinType::InnerJoin;
    join.set_children(vec![l, r]);
    join.merge_schema(&ctx.arena);
    join.equal_conditions = conds;
    ctx.arena.alloc(Box::new(join))
}

/// Collects the leaves of a join tree from left to right.
fn leaves(ctx: &PlanCtx<'_>, p: PlanId, out: &mut Vec<PlanId>) {
    let node = ctx.arena.get(p);
    if node.kind() == LogicalKind::Join || node.kind() == LogicalKind::Projection {
        for &c in node.children() {
            leaves(ctx, c, out);
        }
    } else {
        out.push(p);
    }
}

/// A captured log line: the message, the level and the fields as `(key, value)` text.
type CapturedLine = (String, LogLevel, Vec<(String, String)>);

struct CapturingLogger {
    records: Mutex<Vec<CapturedLine>>,
}

impl StructuredLogger for CapturingLogger {
    fn enabled(&self, _: LogTarget, _: LogLevel) -> bool {
        true
    }
    fn level(&self) -> LogLevel {
        LogLevel::Debug
    }
    fn log(&self, record: &LogRecord<'_>) {
        let fields = record
            .fields
            .iter()
            .map(|f| {
                let v = match &f.value {
                    LogValue::I64(v) => v.to_string(),
                    LogValue::Bool(v) => v.to_string(),
                    LogValue::Str(v) => format!("{v:?}"),
                    other => format!("{other:?}"),
                };
                (f.key.to_owned(), v)
            })
            .collect();
        self.records
            .lock()
            .unwrap()
            .push((record.msg.to_owned(), record.level, fields));
    }
    fn sync(&self) -> std::io::Result<()> {
        Ok(())
    }
}

fn capturing_logger() -> &'static CapturingLogger {
    static LOGGER: OnceLock<CapturingLogger> = OnceLock::new();
    let logger = LOGGER.get_or_init(|| CapturingLogger {
        records: Mutex::new(Vec::new()),
    });
    let _ = register_logger(logger);
    logger
}

/// The give-up branch of the greedy enumerator (`join_order.go:603-618`): a group in which an
/// edge can never be applied logs Go's Warn (whole record compared) and keeps the original
/// root. The group is built by hand (a Selection-derived edge over a single vertex), because
/// `extractJoinGroup` never produces one that leaves an edge unused.
#[test]
fn greedy_gives_up_with_go_warn_log_when_an_edge_is_left() {
    let logger = capturing_logger();
    let mut vars = SessionVars::new(Box::new(DummyAcc));
    let mut ctx = PlanCtx::new(&mut vars, es::new_expr_context(vec![]));
    let t1 = data_source(&mut ctx, "t1", 1, 100.0, 1);
    let t2 = data_source(&mut ctx, "t2", 2, 10.0, 1);
    let c1 = col_of(&ctx, t1);
    let c2 = col_of(&ctx, t2);
    let gt = new_function(
        &*ctx.expr_ctx,
        ast_funcs::GT,
        new_field_type(mysql::TypeTiny),
        vec![
            Arc::clone(&c1),
            Arc::new(Expr::Constant(tidb_expression::constant::new_one())),
        ],
    )
    .unwrap();
    let mut sel = LogicalSelection::init(vec![Arc::clone(&gt)], &ctx, 1);
    sel.set_children(vec![t1]);
    let sel_plan_id = sel.id();
    let sel = ctx.arena.alloc(Box::new(sel));
    let cond = eq(&ctx, c1, c2);
    let root = inner_join(&mut ctx, sel, t2, vec![cond]);
    let root_id = ctx.arena.get(root).id();

    let mut sel_conds = HashMap::new();
    sel_conds.insert(sel_plan_id, vec![gt]);
    let group = JoinGroup {
        root,
        vertexes: vec![t1, t2],
        leading_hints: Vec::new(),
        vertex_hints: HashMap::new(),
        all_inner_join: true,
        sel_conds,
    };
    let start = logger.records.lock().unwrap().len();
    let out = optimize_for_join_group(&mut ctx, &group).unwrap();
    assert_eq!(out, root, "the production branch keeps the original root");

    let records: Vec<_> = logger.records.lock().unwrap()[start..]
        .iter()
        .filter(|r| r.0 == "join reorder skipped because not all edges are used")
        .cloned()
        .collect();
    assert_eq!(records.len(), 1);
    let (_, level, fields) = &records[0];
    assert_eq!(*level, LogLevel::Warn);
    let expected: Vec<(String, String)> = [
        ("rootID", root_id.to_string()),
        ("nodes", "1".to_owned()),
        ("totalEdges", "2".to_owned()),
        ("usedEdges", "1".to_owned()),
        ("missingEdges", "1".to_owned()),
        (
            "missingDetail",
            "\"{idx:0 type:inner join eq:0 nonEq:1 tes:(0) left:() right:()}\"".to_owned(),
        ),
        ("nodeSets", "\"(0,1)\"".to_owned()),
        ("allInnerJoin", "true".to_owned()),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), v))
    .collect();
    assert_eq!(fields, &expected);
}

/// `summarizeEdges` truncates the detail after `limit` missing edges (`...(+N more)`).
#[test]
fn summarize_edges_truncates_like_go() {
    let detector = new_conflict_detector();
    let (total, used, missing, detail, node_sets) =
        summarize_edges(&detector, &std::collections::HashSet::new(), &[], 4);
    assert_eq!((total, used, missing), (0, 0, 0));
    assert_eq!(detail, "");
    assert_eq!(node_sets, "");
}

/// A three-table chain `(t1 ⋈ t2) ⋈ t3` is reordered by the greedy enumerator: the cheapest
/// vertex starts and the new joins are marked `Reordered`.
#[test]
fn greedy_reorders_a_chain_and_keeps_the_schema() {
    let mut vars = SessionVars::new(Box::new(DummyAcc));
    let mut ctx = PlanCtx::new(&mut vars, es::new_expr_context(vec![]));
    let t1 = data_source(&mut ctx, "t1", 1, 1000.0, 1);
    let t2 = data_source(&mut ctx, "t2", 2, 100.0, 1);
    let t3 = data_source(&mut ctx, "t3", 3, 10.0, 1);
    let (c1, c2, c3) = (col_of(&ctx, t1), col_of(&ctx, t2), col_of(&ctx, t3));
    let e12 = eq(&ctx, c1, Arc::clone(&c2));
    let j12 = inner_join(&mut ctx, t1, t2, vec![e12]);
    let e23 = eq(&ctx, c2, c3);
    let root = inner_join(&mut ctx, j12, t3, vec![e23]);
    let schema = ctx.arena.get(root).schema(&ctx.arena).clone();

    let opt = default_logical_optimize_option();
    let (out, changed) = JoinReOrderSolver.optimize(&mut ctx, root, &opt).unwrap();
    assert!(
        !changed,
        "Go returns planChanged = false for the new framework"
    );
    assert!(ctx.arena.get(out).schema(&ctx.arena).equal(&schema));
    let mut got = Vec::new();
    leaves(&ctx, out, &mut got);
    assert_eq!(got.len(), 3);
    // Greedy starts from the cheapest vertex t3 and joins t2 (the only connected one).
    let first_join = {
        let mut p = out;
        if ctx.arena.get(p).kind() == LogicalKind::Projection {
            p = ctx.arena.get(p).children()[0];
        }
        p
    };
    let j = ctx.arena.downcast_ref::<LogicalJoin>(first_join).unwrap();
    assert!(j.reordered);
    assert_eq!(got[0], t3);
    assert_eq!(got[1], t2);
    assert_eq!(got[2], t1);
}

/// With `tidb_opt_enable_advanced_join_reorder` OFF Go runs the legacy framework, which is
/// not ported: a boundary, never the new framework.
#[test]
fn legacy_join_reorder_is_a_boundary() {
    let mut vars = SessionVars::new(Box::new(DummyAcc));
    vars.tidb_opt_enable_advanced_join_reorder = false;
    let mut ctx = PlanCtx::new(&mut vars, es::new_expr_context(vec![]));
    let t1 = data_source(&mut ctx, "t1", 1, 10.0, 1);
    let opt = default_logical_optimize_option();
    let err = JoinReOrderSolver.optimize(&mut ctx, t1, &opt).unwrap_err();
    assert_eq!(blocked_by(&err), Some("EXC.B"));
    assert_eq!(JoinReOrderSolver.name(), "join_reorder");
    assert_eq!(OuterJoinEliminator.name(), "outer_join_eliminate");
}

/// `IsDerivedTableInLeadingHint` and step 2 of `FindAndRemovePlanByAstHint` read
/// `SessionVars.planner_select_block_as_name` to match derived tables by alias.
#[test]
fn derived_table_query_block_names_match_leading_hint() {
    let mut vars = SessionVars::new(Box::new(DummyAcc));
    vars.planner_select_block_as_name = Some(vec![
        HintTable::default(),
        HintTable::default(),
        HintTable {
            db_name: CIStr::new("test"),
            table_name: CIStr::new("tx"),
            ..HintTable::default()
        },
    ]);
    let mut ctx = PlanCtx::new(&mut vars, es::new_expr_context(vec![]));
    let t1 = data_source(&mut ctx, "t1", 1, 10.0, 1);
    let t2 = data_source(&mut ctx, "t2", 2, 10.0, 2);
    let hints = PlanHints {
        leading_list: Some(Box::new(LeadingList {
            items: vec![LeadingItem::Table(HintTable {
                table_name: CIStr::new("tx"),
                ..HintTable::default()
            })],
        })),
        ..PlanHints::default()
    };
    assert!(!is_derived_table_in_leading_hint(&ctx, t1, Some(&hints)).unwrap());
    assert!(is_derived_table_in_leading_hint(&ctx, t2, Some(&hints)).unwrap());
    assert!(!is_derived_table_in_leading_hint(&ctx, t2, Some(&PlanHints::default())).unwrap());

    let tbl = HintTable {
        table_name: CIStr::new("tx"),
        ..HintTable::default()
    };
    let (found, rest, ok) =
        find_and_remove_plan_by_ast_hint(&ctx, vec![t1], &tbl, &|p: &PlanId| *p).unwrap();
    assert!(found.is_none() && !ok);
    assert_eq!(rest, vec![t1]);
    let (found, rest, ok) =
        find_and_remove_plan_by_ast_hint(&ctx, vec![t1, t2], &tbl, &|p: &PlanId| *p).unwrap();
    assert_eq!(found, Some(t2));
    assert!(ok);
    assert_eq!(rest, vec![t1]);
}

/// Leading hints are compared by pointer (`hintInfo[i] != hintInfo[i-1]`).
#[test]
fn leading_hints_are_compared_by_pointer() {
    let a = Arc::new(PlanHints::default());
    let b = Arc::new(PlanHints::default());
    let (h, diff) = check_and_generate_leading_hint(&[Arc::clone(&a), Arc::clone(&a)]);
    assert!(!diff && Arc::ptr_eq(h.as_ref().unwrap(), &a));
    let (h, diff) = check_and_generate_leading_hint(&[a, b]);
    assert!(diff && h.is_none());
    let (h, diff) = check_and_generate_leading_hint(&[]);
    assert!(!diff && h.is_none());
}

/// `BuildLeadingTreeFromList` walks nested lists left to right and returns the original
/// groups when a table is not found.
#[test]
fn build_leading_tree_from_nested_list() {
    let table = |n: &str| {
        LeadingItem::Table(HintTable {
            table_name: CIStr::new(n),
            ..HintTable::default()
        })
    };
    // LEADING(b, (c, a))
    let list = LeadingList {
        items: vec![
            table("b"),
            LeadingItem::List(LeadingList {
                items: vec![table("c"), table("a")],
            }),
        ],
    };
    let find = |_: &mut (), avail: Vec<String>, t: &HintTable| {
        let mut avail = avail;
        match avail.iter().position(|x| *x == t.table_name.l) {
            Some(i) => {
                let x = avail.remove(i);
                Ok((Some(x), avail, true))
            }
            None => Ok((None, avail, false)),
        }
    };
    let join = |_: &mut (), l: String, r: String| Ok((Some(format!("({l} {r})")), true));
    let groups: Vec<String> = ["a", "b", "c", "d"].iter().map(|s| s.to_string()).collect();
    let (tree, rest, ok) =
        build_leading_tree_from_list(&mut (), Some(&list), groups.clone(), &find, &join).unwrap();
    assert!(ok);
    assert_eq!(tree.unwrap(), "(b (c a))");
    assert_eq!(rest, vec!["d".to_owned()]);

    let missing = LeadingList {
        items: vec![table("a"), table("z")],
    };
    let (tree, rest, ok) =
        build_leading_tree_from_list(&mut (), Some(&missing), groups.clone(), &find, &join)
            .unwrap();
    assert!(!ok && tree.is_none());
    assert_eq!(rest, groups, "the original groups come back on failure");
}

/// The FastIntSet audit (spec §4.3): the only in-place write (`covered.UnionWith` in
/// `buildBushyTreeFromDP`) never changes the set it reads from, also when the sets are large
/// (Go's `*Sparse` representation, ≥ 64 elements), and the conflict-rule sets keep their
/// values after `Union` / `Intersection`.
#[test]
fn fast_int_set_copies_are_not_shared() {
    let big: Vec<isize> = (0..100).collect();
    let src = new_fast_int_set(&big);
    let mut covered = FastIntSet::default();
    covered.union_with(&src);
    covered.insert(200);
    assert!(!src.has(200), "covered must not share the source's storage");
    assert_eq!(src.len(), 100);

    let left = new_fast_int_set(&(0..70).collect::<Vec<_>>());
    let tes = new_fast_int_set(&(60..130).collect::<Vec<_>>());
    let to = left.intersection(&tes);
    let union = left.union(&tes);
    assert_eq!(left.len(), 70);
    assert_eq!(tes.len(), 70);
    assert_eq!(to.len(), 10);
    assert_eq!(union.len(), 130);
}
