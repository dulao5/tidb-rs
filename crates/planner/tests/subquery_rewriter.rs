//! Integration tests for D09.6 PR 2a: subquery expression rewriter (`EXISTS`, `IN`,
//! scalar, `ANY`/`ALL` compare subqueries), `outer_schemas`/`outer_names` correlated column
//! resolution, correlated aggregates (`resolve_correlated_aggregates`), `ON` subquery
//! rejection, `HAVING`/`ORDER BY` subquery support, and the `PlanCtx.eval_subquery_first_row`
//! callback hook.

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::contextutil::{WarnHandler, new_static_warn_handler};
use tidb_base::gostd::time::utc;
use tidb_base::mysql::{NotNullFlag, SQLMode, TypeLong};
use tidb_expression::Expr;
use tidb_kv::checker::RequestTypeSupportedChecker;
use tidb_kv::kv::{Client, ClientSendOption, Request, Response};
use tidb_model::{ColumnInfo, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_parser::{ParseOptions, parse};
use tidb_planner::core::plan_cache_utils::InfoSchemaLookup;
use tidb_planner::core::planbuilder::new_plan_builder;
use tidb_planner::core::preprocess::{
    InfoSchemaHandle, PreprocessorReturn, preprocess, with_preprocessor_return,
};
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::logicalop::{
    JoinType, LogicalAggregation, LogicalApply, LogicalJoin, LogicalLimit, LogicalMaxOneRow,
    LogicalProjection, LogicalTableDual,
};
use tidb_planner::planctx::EvalSubqueryFirstRowFn;
use tidb_planner::util::coreusage::extract_correlated_cols4_logical_plan;
use tidb_planner::{LogicalKind, LogicalPlan, PlanArena, PlanCtx, PlanId};
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::datum::new_int_datum;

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

struct MockIs(Vec<Arc<TableInfo>>);

impl InfoSchemaLookup for MockIs {
    fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
        if schema.l == "test"
            && let Some(t) = self.0.iter().find(|t| t.name.l == table.l)
        {
            return Ok(Arc::clone(t));
        }
        Err(
            tidb_infoschema::error::ErrTableNotExists.fast_gen_by_args(vec![
                tidb_base::gofmt::Arg::from(schema.o.clone()),
                tidb_base::gofmt::Arg::from(table.o.clone()),
            ]),
        )
    }
    fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        Ok(self.0.iter().find(|t| t.id == id).cloned())
    }
    fn schema_name_by_id(&self, id: i64) -> Option<CIStr> {
        (id == 1).then(|| CIStr::new("test"))
    }
    fn schema_meta_version(&self) -> i64 {
        1
    }
    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(MockIs(self.0.clone()))
    }
}

struct MockClient;

impl Client for MockClient {
    fn send(
        &self,
        _: &tidb_kv::Context,
        _: &Request,
        _: Option<tidb_kv::kv::OptionValue>,
        _: &ClientSendOption,
    ) -> Box<dyn Response> {
        unreachable!("MockClient::send")
    }
    fn is_request_type_supported(&self, req_type: i64, sub_type: i64) -> bool {
        RequestTypeSupportedChecker.is_request_type_supported(req_type, sub_type)
    }
}

fn int_col(id: i64, offset: isize, name: &str, not_null: bool) -> Arc<ColumnInfo> {
    let mut ft = FieldType::new(TypeLong);
    ft.set_flen(11);
    ft.set_charset("binary");
    ft.set_collate("binary");
    if not_null {
        ft.set_flag(NotNullFlag);
    }
    Arc::new(ColumnInfo {
        id,
        name: CIStr::new(name),
        offset,
        field_type: ft,
        state: StatePublic,
        ..Default::default()
    })
}

fn table(id: i64, name: &str, cols: Vec<Arc<ColumnInfo>>) -> Arc<TableInfo> {
    Arc::new(TableInfo {
        id,
        dbid: 1,
        name: CIStr::new(name),
        columns: Some(cols),
        state: StatePublic,
        ..Default::default()
    })
}

/// test.t1(a INT NOT NULL, b INT), test.t2(a INT NOT NULL, b INT NOT NULL),
/// test.t3(a INT, c INT).
fn tables() -> Arc<MockIs> {
    Arc::new(MockIs(vec![
        table(
            10,
            "t1",
            vec![int_col(1, 0, "a", true), int_col(2, 1, "b", false)],
        ),
        table(
            11,
            "t2",
            vec![int_col(1, 0, "a", true), int_col(2, 1, "b", true)],
        ),
        table(
            12,
            "t3",
            vec![int_col(1, 0, "a", false), int_col(2, 1, "c", false)],
        ),
    ]))
}

fn new_vars() -> SessionVars {
    let mut vars = SessionVars::new(Box::new(Acc));
    vars.current_db = "test".to_owned();
    vars
}

fn new_expr_ctx() -> Arc<tidb_sessionctx::exprstatic::ExprContext> {
    let ev = es::new_eval_context(vec![
        es::with_type_flags(tidb_types::context::DefaultStmtFlags),
        es::with_sql_mode(SQLMode(0)),
        es::with_location(Some(utc())),
        es::with_current_db("test".to_owned()),
    ]);
    es::new_expr_context(vec![
        es::with_eval_ctx(ev),
        es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
        es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
    ])
}

fn err_str(e: &Error) -> String {
    String::from_utf8_lossy(&e.error()).into_owned()
}

fn build_logical_with(
    sql: &str,
    eval_cb: Option<EvalSubqueryFirstRowFn>,
) -> Result<(PlanArena, PlanId, Vec<String>), Error> {
    let out = parse(sql, &ParseOptions::default()).unwrap_or_else(|e| panic!("parse {sql}: {e}"));
    let mut stmt = out.stmts.into_iter().next().unwrap();
    let is = InfoSchemaHandle(tables() as Arc<dyn InfoSchemaLookup>);
    let mut vars = new_vars();
    let wh = Arc::new(new_static_warn_handler(16));
    vars.stmt_ctx().set_warn_handler(Arc::clone(&wh) as _);
    let resolve_ctx = {
        let mut node = new_node_w(&mut stmt);
        let (_, res) = preprocess(
            &mut vars,
            &mut node,
            vec![with_preprocessor_return(PreprocessorReturn {
                info_schema: Some(is.clone()),
                ..Default::default()
            })],
        );
        res?;
        node.get_resolve_context()
    };
    let mut pb = new_plan_builder(&[]);
    pb.init(&mut vars, Some(is), None);
    pb.raw_sql = sql.as_bytes();
    pb.resolve_ctx = Some(resolve_ctx);
    let mut ctx = PlanCtx::new(&mut vars, new_expr_ctx());
    ctx.client = Some(Arc::new(MockClient));
    ctx.has_dirty_content = Some(Arc::new(|_| false));
    ctx.eval_subquery_first_row = eval_cb;
    let plan = pb.build(&mut ctx, &stmt)?;
    let warns = wh
        .copy_warnings(Vec::new())
        .into_iter()
        .map(|w| err_str(&w.err))
        .collect();
    Ok((ctx.arena, plan, warns))
}

fn build_ok(sql: &str) -> (PlanArena, PlanId, Vec<String>) {
    build_logical_with(sql, None)
        .unwrap_or_else(|e| panic!("build `{sql}` failed: {}", err_str(&e)))
}

fn build_ok_with(sql: &str, eval_cb: EvalSubqueryFirstRowFn) -> (PlanArena, PlanId, Vec<String>) {
    build_logical_with(sql, Some(eval_cb))
        .unwrap_or_else(|e| panic!("build `{sql}` failed: {}", err_str(&e)))
}

fn build_err(sql: &str) -> Error {
    match build_logical_with(sql, None) {
        Ok(_) => panic!("expected `{sql}` to fail, but it succeeded"),
        Err(e) => e,
    }
}

fn find_first_kind(arena: &PlanArena, root: PlanId, kind: LogicalKind) -> Option<PlanId> {
    if arena.get(root).kind() == kind {
        return Some(root);
    }
    for &c in arena.get(root).children() {
        if let Some(found) = find_first_kind(arena, c, kind) {
            return Some(found);
        }
    }
    None
}

fn count_kind(arena: &PlanArena, root: PlanId, kind: LogicalKind) -> usize {
    let mut n = usize::from(arena.get(root).kind() == kind);
    for &c in arena.get(root).children() {
        n += count_kind(arena, c, kind);
    }
    n
}

#[test]
fn in_subquery_uncorrelated_correlated_not_in_scalar_paren_and_multi_col() {
    // 1. Uncorrelated IN in WHERE -> InnerJoin + DistinctAgg when AllowInSubqToJoinAndAgg is on.
    let (arena, root, _) = build_ok("SELECT a FROM t1 WHERE a IN (SELECT a FROM t2)");
    let join_id = find_first_kind(&arena, root, LogicalKind::Join).expect("InnerJoin");
    let join = arena.downcast_ref::<LogicalJoin>(join_id).unwrap();
    assert_eq!(join.join_type, JoinType::InnerJoin);
    assert_eq!(
        arena.get(join.children()[1]).kind(),
        LogicalKind::Aggregation
    );
    assert!(find_first_kind(&arena, root, LogicalKind::Apply).is_none());

    // 2. Parenthesized IN subquery `a IN ((SELECT a FROM t2))` produces the same join+agg shape.
    let (arena, root, _) = build_ok("SELECT a FROM t1 WHERE a IN ((SELECT a FROM t2))");
    let join_id = find_first_kind(&arena, root, LogicalKind::Join).expect("InnerJoin");
    assert_eq!(
        arena
            .downcast_ref::<LogicalJoin>(join_id)
            .unwrap()
            .join_type,
        JoinType::InnerJoin
    );

    // 3. Multi-column IN subquery `(a, b) IN (SELECT a, b FROM t2)`.
    let (arena, root, _) = build_ok("SELECT a FROM t1 WHERE (a, b) IN (SELECT a, b FROM t2)");
    let join_id = find_first_kind(&arena, root, LogicalKind::Join).expect("InnerJoin");
    let join = arena.downcast_ref::<LogicalJoin>(join_id).unwrap();
    assert_eq!(join.join_type, JoinType::InnerJoin);
    assert_eq!(join.equal_conditions.len(), 2);

    // 4. Correlated IN in WHERE -> LogicalApply (SemiJoin) with correlated column in inner plan.
    let (arena, root, _) =
        build_ok("SELECT a FROM t1 WHERE b IN (SELECT a FROM t2 WHERE t2.b = t1.a)");
    let apply_id = find_first_kind(&arena, root, LogicalKind::Apply).expect("LogicalApply");
    let apply = arena.downcast_ref::<LogicalApply>(apply_id).unwrap();
    assert_eq!(apply.join.join_type, JoinType::SemiJoin);
    assert!(
        !extract_correlated_cols4_logical_plan(&arena, apply.children()[1]).is_empty(),
        "expected correlated column t1.a in inner plan"
    );

    // 5. NOT IN in WHERE -> LogicalApply (AntiSemiJoin) with condition on nullable LHS.
    let (arena, root, _) = build_ok("SELECT a FROM t1 WHERE b NOT IN (SELECT a FROM t2)");
    let apply_id = find_first_kind(&arena, root, LogicalKind::Apply).expect("LogicalApply");
    let apply = arena.downcast_ref::<LogicalApply>(apply_id).unwrap();
    assert_eq!(apply.join.join_type, JoinType::AntiSemiJoin);
    assert!(
        !apply.join.other_conditions.is_empty() || !apply.join.equal_conditions.is_empty(),
        "expected IN equality condition on AntiSemiJoin"
    );

    // 6. Scalar IN in SELECT list -> LogicalApply (LeftOuterSemiJoin).
    let (arena, root, _) = build_ok("SELECT a IN (SELECT a FROM t2) FROM t1");
    let apply_id = find_first_kind(&arena, root, LogicalKind::Apply).expect("LogicalApply");
    let apply = arena.downcast_ref::<LogicalApply>(apply_id).unwrap();
    assert_eq!(apply.join.join_type, JoinType::LeftOuterSemiJoin);
}

#[test]
fn exists_subquery_correlated_pop_limit_hints_and_uncorrelated_eval_hook() {
    // 1. Correlated EXISTS strips inner Projection via pop_exists_sub_plan.
    let (arena, root, _) =
        build_ok("SELECT a FROM t1 WHERE EXISTS (SELECT b FROM t2 WHERE t2.a = t1.a)");
    let apply_id = find_first_kind(&arena, root, LogicalKind::Apply).expect("LogicalApply");
    let apply = arena.downcast_ref::<LogicalApply>(apply_id).unwrap();
    assert_eq!(apply.join.join_type, JoinType::SemiJoin);
    assert_eq!(
        arena.get(apply.children()[1]).kind(),
        LogicalKind::Selection,
        "pop_exists_sub_plan should strip inner Projection"
    );

    // 2. Correlated NOT EXISTS strips both Sort and Projection.
    let (arena, root, _) = build_ok(
        "SELECT a FROM t1 WHERE NOT EXISTS (SELECT a FROM t2 WHERE t2.a = t1.a ORDER BY b)",
    );
    let apply_id = find_first_kind(&arena, root, LogicalKind::Apply).expect("LogicalApply");
    let apply = arena.downcast_ref::<LogicalApply>(apply_id).unwrap();
    assert_eq!(apply.join.join_type, JoinType::AntiSemiJoin);
    assert_eq!(
        arena.get(apply.children()[1]).kind(),
        LogicalKind::Selection
    );

    // 3. NO_DECORRELATE() hint on EXISTS sets no_decorrelate and injects LIMIT 1.
    let (arena, root, warns) = build_ok(
        "SELECT a FROM t1 WHERE EXISTS (SELECT /*+ NO_DECORRELATE() */ a FROM t2 WHERE t2.a = t1.a)",
    );
    assert!(warns.is_empty(), "unexpected warnings: {warns:?}");
    let apply_id = find_first_kind(&arena, root, LogicalKind::Apply).expect("LogicalApply");
    let apply = arena.downcast_ref::<LogicalApply>(apply_id).unwrap();
    assert!(apply.no_decorrelate);
    let lim_id = find_first_kind(&arena, apply.children()[1], LogicalKind::Limit)
        .expect("LIMIT 1 injected for NO_DECORRELATE EXISTS");
    let lim = arena.downcast_ref::<LogicalLimit>(lim_id).unwrap();
    assert_eq!(lim.count, 1);

    // 4. Conflicting NO_DECORRELATE() and SEMI_JOIN_REWRITE() warns and disables both.
    let (arena, root, warns) = build_ok(
        "SELECT a FROM t1 WHERE EXISTS (SELECT /*+ NO_DECORRELATE() SEMI_JOIN_REWRITE() */ a FROM t2 WHERE t2.a = t1.a)",
    );
    assert!(
        warns
            .iter()
            .any(|w| w.contains("NO_DECORRELATE() and SEMI_JOIN_REWRITE() are in conflict")),
        "expected conflict warning, got: {warns:?}"
    );
    let apply_id = find_first_kind(&arena, root, LogicalKind::Apply).expect("LogicalApply");
    let apply = arena.downcast_ref::<LogicalApply>(apply_id).unwrap();
    assert!(!apply.no_decorrelate);

    // 5. Uncorrelated EXISTS with mock EvalSubqueryFirstRow returning a row -> constant TRUE.
    let cb_hit: EvalSubqueryFirstRowFn = Arc::new(|_, _, _| Ok(Some(vec![new_int_datum(1)])));
    let (arena, root, _) =
        build_ok_with("SELECT a FROM t1 WHERE EXISTS (SELECT 1 FROM t2)", cb_hit);
    assert!(find_first_kind(&arena, root, LogicalKind::Apply).is_none());
    assert!(find_first_kind(&arena, root, LogicalKind::TableDual).is_none());
    assert!(find_first_kind(&arena, root, LogicalKind::Selection).is_none());

    // 6. Uncorrelated EXISTS with mock EvalSubqueryFirstRow returning None -> constant FALSE -> TableDual.
    let cb_empty: EvalSubqueryFirstRowFn = Arc::new(|_, _, _| Ok(None));
    let (arena, root, _) =
        build_ok_with("SELECT a FROM t1 WHERE EXISTS (SELECT 1 FROM t2)", cb_empty);
    let dual_id = find_first_kind(&arena, root, LogicalKind::TableDual).expect("TableDual");
    assert_eq!(
        arena
            .downcast_ref::<LogicalTableDual>(dual_id)
            .unwrap()
            .row_count,
        0
    );
}

#[test]
fn scalar_subquery_correlated_max_one_row_and_uncorrelated_eval_hook() {
    // 1. Correlated scalar subquery -> LogicalApply(LeftOuterJoin) with LogicalMaxOneRow inner child,
    // and newly added Apply output names reset to EmptyName by rewrite_expr_node_in_plan.
    let (arena, root, _) =
        build_ok("SELECT a, (SELECT b FROM t2 WHERE t2.a = t1.a) AS sub FROM t1");
    let apply_id = find_first_kind(&arena, root, LogicalKind::Apply).expect("LogicalApply");
    let apply = arena.downcast_ref::<LogicalApply>(apply_id).unwrap();
    assert_eq!(apply.join.join_type, JoinType::LeftOuterJoin);
    let inner_id = apply.children()[1];
    assert_eq!(arena.get(inner_id).kind(), LogicalKind::MaxOneRow);
    assert!(arena.downcast_ref::<LogicalMaxOneRow>(inner_id).is_some());
    // Deferred output-name reset: the column appended by the Apply has an empty ColName.
    let apply_names = arena.get(apply_id).output_names(&arena);
    assert!(
        apply_names.last().unwrap().col_name.l.is_empty(),
        "newly added subquery column output name must be EmptyName"
    );

    // 2. Uncorrelated single-column scalar subquery folded via EvalSubqueryFirstRow hook.
    let cb_42: EvalSubqueryFirstRowFn = Arc::new(|_, _, _| Ok(Some(vec![new_int_datum(42)])));
    let (arena, root, _) = build_ok_with("SELECT a, (SELECT 42) FROM t1", cb_42);
    let proj = arena
        .downcast_ref::<LogicalProjection>(root)
        .expect("root projection");
    match proj.exprs[1].as_ref() {
        Expr::Constant(c) => assert_eq!(c.value.get_int64(), 42),
        other => panic!("expected folded Constant(42), got {other:?}"),
    }

    // 3. Uncorrelated empty scalar subquery folds to NULL.
    let cb_none: EvalSubqueryFirstRowFn = Arc::new(|_, _, _| Ok(None));
    let (arena, root, _) = build_ok_with("SELECT a, (SELECT b FROM t2) FROM t1", cb_none);
    let proj = arena
        .downcast_ref::<LogicalProjection>(root)
        .expect("root projection");
    match proj.exprs[1].as_ref() {
        Expr::Constant(c) => assert!(c.value.is_null()),
        other => panic!("expected folded Constant(NULL), got {other:?}"),
    }

    // 4. Uncorrelated multi-column scalar subquery folds to ROW(1, 2).
    let cb_row: EvalSubqueryFirstRowFn =
        Arc::new(|_, _, _| Ok(Some(vec![new_int_datum(1), new_int_datum(2)])));
    let (arena, root, _) = build_ok_with("SELECT (SELECT 1, 2) = (1, 2) FROM t1", cb_row);
    assert!(find_first_kind(&arena, root, LogicalKind::Apply).is_none());
}

#[test]
fn compare_subquery_equal_any_ne_all_errors_and_quantifier_boundary() {
    // 1. `= ANY` -> LogicalApply LeftOuterSemiJoin (Go handleCompareSubquery sets asScalar = true).
    let (arena, root, _) =
        build_ok("SELECT a FROM t1 WHERE a = ANY (SELECT a FROM t2 WHERE t2.b = t1.b)");
    let apply_id = find_first_kind(&arena, root, LogicalKind::Apply).expect("LogicalApply");
    assert_eq!(
        arena
            .downcast_ref::<LogicalApply>(apply_id)
            .unwrap()
            .join
            .join_type,
        JoinType::LeftOuterSemiJoin
    );

    // 2. `!= ALL` -> LogicalApply AntiLeftOuterSemiJoin (Go handleCompareSubquery sets asScalar = true).
    let (arena, root, _) =
        build_ok("SELECT a FROM t1 WHERE a != ALL (SELECT a FROM t2 WHERE t2.b = t1.b)");
    let apply_id = find_first_kind(&arena, root, LogicalKind::Apply).expect("LogicalApply");
    assert_eq!(
        arena
            .downcast_ref::<LogicalApply>(apply_id)
            .unwrap()
            .join
            .join_type,
        JoinType::AntiLeftOuterSemiJoin
    );

    // 3. `<=> ALL` is rejected cleanly.
    let err = build_err("SELECT a FROM t1 WHERE a <=> ALL (SELECT a FROM t2)");
    assert_eq!(err_str(&err), "We don't support <=> all or <=> any now");

    // 4. Multi-column `> ANY` reports operand column count error.
    let err = build_err("SELECT a FROM t1 WHERE (a, b) > ANY (SELECT a, b FROM t2)");
    assert!(
        err_str(&err).contains("Operand should contain 1 column(s)"),
        "expected operand column count error, got: {}",
        err_str(&err)
    );

    // 5. `> ANY` builds quantifier plan cleanly now that `if` (D08.9) is ported.
    let (arena, root, _) = build_ok("SELECT a FROM t1 WHERE a > ANY (SELECT a FROM t2)");
    assert!(
        count_kind(&arena, root, LogicalKind::Apply) >= 1
            || count_kind(&arena, root, LogicalKind::Join) >= 1,
        "`> ANY` must build a quantifier join/apply plan"
    );
}

#[test]
fn correlated_aggregates_having_order_by_and_on_clause_rejection() {
    // 1. Correlated aggregate: `SELECT (SELECT COUNT(t1.a)) FROM t1`
    // Outer query builds LogicalAggregation(COUNT(t1.a)); inner subquery uses CorrelatedColumn
    // and does NOT build its own LogicalAggregation.
    let (arena, root, _) = build_ok("SELECT (SELECT COUNT(t1.a)) FROM t1");
    assert_eq!(
        count_kind(&arena, root, LogicalKind::Aggregation),
        1,
        "only outer query should have LogicalAggregation"
    );
    let apply_id = find_first_kind(&arena, root, LogicalKind::Apply).expect("LogicalApply");
    let apply = arena.downcast_ref::<LogicalApply>(apply_id).unwrap();
    assert_eq!(
        count_kind(&arena, apply.children()[1], LogicalKind::Aggregation),
        0,
        "inner subquery must skip outer correlated aggregate"
    );
    assert!(
        !extract_correlated_cols4_logical_plan(&arena, apply.children()[1]).is_empty(),
        "Apply inner plan must reference outer aggregate via CorrelatedColumn"
    );
    let agg_id = find_first_kind(&arena, apply.children()[0], LogicalKind::Aggregation)
        .expect("outer LogicalAggregation");
    let agg = arena.downcast_ref::<LogicalAggregation>(agg_id).unwrap();
    assert!(
        agg.agg_funcs.iter().any(|f| f.base.name == "count"),
        "outer aggregation should contain COUNT"
    );

    // 2. Correlated column in inner HAVING resolves against outer_names.
    let (arena, root, _) = build_ok(
        "SELECT a FROM t1 WHERE EXISTS (SELECT 1 FROM t2 GROUP BY t2.a HAVING t2.a = t1.b)",
    );
    let apply_id = find_first_kind(&arena, root, LogicalKind::Apply).expect("LogicalApply");
    let apply = arena.downcast_ref::<LogicalApply>(apply_id).unwrap();
    assert!(!extract_correlated_cols4_logical_plan(&arena, apply.children()[1]).is_empty());
    assert!(find_first_kind(&arena, apply.children()[1], LogicalKind::Selection).is_some());

    // 3. Subquery in ORDER BY extracts correlated outer columns into auxiliary select fields.
    let (arena, root, _) =
        build_ok("SELECT a FROM t1 ORDER BY (SELECT t2.a FROM t2 WHERE t2.b = t1.b)");
    let apply_id = find_first_kind(&arena, root, LogicalKind::Apply).expect("LogicalApply");
    let apply = arena.downcast_ref::<LogicalApply>(apply_id).unwrap();
    assert!(!extract_correlated_cols4_logical_plan(&arena, apply.children()[1]).is_empty());
    assert!(find_first_kind(&arena, root, LogicalKind::Sort).is_some());

    // 4. Subquery in JOIN ON clause is rejected with Go's exact error.
    let err = build_err("SELECT * FROM t1 JOIN t2 ON t1.a IN (SELECT a FROM t3)");
    assert_eq!(err_str(&err), "ON condition doesn't support subqueries yet");

    // 5. Correlated-aggregate pre-pass forwards GROUP BY items to resolve_having_and_order_by,
    // so HAVING resolves `a` against `GROUP BY t2.a` instead of failing with 1052 ambiguous.
    let (arena, root, _) = build_ok_with(
        "SELECT EXISTS(SELECT t2.a, t2.b AS a FROM t2 GROUP BY t2.a HAVING a > 0) FROM t1",
        Arc::new(|_, _, _| Ok(Some(vec![new_int_datum(1)]))),
    );
    assert!(count_kind(&arena, root, LogicalKind::Projection) >= 1);
    let (arena, root, _) = build_ok(
        "SELECT EXISTS(SELECT t2.a, t2.b AS a FROM t2 WHERE t2.b = t1.b GROUP BY t2.a HAVING a > 0) FROM t1",
    );
    assert!(find_first_kind(&arena, root, LogicalKind::Apply).is_some());

    // 6. has_limit recurses into multi-child nodes (e.g. Join), so EXISTS over a join with a
    // derived table containing LIMIT does NOT wrap the inner plan in an extra Limit 1.
    let (arena, root, _) = build_ok(
        "SELECT EXISTS (SELECT /*+ NO_DECORRELATE() */ 1 FROM t2 JOIN (SELECT a FROM t3 LIMIT 10) x ON t2.a = x.a WHERE t2.b = t1.b) FROM t1",
    );
    let apply_id = find_first_kind(&arena, root, LogicalKind::Apply).expect("LogicalApply");
    let apply = arena.downcast_ref::<LogicalApply>(apply_id).unwrap();
    assert_eq!(
        count_kind(&arena, apply.children()[1], LogicalKind::Limit),
        1,
        "only the inner derived table's LIMIT 10 should exist (no extra Limit 1 from EXISTS)"
    );
}

/// D09.6 close-out: `EXPLAIN` with `tidb_opt_enable_non_eval_scalar_subquery = ON` creates
/// `Expr::ScalarSubQuery` (`ScalarQueryCol#N`) and registers `ScalarSubqueryEvalCtx` without
/// invoking `EvalSubqueryFirstRow`, rendering `ScalarSubquery_M` (`Output: ScalarQueryCol#N`)
/// in both row and `tidb_json` EXPLAIN formats.
#[test]
fn d096_explain_non_evaled_scalar_and_exists_subquery_renders_scalar_subquery_tree() {
    fn explain_rows(sql: &str) -> Vec<Vec<String>> {
        let out =
            parse(sql, &ParseOptions::default()).unwrap_or_else(|e| panic!("parse {sql}: {e}"));
        let mut stmt = out.stmts.into_iter().next().unwrap();
        let is_arc = tables() as Arc<dyn InfoSchemaLookup>;
        let is = InfoSchemaHandle(Arc::clone(&is_arc));
        let mut vars = new_vars();
        vars.explain_non_evaled_sub_query = true;
        vars.stmt_ctx_mut().in_explain_stmt = true;
        let resolve_ctx = {
            let mut node = new_node_w(&mut stmt);
            let (_, res) = preprocess(
                &mut vars,
                &mut node,
                vec![with_preprocessor_return(PreprocessorReturn {
                    info_schema: Some(is.clone()),
                    ..Default::default()
                })],
            );
            res.unwrap_or_else(|e| panic!("preprocess {sql}: {}", err_str(&e)));
            node.get_resolve_context()
        };
        let mut pb = new_plan_builder(&[]);
        pb.init(&mut vars, Some(is), None);
        pb.raw_sql = sql.as_bytes();
        pb.resolve_ctx = Some(resolve_ctx);
        let mut ctx = PlanCtx::new(&mut vars, new_expr_ctx());
        ctx.client = Some(Arc::new(MockClient));
        ctx.has_dirty_content = Some(Arc::new(|_| false));
        // Deliberately leave `eval_subquery_first_row = None` to prove EXPLAIN never evaluates.
        ctx.eval_subquery_first_row = None;
        let tidb_parser::ast::Stmt::Explain(mut explain_stmt) = stmt else {
            panic!("expected ExplainStmt for {sql}");
        };
        let mut explain = pb
            .build_explain(&mut ctx, &mut explain_stmt, is_arc.as_ref())
            .unwrap_or_else(|e| panic!("build_explain `{sql}` failed: {}", err_str(&e)));
        explain.prepare_schema().unwrap();
        explain
            .render_result(&ctx)
            .unwrap_or_else(|e| panic!("render_result `{sql}` failed: {}", err_str(&e)))
    }

    // 1. Scalar subquery (single column) in row format: Projection uses StringWithCtx (rendering
    // embedded NULL Constant `<nil>->Column#6`), while ScalarSubQuery_10 renders `Output: ScalarQueryCol#5`.
    let rows = explain_rows("EXPLAIN SELECT (SELECT 1) FROM t1");
    assert_eq!(
        rows,
        vec![
            vec!["Projection_11", "10000.00", "root", "", "<nil>->Column#6",],
            vec![
                "└─TableReader_13",
                "10000.00",
                "root",
                "",
                "data:TableFullScan_12",
            ],
            vec![
                "  └─TableFullScan_12",
                "10000.00",
                "cop[tikv]",
                "table:t1",
                "keep order:false, stats:pseudo",
            ],
            vec![
                "ScalarSubQuery_10",
                "N/A",
                "root",
                "",
                "Output: ScalarQueryCol#5",
            ],
            vec!["└─MaxOneRow_7", "1.00", "root", "", ""],
            vec!["  └─Projection_8", "1.00", "root", "", "1->Column#4"],
            vec!["    └─TableDual_9", "1.00", "root", "", "rows:1"],
        ]
    );

    // 2. Multi-column scalar subquery (RowFunc of ScalarSubQueryExprs): Projection renders
    // `and(eq(<nil>, 1), eq(<nil>, 2))` and ScalarSubQuery lists both ScalarQueryCol outputs.
    let rows = explain_rows("EXPLAIN SELECT (SELECT 1, 2) = (1, 2) FROM t1");
    assert_eq!(
        rows[0],
        vec![
            "Projection_11",
            "10000.00",
            "root",
            "",
            "and(eq(<nil>, 1), eq(<nil>, 2))->Column#8",
        ]
    );
    assert_eq!(
        rows[3],
        vec![
            "ScalarSubQuery_10",
            "N/A",
            "root",
            "",
            "Output: ScalarQueryCol#6,ScalarQueryCol#7",
        ]
    );

    // 3. Uncorrelated EXISTS and NOT EXISTS (table-backed and table-less): NOT wraps `<nil>`
    // in `not(<nil>)`, matching Go's StringWithCtx on embedded Constant.
    let rows_exists_t2 = explain_rows("EXPLAIN SELECT EXISTS (SELECT 1 FROM t2) FROM t1");
    assert_eq!(
        rows_exists_t2[0],
        vec!["Projection_9", "10000.00", "root", "", "<nil>->Column#12"]
    );
    assert_eq!(
        rows_exists_t2[3],
        vec![
            "ScalarSubQuery_8",
            "N/A",
            "root",
            "",
            "Output: ScalarQueryCol#11",
        ]
    );

    let rows_not_exists_t2 = explain_rows("EXPLAIN SELECT NOT EXISTS (SELECT 1 FROM t2) FROM t1");
    assert_eq!(
        rows_not_exists_t2[0],
        vec![
            "Projection_9",
            "10000.00",
            "root",
            "",
            "not(<nil>)->Column#12",
        ]
    );
    assert_eq!(
        rows_not_exists_t2[3],
        vec![
            "ScalarSubQuery_8",
            "N/A",
            "root",
            "",
            "Output: ScalarQueryCol#11",
        ]
    );

    let rows_exists_dual = explain_rows("EXPLAIN SELECT EXISTS (SELECT 1) FROM t1");
    assert_eq!(
        rows_exists_dual[0],
        vec!["Projection_8", "10000.00", "root", "", "<nil>->Column#6"]
    );
    assert_eq!(
        rows_exists_dual[3],
        vec![
            "ScalarSubQuery_7",
            "N/A",
            "root",
            "",
            "Output: ScalarQueryCol#5",
        ]
    );

    let rows_not_exists_dual = explain_rows("EXPLAIN SELECT NOT EXISTS (SELECT 1) FROM t1");
    assert_eq!(
        rows_not_exists_dual[0],
        vec![
            "Projection_8",
            "10000.00",
            "root",
            "",
            "not(<nil>)->Column#6",
        ]
    );
    assert_eq!(
        rows_not_exists_dual[3],
        vec![
            "ScalarSubQuery_7",
            "N/A",
            "root",
            "",
            "Output: ScalarQueryCol#5",
        ]
    );

    // 4. Selection uses ExplainInfo (so WHERE prints `ScalarQueryCol#N`, matching Go).
    let rows_where = explain_rows("EXPLAIN SELECT a FROM t1 WHERE a = (SELECT 1)");
    assert_eq!(
        rows_where,
        vec![
            vec![
                "Selection_12",
                "8000.00",
                "root",
                "",
                "eq(test.t1.a, ScalarQueryCol#5)",
            ],
            vec![
                "└─TableReader_14",
                "10000.00",
                "root",
                "",
                "data:TableFullScan_13",
            ],
            vec![
                "  └─TableFullScan_13",
                "10000.00",
                "cop[tikv]",
                "table:t1",
                "keep order:false, stats:pseudo",
            ],
            vec![
                "ScalarSubQuery_9",
                "N/A",
                "root",
                "",
                "Output: ScalarQueryCol#5",
            ],
            vec!["└─MaxOneRow_6", "1.00", "root", "", ""],
            vec!["  └─Projection_7", "1.00", "root", "", "1->Column#4"],
            vec!["    └─TableDual_8", "1.00", "root", "", "rows:1"],
        ]
    );

    // 5. `FORMAT = 'tidb_json'` renders `<nil>->Column#6` on Projection and `Output: ScalarQueryCol#5`
    // on ScalarSubQuery_10.
    let json_rows = explain_rows("EXPLAIN FORMAT = 'tidb_json' SELECT (SELECT 1) FROM t1");
    assert_eq!(json_rows.len(), 1);
    let parsed: serde_json::Value = serde_json::from_str(&json_rows[0][0]).unwrap();
    let arr = parsed.as_array().unwrap();
    assert_eq!(arr.len(), 2);
    assert_eq!(arr[0]["id"], "Projection_11");
    assert_eq!(arr[0]["operatorInfo"], "<nil>->Column#6");
    assert_eq!(arr[1]["id"], "ScalarSubQuery_10");
    assert_eq!(arr[1]["operatorInfo"], "Output: ScalarQueryCol#5");

    // 6. Embedded Constant delegation for ExplainNormalizedInfo4InList ("?") and EvalVectorFloat32.
    use tidb_expression::BuildContext as _;
    let sq = Expr::ScalarSubQuery(tidb_expression::ScalarSubQuery::new(
        5,
        FieldType::new(TypeLong),
        tidb_expression::CoercibilityNumeric,
    ));
    let ev = new_expr_ctx().get_eval_ctx();
    assert_eq!(sq.explain_info(&*ev), b"ScalarQueryCol#5");
    assert_eq!(sq.explain_normalized_info(), b"ScalarQueryCol#5");
    assert_eq!(sq.explain_normalized_info4_in_list(), b"?");
    assert_eq!(
        sq.string_with_ctx(&*ev, tidb_base::errors::RedactLogDisable),
        b"<nil>"
    );
    let st = tidb_expression::expression::EvalState::default();
    assert!(
        sq.eval_vector_float32(&*ev, &st, tidb_chunk::Row::default())
            .unwrap()
            .is_none()
    );
}
