//! Integration tests for D09.5 PR 1: Set operations (`UNION`, `UNION ALL`, `INTERSECT`,
//! `EXCEPT`) — PlanBuilder, `LogicalUnionAll`, `PhysicalUnionAll`, logical/physical optimization
//! rules, post-optimization (`avoid_column_evaluator`), type inference, and EXPLAIN output.

#![allow(non_upper_case_globals)]

use std::sync::Arc;
use std::sync::atomic::Ordering;

use tidb_base::Error;
use tidb_base::gostd::time::utc;
use tidb_base::mysql::{
    NotNullFlag, PriKeyFlag, SQLMode, TypeLong, TypeNewDecimal, TypeVarchar, UnsignedFlag,
    has_not_null_flag, has_unsigned_flag,
};
use tidb_kv::checker::RequestTypeSupportedChecker;
use tidb_kv::kv::{Client, ClientSendOption, Request, Response};
use tidb_model::{ColumnInfo, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_parser::{ParseOptions, parse};
use tidb_planner::core::flat_plan::flatten_physical_plan;
use tidb_planner::core::optimizer::{adjust_optimization_flags, do_optimize_plan};
use tidb_planner::core::physical_plans::{PhysicalHashJoin, PhysicalProjection, PhysicalUnionAll};
use tidb_planner::core::plan_cache_utils::InfoSchemaLookup;
use tidb_planner::core::planbuilder::new_plan_builder;
use tidb_planner::core::preprocess::{
    InfoSchemaHandle, PreprocessorReturn, preprocess, with_preprocessor_return,
};
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::core::rule::logical_rules::{
    FlagCollectPredicateColumnsPoint, FlagSyncWaitStatsLoadPoint,
};
use tidb_planner::hint::hint_query_block::new_qb_hint_handler;
use tidb_planner::logicalop::JoinType;
use tidb_planner::physicalop::PhysicalPlanRef;
use tidb_planner::{PhysicalKind, PhysicalPlan, PlanCtx};
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::collate;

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
        if let Some(t) = self.0.iter().find(|t| t.name.l == table.l) {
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

fn col(
    id: i64,
    offset: isize,
    name: &str,
    tp: u8,
    not_null: bool,
    pk: bool,
    unsigned: bool,
) -> Arc<ColumnInfo> {
    let mut ft = FieldType::new(tp);
    match tp {
        TypeLong => {
            ft.set_flen(11);
            ft.set_charset("binary");
            ft.set_collate("binary");
        }
        TypeNewDecimal => {
            ft.set_flen(15);
            ft.set_decimal(2);
            ft.set_charset("binary");
            ft.set_collate("binary");
        }
        TypeVarchar => {
            ft.set_flen(32);
            ft.set_charset("utf8mb4");
            ft.set_collate("utf8mb4_bin");
        }
        _ => {}
    }
    if not_null {
        ft.add_flag(NotNullFlag);
    }
    if pk {
        ft.add_flag(PriKeyFlag);
    }
    if unsigned {
        ft.add_flag(UnsignedFlag);
    }
    Arc::new(ColumnInfo {
        id,
        offset,
        name: CIStr::new(name),
        field_type: ft,
        state: StatePublic,
        ..Default::default()
    })
}

fn make_table(id: i64, name: &str, columns: Vec<Arc<ColumnInfo>>) -> Arc<TableInfo> {
    Arc::new(TableInfo {
        id,
        dbid: 1,
        name: CIStr::new(name),
        columns: Some(columns),
        state: StatePublic,
        pk_is_handle: false,
        ..Default::default()
    })
}

fn test_tables() -> Arc<MockIs> {
    Arc::new(MockIs(vec![
        make_table(
            1,
            "t1",
            vec![
                col(1, 0, "a", TypeLong, true, false, false),
                col(2, 1, "b", TypeVarchar, false, false, false),
                col(3, 2, "u", TypeLong, false, false, true),
            ],
        ),
        make_table(
            2,
            "t2",
            vec![
                col(1, 0, "a", TypeLong, false, false, false),
                col(2, 1, "b", TypeNewDecimal, false, false, false),
                col(3, 2, "u", TypeLong, false, false, true),
            ],
        ),
        make_table(
            3,
            "t3",
            vec![
                col(1, 0, "a", TypeLong, false, false, false),
                col(2, 1, "b", TypeVarchar, false, false, false),
            ],
        ),
    ]))
}

fn optimize_sql_with(sql: &str, allow_agg_push_down: bool) -> Result<PhysicalPlanRef, Error> {
    collate::set_new_collation_enabled_for_test(true);
    let parsed = parse(sql, &ParseOptions::default()).map_err(|e| Error::plain(e.to_string()))?;
    let mut stmt = parsed.stmts.into_iter().next().expect("one stmt");
    let mut vars = SessionVars::new(Box::new(Acc));
    vars.current_db = "test".to_owned();
    vars.allow_agg_push_down = allow_agg_push_down;
    vars.state.plan_id.0.store(0, Ordering::SeqCst);
    vars.state.plan_column_id.0.store(0, Ordering::SeqCst);

    let is = InfoSchemaHandle(test_tables() as Arc<dyn InfoSchemaLookup>);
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

    let mut builder = new_plan_builder(&[]);
    builder.init(&mut vars, Some(is), Some(Arc::new(new_qb_hint_handler())));
    builder.raw_sql = sql.as_bytes();
    builder.resolve_ctx = Some(resolve_ctx);

    let ev = es::new_eval_context(vec![
        es::with_type_flags(tidb_types::context::DefaultStmtFlags),
        es::with_sql_mode(SQLMode(vars.sql_mode)),
        es::with_location(Some(utc())),
        es::with_current_db("test".to_owned()),
    ]);
    let expr_ctx = es::new_expr_context(vec![
        es::with_eval_ctx(ev),
        es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
        es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
    ]);
    let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
    ctx.has_dirty_content = Some(Arc::new(|_| false));
    ctx.client = Some(Arc::new(MockClient));

    let lp = builder.build(&mut ctx, &stmt)?;
    let flag = adjust_optimization_flags(ctx.vars, builder.get_opt_flag())
        & !(FlagCollectPredicateColumnsPoint | FlagSyncWaitStatsLoadPoint);
    let (phys, _) = do_optimize_plan(&mut ctx, flag, lp)?;
    Ok(phys)
}

fn optimize_sql(sql: &str) -> Result<PhysicalPlanRef, Error> {
    optimize_sql_with(sql, false)
}

fn collect_kinds(p: &PhysicalPlanRef, out: &mut Vec<PhysicalKind>) {
    out.push(p.kind());
    for ch in p.children() {
        collect_kinds(ch, out);
    }
}

fn count_kind(p: &PhysicalPlanRef, kind: PhysicalKind) -> usize {
    let mut kinds = Vec::new();
    collect_kinds(p, &mut kinds);
    kinds.into_iter().filter(|&k| k == kind).count()
}

fn find_first_kind(p: &PhysicalPlanRef, kind: PhysicalKind) -> Option<PhysicalPlanRef> {
    if p.kind() == kind {
        return Some(Arc::clone(p));
    }
    for ch in p.children() {
        if let Some(found) = find_first_kind(ch, kind) {
            return Some(found);
        }
    }
    None
}

#[test]
fn union_all_and_union_distinct_plans_and_explain() {
    // Plain UNION ALL: root is PhysicalUnionAll with 2 children.
    let p_all = optimize_sql("SELECT a FROM t1 UNION ALL SELECT a FROM t2").unwrap();
    assert_eq!(p_all.kind(), PhysicalKind::UnionAll);
    assert_eq!(p_all.tp(), "Union");
    assert_eq!(p_all.children().len(), 2);

    // Clone, memory usage, and plan-cache cacheability.
    let cloned = p_all.clone_plan().unwrap();
    assert_eq!(cloned.kind(), PhysicalKind::UnionAll);
    assert_eq!(cloned.children().len(), 2);
    assert!(p_all.memory_usage() > 0);
    assert!(p_all.instance_cacheable());

    // FlattenPhysicalPlan for EXPLAIN renders Union as a root operator with 2 children.
    let flat = flatten_physical_plan(Some(&p_all), false).expect("flattened");
    assert_eq!(flat.main.0[0].origin.tp(), "Union");
    assert!(flat.main.0[0].is_root);
    assert_eq!(flat.main.0[0].children_idx.len(), 2);

    // Plain UNION: distinct aggregation on top of Union.
    let p_dist = optimize_sql("SELECT a FROM t1 UNION SELECT a FROM t2").unwrap();
    assert_eq!(p_dist.kind(), PhysicalKind::HashAgg);
    assert_eq!(count_kind(&p_dist, PhysicalKind::UnionAll), 1);

    // Mixed UNION ALL + UNION + UNION ALL:
    // DISTINCT overrides any ALL to its left -> outer UnionAll(HashAgg(UnionAll(t1, t2, t3)), t1).
    let p_mixed = optimize_sql(
        "SELECT a FROM t1 UNION ALL SELECT a FROM t2 UNION SELECT a FROM t3 UNION ALL SELECT a FROM t1",
    )
    .unwrap();
    assert_eq!(p_mixed.kind(), PhysicalKind::UnionAll);
    assert_eq!(p_mixed.children().len(), 2);
    assert_eq!(count_kind(&p_mixed, PhysicalKind::UnionAll), 2);
    assert_eq!(count_kind(&p_mixed, PhysicalKind::HashAgg), 1);
}

#[test]
fn intersect_except_precedence_and_all_errors() {
    // INTERSECT -> SemiJoin (HashJoin) on DISTINCT left.
    let p_inter = optimize_sql("SELECT a FROM t1 INTERSECT SELECT a FROM t2").unwrap();
    let hj = find_first_kind(&p_inter, PhysicalKind::HashJoin).expect("HashJoin for INTERSECT");
    let hj = hj.as_any().downcast_ref::<PhysicalHashJoin>().unwrap();
    assert_eq!(hj.base_join.join_type, JoinType::SemiJoin);

    // EXCEPT -> AntiSemiJoin (HashJoin) on DISTINCT left.
    let p_exc = optimize_sql("SELECT a FROM t1 EXCEPT SELECT a FROM t2").unwrap();
    let hj = find_first_kind(&p_exc, PhysicalKind::HashJoin).expect("HashJoin for EXCEPT");
    let hj = hj.as_any().downcast_ref::<PhysicalHashJoin>().unwrap();
    assert_eq!(hj.base_join.join_type, JoinType::AntiSemiJoin);

    // Precedence: INTERSECT binds tighter than UNION:
    // t1 UNION (t2 INTERSECT t3) -> HashAgg(UnionAll(t1, SemiJoin(t2, t3))).
    let p_prec =
        optimize_sql("SELECT a FROM t1 UNION SELECT a FROM t2 INTERSECT SELECT a FROM t3").unwrap();
    assert_eq!(p_prec.kind(), PhysicalKind::HashAgg);
    let union = find_first_kind(&p_prec, PhysicalKind::UnionAll).expect("UnionAll");
    assert_eq!(union.children().len(), 2);
    assert!(
        find_first_kind(&union.children()[1], PhysicalKind::HashJoin).is_some(),
        "second branch of UNION must contain the INTERSECT SemiJoin"
    );

    // INTERSECT ALL and EXCEPT ALL return Go's explicit errors.
    let err = optimize_sql("SELECT a FROM t1 INTERSECT ALL SELECT a FROM t2").unwrap_err();
    assert!(
        err.to_string()
            .contains("TiDB do not support intersect all"),
        "{err}"
    );
    let err = optimize_sql("SELECT a FROM t1 EXCEPT ALL SELECT a FROM t2").unwrap_err();
    assert!(
        err.to_string().contains("TiDB do not support except all"),
        "{err}"
    );
}

#[test]
fn column_mismatch_global_order_by_limit_and_with_boundary() {
    // Column count mismatch -> 1222 ErrWrongNumberOfColumnsInSelect.
    for sql in [
        "SELECT a, b FROM t1 UNION SELECT a FROM t2",
        "SELECT a, b FROM t1 UNION ALL SELECT a FROM t2",
        "SELECT a, b FROM t1 INTERSECT SELECT a FROM t2",
        "SELECT a, b FROM t1 EXCEPT SELECT a FROM t2",
    ] {
        let err = optimize_sql(sql).unwrap_err();
        assert_eq!(err.code(), 1222, "{sql}: {err}");
    }

    // Global ORDER BY with qualified table name:
    // - On UNION ALL (root is LogicalUnionAll) -> 1250 ErrTablenameNotAllowedHere ("global ORDER clause").
    // - On UNION (root is DISTINCT LogicalAggregation) -> 1054 ErrUnknownColumn ("order clause").
    let err =
        optimize_sql("SELECT a FROM t1 UNION ALL SELECT a FROM t2 ORDER BY t1.a").unwrap_err();
    assert_eq!(err.code(), 1250, "{err}");
    assert!(err.to_string().contains("global ORDER clause"), "{err}");

    let err = optimize_sql("SELECT a FROM t1 UNION SELECT a FROM t2 ORDER BY t1.a").unwrap_err();
    assert_eq!(err.code(), 1054, "{err}");

    // Global ORDER BY + LIMIT works and pushes TopN into UnionAll children.
    let p_topn =
        optimize_sql("SELECT a FROM t1 UNION ALL SELECT a FROM t2 ORDER BY a LIMIT 5").unwrap();
    assert_eq!(p_topn.kind(), PhysicalKind::TopN);
    let union = find_first_kind(&p_topn, PhysicalKind::UnionAll).expect("UnionAll");
    assert_eq!(union.children().len(), 2);
    assert!(
        count_kind(&p_topn, PhysicalKind::TopN) >= 2,
        "PushDownTopN should push TopN below UnionAll"
    );

    // Global ORDER BY expression not in select list (issue #8189): extra column stripped.
    let p_ord = optimize_sql("SELECT a FROM t1 UNION ALL SELECT a FROM t2 ORDER BY a + 1").unwrap();
    assert_eq!(p_ord.schema().len(), 1);

    // Parenthesized per-branch ORDER BY + LIMIT.
    let p_paren = optimize_sql(
        "(SELECT a FROM t1 ORDER BY a LIMIT 2) UNION ALL (SELECT a FROM t2 ORDER BY a DESC LIMIT 3)",
    )
    .unwrap();
    assert_eq!(p_paren.kind(), PhysicalKind::UnionAll);
    assert_eq!(p_paren.children().len(), 2);

    // Non-recursive WITH clause on set operation now plans cleanly.
    let p_with =
        optimize_sql("WITH c AS (SELECT a FROM t1) SELECT a FROM c UNION SELECT a FROM t2")
            .unwrap();
    assert_eq!(p_with.kind(), PhysicalKind::HashAgg);

    // Recursive WITH clause on set operation now plans cleanly as well.
    let p_rec = optimize_sql(
        "WITH RECURSIVE c(a) AS (SELECT 1 UNION ALL SELECT a + 1 FROM c WHERE a < 3) SELECT a FROM c UNION SELECT a FROM t2",
    )
    .unwrap();
    assert_eq!(p_rec.kind(), PhysicalKind::HashAgg);
}

#[test]
fn derived_table_subquery_and_logical_optimizations() {
    // Derived table with predicate pushdown through UnionAll.
    let p_derived = optimize_sql(
        "SELECT x.a FROM (SELECT a, b FROM t1 UNION ALL SELECT a, b FROM t2) x WHERE x.a > 10",
    )
    .unwrap();
    // ColumnPruning prunes unused column `b` (output has 1 column, union has 1 column).
    assert_eq!(p_derived.schema().len(), 1);
    let union = find_first_kind(&p_derived, PhysicalKind::UnionAll).expect("UnionAll");
    assert_eq!(union.schema().len(), 1);
    // PredicatePushDown pushes `a > 10` below UnionAll (no Selection above UnionAll).
    assert_eq!(p_derived.kind(), PhysicalKind::UnionAll);

    // Subquery containing UNION (IN subquery).
    let p_in =
        optimize_sql("SELECT a FROM t1 WHERE a IN (SELECT a FROM t2 UNION SELECT a FROM t3)")
            .unwrap();
    assert!(find_first_kind(&p_in, PhysicalKind::UnionAll).is_some());

    // COUNT(*) over UnionAll (zero columns used -> Go's LogicalUnionAll.PruneColumns keeps all columns).
    let p_cnt =
        optimize_sql("SELECT COUNT(*) FROM (SELECT a, b FROM t1 UNION ALL SELECT a, b FROM t2) x")
            .unwrap();
    let union = find_first_kind(&p_cnt, PhysicalKind::UnionAll).expect("UnionAll");
    assert_eq!(union.schema().len(), 2);

    // Aggregation pushdown across UnionAll when allow_agg_push_down = true.
    let p_agg_push = optimize_sql_with(
        "SELECT SUM(a) FROM (SELECT a FROM t1 UNION ALL SELECT a FROM t2) x",
        true,
    )
    .unwrap();
    assert_eq!(p_agg_push.kind(), PhysicalKind::HashAgg);
    let union = find_first_kind(&p_agg_push, PhysicalKind::UnionAll).expect("UnionAll");
    // Each UnionAll branch should have a pushed-down HashAgg.
    for ch in union.children() {
        assert!(
            find_first_kind(ch, PhysicalKind::HashAgg).is_some(),
            "expected pushed-down HashAgg in union branch, got {}",
            ch.tp()
        );
    }
}

#[test]
fn union_type_inference_and_avoid_column_evaluator() {
    // INT + VARCHAR -> VARCHAR, and children require cast Projection with avoid_column_evaluator = true.
    let p_cast = optimize_sql("SELECT a FROM t1 UNION ALL SELECT b FROM t3").unwrap();
    assert_eq!(p_cast.kind(), PhysicalKind::UnionAll);
    assert_eq!(p_cast.schema().columns[0].ret_type.get_type(), TypeVarchar);
    // Verify PhysicalProjection child below PhysicalUnionAll has avoid_column_evaluator = true.
    let union = p_cast
        .as_any()
        .downcast_ref::<PhysicalUnionAll>()
        .expect("PhysicalUnionAll");
    let mut found_proj_child = false;
    for ch in union.children() {
        if let Some(proj) = ch.as_any().downcast_ref::<PhysicalProjection>() {
            found_proj_child = true;
            assert!(
                proj.avoid_column_evaluator,
                "PhysicalProjection below PhysicalUnionAll must have avoid_column_evaluator = true"
            );
        }
    }
    assert!(
        found_proj_child,
        "INT UNION ALL VARCHAR should retain a cast PhysicalProjection below PhysicalUnionAll"
    );

    // UNSIGNED + UNSIGNED -> UNSIGNED; UNSIGNED + SIGNED -> SIGNED.
    let p_uu = optimize_sql("SELECT u FROM t1 UNION ALL SELECT u FROM t2").unwrap();
    assert!(has_unsigned_flag(
        p_uu.schema().columns[0].ret_type.get_flag()
    ));

    let p_us = optimize_sql("SELECT u FROM t1 UNION ALL SELECT a FROM t2").unwrap();
    assert!(!has_unsigned_flag(
        p_us.schema().columns[0].ret_type.get_flag()
    ));

    // INT + DECIMAL -> DECIMAL.
    let p_dec = optimize_sql("SELECT a FROM t1 UNION ALL SELECT b FROM t2").unwrap();
    assert_eq!(
        p_dec.schema().columns[0].ret_type.get_type(),
        TypeNewDecimal
    );

    // INT + NULL -> INT.
    let p_null = optimize_sql("SELECT a FROM t1 UNION ALL SELECT NULL").unwrap();
    assert_eq!(p_null.schema().columns[0].ret_type.get_type(), TypeLong);

    // Pure-TableDual UNION ALL allocates and discards the MPP PhysicalUnionAll candidate
    // identically to Go v8.5.8, matching Go's plan IDs (`Union_...` + `Projection_10` / `Projection_12` etc.).
    let p_dual = optimize_sql("SELECT 1 AS a UNION ALL SELECT 2").unwrap();
    assert_eq!(p_dual.kind(), PhysicalKind::UnionAll);
    let child_ids: Vec<String> = p_dual
        .children()
        .iter()
        .map(|c| c.explain_id(None))
        .collect();
    assert_eq!(
        child_ids,
        vec!["Projection_10".to_owned(), "Projection_12".to_owned()],
        "pure-TableDual UNION ALL plan IDs must match Go v8.5.8 (MPP candidate allocates 1 ID)"
    );

    // Explicit SHUFFLE_JOIN hint on a pure-TableDual UNION ALL join enters DEF.MPP
    // instead of silently planning a root HashJoin where Go errors with 1815.
    let err = optimize_sql(
        "SELECT /*+ SHUFFLE_JOIN(l, r) */ * \
         FROM (SELECT 1 AS a UNION ALL SELECT 2) l \
         JOIN (SELECT 1 AS a UNION ALL SELECT 2) r ON l.a = r.a",
    )
    .unwrap_err();
    assert_eq!(
        tidb_base::blocked::blocked_by(&err),
        Some("DEF.MPP"),
        "expected DEF.MPP for SHUFFLE_JOIN on pure-TableDual UNION ALL join, got: {err}"
    );
}

#[test]
fn union_null_branch_clears_not_null_flag() {
    // Go `buildProjection4Union` passes `unionCols[i].RetType` by pointer into
    // `BuildCastFunction4Union`, which clears `NotNullFlag` in place when a branch is `TypeNull`.
    for sql in [
        "SELECT NULL AS a UNION ALL SELECT 'a' AS a",
        "SELECT 'a' AS a UNION ALL SELECT NULL AS a",
        "SELECT NULL AS a UNION SELECT 'a' AS a",
        "SELECT 'a' AS a UNION ALL SELECT 'b' AS a UNION ALL SELECT NULL AS a",
    ] {
        let p = optimize_sql(sql).unwrap();
        let flag = p.schema().columns[0].ret_type.get_flag();
        assert!(
            !has_not_null_flag(flag),
            "{sql}: expected NOT_NULL cleared on output column, got flag={flag:#x}"
        );
    }

    // Control: when every branch is NOT NULL, NOT_NULL stays set.
    let p_nn = optimize_sql("SELECT 'a' AS a UNION ALL SELECT 'b' AS a").unwrap();
    assert!(
        has_not_null_flag(p_nn.schema().columns[0].ret_type.get_flag()),
        "all-NOT-NULL UNION ALL must keep NOT_NULL flag"
    );
}
