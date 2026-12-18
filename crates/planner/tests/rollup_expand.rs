//! `GROUP BY ... WITH ROLLUP`: the Expand operator built by the plan builder
//! (`buildExpand`), its level projections (`ResolveExpand`) and the plan around it.

#![allow(non_upper_case_globals)]

use std::sync::Arc;
use std::sync::atomic::Ordering;

use tidb_base::Error;
use tidb_base::errors::RedactLogDisable;
use tidb_base::gostd::time::utc;
use tidb_base::mysql::{
    NotNullFlag, PriKeyFlag, SQLMode, TypeLong, TypeNewDecimal, TypeVarchar, UnsignedFlag,
};
use tidb_expression::Expr;
use tidb_expression::builtin_grouping::GROUPING_MODE_BIT_AND;
use tidb_expression::explain::explain_expression_list;
use tidb_kv::checker::RequestTypeSupportedChecker;
use tidb_kv::kv::{Client, ClientSendOption, Request, Response};
use tidb_model::{ColumnInfo, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_parser::{ParseOptions, parse};
use tidb_planner::core::optimizer::{
    adjust_optimization_flags, do_optimize_plan, logical_optimize_test,
};
use tidb_planner::core::physical_plans::PhysicalProjection;
use tidb_planner::core::plan_cache_utils::InfoSchemaLookup;
use tidb_planner::core::planbuilder::{PlanBuilder, new_plan_builder};
use tidb_planner::core::preprocess::{
    InfoSchemaHandle, PreprocessorReturn, preprocess, with_preprocessor_return,
};
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::core::rule::logical_rules::{
    FlagCollectPredicateColumnsPoint, FlagEliminateProjection, FlagJoinReOrder,
    FlagPredicatePushDown, FlagPruneColumns, FlagResolveExpand, FlagSyncWaitStatsLoadPoint,
};
use tidb_planner::hint::hint_query_block::new_qb_hint_handler;
use tidb_planner::logicalop::LogicalExpand;
use tidb_planner::physicalop::PhysicalPlanRef;
use tidb_planner::{LogicalPlan, PhysicalKind, PhysicalPlan, PlanCtx};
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

/// Go's `MockSignedTable` (`pkg/planner/core/mock.go`), as far as the column count and the
/// primary key `a` go (the plan column ids of the Go test depend on them).
fn test_tables() -> Arc<MockIs> {
    let names = [
        "a", "b", "c", "d", "e", "c_str", "d_str", "e_str", "f", "g", "h", "i_date",
    ];
    let cols = names
        .iter()
        .enumerate()
        .map(|(i, name)| {
            let tp = if name.ends_with("_str") {
                TypeVarchar
            } else {
                TypeLong
            };
            col(i as i64 + 1, i as isize, name, tp, i == 0, i == 0, false)
        })
        .collect();
    let mut t = Arc::unwrap_or_clone(make_table(1, "t", cols));
    t.pk_is_handle = true;
    let _ = TypeNewDecimal;
    Arc::new(MockIs(vec![Arc::new(t)]))
}

/// Parses, preprocesses and builds `sql`; `f` gets the builder, the planning context and
/// the built logical plan.
fn with_built<R>(
    sql: &str,
    f: impl FnOnce(&mut PlanBuilder<'_>, &mut PlanCtx<'_>, tidb_planner::arena::PlanId) -> R,
) -> R {
    collate::set_new_collation_enabled_for_test(true);
    let parsed = parse(sql, &ParseOptions::default()).expect("parse");
    let mut stmt = parsed.stmts.into_iter().next().expect("one stmt");
    let mut vars = SessionVars::new(Box::new(Acc));
    vars.current_db = "test".to_owned();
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
        res.expect("preprocess");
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

    let lp = builder.build(&mut ctx, &stmt).expect("build");
    f(&mut builder, &mut ctx, lp)
}

fn optimize_sql(sql: &str) -> Result<PhysicalPlanRef, Error> {
    with_built(sql, |builder, ctx, lp| {
        let flag = adjust_optimization_flags(ctx.vars, builder.get_opt_flag())
            & !(FlagCollectPredicateColumnsPoint | FlagSyncWaitStatsLoadPoint);
        let (phys, _) = do_optimize_plan(ctx, flag, lp)?;
        Ok(phys)
    })
}

/// Go `TestRollupExpand` (`pkg/planner/core/logical_plans_test.go:3876`).
#[test]
fn rollup_expand_build_and_level_projections() {
    with_built(
        "select count(a) from t group by a, b with rollup",
        |builder, ctx, p| {
            // fetch the current
            let expand_id = builder.current_block_expand.expect("currentBlockExpand");
            {
                let expand = ctx.arena.downcast_ref::<LogicalExpand>(expand_id).unwrap();
                assert!(expand.gid.is_some());
                assert!(expand.gpos.is_none());
                assert!(expand.level_exprs.is_none());
                assert!(!expand.rollup_grouping_sets.0.is_empty());
                assert!(expand.rollup_id2_gids.is_empty());
                assert!(expand.rollup_grouping_ids.is_empty());
                assert_eq!(expand.grouping_mode, GROUPING_MODE_BIT_AND);
                assert_eq!(expand.extra_grouping_col_names[0], "gid");
                assert_eq!(expand.distinct_size, 3);
                assert_eq!(expand.distinct_group_by_col.len(), 2);
            }

            logical_optimize_test(
                ctx,
                FlagPredicatePushDown
                    | FlagJoinReOrder
                    | FlagPruneColumns
                    | FlagEliminateProjection
                    | FlagResolveExpand,
                p,
            )
            .expect("logical optimize");

            let expand = ctx.arena.downcast_ref::<LogicalExpand>(expand_id).unwrap();
            // after logical optimization, the current select block's expand will generate its level-projections.
            let level_exprs = expand.level_exprs.as_ref().expect("level projections");
            assert_eq!(level_exprs.len(), 3);
            let schema = expand.schema(&ctx.arena);
            let ectx = ctx.eval_ctx();
            let explain = |i: usize| {
                String::from_utf8(explain_expression_list(
                    &*ectx,
                    &level_exprs[i],
                    schema,
                    RedactLogDisable,
                ))
                .unwrap()
            };
            // for grouping set {}: gid = '00' = 0
            assert_eq!(
                explain(0),
                "test.t.a, <nil>->Column#13, <nil>->Column#14, 0->gid"
            );
            // for grouping set {a}: gid = '01' = 1
            assert_eq!(explain(1), "test.t.a, Column#13, <nil>->Column#14, 1->gid");
            // for grouping set {a,b}: gid = '11' = 3
            assert_eq!(explain(2), "test.t.a, Column#13, Column#14, 3->gid");

            assert_eq!(schema.len(), 4);
            let names = expand.output_names(&ctx.arena);
            // source column a should be kept as real.
            assert_eq!(schema.columns[0].ret_type.get_flag() & NotNullFlag, 1);
            assert_eq!(names[0].string(), "test.t.a");
            // the grouping column a,b should be changed as nullable.
            assert_eq!(schema.columns[1].ret_type.get_flag() & NotNullFlag, 0);
            assert_eq!(names[1].string(), "test.ex_t.ex_a"); // column#13
            assert_eq!(schema.columns[2].ret_type.get_flag() & NotNullFlag, 0);
            assert_eq!(names[2].string(), "test.ex_t.ex_b"); // column#14
            // the gid col
            assert_eq!(schema.columns[3].ret_type.get_flag() & NotNullFlag, 1);
            assert_eq!(names[3].string(), "gid");

            // Test grouping marks generation.
            let (c1, c2) = (
                Arc::clone(&schema.columns[1]),
                Arc::clone(&schema.columns[2]),
            );
            // mock grouping(a)
            assert_eq!(expand.generate_grouping_marks(&[Arc::clone(&c1)]).len(), 1);
            // mock grouping(b)
            assert_eq!(expand.generate_grouping_marks(&[Arc::clone(&c2)]).len(), 1);
            // mock grouping(a,b)
            assert_eq!(
                expand
                    .generate_grouping_marks(&[Arc::clone(&c1), Arc::clone(&c2)])
                    .len(),
                2
            );
            // mock grouping(b,a)
            assert_eq!(expand.generate_grouping_marks(&[c2, c1]).len(), 2);
        },
    );
}

/// The root projection's expressions and output columns, as unique ids.
fn root_projection_ids(p: &PhysicalPlanRef) -> Vec<(i64, i64)> {
    assert_eq!(p.kind(), PhysicalKind::Projection);
    let proj = p.as_any().downcast_ref::<PhysicalProjection>().unwrap();
    proj.exprs
        .iter()
        .zip(&proj.schema().columns)
        .map(|(e, c)| match &**e {
            Expr::Column(ec) => (ec.unique_id, c.unique_id),
            _ => panic!("a column"),
        })
        .collect()
}

/// Go hashes the `a` of `HAVING a > 1` / the argument of `GROUPING(a)` while resolving them
/// against the Expand (`TrySubstituteExprWithGroupingSetCol`, `ResolveGroupingFuncArgsInGroupBy`):
/// the hash is cached in the projection's `*Column`, which the projection trimming the hidden
/// columns then clones with a new unique id, so the projection eliminator maps the output
/// column back to `a`'s grouping column (`Column#5, Column#7` in Go's EXPLAIN, against
/// `Column#5->Column#8, Column#7` without HAVING), checked against Go v8.5.8.
#[test]
fn rollup_having_keeps_the_grouping_column_as_output_column() {
    for sql in [
        "select a, sum(b) from t group by a with rollup having a > 1",
        "select a, sum(b) from t group by a with rollup having grouping(a) = 0",
    ] {
        let p = optimize_sql(sql).expect(sql);
        let ids = root_projection_ids(&p);
        assert_eq!(ids[0].0, ids[0].1, "{sql}: {ids:?}");
        assert_eq!(ids[1].0, ids[1].1, "{sql}: {ids:?}");
    }
    let p = optimize_sql("select a, sum(b) from t group by a with rollup").unwrap();
    let ids = root_projection_ids(&p);
    assert_ne!(ids[0].0, ids[0].1, "{ids:?}");
    assert_eq!(ids[1].0, ids[1].1, "{ids:?}");
}

/// Go clears `NotNullFlag` of the grouping columns once, on the `*FieldType` that the
/// projection below the Expand, `DistinctGroupByCol` and the grouping sets share with the
/// Expand schema (`AdjustNullabilityFromGroupingSets`, `grouping_sets.go`); the Rust copies
/// all see it (D09.4 spec §5, M-FT).
#[test]
fn rollup_adjust_nullability_syncs_gby_cols() {
    with_built(
        "select count(a) from t group by a, b with rollup",
        |builder, ctx, _| {
            let expand_id = builder.current_block_expand.expect("currentBlockExpand");
            let expand = ctx.arena.downcast_ref::<LogicalExpand>(expand_id).unwrap();
            // `a` is the NOT NULL primary key.
            let a = &expand.distinct_group_by_col[0];
            assert_eq!(a.ret_type.get_flag() & NotNullFlag, 0);
            let expand_col = expand
                .schema(&ctx.arena)
                .columns
                .iter()
                .find(|c| c.unique_id == a.unique_id)
                .unwrap();
            assert_eq!(expand_col.ret_type.get_flag() & NotNullFlag, 0);
            let child = expand.children()[0];
            let proj_col = ctx
                .arena
                .get(child)
                .schema(&ctx.arena)
                .columns
                .iter()
                .find(|c| c.unique_id == a.unique_id)
                .unwrap();
            assert_eq!(proj_col.ret_type.get_flag() & NotNullFlag, 0);
            for set in &expand.rollup_grouping_sets.0 {
                for exprs in &set.0 {
                    for e in &exprs.0 {
                        if let Expr::Column(c) = &**e
                            && c.unique_id == a.unique_id
                        {
                            assert_eq!(c.ret_type.get_flag() & NotNullFlag, 0);
                        }
                    }
                }
            }
        },
    );
}

/// Ruling R98 (#412): 64 copies of one ROLLUP item give 65 grouping sets but only 2 distinct
/// ones. Go v8.5.8 picks the numeric-set mode from the 65 and then panics in
/// `GenLevelProjections` (`ERROR 1105 ... index out of range [0] with length 0`); here the
/// mode follows the distinct count (bit-and), the level projections are built and the plan
/// is found.
#[test]
fn rollup_with_64_duplicated_items_uses_the_bit_and_mode() {
    let items = vec!["a"; 64].join(", ");
    let sql = format!("select count(*) from t group by {items} with rollup");
    with_built(&sql, |builder, ctx, p| {
        let expand_id = builder.current_block_expand.expect("currentBlockExpand");
        let expand = ctx.arena.downcast_ref::<LogicalExpand>(expand_id).unwrap();
        assert_eq!(expand.rollup_grouping_sets.0.len(), 65);
        assert_eq!(expand.distinct_size, 2);
        assert_eq!(expand.grouping_mode, GROUPING_MODE_BIT_AND);
        logical_optimize_test(ctx, FlagPruneColumns | FlagResolveExpand, p).expect("optimize");
        let expand = ctx.arena.downcast_ref::<LogicalExpand>(expand_id).unwrap();
        assert_eq!(expand.level_exprs.as_ref().unwrap().len(), 65);
    });
    optimize_sql(&sql).expect("the plan of 64 duplicated ROLLUP items");
}

/// The operator info of the plan's operators, top down along the first child, down to (but
/// not including) the first reader.
fn operator_infos(sql: &str) -> Vec<String> {
    with_built(sql, |builder, ctx, lp| {
        let flag = adjust_optimization_flags(ctx.vars, builder.get_opt_flag())
            & !(FlagCollectPredicateColumnsPoint | FlagSyncWaitStatsLoadPoint);
        let (phys, _) = do_optimize_plan(ctx, flag, lp).expect(sql);
        let mut out = Vec::new();
        let mut p = phys;
        while !matches!(
            p.kind(),
            PhysicalKind::TableReader | PhysicalKind::IndexReader
        ) {
            out.push(p.explain_info(ctx));
            let next = Arc::clone(&p.children()[0]);
            p = next;
        }
        out
    })
}

/// The EXPLAIN operator info of the Expand and the operators around it, against Go v8.5.8
/// (`EXPLAIN` on a playground table with the same columns as `t`; the file workload of
/// `tools/ab` skips EXPLAIN).
#[test]
fn rollup_explain_matches_go() {
    assert_eq!(
        operator_infos("select a, b, grouping(a), count(c) from t group by a, b with rollup"),
        [
            "Column#13->Column#18, Column#14->Column#19, grouping(gid)->Column#20, Column#16->Column#21",
            "group by:Column#13, Column#14, gid, funcs:count(test.t.c)->Column#16, funcs:firstrow(Column#13)->Column#13, funcs:firstrow(Column#14)->Column#14, funcs:firstrow(gid)->gid",
            "level-projection:[test.t.c, <nil>->Column#13, <nil>->Column#14, 0->gid],[test.t.c, Column#13, <nil>->Column#14, 1->gid],[test.t.c, Column#13, Column#14, 3->gid]; schema: [test.t.c,Column#13,Column#14,gid]",
            "test.t.c, test.t.a->Column#13, test.t.b->Column#14",
        ]
    );
    assert_eq!(
        operator_infos("select c_str, grouping(c_str), sum(b) from t group by c_str with rollup"),
        [
            "Column#13->Column#17, grouping(gid)->Column#18, Column#15->Column#19",
            "group by:Column#22, Column#23, funcs:sum(Column#21)->Column#15, funcs:firstrow(Column#22)->Column#13, funcs:firstrow(Column#23)->gid",
            "cast(test.t.b, decimal(10,0) BINARY)->Column#21, Column#13->Column#22, gid->Column#23",
            "level-projection:[test.t.b, <nil>->Column#13, 0->gid],[test.t.b, Column#13, 1->gid]; schema: [test.t.b,Column#13,gid]",
        ]
    );
}
