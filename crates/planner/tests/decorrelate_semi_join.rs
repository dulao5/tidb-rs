//! Integration tests for D09.6 PR 3: `DecorrelateSolver`, `SemiJoinRewriter`,
//! `extract_outer_apply_correlated_cols`, and full logical+physical optimization of
//! correlated subqueries (including TPC-H Q2, Q4, Q16, Q17, Q18, Q20, Q21).

#![allow(non_upper_case_globals)]

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::gostd::time::utc;
use tidb_base::mysql::{
    NotNullFlag, PriKeyFlag, SQLMode, TypeDate, TypeLong, TypeNewDecimal, TypeVarchar,
};
use tidb_expression::column::CorrelatedColumn;
use tidb_expression::scalar_function::new_function_internal;
use tidb_expression::util::extract_cor_columns;
use tidb_expression::{Column, Expr, ast_funcs, new_schema};
use tidb_kv::checker::RequestTypeSupportedChecker;
use tidb_kv::kv::{Client, ClientSendOption, Request, Response};
use tidb_model::{ColumnInfo, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_parser::{ParseOptions, parse};
use tidb_planner::base::{LogicalKind, LogicalOptRule, LogicalPlan};
use tidb_planner::core::optimizer::{adjust_optimization_flags, do_optimize_plan};
use tidb_planner::core::physical_plans::{
    PhysicalApply, PhysicalHashJoin, PhysicalSelection, PhysicalTableDual,
};
use tidb_planner::core::plan_cache_utils::InfoSchemaLookup;
use tidb_planner::core::planbuilder::new_plan_builder;
use tidb_planner::core::preprocess::{
    InfoSchemaHandle, PreprocessorReturn, preprocess, with_preprocessor_return,
};
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::core::rule::logical_rules::{
    FlagCollectPredicateColumnsPoint, FlagSyncWaitStatsLoadPoint,
};
use tidb_planner::core::rule_correlate::CorrelateSolver;
use tidb_planner::core::rule_decorrelate::extract_outer_apply_correlated_cols;
use tidb_planner::hint::hint_query_block::new_qb_hint_handler;
use tidb_planner::logicalop::{
    DataSource, JoinType, LogicalApply, LogicalJoin, LogicalLimit, LogicalTableDual,
};
use tidb_planner::physicalop::PhysicalPlanRef;
use tidb_planner::property::StatsInfo;
use tidb_planner::util::optimizetrace::LogicalOptimizeOp;
use tidb_planner::util::path::AccessPath;
use tidb_planner::{PhysicalKind, PhysicalPlan, PlanCtx};
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::datum::new_int_datum;
use tidb_types::field_type::new_field_type;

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
        (id == 1).then(|| CIStr::new("tpch"))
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

fn col(id: i64, offset: isize, name: &str, tp: u8, not_null: bool, pk: bool) -> Arc<ColumnInfo> {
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
            ft.set_flen(100);
            ft.set_charset("utf8mb4");
            ft.set_collate("utf8mb4_bin");
        }
        TypeDate => {
            ft.set_flen(10);
            ft.set_charset("binary");
            ft.set_collate("binary");
        }
        _ => {}
    }
    if not_null {
        ft.add_flag(NotNullFlag);
    }
    if pk {
        ft.add_flag(PriKeyFlag | NotNullFlag);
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

fn table(id: i64, name: &str, pk_is_handle: bool, cols: Vec<Arc<ColumnInfo>>) -> Arc<TableInfo> {
    Arc::new(TableInfo {
        id,
        dbid: 1,
        name: CIStr::new(name),
        columns: Some(cols),
        pk_is_handle,
        state: StatePublic,
        ..Default::default()
    })
}

fn tables() -> Arc<MockIs> {
    Arc::new(MockIs(vec![
        // Simple tables for targeted decorrelate unit cases
        table(
            1,
            "t1",
            true,
            vec![
                col(1, 0, "a", TypeLong, true, true),
                col(2, 1, "b", TypeLong, false, false),
            ],
        ),
        table(
            2,
            "t2",
            false,
            vec![
                col(1, 0, "a", TypeLong, true, false),
                col(2, 1, "b", TypeLong, true, false),
            ],
        ),
        // TPC-H schema
        table(
            10,
            "part",
            true,
            vec![
                col(1, 0, "p_partkey", TypeLong, true, true),
                col(2, 1, "p_name", TypeVarchar, true, false),
                col(3, 2, "p_mfgr", TypeVarchar, true, false),
                col(4, 3, "p_brand", TypeVarchar, true, false),
                col(5, 4, "p_type", TypeVarchar, true, false),
                col(6, 5, "p_size", TypeLong, true, false),
                col(7, 6, "p_container", TypeVarchar, true, false),
                col(8, 7, "p_retailprice", TypeNewDecimal, true, false),
                col(9, 8, "p_comment", TypeVarchar, true, false),
            ],
        ),
        table(
            11,
            "supplier",
            true,
            vec![
                col(1, 0, "s_suppkey", TypeLong, true, true),
                col(2, 1, "s_name", TypeVarchar, true, false),
                col(3, 2, "s_address", TypeVarchar, true, false),
                col(4, 3, "s_nationkey", TypeLong, true, false),
                col(5, 4, "s_phone", TypeVarchar, true, false),
                col(6, 5, "s_acctbal", TypeNewDecimal, true, false),
                col(7, 6, "s_comment", TypeVarchar, true, false),
            ],
        ),
        table(
            12,
            "partsupp",
            false,
            vec![
                col(1, 0, "ps_partkey", TypeLong, true, false),
                col(2, 1, "ps_suppkey", TypeLong, true, false),
                col(3, 2, "ps_availqty", TypeLong, true, false),
                col(4, 3, "ps_supplycost", TypeNewDecimal, true, false),
                col(5, 4, "ps_comment", TypeVarchar, true, false),
            ],
        ),
        table(
            13,
            "customer",
            true,
            vec![
                col(1, 0, "c_custkey", TypeLong, true, true),
                col(2, 1, "c_name", TypeVarchar, true, false),
                col(3, 2, "c_address", TypeVarchar, true, false),
                col(4, 3, "c_nationkey", TypeLong, true, false),
                col(5, 4, "c_phone", TypeVarchar, true, false),
                col(6, 5, "c_acctbal", TypeNewDecimal, true, false),
                col(7, 6, "c_mktsegment", TypeVarchar, true, false),
                col(8, 7, "c_comment", TypeVarchar, true, false),
            ],
        ),
        table(
            14,
            "orders",
            true,
            vec![
                col(1, 0, "o_orderkey", TypeLong, true, true),
                col(2, 1, "o_custkey", TypeLong, true, false),
                col(3, 2, "o_orderstatus", TypeVarchar, true, false),
                col(4, 3, "o_totalprice", TypeNewDecimal, true, false),
                col(5, 4, "o_orderdate", TypeDate, true, false),
                col(6, 5, "o_orderpriority", TypeVarchar, true, false),
                col(7, 6, "o_clerk", TypeVarchar, true, false),
                col(8, 7, "o_shippriority", TypeLong, true, false),
                col(9, 8, "o_comment", TypeVarchar, true, false),
            ],
        ),
        table(
            15,
            "lineitem",
            false,
            vec![
                col(1, 0, "l_orderkey", TypeLong, true, false),
                col(2, 1, "l_partkey", TypeLong, true, false),
                col(3, 2, "l_suppkey", TypeLong, true, false),
                col(4, 3, "l_linenumber", TypeLong, true, false),
                col(5, 4, "l_quantity", TypeNewDecimal, true, false),
                col(6, 5, "l_extendedprice", TypeNewDecimal, true, false),
                col(7, 6, "l_discount", TypeNewDecimal, true, false),
                col(8, 7, "l_tax", TypeNewDecimal, true, false),
                col(9, 8, "l_returnflag", TypeVarchar, true, false),
                col(10, 9, "l_linestatus", TypeVarchar, true, false),
                col(11, 10, "l_shipdate", TypeDate, true, false),
                col(12, 11, "l_commitdate", TypeDate, true, false),
                col(13, 12, "l_receiptdate", TypeDate, true, false),
                col(14, 13, "l_shipinstruct", TypeVarchar, true, false),
                col(15, 14, "l_shipmode", TypeVarchar, true, false),
                col(16, 15, "l_comment", TypeVarchar, true, false),
            ],
        ),
        table(
            16,
            "nation",
            true,
            vec![
                col(1, 0, "n_nationkey", TypeLong, true, true),
                col(2, 1, "n_name", TypeVarchar, true, false),
                col(3, 2, "n_regionkey", TypeLong, true, false),
                col(4, 3, "n_comment", TypeVarchar, true, false),
            ],
        ),
        table(
            17,
            "region",
            true,
            vec![
                col(1, 0, "r_regionkey", TypeLong, true, true),
                col(2, 1, "r_name", TypeVarchar, true, false),
                col(3, 2, "r_comment", TypeVarchar, true, false),
            ],
        ),
    ]))
}

fn new_expr_ctx() -> Arc<tidb_sessionctx::exprstatic::ExprContext> {
    let ev = es::new_eval_context(vec![
        es::with_type_flags(tidb_types::context::DefaultStmtFlags),
        es::with_sql_mode(SQLMode(0)),
        es::with_location(Some(utc())),
        es::with_current_db("tpch".to_owned()),
    ]);
    es::new_expr_context(vec![
        es::with_eval_ctx(ev),
        es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
        es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
    ])
}

fn optimize_sql(sql: &str) -> Result<PhysicalPlanRef, Error> {
    let out = parse(sql, &ParseOptions::default()).unwrap_or_else(|e| panic!("parse {sql}: {e}"));
    let mut stmt = out.stmts.into_iter().next().unwrap();
    let is = InfoSchemaHandle(tables() as Arc<dyn InfoSchemaLookup>);
    let mut vars = SessionVars::new(Box::new(Acc));
    vars.current_db = "tpch".to_owned();
    vars.enable_paging = true;
    vars.enable_chunk_rpc = true;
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
    let mut hint_processor = new_qb_hint_handler();
    hint_processor.accept(&stmt, Some(vars.stmt_ctx()))?;
    let mut pb = new_plan_builder(&[]);
    pb.init(&mut vars, Some(is), Some(Arc::new(hint_processor)));
    pb.raw_sql = sql.as_bytes();
    pb.resolve_ctx = Some(resolve_ctx);
    let mut ctx = PlanCtx::new(&mut vars, new_expr_ctx());
    ctx.client = Some(Arc::new(MockClient));
    ctx.has_dirty_content = Some(Arc::new(|_| false));
    let lp = pb.build(&mut ctx, &stmt)?;
    let flag = adjust_optimization_flags(ctx.vars, pb.get_opt_flag())
        & !(FlagCollectPredicateColumnsPoint | FlagSyncWaitStatsLoadPoint);
    let (pp, _) = do_optimize_plan(&mut ctx, flag, lp)?;
    Ok(pp)
}

fn has_physical_kind(p: &PhysicalPlanRef, kind: PhysicalKind) -> bool {
    if p.kind() == kind {
        return true;
    }
    p.children().iter().any(|c| has_physical_kind(c, kind))
}

fn find_hash_join(p: &PhysicalPlanRef) -> Option<&PhysicalHashJoin> {
    if let Some(hj) = p.as_any().downcast_ref::<PhysicalHashJoin>() {
        return Some(hj);
    }
    p.children().iter().find_map(find_hash_join)
}

#[test]
fn decorrelate_exists_limit_sort_no_decorrelate_and_semi_join_rewrite() {
    // 1. Correlated EXISTS decorrelates into a HashJoin(SemiJoin) with no Apply.
    let pp =
        optimize_sql("SELECT a FROM t1 WHERE EXISTS (SELECT 1 FROM t2 WHERE t2.a = t1.a)").unwrap();
    assert!(!has_physical_kind(&pp, PhysicalKind::Apply));
    assert_eq!(
        find_hash_join(&pp).expect("HashJoin").join_type,
        JoinType::SemiJoin
    );

    // 2. Correlated EXISTS with LIMIT 1 and ORDER BY drops both and decorrelates cleanly.
    let pp = optimize_sql(
        "SELECT a FROM t1 WHERE EXISTS (SELECT b FROM t2 WHERE t2.a = t1.a ORDER BY b LIMIT 1)",
    )
    .unwrap();
    assert!(!has_physical_kind(&pp, PhysicalKind::Apply));
    assert_eq!(
        find_hash_join(&pp).expect("HashJoin").join_type,
        JoinType::SemiJoin
    );

    // 3. SEMI_JOIN_REWRITE() rewrites decorrelated SemiJoin into InnerJoin + Agg.
    let pp = optimize_sql(
        "SELECT a FROM t1 WHERE EXISTS (SELECT /*+ SEMI_JOIN_REWRITE() */ 1 FROM t2 WHERE t2.a = t1.a)",
    )
    .unwrap();
    assert!(!has_physical_kind(&pp, PhysicalKind::Apply));
    assert_eq!(
        find_hash_join(&pp).expect("HashJoin").join_type,
        JoinType::InnerJoin
    );
    assert!(
        has_physical_kind(&pp, PhysicalKind::HashAgg)
            || has_physical_kind(&pp, PhysicalKind::StreamAgg),
        "expected distinct agg from SemiJoinRewriter"
    );

    // 4. NO_DECORRELATE() keeps PhysicalApply intact.
    let pp = optimize_sql(
        "SELECT a FROM t1 WHERE EXISTS (SELECT /*+ NO_DECORRELATE() */ 1 FROM t2 WHERE t2.a = t1.a)",
    )
    .unwrap();
    assert!(has_physical_kind(&pp, PhysicalKind::Apply));
}

#[test]
fn decorrelate_scalar_agg_projection_pullup_and_all_const_skip() {
    // 1. Correlated scalar agg (`MIN`) decorrelates: MaxOneRow removed, Agg pulled up or
    // grouped by join key -> HashJoin(LeftOuterJoin), no Apply/MaxOneRow.
    let pp =
        optimize_sql("SELECT a, (SELECT MIN(t2.b) FROM t2 WHERE t2.a = t1.a) FROM t1").unwrap();
    assert!(!has_physical_kind(&pp, PhysicalKind::Apply));
    assert!(!has_physical_kind(&pp, PhysicalKind::MaxOneRow));

    // 2. Correlated scalar agg with expression projection (`0.2 * AVG`, TPC-H Q17 pattern)
    // pulls Projection above Apply and decorrelates completely.
    let pp = optimize_sql(
        "SELECT a FROM t1 WHERE b < (SELECT 0.2 * AVG(t2.b) FROM t2 WHERE t2.a = t1.a)",
    )
    .unwrap();
    assert!(!has_physical_kind(&pp, PhysicalKind::Apply));
    assert!(!has_physical_kind(&pp, PhysicalKind::MaxOneRow));

    // 3. All-constant projection under LeftOuterApply (`SELECT (SELECT 1 FROM t2 WHERE t2.a = t1.a)`)
    // triggers skipDecorrelateProjectionForLeftOuterApply and preserves PhysicalApply.
    let pp = optimize_sql("SELECT (SELECT 1 FROM t2 WHERE t2.a = t1.a) FROM t1").unwrap();
    assert!(has_physical_kind(&pp, PhysicalKind::Apply));
}

#[test]
fn extract_outer_apply_correlated_cols_filters_inner_apply_scope() {
    let mut vars = SessionVars::new(Box::new(Acc));
    let ctx = PlanCtx::new(&mut vars, new_expr_ctx());
    let outer_col = Arc::new(Column {
        unique_id: 1,
        ret_type: Arc::new(new_field_type(TypeLong)),
        ..Default::default()
    });
    let inner_outer_col = Arc::new(Column {
        unique_id: 2,
        ret_type: Arc::new(new_field_type(TypeLong)),
        ..Default::default()
    });
    let mut dual_outer = PhysicalTableDual::default().init(&ctx, None, 0);
    dual_outer
        .sp
        .set_schema(Some(new_schema(vec![Arc::clone(&inner_outer_col)])));
    let dual_outer_ref: PhysicalPlanRef = Arc::new(dual_outer);

    let mut dual_leaf = PhysicalTableDual::default().init(&ctx, None, 0);
    dual_leaf.sp.set_schema(Some(new_schema(vec![])));
    let mut sel = PhysicalSelection::default().init(&ctx, None, 0, vec![]);
    sel.conditions = vec![
        Expr::CorrelatedColumn(CorrelatedColumn::new((*outer_col).clone())).into_ref(),
        Expr::CorrelatedColumn(CorrelatedColumn::new((*inner_outer_col).clone())).into_ref(),
    ]
    .into();
    sel.set_children(vec![Arc::new(dual_leaf)]);

    let hj = PhysicalHashJoin::default().init(&ctx, None, 0, vec![]);
    let mut inner_apply = PhysicalApply::default().init(&ctx, None, 0, vec![]);
    inner_apply.hash_join = hj;
    inner_apply.hash_join.base_join.inner_child_idx = 1;
    inner_apply.set_children(vec![dual_outer_ref, Arc::new(sel)]);
    let inner_apply_ref: PhysicalPlanRef = Arc::new(inner_apply);

    // Only `outer_col` (uid 1) belongs to an Apply outside `inner_apply`; `inner_outer_col`
    // (uid 2) is supplied by `inner_apply`'s own outer child and must be filtered out.
    let res = extract_outer_apply_correlated_cols(&inner_apply_ref);
    assert_eq!(res.len(), 1);
    assert_eq!(res[0].column.unique_id, 1);
}

#[test]
fn tpch_subquery_queries_decorrelate_cleanly() {
    let queries: &[(&str, &str)] = &[
        (
            "Q2",
            "select s_acctbal, s_name, n_name, p_partkey, p_mfgr, s_address, s_phone, s_comment
             from part, supplier, partsupp, nation, region
             where p_partkey = ps_partkey and s_suppkey = ps_suppkey and p_size = 30
               and p_type like '%STEEL' and s_nationkey = n_nationkey and n_regionkey = r_regionkey
               and r_name = 'ASIA'
               and ps_supplycost = (
                 select min(ps_supplycost) from partsupp, supplier, nation, region
                 where p_partkey = ps_partkey and s_suppkey = ps_suppkey
                   and s_nationkey = n_nationkey and n_regionkey = r_regionkey and r_name = 'ASIA'
               )
             order by s_acctbal desc, n_name, s_name, p_partkey limit 100",
        ),
        (
            "Q4",
            "select o_orderpriority, count(*) as order_count from orders
             where o_orderdate >= '1995-01-01'
               and o_orderdate < date_add('1995-01-01', interval '3' month)
               and exists (select * from lineitem where l_orderkey = o_orderkey and l_commitdate < l_receiptdate)
             group by o_orderpriority order by o_orderpriority",
        ),
        (
            "Q16",
            "select p_brand, p_type, p_size, count(distinct ps_suppkey) as supplier_cnt
             from partsupp, part
             where p_partkey = ps_partkey and p_brand <> 'Brand#34'
               and p_type not like 'LARGE BRUSHED%' and p_size in (48, 19, 12, 4, 41, 7, 21, 39)
               and ps_suppkey not in (select s_suppkey from supplier where s_comment like '%Customer%Complaints%')
             group by p_brand, p_type, p_size
             order by supplier_cnt desc, p_brand, p_type, p_size",
        ),
        (
            "Q17",
            "select sum(l_extendedprice) / 7.0 as avg_yearly from lineitem, part
             where p_partkey = l_partkey and p_brand = 'Brand#44' and p_container = 'WRAP PKG'
               and l_quantity < (select 0.2 * avg(l_quantity) from lineitem where l_partkey = p_partkey)",
        ),
        (
            "Q18",
            "select c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice, sum(l_quantity)
             from customer, orders, lineitem
             where o_orderkey in (select l_orderkey from lineitem group by l_orderkey having sum(l_quantity) > 314)
               and c_custkey = o_custkey and o_orderkey = l_orderkey
             group by c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice
             order by o_totalprice desc, o_orderdate limit 100",
        ),
        (
            "Q20",
            "select s_name, s_address from supplier, nation
             where s_suppkey in (
               select ps_suppkey from partsupp
               where ps_partkey in (select p_partkey from part where p_name like 'green%')
                 and ps_availqty > (
                   select 0.5 * sum(l_quantity) from lineitem
                   where l_partkey = ps_partkey and l_suppkey = ps_suppkey
                     and l_shipdate >= '1993-01-01'
                     and l_shipdate < date_add('1993-01-01', interval '1' year)
                 )
             ) and s_nationkey = n_nationkey and n_name = 'ALGERIA'
             order by s_name",
        ),
        (
            "Q21",
            "select s_name, count(*) as numwait from supplier, lineitem l1, orders, nation
             where s_suppkey = l1.l_suppkey and o_orderkey = l1.l_orderkey and o_orderstatus = 'F'
               and l1.l_receiptdate > l1.l_commitdate
               and exists (select * from lineitem l2 where l2.l_orderkey = l1.l_orderkey and l2.l_suppkey <> l1.l_suppkey)
               and not exists (select * from lineitem l3 where l3.l_orderkey = l1.l_orderkey and l3.l_suppkey <> l1.l_suppkey and l3.l_receiptdate > l3.l_commitdate)
               and s_nationkey = n_nationkey and n_name = 'EGYPT'
             group by s_name order by numwait desc, s_name limit 100",
        ),
    ];

    for (name, sql) in queries {
        let pp = optimize_sql(sql).unwrap_or_else(|e| {
            panic!(
                "TPC-H {name} failed to optimize: {}",
                String::from_utf8_lossy(&e.error())
            )
        });
        assert!(
            !has_physical_kind(&pp, PhysicalKind::Apply),
            "TPC-H {name} should decorrelate without PhysicalApply"
        );
        assert!(
            !has_physical_kind(&pp, PhysicalKind::MaxOneRow),
            "TPC-H {name} should eliminate PhysicalMaxOneRow"
        );
    }
}

#[test]
fn logical_apply_init_allocates_single_plan_id() {
    let mut vars = SessionVars::new(Box::new(Acc));
    let expr_ctx = new_expr_ctx();
    let mut pctx = PlanCtx::new(&mut vars, expr_ctx);
    let before = pctx.vars.alloc_new_plan_id();
    let ap = LogicalApply::init(&mut pctx, 0);
    let after = pctx.vars.alloc_new_plan_id();
    assert_eq!(
        i64::from(ap.join.base.plan.id()),
        before + 1,
        "LogicalApply::init must allocate exactly one plan ID (not two via LogicalJoin::init + new_base_logical_plan)"
    );
    assert_eq!(after, before + 2);
}

fn make_col(uid: i64, id: i64, not_null: bool) -> Arc<Column> {
    let mut ft = new_field_type(TypeLong);
    if not_null {
        ft.add_flag(NotNullFlag);
    }
    Arc::new(Column {
        id,
        unique_id: uid,
        ret_type: Arc::new(ft),
        ..Default::default()
    })
}

fn make_ds(
    ctx: &mut PlanCtx<'_>,
    table_info: Arc<TableInfo>,
    cols: Vec<Arc<Column>>,
) -> tidb_planner::PlanId {
    let col_infos = table_info.columns.clone().unwrap_or_default();
    let mut ds = DataSource::init(
        ctx,
        table_info,
        CIStr::new("tpch"),
        col_infos,
        new_schema(cols),
        0,
    );
    ds.base.plan.set_stats(Some(Arc::new(StatsInfo {
        row_count: 1000.0,
        ..Default::default()
    })));
    ctx.arena.alloc(Box::new(ds))
}

#[test]
fn correlate_solver_converts_prefer_correlate_semi_join_and_isolates_original_inner() {
    let mut vars = SessionVars::new(Box::new(Acc));
    let mut ctx = PlanCtx::new(&mut vars, new_expr_ctx());
    ctx.client = Some(Arc::new(MockClient));
    let tbls = tables();
    let t1_info = tbls
        .table_by_name(&CIStr::new("tpch"), &CIStr::new("t1"))
        .unwrap();
    let t2_info = tbls
        .table_by_name(&CIStr::new("tpch"), &CIStr::new("t2"))
        .unwrap();

    let t1_a = make_col(1, 1, true);
    let t2_a = make_col(2, 1, true);
    let t2_b = make_col(3, 2, true);
    let left_ds = make_ds(&mut ctx, t1_info, vec![Arc::clone(&t1_a)]);
    let right_ds = make_ds(
        &mut ctx,
        t2_info,
        vec![Arc::clone(&t2_a), Arc::clone(&t2_b)],
    );

    // Seed right_ds with a pre-existing filter (`t2.b = 10`) and a stale AccessPath to verify
    // `lift_data_source_conds`, `fresh_access_path`, stats reset, and isolation of original inner.
    let preexisting = new_function_internal(
        &*ctx.expr_ctx,
        ast_funcs::EQ,
        new_field_type(tidb_base::mysql::TypeTiny),
        vec![
            Expr::Column((*t2_b).clone()).into_ref(),
            Expr::Constant(tidb_expression::Constant::new(
                new_int_datum(10),
                new_field_type(TypeLong),
            ))
            .into_ref(),
        ],
    )
    .unwrap();
    {
        let ds = ctx
            .arena
            .get_mut(right_ds)
            .as_any_mut()
            .downcast_mut::<DataSource>()
            .unwrap();
        ds.all_conds = vec![Arc::clone(&preexisting)];
        ds.pushed_down_conds = vec![Arc::clone(&preexisting)];
        let stale_path = AccessPath {
            is_int_handle_path: true,
            forced: true,
            access_conds: vec![Arc::clone(&preexisting)],
            count_after_access: 42.0,
            ..AccessPath::default()
        };
        ds.all_possible_access_paths = vec![stale_path.clone_path()];
        ds.possible_access_paths = vec![stale_path];
    }

    let eq_cond = new_function_internal(
        &*ctx.expr_ctx,
        ast_funcs::EQ,
        new_field_type(tidb_base::mysql::TypeTiny),
        vec![
            Expr::Column((*t1_a).clone()).into_ref(),
            Expr::Column((*t2_a).clone()).into_ref(),
        ],
    )
    .unwrap();

    let mut join = LogicalJoin::init(&mut ctx, 0);
    join.join_type = JoinType::SemiJoin;
    join.prefer_correlate = true;
    join.equal_conditions = vec![eq_cond];
    join.set_children(vec![left_ds, right_ds]);
    join.sp
        .set_schema(Some(new_schema(vec![Arc::clone(&t1_a)])));
    let join_id = ctx.arena.alloc(Box::new(join));

    let (new_root, changed) = CorrelateSolver
        .optimize(&mut ctx, join_id, &LogicalOptimizeOp::default())
        .unwrap();
    assert!(changed);
    assert_eq!(ctx.arena.get(new_root).kind(), LogicalKind::Apply);

    let (outer_id, inner_id, cor_col_uid) = {
        let ap = ctx.arena.downcast_ref::<LogicalApply>(new_root).unwrap();
        assert_eq!(ap.join.join_type, JoinType::SemiJoin);
        assert_eq!(ap.cor_cols.len(), 1);
        (
            ap.children()[0],
            ap.children()[1],
            ap.cor_cols[0].column.unique_id,
        )
    };
    assert_eq!(outer_id, left_ds);
    assert_eq!(cor_col_uid, t1_a.unique_id);

    // Inner side must be wrapped in Limit(1).
    let lim = ctx
        .arena
        .downcast_ref::<LogicalLimit>(inner_id)
        .expect("expected Limit 1 on inner");
    assert_eq!(lim.offset, 0);
    assert_eq!(lim.count, 1);

    // Walk down to the cloned DataSource and verify lifted cond, correlated cond, stats reset,
    // and fresh AccessPath.
    let mut cur = lim.children()[0];
    while ctx.arena.get(cur).kind() != LogicalKind::DataSource {
        cur = ctx.arena.get(cur).children()[0];
    }
    assert_ne!(cur, right_ds, "inner DataSource must be a fresh clone");
    let cloned_ds = ctx.arena.downcast_ref::<DataSource>(cur).unwrap();
    assert!(
        cloned_ds.base.plan.stats_info().is_none(),
        "stats must be reset for correlated DS"
    );
    assert!(
        cloned_ds
            .all_conds
            .iter()
            .any(|c| !extract_cor_columns(c).is_empty()),
        "correlated condition must be pushed into cloned DataSource"
    );
    assert!(
        cloned_ds.all_conds.len() >= 2,
        "pre-existing DataSource filter must be preserved alongside correlated predicate"
    );
    assert_eq!(cloned_ds.all_possible_access_paths.len(), 1);
    let fresh = &cloned_ds.all_possible_access_paths[0];
    assert!(fresh.is_int_handle_path && fresh.forced);
    assert!(
        fresh.access_conds.is_empty(),
        "analysis fields must be reset by fresh_access_path"
    );
    assert_eq!(fresh.count_after_access, 0.0);

    // Original inner DataSource must remain completely untouched.
    let orig_ds = ctx.arena.downcast_ref::<DataSource>(right_ds).unwrap();
    assert!(orig_ds.base.plan.stats_info().is_some());
    assert_eq!(orig_ds.all_conds.len(), 1);
    assert!(
        orig_ds
            .all_conds
            .iter()
            .all(|c| extract_cor_columns(c).is_empty())
    );
    assert_eq!(orig_ds.all_possible_access_paths[0].access_conds.len(), 1);
}

#[test]
fn correlate_solver_left_outer_semi_join_null_safety_and_guards() {
    let mut vars = SessionVars::new(Box::new(Acc));
    let mut ctx = PlanCtx::new(&mut vars, new_expr_ctx());
    ctx.client = Some(Arc::new(MockClient));
    let tbls = tables();
    let t1_info = tbls
        .table_by_name(&CIStr::new("tpch"), &CIStr::new("t1"))
        .unwrap();
    let t2_info = tbls
        .table_by_name(&CIStr::new("tpch"), &CIStr::new("t2"))
        .unwrap();

    let t1_not_null = make_col(10, 1, true);
    let t1_nullable = make_col(11, 2, false);
    let t2_not_null = make_col(12, 1, true);

    let left_ds = make_ds(
        &mut ctx,
        Arc::clone(&t1_info),
        vec![Arc::clone(&t1_not_null), Arc::clone(&t1_nullable)],
    );
    let right_ds = make_ds(
        &mut ctx,
        Arc::clone(&t2_info),
        vec![Arc::clone(&t2_not_null)],
    );

    // 1. LeftOuterSemiJoin with nullable outer key must be skipped (3-valued NULL safety).
    for jt in [JoinType::LeftOuterSemiJoin, JoinType::AntiLeftOuterSemiJoin] {
        let eq_nullable = new_function_internal(
            &*ctx.expr_ctx,
            ast_funcs::EQ,
            new_field_type(tidb_base::mysql::TypeTiny),
            vec![
                Expr::Column((*t1_nullable).clone()).into_ref(),
                Expr::Column((*t2_not_null).clone()).into_ref(),
            ],
        )
        .unwrap();
        let mut join = LogicalJoin::init(&mut ctx, 0);
        join.join_type = jt;
        join.prefer_correlate = true;
        join.equal_conditions = vec![eq_nullable];
        join.set_children(vec![left_ds, right_ds]);
        join.sp
            .set_schema(Some(new_schema(vec![Arc::clone(&t1_nullable)])));
        let join_id = ctx.arena.alloc(Box::new(join));

        let (res, changed) = CorrelateSolver
            .optimize(&mut ctx, join_id, &LogicalOptimizeOp::default())
            .unwrap();
        assert!(!changed, "{jt:?} with nullable key must not correlate");
        assert_eq!(res, join_id);
    }

    // 2. LeftOuterSemiJoin with both keys NOT NULL converts cleanly.
    let eq_not_null = new_function_internal(
        &*ctx.expr_ctx,
        ast_funcs::EQ,
        new_field_type(tidb_base::mysql::TypeTiny),
        vec![
            Expr::Column((*t1_not_null).clone()).into_ref(),
            Expr::Column((*t2_not_null).clone()).into_ref(),
        ],
    )
    .unwrap();
    {
        let mut join = LogicalJoin::init(&mut ctx, 0);
        join.join_type = JoinType::LeftOuterSemiJoin;
        join.prefer_correlate = true;
        join.equal_conditions = vec![Arc::clone(&eq_not_null)];
        join.set_children(vec![left_ds, right_ds]);
        join.sp
            .set_schema(Some(new_schema(vec![Arc::clone(&t1_not_null)])));
        let join_id = ctx.arena.alloc(Box::new(join));

        let (res, changed) = CorrelateSolver
            .optimize(&mut ctx, join_id, &LogicalOptimizeOp::default())
            .unwrap();
        assert!(changed);
        assert_eq!(ctx.arena.get(res).kind(), LogicalKind::Apply);
    }

    // 3. Inner subtree that already has a LogicalLimit is NOT double-wrapped with Limit(1).
    {
        let mut existing_lim = LogicalLimit::init(0, 5, &ctx, 0);
        existing_lim.set_children(vec![right_ds]);
        let lim_id = ctx.arena.alloc(Box::new(existing_lim));

        let mut join = LogicalJoin::init(&mut ctx, 0);
        join.join_type = JoinType::SemiJoin;
        join.prefer_correlate = true;
        join.equal_conditions = vec![Arc::clone(&eq_not_null)];
        join.set_children(vec![left_ds, lim_id]);
        join.sp
            .set_schema(Some(new_schema(vec![Arc::clone(&t1_not_null)])));
        let join_id = ctx.arena.alloc(Box::new(join));

        let (res, changed) = CorrelateSolver
            .optimize(&mut ctx, join_id, &LogicalOptimizeOp::default())
            .unwrap();
        assert!(changed);
        let ap = ctx.arena.downcast_ref::<LogicalApply>(res).unwrap();
        let inner = ap.children()[1];
        // Count Limit nodes in inner subtree — must be exactly 1 (the cloned original Limit 5).
        fn count_limits(arena: &tidb_planner::PlanArena, id: tidb_planner::PlanId) -> usize {
            let here = usize::from(arena.get(id).kind() == LogicalKind::Limit);
            here + arena
                .get(id)
                .children()
                .iter()
                .map(|&c| count_limits(arena, c))
                .sum::<usize>()
        }
        assert_eq!(count_limits(&ctx.arena, inner), 1);
    }

    // 4. Unhandled inner operator (LogicalTableDual) aborts cleanly without mutating the join.
    {
        let mut dual = LogicalTableDual::init(&ctx, 0);
        dual.row_count = 1;
        dual.sp
            .set_schema(Some(new_schema(vec![Arc::clone(&t2_not_null)])));
        let dual_id = ctx.arena.alloc(Box::new(dual));

        let mut join = LogicalJoin::init(&mut ctx, 0);
        join.join_type = JoinType::SemiJoin;
        join.prefer_correlate = true;
        join.equal_conditions = vec![eq_not_null];
        join.set_children(vec![left_ds, dual_id]);
        join.sp
            .set_schema(Some(new_schema(vec![Arc::clone(&t1_not_null)])));
        let join_id = ctx.arena.alloc(Box::new(join));

        let (res, changed) = CorrelateSolver
            .optimize(&mut ctx, join_id, &LogicalOptimizeOp::default())
            .unwrap();
        assert!(!changed);
        assert_eq!(res, join_id);
    }
}
