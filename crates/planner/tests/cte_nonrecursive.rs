//! Integration tests for D09.5 CTE PR 1: Non-recursive CTE planner — `preprocess` WITH/consumer
//! counting (including shared `Arc<WithClause>` in set operations), `PlanBuilder::build_with` /
//! `try_build_cte` / `compute_cte_inline_flag` / `build_data_source_from_cte_merge`,
//! `LogicalCTE` / `CTEClass`, `RecheckCTE`, `PhysicalCTE` / `CTEDefinition`, `FlatPhysicalPlan`
//! & `EXPLAIN`, `/*+ MERGE() */` + `tidb_opt_force_inline_cte`, and `WITH RECURSIVE` boundary.

#![allow(non_upper_case_globals)]

use std::sync::Arc;
use std::sync::atomic::Ordering;

use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_base::gostd::time::utc;
use tidb_base::mysql::{NotNullFlag, PriKeyFlag, SQLMode, TypeLong, TypeVarchar};
use tidb_kv::checker::RequestTypeSupportedChecker;
use tidb_kv::kv::{Client, ClientSendOption, Request, Response};
use tidb_model::{ColumnInfo, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_parser::{ParseOptions, parse};
use tidb_planner::core::common_plans::Explain;
use tidb_planner::core::encode::encode_flat_plan;
use tidb_planner::core::flat_plan::flatten_physical_plan;
use tidb_planner::core::optimizer::{adjust_optimization_flags, do_optimize_plan};
use tidb_planner::core::physical_plans::PhysicalCTE;
use tidb_planner::core::plan_cache_utils::InfoSchemaLookup;
use tidb_planner::core::planbuilder::new_plan_builder;
use tidb_planner::core::preprocess::{
    InfoSchemaHandle, PreprocessorReturn, preprocess, with_preprocessor_return,
};
use tidb_planner::core::recheck_cte::recheck_cte;
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::core::rule::logical_rules::{
    FlagCollectPredicateColumnsPoint, FlagSyncWaitStatsLoadPoint,
};
use tidb_planner::hint::hint_query_block::new_qb_hint_handler;
use tidb_planner::physicalop::{PhysicalPlanRef, physical_plan_reads_kv};
use tidb_planner::{PhysicalKind, PlanCtx};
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
        unreachable!("planner test does not execute KV requests")
    }
    fn is_request_type_supported(&self, req_type: i64, sub_type: i64) -> bool {
        RequestTypeSupportedChecker.is_request_type_supported(req_type, sub_type)
    }
}

fn col(id: i64, offset: isize, name: &str, tp: u8, flag: usize, flen: isize) -> Arc<ColumnInfo> {
    let mut ft = FieldType::new(tp);
    ft.set_flag(flag);
    ft.set_flen(flen);
    if tp == TypeVarchar {
        ft.set_charset("utf8mb4");
        ft.set_collate("utf8mb4_bin");
    } else {
        ft.set_charset("binary");
        ft.set_collate("binary");
    }
    Arc::new(ColumnInfo {
        id,
        name: CIStr::new(name),
        offset,
        field_type: ft,
        state: StatePublic,
        ..ColumnInfo::default()
    })
}

fn make_table(
    id: i64,
    name: &str,
    cols: Vec<Arc<ColumnInfo>>,
    pk_is_handle: bool,
) -> Arc<TableInfo> {
    Arc::new(TableInfo {
        id,
        dbid: 1,
        name: CIStr::new(name),
        columns: Some(cols),
        state: StatePublic,
        pk_is_handle,
        ..TableInfo::default()
    })
}

fn mock_tables() -> Arc<MockIs> {
    let t1 = make_table(
        10,
        "t1",
        vec![
            col(1, 0, "a", TypeLong, PriKeyFlag | NotNullFlag, 11),
            col(2, 1, "b", TypeLong, 0, 11),
            col(3, 2, "c", TypeVarchar, 0, 32),
        ],
        true,
    );
    let t2 = make_table(
        20,
        "t2",
        vec![
            col(1, 0, "a", TypeLong, PriKeyFlag | NotNullFlag, 11),
            col(2, 1, "b", TypeLong, 0, 11),
            col(3, 2, "c", TypeVarchar, 0, 32),
        ],
        true,
    );
    Arc::new(MockIs(vec![t1, t2]))
}

#[derive(Debug)]
struct PlanResult {
    plan: PhysicalPlanRef,
    explain_rows: Vec<Vec<String>>,
    encoded: String,
    warnings: Vec<String>,
}

fn plan_sql_with(sql: &str, configure: impl FnOnce(&mut SessionVars)) -> Result<PlanResult, Error> {
    collate::set_new_collation_enabled_for_test(true);
    let is: Arc<dyn InfoSchemaLookup> = mock_tables();
    let mut vars = SessionVars::new(Box::new(Acc));
    vars.current_db = "test".to_owned();
    vars.sql_mode = SQLMode::default().0;
    vars.state.plan_id.0.store(0, Ordering::SeqCst);
    vars.state.plan_column_id.0.store(0, Ordering::SeqCst);
    configure(&mut vars);

    let parse_opts = ParseOptions {
        sql_mode: tidb_parser::SQLMode(vars.sql_mode),
        ..ParseOptions::default()
    };
    let mut stmt = parse(sql, &parse_opts)
        .expect("parse")
        .stmts
        .into_iter()
        .next()
        .expect("one stmt");
    let mut node_w = new_node_w(&mut stmt);
    node_w.set_text(sql);
    let (_, pp_res) = preprocess(
        &mut vars,
        &mut node_w,
        vec![with_preprocessor_return(PreprocessorReturn {
            info_schema: Some(InfoSchemaHandle(Arc::clone(&is))),
            ..Default::default()
        })],
    );
    pp_res?;

    let mut hp = new_qb_hint_handler();
    hp.accept(node_w.node, Some(vars.stmt_ctx()))?;
    let hp = Arc::new(hp);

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

    let mut builder = new_plan_builder(&[]);
    builder.init(ctx.vars, Some(InfoSchemaHandle(is)), Some(hp));
    builder.raw_sql = sql.as_bytes();
    builder.resolve_ctx = Some(node_w.get_resolve_context());

    let lp = builder.build(&mut ctx, node_w.node)?;
    recheck_cte(&ctx.arena, lp);
    let opt_flag = adjust_optimization_flags(ctx.vars, builder.get_opt_flag())
        & !(FlagCollectPredicateColumnsPoint | FlagSyncWaitStatsLoadPoint);
    let (plan, _) = do_optimize_plan(&mut ctx, opt_flag, lp)?;

    let flat = flatten_physical_plan(Some(&plan), true).expect("flat");
    let encoded = encode_flat_plan(&ctx, Some(&flat));
    let explain = Explain {
        target_plan: Some(Arc::clone(&plan)),
        format: "brief".to_owned(),
        ..Default::default()
    };
    let rendered = explain.render_result(&ctx)?;
    let warnings = ctx
        .vars
        .stmt_ctx()
        .get_warnings()
        .into_iter()
        .map(|w| w.err.to_string())
        .collect();
    Ok(PlanResult {
        plan,
        explain_rows: rendered,
        encoded,
        warnings,
    })
}

fn plan_sql(sql: &str) -> Result<PlanResult, Error> {
    plan_sql_with(sql, |_| {})
}

fn collect_physical_ctes(p: &PhysicalPlanRef, out: &mut Vec<PhysicalCTE>) {
    if p.kind() == PhysicalKind::CTE
        && let Some(cte) = p.as_any().downcast_ref::<PhysicalCTE>()
    {
        out.push(cte.clone());
    }
    for c in p.children() {
        collect_physical_ctes(c, out);
    }
}

#[test]
fn single_ref_cte_inlines_and_handles_aliases_and_col_list() {
    // 1. Simple single-reference CTE inlines directly (no CTEFullScan / no CTE definition).
    let res =
        plan_sql("WITH c AS (SELECT a, b FROM t1 WHERE a > 5) SELECT c.a FROM c WHERE c.b < 10")
            .expect("single-ref CTE should plan");
    let flat = flatten_physical_plan(Some(&res.plan), true).unwrap();
    assert!(
        flat.ctes.is_empty(),
        "single-ref CTE must inline: {:?}",
        res.explain_rows
    );
    assert!(
        !res.explain_rows.iter().any(|r| r[0].contains("CTE")),
        "expected no CTE operators in EXPLAIN: {:?}",
        res.explain_rows
    );

    // 2. TPC-H Q15 shape: column alias list + aggregation + join with outer table.
    let q15 = "WITH revenue(supplier_no, total_revenue) AS (SELECT a, SUM(b) FROM t1 GROUP BY a) \
               SELECT t2.a, revenue.total_revenue FROM t2 JOIN revenue ON t2.a = revenue.supplier_no";
    let res = plan_sql(q15).expect("TPC-H Q15 CTE shape should plan");
    let flat = flatten_physical_plan(Some(&res.plan), true).unwrap();
    assert!(flat.ctes.is_empty(), "single-ref Q15 CTE must inline");
    assert!(physical_plan_reads_kv(res.plan.as_dyn()));

    // 3. Single-ref CTE with table alias `AS x`.
    let res = plan_sql("WITH c(k) AS (SELECT a FROM t1) SELECT x.k FROM c AS x WHERE x.k = 1")
        .expect("aliased inlined CTE should plan");
    let flat = flatten_physical_plan(Some(&res.plan), true).unwrap();
    assert!(flat.ctes.is_empty());
}

#[test]
fn multi_ref_cte_materializes_with_explain_and_predicate_pushdown() {
    // 1. Multi-reference CTE materializes as PhysicalCTE + CTEDefinition.
    let sql =
        "WITH c AS (SELECT a, b FROM t1) SELECT c1.a, c2.b FROM c c1 JOIN c c2 ON c1.a = c2.a";
    let res = plan_sql(sql).expect("multi-ref CTE should plan");
    let flat = flatten_physical_plan(Some(&res.plan), true).unwrap();
    assert_eq!(
        flat.ctes.len(),
        1,
        "expected 1 CTE definition: {:?}",
        res.explain_rows
    );
    assert!(!res.encoded.is_empty(), "encode_flat_plan should succeed");
    assert!(
        physical_plan_reads_kv(res.plan.as_dyn()),
        "PhysicalCTE reading t1 must report reads_kv = true"
    );

    let mut ctes = Vec::new();
    collect_physical_ctes(&res.plan, &mut ctes);
    assert_eq!(ctes.len(), 2, "expected 2 CTEFullScan consumers");
    assert_eq!(ctes[0].operator_info(false), "data:CTE_0");
    let access_objs: Vec<String> = ctes.iter().map(|c| c.access_object().to_string()).collect();
    assert!(
        access_objs.contains(&"CTE:c AS c1".to_owned()),
        "{access_objs:?}"
    );
    assert!(
        access_objs.contains(&"CTE:c AS c2".to_owned()),
        "{access_objs:?}"
    );

    // EXPLAIN output must contain CTEFullScan, data:CTE_0, CTE_0, Non-Recursive CTE, and Seed Part.
    let explain_text = res
        .explain_rows
        .iter()
        .map(|r| r.join(" | "))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(explain_text.contains("CTEFullScan"), "{explain_text}");
    assert!(explain_text.contains("data:CTE_0"), "{explain_text}");
    assert!(explain_text.contains("CTE_0"), "{explain_text}");
    assert!(explain_text.contains("Non-Recursive CTE"), "{explain_text}");
    assert!(explain_text.contains("(Seed Part)"), "{explain_text}");

    // 2. Predicate pushdown across two UNION ALL consumers composes DNF into CTE_0 seed plan.
    let push_sql = "WITH c AS (SELECT a, b FROM t1) \
                    SELECT a FROM c WHERE a = 1 UNION ALL SELECT a FROM c WHERE a = 2";
    let res = plan_sql(push_sql).expect("CTE with UNION ALL should plan");
    let flat = flatten_physical_plan(Some(&res.plan), true).unwrap();
    assert_eq!(flat.ctes.len(), 1);
    let explain_text = res
        .explain_rows
        .iter()
        .map(|r| r.join(" | "))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        explain_text.contains("Batch_Point_Get") && explain_text.contains("handle:[1 2]"),
        "expected pushed predicates to optimize CTE_0 seed plan to Batch_Point_Get(handle:[1 2]):\n{explain_text}"
    );

    // 3. Nested CTEs: RecheckCTE marks inner CTE non-outermost and flattens both CTE_1 & CTE_0.
    let nested_sql = "WITH c1 AS (SELECT a, b FROM t1), \
                           c2 AS (SELECT a, b FROM c1 UNION ALL SELECT a, b FROM c1) \
                      SELECT a FROM c2 WHERE a = 1 UNION ALL SELECT a FROM c2 WHERE a = 2";
    let res = plan_sql(nested_sql).expect("nested CTEs should plan");
    let flat = flatten_physical_plan(Some(&res.plan), true).unwrap();
    assert_eq!(
        flat.ctes.len(),
        2,
        "expected both outer and inner CTE definitions: {:?}",
        res.explain_rows
    );
}

#[test]
fn merge_hint_and_force_inline_var() {
    // 1. /*+ MERGE() */ inside CTE forces inlining even with 2 consumers (no warning).
    let res = plan_sql(
        "WITH c AS (SELECT /*+ MERGE() */ a, b FROM t1) SELECT c1.a, c2.b FROM c c1 JOIN c c2 ON c1.a = c2.a",
    )
    .expect("MERGE() inside CTE should plan");
    let flat = flatten_physical_plan(Some(&res.plan), true).unwrap();
    assert!(flat.ctes.is_empty(), "MERGE() hint must force inline");
    assert!(
        res.warnings.is_empty(),
        "unexpected warnings: {:?}",
        res.warnings
    );

    // 2. /*+ MERGE() */ outside CTE emits inapplicable hint warning.
    let res = plan_sql("SELECT /*+ MERGE() */ a FROM t1").expect("MERGE() outside CTE should plan");
    assert!(
        res.warnings
            .iter()
            .any(|w| w.contains("Hint merge() is inapplicable")),
        "expected inapplicable merge() warning, got: {:?}",
        res.warnings
    );

    // 3. tidb_opt_force_inline_cte = ON forces multi-ref CTE to inline.
    let res = plan_sql_with(
        "WITH c AS (SELECT a, b FROM t1) SELECT c1.a, c2.b FROM c c1 JOIN c c2 ON c1.a = c2.a",
        |v| v.enable_force_inline_cte = true,
    )
    .expect("force_inline_cte should plan");
    let flat = flatten_physical_plan(Some(&res.plan), true).unwrap();
    assert!(
        flat.ctes.is_empty(),
        "tidb_opt_force_inline_cte must force inline"
    );
}

#[test]
fn shared_with_in_set_opr_and_correlated_cte_in_apply() {
    // 1. Parenthesized CTE branch in UNION ALL exercises shared Arc<WithClause> detach/reattach.
    let shared_sql = "(WITH c AS (SELECT a FROM t1) SELECT a FROM c) UNION ALL (SELECT a FROM t2)";
    let res = plan_sql(shared_sql).expect("shared Arc<WithClause> in UNION ALL should plan");
    let flat = flatten_physical_plan(Some(&res.plan), true).unwrap();
    assert!(flat.ctes.is_empty(), "single-ref branch CTE should inline");

    // 2. Correlated materialized CTE inside EXISTS sets is_in_apply = true.
    let apply_sql = "SELECT t1.a FROM t1 WHERE EXISTS (\
                     WITH c AS (SELECT a FROM t2 WHERE t2.a = t1.a) \
                     SELECT 1 FROM c c1 JOIN c c2 ON c1.a = c2.a)";
    let res = plan_sql(apply_sql).expect("correlated materialized CTE in EXISTS should plan");
    let mut ctes = Vec::new();
    collect_physical_ctes(&res.plan, &mut ctes);
    assert!(!ctes.is_empty(), "expected materialized CTE inside Apply");
    assert!(
        ctes.iter().all(|c| c.cte.lock().is_in_apply),
        "correlated CTE inside Apply must have is_in_apply = true"
    );
}

#[test]
fn cte_errors_and_boundaries() {
    // 1. Duplicate CTE name in WITH clause -> ErrNonUniqTable (1066).
    let err = plan_sql("WITH c AS (SELECT 1), c AS (SELECT 2) SELECT * FROM c").unwrap_err();
    assert_eq!(err.code(), 1066, "{err}");

    // 2. Column name list length mismatch -> ErrViewWrongList (1353).
    let err = plan_sql("WITH c(x, y) AS (SELECT 1) SELECT * FROM c").unwrap_err();
    assert_eq!(err.code(), 1353, "{err}");

    // 3. WITH RECURSIVE stays blocked-by:D09.5 until CTE PR 2.
    let err = plan_sql(
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 5) SELECT * FROM c",
    )
    .unwrap_err();
    assert_eq!(blocked_by(&err), Some("D09.5"), "{err}");

    // 4. MPP shared CTE execution stays blocked-by:DEF.MPP.
    let err = plan_sql_with(
        "WITH c AS (SELECT a FROM t1) SELECT c1.a FROM c c1 JOIN c c2 ON c1.a = c2.a",
        |v| v.enable_mpp_shared_cte_execution = true,
    )
    .unwrap_err();
    assert_eq!(blocked_by(&err), Some("DEF.MPP"), "{err}");
}
