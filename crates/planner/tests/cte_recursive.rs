//! Integration tests for D09.5 CTE PR 2: Recursive CTE planner — `LogicalCTETable`,
//! `PhysicalCTETable`, `build_recursive_cte`, `build_projection4_cte_union`, `LogicalCTE`
//! recursive `DeriveStats` (distinct NDV + `enable_parallel_apply` guard), `EXPLAIN` output
//! (`Recursive CTE`, `(Seed Part)`, `(Recursive Part)`, `CTETable`, `Scan on CTE_N`, `LIMIT`),
//! and all recursive CTE validation errors.

#![allow(non_upper_case_globals)]

use std::sync::Arc;
use std::sync::atomic::Ordering;

use tidb_base::Error;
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
use tidb_planner::physicalop::PhysicalPlanRef;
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
    explain_text: String,
    encoded: String,
    warnings: Vec<String>,
    enable_parallel_apply_after: bool,
}

fn plan_sql_with(sql: &str, configure: impl FnOnce(&mut SessionVars)) -> Result<PlanResult, Error> {
    with_logical_plan(sql, configure, |ctx, builder, lp| {
        recheck_cte(&ctx.arena, lp);
        let opt_flag = adjust_optimization_flags(ctx.vars, builder.get_opt_flag())
            & !(FlagCollectPredicateColumnsPoint | FlagSyncWaitStatsLoadPoint);
        let (plan, _) = do_optimize_plan(ctx, opt_flag, lp)?;

        let flat = flatten_physical_plan(Some(&plan), true).expect("flat");
        let encoded = encode_flat_plan(ctx, Some(&flat));
        let explain = Explain {
            target_plan: Some(Arc::clone(&plan)),
            format: "brief".to_owned(),
            ..Default::default()
        };
        let rows = explain.render_result(ctx)?;
        let explain_text = rows
            .iter()
            .map(|r| r.join(" | "))
            .collect::<Vec<_>>()
            .join("\n");
        let warnings = ctx
            .vars
            .stmt_ctx()
            .get_warnings()
            .into_iter()
            .map(|w| w.err.to_string())
            .collect();
        let enable_parallel_apply_after = ctx.vars.enable_parallel_apply;
        Ok(PlanResult {
            plan,
            explain_text,
            encoded,
            warnings,
            enable_parallel_apply_after,
        })
    })
}

/// Parses, preprocesses and builds `sql`'s logical plan, then hands the planning context, the
/// builder and the plan's root to `f`.
fn with_logical_plan<R>(
    sql: &str,
    configure: impl FnOnce(&mut SessionVars),
    f: impl FnOnce(
        &mut PlanCtx<'_>,
        &tidb_planner::core::planbuilder::PlanBuilder<'_>,
        tidb_planner::PlanId,
    ) -> Result<R, Error>,
) -> Result<R, Error> {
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
    f(&mut ctx, &builder, lp)
}

fn plan_sql(sql: &str) -> Result<PlanResult, Error> {
    plan_sql_with(sql, |_| {})
}

fn find_first_cte(p: &PhysicalPlanRef) -> Option<PhysicalCTE> {
    if p.kind() == PhysicalKind::CTE
        && let Some(cte) = p.as_any().downcast_ref::<PhysicalCTE>()
    {
        return Some(cte.clone());
    }
    for c in p.children() {
        if let Some(found) = find_first_cte(c) {
            return Some(found);
        }
    }
    None
}

#[test]
fn recursive_cte_basic_union_all_and_union_distinct_and_limit() {
    // 1. Classic recursive CTE with UNION ALL + enable_parallel_apply restoration check.
    let res = plan_sql_with(
        "WITH RECURSIVE cte(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM cte WHERE n < 5) SELECT * FROM cte",
        |v| v.enable_parallel_apply = true,
    )
    .expect("basic recursive CTE should plan");
    assert!(
        res.enable_parallel_apply_after,
        "enable_parallel_apply must be restored after recursive CTE optimization"
    );
    assert!(!res.encoded.is_empty());
    let cte = find_first_cte(&res.plan).expect("PhysicalCTE");
    assert!(!cte.cte.lock().is_distinct);
    assert!(cte.recur_plan.is_some());
    assert!(
        res.explain_text.contains("CTEFullScan"),
        "{}",
        res.explain_text
    );
    assert!(
        res.explain_text.contains("data:CTE_0"),
        "{}",
        res.explain_text
    );
    assert!(
        res.explain_text.contains("Recursive CTE"),
        "{}",
        res.explain_text
    );
    assert!(
        res.explain_text.contains("(Seed Part)"),
        "{}",
        res.explain_text
    );
    assert!(
        res.explain_text.contains("(Recursive Part)"),
        "{}",
        res.explain_text
    );
    assert!(
        res.explain_text.contains("CTETable"),
        "{}",
        res.explain_text
    );
    assert!(
        res.explain_text.contains("Scan on CTE_0"),
        "{}",
        res.explain_text
    );

    // 2. Recursive CTE with UNION (DISTINCT) sets is_distinct = true.
    let res = plan_sql(
        "WITH RECURSIVE cte(n) AS (SELECT 1 UNION SELECT n + 1 FROM cte WHERE n < 5) SELECT * FROM cte",
    )
    .expect("UNION DISTINCT recursive CTE should plan");
    let cte = find_first_cte(&res.plan).expect("PhysicalCTE");
    assert!(cte.cte.lock().is_distinct);

    // 3. Recursive CTE with LIMIT renders limit(offset:..., count:...) in CTEDefinition.
    let res = plan_sql(
        "WITH RECURSIVE cte(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM cte WHERE n < 100 LIMIT 2, 5) SELECT * FROM cte",
    )
    .expect("recursive CTE with LIMIT should plan");
    assert!(
        res.explain_text
            .contains("Recursive CTE, limit(offset:2, count:5)"),
        "{}",
        res.explain_text
    );
    let cte = find_first_cte(&res.plan).expect("PhysicalCTE");
    assert!(cte.cte.lock().has_limit);
    assert_eq!(cte.cte.lock().limit_beg, 2);
    assert_eq!(cte.cte.lock().limit_end, 7);

    // 4. Redact log mode masks LIMIT values in CTEDefinition.
    let res_redact = plan_sql_with(
        "WITH RECURSIVE cte(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM cte WHERE n < 10 LIMIT 5) SELECT * FROM cte",
        |v| v.enable_redact_log = tidb_base::errors::RedactLogEnable.to_owned(),
    )
    .expect("redacted recursive CTE should plan");
    assert!(
        res_redact
            .explain_text
            .contains("Recursive CTE, limit(offset:?, count:?)"),
        "{}",
        res_redact.explain_text
    );

    // 5. Recursive CTE joining a base table with type coercion between seed and recursive part.
    let res = plan_sql(
        "WITH RECURSIVE cte(a, b) AS (\
             SELECT a, b FROM t1 WHERE a = 1 \
             UNION ALL \
             SELECT t2.a, cte.b + 1 FROM cte JOIN t2 ON cte.a + 1 = t2.a\
         ) SELECT * FROM cte",
    )
    .expect("recursive CTE with join + cast projection should plan");
    assert!(
        res.explain_text.contains("Recursive CTE"),
        "{}",
        res.explain_text
    );
    assert!(
        res.explain_text.contains("Scan on CTE_0"),
        "{}",
        res.explain_text
    );
}

#[test]
fn with_recursive_without_self_ref_and_merge_hint_warnings() {
    // 1. WITH RECURSIVE without self-reference falls back to non-recursive CTE (inlines on single ref).
    let res = plan_sql(
        "WITH RECURSIVE cte(a) AS (SELECT a FROM t1 UNION ALL SELECT a FROM t2) SELECT * FROM cte",
    )
    .expect("non-self-referencing WITH RECURSIVE should plan");
    let flat = flatten_physical_plan(Some(&res.plan), true).unwrap();
    assert!(
        flat.ctes.is_empty(),
        "single-ref non-recursive fallback should inline"
    );

    // 2. Recursive CTE with tidb_opt_force_inline_cte = ON cannot be inlined and emits hint warning.
    let res = plan_sql_with(
        "WITH RECURSIVE cte(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM cte WHERE n < 5) SELECT * FROM cte",
        |v| v.enable_force_inline_cte = true,
    )
    .expect("recursive CTE with force_inline should plan");
    assert!(
        res.warnings
            .iter()
            .any(|w| w.contains("Recursive CTE cte can not be inlined")),
        "expected recursive inline warning, got: {:?}",
        res.warnings
    );
    let flat = flatten_physical_plan(Some(&res.plan), true).unwrap();
    assert_eq!(flat.ctes.len(), 1);

    // 3. Non-recursive CTE containing aggregation referenced inside recursive part cannot be inlined
    //    when force_inline is on, and emits ErrCTERecursiveForbidsAggregation warning.
    let res = plan_sql_with(
        "WITH RECURSIVE \
             agg_cte(a, s) AS (SELECT a, SUM(b) FROM t1 GROUP BY a), \
             rec(n) AS (SELECT 1 UNION ALL SELECT rec.n + 1 FROM rec JOIN agg_cte ON rec.n = agg_cte.a WHERE rec.n < 5) \
         SELECT * FROM rec",
        |v| v.enable_force_inline_cte = true,
    )
    .expect("recursive CTE referencing agg CTE should plan");
    assert!(
        res.warnings.iter().any(|w| w.contains("3575")),
        "expected 3575 warning, got: {:?}",
        res.warnings
    );
}

#[test]
fn recursive_cte_validation_errors() {
    // 1. ErrCTERecursiveRequiresUnion (3573): self-reference without UNION.
    let err = plan_sql("WITH RECURSIVE c AS (SELECT * FROM c) SELECT * FROM c").unwrap_err();
    assert_eq!(err.code(), 3573, "{err}");

    // 2. ErrCTERecursiveRequiresNonRecursiveFirst (3574): recursive term first.
    let err =
        plan_sql("WITH RECURSIVE c(n) AS (SELECT n + 1 FROM c UNION ALL SELECT 1) SELECT * FROM c")
            .unwrap_err();
    assert_eq!(err.code(), 3574, "{err}");

    // 3. ErrCTERecursiveRequiresNonRecursiveFirst (3574): non-recursive term after recursive term.
    let err = plan_sql(
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c UNION ALL SELECT 2) SELECT * FROM c",
    )
    .unwrap_err();
    assert_eq!(err.code(), 3574, "{err}");

    // 4. ErrCTERecursiveForbidsAggregation (3575): GROUP BY, aggregate func, and window func.
    for sql in [
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n FROM c GROUP BY n) SELECT * FROM c",
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT COUNT(*) FROM c) SELECT * FROM c",
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT ROW_NUMBER() OVER () FROM c) SELECT * FROM c",
    ] {
        let err = plan_sql(sql).unwrap_err();
        assert_eq!(err.code(), 3575, "sql={sql}, err={err}");
    }

    // 5. ErrCTERecursiveForbiddenJoinOrder (3576): LEFT JOIN recursive table on right side.
    let err = plan_sql(
        "WITH RECURSIVE c(a) AS (SELECT a FROM t1 UNION ALL SELECT t2.a FROM t2 LEFT JOIN c ON t2.a = c.a) SELECT * FROM c",
    )
    .unwrap_err();
    assert_eq!(err.code(), 3576, "{err}");

    // 6. ErrInvalidRequiresSingleReference (3577): referenced twice or inside subquery / derived table.
    for sql in [
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT c1.n + c2.n FROM c c1 JOIN c c2 ON c1.n = c2.n) SELECT * FROM c",
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT * FROM (SELECT n + 1 FROM c) sub) SELECT * FROM c",
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t1 WHERE EXISTS (SELECT 1 FROM c)) SELECT * FROM c",
    ] {
        let err = plan_sql(sql).unwrap_err();
        assert_eq!(err.code(), 3577, "sql={sql}, err={err}");
    }

    // 7. ORDER BY / LIMIT / SELECT DISTINCT in recursive query block -> ErrNotSupportedYet (1235).
    for sql in [
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT DISTINCT n + 1 FROM c WHERE n < 5) SELECT * FROM c",
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL (SELECT n + 1 FROM c ORDER BY n)) SELECT * FROM c",
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL (SELECT n + 1 FROM c LIMIT 2)) SELECT * FROM c",
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c ORDER BY n) SELECT * FROM c",
        "WITH RECURSIVE c(n) AS (SELECT 1 INTERSECT SELECT n + 1 FROM c) SELECT * FROM c",
        "WITH RECURSIVE c(n) AS (SELECT 1 EXCEPT SELECT n + 1 FROM c) SELECT * FROM c",
    ] {
        let err = plan_sql(sql).unwrap_err();
        assert_eq!(err.code(), 1235, "sql={sql}, err={err}");
    }

    // 8. Column count mismatch between seed and recursive part -> ErrWrongNumberOfColumnsInSelect (1222).
    let err = plan_sql(
        "WITH RECURSIVE c(a, b) AS (SELECT 1, 2 UNION ALL SELECT a + 1 FROM c WHERE a < 5) SELECT * FROM c",
    )
    .unwrap_err();
    assert_eq!(err.code(), 1222, "{err}");
}

/// The result columns' (table, column) names of `sql`, as the client's column definitions
/// carry them (the output names of the built plan).
fn result_names(sql: &str) -> Result<Vec<(String, String)>, Error> {
    with_logical_plan(
        sql,
        |_| {},
        |ctx, _, lp| {
            Ok(ctx
                .arena
                .get(lp)
                .output_names(&ctx.arena)
                .iter()
                .filter(|n| !n.hidden)
                .map(|n| (n.tbl_name.o.clone(), n.col_name.o.clone()))
                .collect())
        },
    )
}

/// Go v8.5.8 renames a table source's names in place (`logical_plan_builder.go:526-533`), and a
/// recursive CTE's self-reference holds the seed part's own names (`tryBuildCTE`,
/// `:4905-4907`). So an alias on the self-reference renames the CTE's seed names: every later
/// reference of the CTE reports that alias as the column's table, and the CTE's own name no
/// longer qualifies its columns (#1025; checked on a live Go TiDB v8.5.8, the pitfall is
/// recorded in the D09.1 spec).
#[test]
fn recursive_self_reference_alias_renames_the_seed_names() {
    for op in ["UNION ALL", "UNION"] {
        let with = format!(
            "WITH RECURSIVE reach AS (SELECT 1 AS n {op} SELECT t1.b FROM t1 JOIN reach r ON t1.a = r.n)"
        );
        let r_n = vec![("r".to_owned(), "n".to_owned())];

        // The column's table is the recursive part's alias, not the CTE's name.
        assert_eq!(
            result_names(&format!("{with} SELECT n FROM reach ORDER BY n")).unwrap(),
            r_n,
            "{op}"
        );
        assert_eq!(
            result_names(&format!("{with} SELECT * FROM reach")).unwrap(),
            r_n,
            "{op}"
        );
        // The alias qualifies the column; the CTE's name does not (Go: 1054).
        assert_eq!(
            result_names(&format!("{with} SELECT r.n FROM reach")).unwrap(),
            r_n,
            "{op}"
        );
        let err = result_names(&format!("{with} SELECT reach.n FROM reach")).unwrap_err();
        assert_eq!(err.code(), 1054, "{op}: {err}");
        assert!(
            err.to_string()
                .contains("Unknown column 'reach.n' in 'field list'"),
            "{op}: {err}"
        );
        // The outer query's own alias on the CTE copies the names and renames the copies.
        assert_eq!(
            result_names(&format!("{with} SELECT n FROM reach x")).unwrap(),
            vec![("x".to_owned(), "n".to_owned())],
            "{op}"
        );
        assert_eq!(
            result_names(&format!("{with} SELECT x.n FROM reach x")).unwrap(),
            vec![("x".to_owned(), "n".to_owned())],
            "{op}"
        );

        // Without an alias on the self-reference the names keep the CTE's name.
        let plain = format!(
            "WITH RECURSIVE reach AS (SELECT 1 AS n {op} SELECT t1.b FROM t1 JOIN reach ON t1.a = reach.n)"
        );
        assert_eq!(
            result_names(&format!("{plain} SELECT reach.n FROM reach")).unwrap(),
            vec![("reach".to_owned(), "n".to_owned())],
            "{op}"
        );
    }
}
