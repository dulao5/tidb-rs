//! End-to-end planner hint wiring tests (D13.3): statement hints, plan hints,
//! query-block routing, index/join/agg/limit/storage hints, HYPO_INDEX,
//! IGNORE_PLAN_CACHE, and unmatched-hint warnings.

mod govec_plan;

use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::mysql::{NotNullFlag, PriKeyFlag, SQLMode, TypeLong, TypeVarchar};
use tidb_model::{ColumnInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_parser::{ParseOptions, parse};
use tidb_planner::core::plan_cache_utils::InfoSchemaLookup;
use tidb_planner::core::plan_cacheable_checker::is_ast_cacheable;
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::optimize::{OptimizedPlan, optimize_stmt};
use tidb_planner::{PhysicalKind, PhysicalPlan, PlanCtx};
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::collate;

struct DummyGlobals;
impl GlobalVarAccessor for DummyGlobals {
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

struct MockIS {
    tables: HashMap<(String, String), Arc<TableInfo>>,
}

impl MockIS {
    fn new() -> Self {
        let mut tables = HashMap::new();
        tables.insert(("test".into(), "t1".into()), make_table(1, "t1"));
        tables.insert(("test".into(), "t2".into()), make_table(2, "t2"));
        tables.insert(("test".into(), "t3".into()), make_table(3, "t3"));
        Self { tables }
    }
}

impl InfoSchemaLookup for MockIS {
    fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
        self.tables
            .get(&(schema.l.clone(), table.l.clone()))
            .map(Arc::clone)
            .ok_or_else(|| {
                tidb_base::errors::new(format!("table {}.{} not found", schema.o, table.o))
            })
    }
    fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        Ok(self.tables.values().find(|t| t.id == id).map(Arc::clone))
    }
    fn schema_name_by_id(&self, id: i64) -> Option<CIStr> {
        self.tables
            .values()
            .any(|t| t.id == id)
            .then(|| CIStr::new("test"))
    }
    fn schema_meta_version(&self) -> i64 {
        1
    }
    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(Self {
            tables: self.tables.clone(),
        })
    }
}

fn make_int_col(id: i64, offset: isize, name: &str, pk: bool) -> Arc<ColumnInfo> {
    let mut ft = FieldType::default();
    ft.set_type(TypeLong);
    ft.set_flen(11);
    ft.set_charset("binary");
    ft.set_collate("binary");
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

fn make_str_col(id: i64, offset: isize, name: &str) -> Arc<ColumnInfo> {
    let mut ft = FieldType::default();
    ft.set_type(TypeVarchar);
    ft.set_flen(64);
    ft.set_charset("utf8mb4");
    ft.set_collate("utf8mb4_bin");
    Arc::new(ColumnInfo {
        id,
        name: CIStr::new(name),
        offset,
        field_type: ft,
        state: StatePublic,
        ..Default::default()
    })
}

fn make_table(id: i64, name: &str) -> Arc<TableInfo> {
    let cols = vec![
        make_int_col(1, 0, "id", true),
        make_int_col(2, 1, "a", false),
        make_int_col(3, 2, "b", false),
        make_str_col(4, 3, "c"),
    ];
    let idx_a = Arc::new(IndexInfo {
        id: 1,
        name: CIStr::new("idx_a"),
        table: CIStr::new(name),
        columns: Some(vec![IndexColumn {
            name: CIStr::new("a"),
            offset: 1,
            length: tidb_parser::types::UnspecifiedLength,
            ..Default::default()
        }]),
        state: StatePublic,
        ..Default::default()
    });
    let idx_b = Arc::new(IndexInfo {
        id: 2,
        name: CIStr::new("idx_b"),
        table: CIStr::new(name),
        columns: Some(vec![IndexColumn {
            name: CIStr::new("b"),
            offset: 2,
            length: tidb_parser::types::UnspecifiedLength,
            ..Default::default()
        }]),
        state: StatePublic,
        ..Default::default()
    });
    Arc::new(TableInfo {
        id,
        name: CIStr::new(name),
        columns: Some(cols),
        indices: Some(vec![idx_a, idx_b]),
        pk_is_handle: true,
        state: StatePublic,
        ..Default::default()
    })
}

fn plan_sql(sql: &str) -> Result<(OptimizedPlan, Vec<String>, SessionVars), Error> {
    plan_sql_with(sql, |_| {})
}

fn plan_sql_with(
    sql: &str,
    configure: impl FnOnce(&mut SessionVars),
) -> Result<(OptimizedPlan, Vec<String>, SessionVars), Error> {
    collate::set_new_collation_enabled_for_test(true);
    let out = parse(sql, &ParseOptions::default()).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut stmt = out.stmts.into_iter().next().expect("1 stmt");
    let mut vars = SessionVars::new(Box::new(DummyGlobals));
    vars.current_db = "test".to_owned();
    vars.sql_mode = SQLMode(0).0;
    configure(&mut vars);
    let is = MockIS::new();
    let mut node = new_node_w(&mut stmt);
    let make_ectx = |v: &SessionVars| -> tidb_sessionctx::exprctx::ExprContextRef {
        let ev = es::new_eval_context(vec![
            es::with_div_precision_increment(v.get_div_precision_increment()),
            es::with_sql_mode(SQLMode(v.sql_mode)),
        ]);
        es::new_expr_context(vec![es::with_eval_ctx(ev)])
    };
    let expr_ctx = make_ectx(&vars);
    let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
    ctx.refresh_expr_ctx = Some(Arc::new(make_ectx));
    ctx.has_dirty_content = Some(Arc::new(|_| false));
    ctx.client = Some(Arc::new(govec_plan::MockClient));
    let (plan, _) = optimize_stmt(&mut ctx, &mut node, &is, None)?;
    let warns = ctx
        .vars
        .stmt_ctx()
        .get_warnings()
        .iter()
        .map(|w| w.err.to_string())
        .collect();
    Ok((plan, warns, vars))
}

fn plan_kinds(p: &dyn PhysicalPlan, out: &mut Vec<PhysicalKind>) {
    out.push(p.kind());
    for c in p.children() {
        plan_kinds(&**c, out);
    }
}

fn collect_kinds(plan: &OptimizedPlan) -> Vec<PhysicalKind> {
    let mut out = Vec::new();
    if let OptimizedPlan::Physical(p) = plan {
        plan_kinds(&**p, &mut out);
    }
    out
}

#[test]
fn comment_style_index_and_order_hints_control_access_path() {
    let (plan, warns, _) =
        plan_sql("SELECT /*+ USE_INDEX(t1, idx_a) */ a, b FROM t1 WHERE a > 1 AND b > 1").unwrap();
    assert!(warns.is_empty(), "warns={warns:?}");
    let kinds = collect_kinds(&plan);
    assert!(
        kinds.contains(&PhysicalKind::IndexLookUpReader)
            || kinds.contains(&PhysicalKind::IndexReader),
        "expected index path, got {kinds:?}"
    );

    // Table alias matching + IGNORE_INDEX forces table scan.
    let (plan, warns, _) =
        plan_sql("SELECT /*+ IGNORE_INDEX(x, idx_a, idx_b) */ a FROM t1 AS x WHERE a = 5").unwrap();
    assert!(warns.is_empty(), "warns={warns:?}");
    let kinds = collect_kinds(&plan);
    assert!(
        kinds.contains(&PhysicalKind::TableReader),
        "expected table scan when both indexes ignored, got {kinds:?}"
    );

    // Missing index in comment-style hint warns instead of erroring.
    let (_, warns, _) = plan_sql("SELECT /*+ USE_INDEX(t1, no_such_idx) */ a FROM t1").unwrap();
    assert!(
        warns.iter().any(|w| w.contains("no_such_idx")),
        "expected missing index warning, got {warns:?}"
    );

    // Unmatched table name emits unmatched hint warning at pop_table_hints.
    let (_, warns, _) = plan_sql("SELECT /*+ USE_INDEX(no_such_tbl, idx_a) */ a FROM t1").unwrap();
    assert!(
        warns
            .iter()
            .any(|w| w.contains("use_index(test.no_such_tbl, idx_a) is inapplicable")),
        "expected unmatched index hint warning, got {warns:?}"
    );
}

#[test]
fn join_and_agg_and_limit_hints_drive_physical_plan() {
    // MERGE_JOIN forces SortMergeJoin; HASH_JOIN forces HashJoin.
    let (p_mj, warns_mj, _) =
        plan_sql("SELECT /*+ MERGE_JOIN(t1, t2) */ t1.a FROM t1 JOIN t2 ON t1.a = t2.a").unwrap();
    assert!(warns_mj.is_empty(), "warns={warns_mj:?}");
    assert!(collect_kinds(&p_mj).contains(&PhysicalKind::MergeJoin));

    let (p_hj, warns_hj, _) =
        plan_sql("SELECT /*+ HASH_JOIN(t1, t2) */ t1.a FROM t1 JOIN t2 ON t1.a = t2.a").unwrap();
    assert!(warns_hj.is_empty(), "warns={warns_hj:?}");
    assert!(collect_kinds(&p_hj).contains(&PhysicalKind::HashJoin));

    // STREAM_AGG vs HASH_AGG.
    let (p_sa, warns_sa, _) =
        plan_sql("SELECT /*+ STREAM_AGG() */ a, COUNT(*) FROM t1 GROUP BY a").unwrap();
    assert!(warns_sa.is_empty(), "warns={warns_sa:?}");
    assert!(collect_kinds(&p_sa).contains(&PhysicalKind::StreamAgg));

    let (p_ha, warns_ha, _) =
        plan_sql("SELECT /*+ HASH_AGG() */ a, COUNT(*) FROM t1 GROUP BY a").unwrap();
    assert!(warns_ha.is_empty(), "warns={warns_ha:?}");
    assert!(collect_kinds(&p_ha).contains(&PhysicalKind::HashAgg));

    // LIMIT_TO_COP + AGG_TO_COP plan cleanly without warnings.
    let (_, warns, _) = plan_sql("SELECT /*+ LIMIT_TO_COP() */ a FROM t1 LIMIT 5").unwrap();
    assert!(warns.is_empty(), "warns={warns:?}");
}

#[test]
fn stmt_hints_and_set_var_and_ignore_plan_cache_work() {
    let (_, warns, vars) = plan_sql(
        "SELECT /*+ MAX_EXECUTION_TIME(2500) MEMORY_QUOTA(16 MB) WRITE_SLOW_LOG SET_VAR(tidb_max_chunk_size=512) */ a FROM t1",
    )
    .unwrap();
    assert!(warns.is_empty(), "warns={warns:?}");
    let sh = &vars.stmt_ctx().stmt_hints;
    assert_eq!(sh.max_execution_time, 2500);
    assert_eq!(sh.mem_quota_query, 16 * 1024 * 1024);
    assert!(sh.write_slow_log);
    assert_eq!(vars.max_chunk_size, 512);

    // IGNORE_PLAN_CACHE marks the statement non-cacheable with Go's exact reason.
    let out = parse(
        "SELECT /*+ IGNORE_PLAN_CACHE() */ a FROM t1 WHERE id = 1",
        &ParseOptions::default(),
    )
    .unwrap();
    let mut vars = SessionVars::new(Box::new(DummyGlobals));
    vars.current_db = "test".to_owned();
    let is = MockIS::new();
    let (cacheable, reason) = is_ast_cacheable(&vars, &out.stmts[0], Some(&is)).unwrap();
    assert!(!cacheable);
    assert_eq!(reason, "ignore plan cache by hint");

    // Non-IGNORE_PLAN_CACHE hint (e.g. USE_INDEX) remains cacheable!
    let out2 = parse(
        "SELECT /*+ USE_INDEX(t1, idx_a) */ a FROM t1 WHERE a = 1",
        &ParseOptions::default(),
    )
    .unwrap();
    let (cacheable2, reason2) = is_ast_cacheable(&vars, &out2.stmts[0], Some(&is)).unwrap();
    assert!(cacheable2, "unexpected non-cacheable reason: {reason2}");
}

#[test]
fn qb_name_storage_hypo_index_and_index_merge_hints() {
    // Cross-block @qb_name routing applies USE_INDEX inside derived table without warnings.
    let (_, warns, _) = plan_sql(
        "SELECT /*+ USE_INDEX(@sub t2, idx_a) */ * FROM t1, (SELECT /*+ QB_NAME(sub) */ a FROM t2 WHERE a > 1) s WHERE t1.a = s.a",
    )
    .unwrap();
    assert!(warns.is_empty(), "warns={warns:?}");

    // READ_FROM_STORAGE(TIFLASH[t1]) when table has no TiFlash replica emits Go warning.
    let (_, warns, _) = plan_sql("SELECT /*+ READ_FROM_STORAGE(TIFLASH[t1]) */ a FROM t1").unwrap();
    assert!(
        warns
            .iter()
            .any(|w| w.contains("No available path for table test.t1 with the store type tiflash")),
        "warns={warns:?}"
    );

    // HYPO_INDEX outside EXPLAIN warns; inside EXPLAIN adds the hypothetical index path cleanly.
    let (_, warns, _) =
        plan_sql("SELECT /*+ HYPO_INDEX(t1, idx_c, c) */ c FROM t1 WHERE c = 'x'").unwrap();
    assert!(
        warns
            .iter()
            .any(|w| w.contains("can only use HYPO_INDEX hint in explain-statements")),
        "warns={warns:?}"
    );

    let (_, warns_ex, _) = plan_sql_with(
        "SELECT /*+ HYPO_INDEX(t1, idx_c, c) USE_INDEX(t1, idx_c) */ c FROM t1 WHERE c = 'x'",
        |v| v.stmt_ctx_mut().in_explain_stmt = true,
    )
    .unwrap();
    assert!(warns_ex.is_empty(), "warns_ex={warns_ex:?}");

    // USE_INDEX_MERGE with valid indexes plans an Intersection PhysicalIndexMergeReader.
    let (plan, warns, _) =
        plan_sql("SELECT /*+ USE_INDEX_MERGE(t1, idx_a, idx_b) */ * FROM t1 WHERE a = 1 AND b = 2")
            .unwrap();
    assert!(warns.is_empty(), "warns={warns:?}");
    let tidb_planner::optimize::OptimizedPlan::Physical(phys) = plan else {
        panic!("expected Physical plan");
    };
    let imr = phys
        .as_any()
        .downcast_ref::<tidb_planner::core::physical_plans::PhysicalIndexMergeReader>()
        .expect("expected PhysicalIndexMergeReader");
    assert!(imr.is_intersection_type);
    assert_eq!(imr.partial_plans.len(), 2);

    // Empty-table hint uses flags=0 restore in warning text (including trailing space after @qb_name).
    let (_, warns, _) = plan_sql("SELECT /*+ hash_join() */ a FROM t1").unwrap();
    assert!(
        warns.iter().any(|w| w.contains(
            "Hint hash_join() is inapplicable. Please specify the table names in the arguments."
        )),
        "warns={warns:?}"
    );
    let (_, warns, _) = plan_sql("SELECT /*+ hash_join(@sel_1) */ a FROM t1").unwrap();
    assert!(
        warns.iter().any(|w| w.contains(
            "Hint hash_join(@sel_1 ) is inapplicable. Please specify the table names in the arguments."
        )),
        "warns={warns:?}"
    );

    // Derived-table alias matches join hints via PlannerSelectBlockAsName in extract_table_alias.
    let (p_dt, warns_dt, _) = plan_sql(
        "SELECT /*+ HASH_JOIN(dt, t2) */ dt.a FROM (SELECT a FROM t1) dt JOIN t2 ON dt.a = t2.a",
    )
    .unwrap();
    assert!(warns_dt.is_empty(), "warns_dt={warns_dt:?}");
    assert!(collect_kinds(&p_dt).contains(&PhysicalKind::HashJoin));

    // NO_INDEX_MERGE takes precedence over USE_INDEX_MERGE and emits Go's exact warning.
    let (_, warns_nim, _) = plan_sql(
        "SELECT /*+ NO_INDEX_MERGE() USE_INDEX_MERGE(t1, idx_a, idx_b) */ * FROM t1 WHERE a = 1 AND b = 2",
    )
    .unwrap();
    assert!(
        warns_nim.iter().any(|w| w.contains(
            "IndexMerge is inapplicable or disabled. Got no_index_merge hint or tidb_enable_index_merge is off."
        )),
        "warns_nim={warns_nim:?}"
    );

    // QBHintHandler::accept skips Stmt::Explain children (matching Go hint_query_block.go:96-97),
    // preventing duplicate warnings when EXPLAIN delegates planning to its inner SELECT.
    let ex_out = parse(
        "EXPLAIN SELECT /*+ QB_NAME(q1) QB_NAME(q2) */ a FROM t1",
        &ParseOptions::default(),
    )
    .unwrap();
    let vars_ex = SessionVars::new(Box::new(DummyGlobals));
    let mut qb_handler = tidb_planner::hint::new_qb_hint_handler();
    qb_handler
        .accept(&ex_out.stmts[0], Some(vars_ex.stmt_ctx()))
        .unwrap();
    assert_eq!(qb_handler.max_select_stmt_offset(), 0);
    assert!(
        vars_ex.stmt_ctx().get_warnings().is_empty(),
        "EXPLAIN accept should skip inner SELECT: {:?}",
        vars_ex.stmt_ctx().get_warnings()
    );
}

#[test]
fn leading_hint_across_three_tables_and_resource_group_and_set_var_folding() {
    // Regression: a single LEADING hint across a 3-way join where the hinted tables are not
    // directly joined must share one Arc<PlanHints> pointer across every LogicalJoin in the
    // query block so CheckAndGenerateLeadingHint does not warn "multiple leading hints" (1815).
    for sql in [
        "SELECT /*+ LEADING(t3, t2) */ t1.id FROM t1 JOIN t2 ON t1.a = t2.a JOIN t3 ON t3.a = t1.b",
        "SELECT /*+ LEADING(t1, t3) */ t1.id FROM t1 JOIN t2 ON t1.a = t2.a JOIN t3 ON t3.a = t1.b",
        "SELECT /*+ LEADING(t2, t1) */ t1.id FROM t1 JOIN t2 ON t1.a = t2.a JOIN t3 ON t3.a = t1.b",
        "SELECT /*+ LEADING(t3) */ t1.id FROM t1 JOIN t2 ON t1.a = t2.a JOIN t3 ON t3.a = t1.b",
    ] {
        let (_, warns, _) = plan_sql(sql).unwrap();
        assert!(warns.is_empty(), "sql={sql} unexpected warns={warns:?}");
    }

    // Regression (D15.2 S1): RESOURCE_GROUP(rg1) for a nonexistent group matches Go v8.5.8 —
    // planning succeeds with warning 8250 ("Unknown resource group 'rg1'") instead of failing.
    let (_, rg_warns, _) = plan_sql("SELECT /*+ RESOURCE_GROUP(rg1) */ a FROM t1").unwrap();
    assert!(
        rg_warns
            .iter()
            .any(|w| w.contains("8250") || w.contains("Unknown resource group 'rg1'")),
        "expected warning 8250 for unknown resource group 'rg1', got {rg_warns:?}"
    );

    // Regression: SET_VAR(div_precision_increment=8) refreshes expr_ctx before constant folding
    // so `1/3` folds with scale 8 (`0.33333333`) rather than stale default 4 (`0.3333`).
    let (plan, warns, _) =
        plan_sql("SELECT /*+ SET_VAR(div_precision_increment=8) */ 1/3").unwrap();
    assert!(
        warns
            .iter()
            .any(|w| w.contains("might not be affected by SET_VAR")),
        "expected 3637 warning, got {warns:?}"
    );
    let OptimizedPlan::Physical(phys) = plan else {
        panic!("expected Physical plan");
    };
    let proj = phys
        .as_any()
        .downcast_ref::<tidb_planner::core::physical_plans::PhysicalProjection>()
        .expect("expected PhysicalProjection");
    assert_eq!(proj.exprs.len(), 1);
    let expr = &proj.exprs[0];
    if let tidb_expression::Expr::Constant(c) = expr.as_ref() {
        assert_eq!(
            c.ret_type.get_decimal(),
            8,
            "expected decimal scale 8 after SET_VAR(div_precision_increment=8), got {:?}",
            c.ret_type
        );
        let val = c.value.get_mysql_decimal();
        assert_eq!(val.to_string(), b"0.333333333");
    } else {
        panic!("expected folded Constant, got {:?}", expr);
    }
}
