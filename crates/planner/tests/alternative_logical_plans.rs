//! D09.13 close-out tests:
//! - `StatementContext::{save,restore}_logical_plan_build_state` (P1-1)
//! - `tidb_opt_enable_alternative_logical_plans` OFF vs ON (`non-decorrelate` & `correlate`
//!   alternative rounds, matching Go `pkg/planner/optimize.go:600-785`)
//! - `extract_column_set` returning `FastIntSet` (P1-2)

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use tidb_base::Error;
use tidb_base::contextutil::{SessionNonPrepared, SessionPrepared};
use tidb_base::gostd::time::utc;
use tidb_base::mysql::{NotNullFlag, PriKeyFlag, SQLMode, TypeLong};
use tidb_expression::{Column, Expr, ExprRef};
use tidb_kv::checker::RequestTypeSupportedChecker;
use tidb_kv::kv::{Client, ClientSendOption, Request, Response};
use tidb_model::{ColumnInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::{FieldType, UnspecifiedLength};
use tidb_parser::{ParseOptions, parse};
use tidb_planner::core::plan_cache_utils::InfoSchemaLookup;
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::optimize::{OptimizedPlan, optimize_stmt};
use tidb_planner::{PhysicalPlan, PlanCtx};
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::stmtctx::{TableEntry, new_stmt_ctx_with_time_zone};
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};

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

fn make_int_col(id: i64, offset: isize, name: &str, pk: bool) -> Arc<ColumnInfo> {
    let mut ft = FieldType::default();
    ft.set_type(TypeLong);
    ft.set_flen(11);
    ft.set_charset("binary");
    ft.set_collate("binary");
    if pk {
        ft.add_flag(PriKeyFlag | NotNullFlag);
    } else {
        ft.add_flag(NotNullFlag);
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

fn make_pk_table(id: i64, name: &str) -> Arc<TableInfo> {
    Arc::new(TableInfo {
        id,
        name: CIStr::new(name),
        columns: Some(vec![make_int_col(1, 0, "a", true)]),
        pk_is_handle: true,
        state: StatePublic,
        charset: "utf8mb4".into(),
        collate: "utf8mb4_bin".into(),
        ..Default::default()
    })
}

fn make_ab_indexed_table(id: i64, name: &str, col2: &str) -> Arc<TableInfo> {
    let idx_a = Arc::new(IndexInfo {
        id: 1,
        name: CIStr::new("idx_a"),
        table: CIStr::new(name),
        columns: Some(vec![IndexColumn {
            name: CIStr::new("a"),
            offset: 0,
            length: UnspecifiedLength,
            ..Default::default()
        }]),
        state: StatePublic,
        ..Default::default()
    });
    Arc::new(TableInfo {
        id,
        name: CIStr::new(name),
        columns: Some(vec![
            make_int_col(1, 0, "a", false),
            make_int_col(2, 1, col2, false),
        ]),
        indices: Some(vec![idx_a]),
        state: StatePublic,
        charset: "utf8mb4".into(),
        collate: "utf8mb4_bin".into(),
        ..Default::default()
    })
}

struct MockIS {
    tables: HashMap<(String, String), Arc<TableInfo>>,
}

impl MockIS {
    fn new() -> Self {
        let mut tables = HashMap::new();
        tables.insert(("test".into(), "t1".into()), make_pk_table(1, "t1"));
        tables.insert(
            ("test".into(), "t2".into()),
            make_ab_indexed_table(2, "t2", "b"),
        );
        tables.insert(
            ("test".into(), "t3".into()),
            make_ab_indexed_table(3, "t3", "c"),
        );
        Self { tables }
    }
}

impl InfoSchemaLookup for MockIS {
    fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
        self.tables
            .get(&(schema.l.clone(), table.l.clone()))
            .map(Arc::clone)
            .ok_or_else(|| Error::plain(format!("table {}.{} not found", schema.o, table.o)))
    }
    fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        Ok(self.tables.values().find(|t| t.id == id).map(Arc::clone))
    }
    fn schema_name_by_id(&self, id: i64) -> Option<CIStr> {
        self.tables
            .iter()
            .find(|(_, t)| t.id == id)
            .map(|((db, _), _)| CIStr::new(db))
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

fn make_vars(enable_alt: bool) -> SessionVars {
    let mut vars = SessionVars::new(Box::new(DummyGlobals));
    vars.current_db = "test".into();
    vars.sql_mode = SQLMode(0).0;
    vars.set_system_var("div_precision_increment", "4").unwrap();
    vars.enable_alternative_logical_plans = enable_alt;
    vars.set_stmt_ctx(Arc::new(new_stmt_ctx_with_time_zone(utc())));
    vars
}

fn build_expr_ctx(vars: &SessionVars) -> tidb_sessionctx::exprctx::ExprContextRef {
    let ev = es::new_eval_context(vec![es::with_div_precision_increment(
        vars.get_div_precision_increment(),
    )]);
    es::new_expr_context(vec![
        es::with_eval_ctx(ev),
        es::with_plan_cache_tracker(Arc::clone(&vars.stmt_ctx().plan_cache_tracker)),
    ])
}

fn make_plan_ctx<'a>(vars: &'a mut SessionVars) -> PlanCtx<'a> {
    let expr_ctx = build_expr_ctx(vars);
    let mut ctx = PlanCtx::new(vars, expr_ctx);
    ctx.refresh_expr_ctx = Some(Arc::new(|v| build_expr_ctx(v)));
    ctx.client = Some(Arc::new(MockClient));
    ctx.has_dirty_content = Some(Arc::new(|_| false));
    ctx
}

fn plan_tree_ops(p: &dyn PhysicalPlan, out: &mut Vec<String>) {
    out.push(p.tp().to_owned());
    for c in p.children() {
        plan_tree_ops(c.as_ref(), out);
    }
}

fn plan_sql(sql: &str, enable_alt: bool) -> (Vec<String>, SessionVars) {
    let is = MockIS::new();
    let mut vars = make_vars(enable_alt);
    let mut stmt = parse(sql, &ParseOptions::default())
        .unwrap()
        .stmts
        .pop()
        .unwrap();
    let ops = {
        let mut ctx = make_plan_ctx(&mut vars);
        let mut node = new_node_w(&mut stmt);
        let (plan, _) = optimize_stmt(&mut ctx, &mut node, &is, None).expect("optimize_stmt");
        let OptimizedPlan::Physical(phys) = plan else {
            panic!("expected physical plan");
        };
        let mut ops = Vec::new();
        plan_tree_ops(phys.as_ref(), &mut ops);
        ops
    };
    (ops, vars)
}

#[test]
fn d0913_save_and_restore_logical_plan_build_state() {
    let mut sc = new_stmt_ctx_with_time_zone(utc());
    sc.append_warning(Error::plain("w0"));
    sc.append_extra_warning(Error::plain("ew0"));
    sc.tables.push(TableEntry {
        db: "test".into(),
        table: "t1".into(),
    });
    sc.table_stats.insert(1, Arc::new(42usize));
    sc.lock_table_ids.insert(10);
    sc.use_dynamic_prune_mode = true;
    sc.view_depth = 2;
    sc.plan_cache_tracker.set_cache_type(SessionPrepared);
    sc.plan_cache_tracker.enable_plan_cache();

    let saved = sc.save_logical_plan_build_state();

    // Mutate every tracked field and trigger range fallback once.
    sc.append_warning(Error::plain("w1"));
    sc.append_extra_warning(Error::plain("ew1"));
    sc.tables.push(TableEntry {
        db: "test".into(),
        table: "t2".into(),
    });
    sc.table_stats.insert(2, Arc::new(99usize));
    sc.lock_table_ids.insert(20);
    sc.use_dynamic_prune_mode = false;
    sc.view_depth = 5;
    sc.plan_cache_tracker.set_cache_type(SessionNonPrepared);
    sc.range_fallback_handler.record_range_fallback(128);
    assert!(!sc.plan_cache_tracker.use_cache());

    // Restore must bring every field back and install a fresh one-shot RangeFallbackHandler.
    sc.restore_logical_plan_build_state(&saved);
    assert_eq!(sc.get_warnings().len(), 1);
    assert_eq!(sc.get_warnings()[0].err.to_string(), "w0");
    assert_eq!(sc.get_extra_warnings().len(), 1);
    assert_eq!(sc.get_extra_warnings()[0].err.to_string(), "ew0");
    assert_eq!(sc.tables.len(), 1);
    assert_eq!(sc.tables[0].table, "t1");
    assert_eq!(sc.table_stats.len(), 1);
    assert!(sc.table_stats.contains_key(&1));
    assert_eq!(sc.lock_table_ids.len(), 1);
    assert!(sc.lock_table_ids.contains(&10));
    assert!(sc.use_dynamic_prune_mode);
    assert_eq!(sc.view_depth, 2);
    assert!(sc.plan_cache_tracker.use_cache());

    // Verify the restored RangeFallbackHandler has a fresh Once gate (emits both the
    // skip-plan-cache warning from restored SessionPrepared state and the range-fallback warning,
    // and only fires once).
    sc.range_fallback_handler.record_range_fallback(256);
    assert_eq!(sc.get_warnings().len(), 3);
    assert!(
        sc.get_warnings()[1]
            .err
            .to_string()
            .contains("skip prepared plan-cache: in-list is too long")
    );
    assert!(
        sc.get_warnings()[2]
            .err
            .to_string()
            .contains("tidb_opt_range_max_size")
    );
    sc.range_fallback_handler.record_range_fallback(512);
    assert_eq!(sc.get_warnings().len(), 3);
}

#[test]
fn d0913_alternative_logical_plans_off_vs_on_correlated_and_correlate_rounds() {
    // 1. Correlated scalar subquery joining two indexed tables (Go correlated_test.go:115):
    //    OFF -> single round (decorrelated, no Apply)
    //    ON  -> non-decorrelate round runs and compares cost without failing/blocking.
    let correlated_sql = "SELECT t1.a, (SELECT COUNT(*) FROM t2 JOIN t3 ON t2.a = t3.a WHERE t2.a = t1.a) AS cnt FROM t1 ORDER BY t1.a";
    let (ops_off, vars_off) = plan_sql(correlated_sql, false);
    assert!(
        !ops_off.iter().any(|op| op.contains("Apply")),
        "OFF should decorrelate (no Apply), got {ops_off:?}"
    );
    assert!(
        !vars_off
            .stmt_ctx()
            .alternative_logical_plan_decorrelated_apply
    );

    let (ops_on, vars_on) = plan_sql(correlated_sql, true);
    assert!(
        vars_on
            .stmt_ctx()
            .alternative_logical_plan_decorrelated_apply,
        "ON round 0 must record AlternativeLogicalPlanDecorrelatedApply"
    );
    assert!(
        !vars_on.enable_correlate_subquery,
        "enable_correlate_subquery must remain false after optimize"
    );
    assert!(!ops_on.is_empty());

    // 2. Correlated EXISTS with same-order IndexJoin candidate (Go correlated_test.go:138):
    //    ON skips the non-decorrelate round because SameOrderIndexJoin is marked.
    let exists_sql = "SELECT t1.a FROM t1 WHERE EXISTS (SELECT 1 FROM t2 WHERE t2.a = t1.a AND t2.b > 0) ORDER BY t1.a";
    let (ops_exists, vars_exists) = plan_sql(exists_sql, true);
    assert!(
        !ops_exists.iter().any(|op| op.contains("Apply")),
        "same-order IndexJoin skips Apply round, got {ops_exists:?}"
    );
    assert!(
        vars_exists
            .stmt_ctx()
            .alternative_logical_plan_decorrelated_apply
    );
    assert!(
        vars_exists
            .stmt_ctx()
            .alternative_logical_plan_same_order_index_join
            .load(Ordering::SeqCst),
        "expected AlternativeLogicalPlanSameOrderIndexJoin to be set"
    );

    // 3. Non-correlated IN subquery eligible for correlate-to-Apply round:
    //    OFF -> single round, signal unset
    //    ON  -> PreferCorrelate marked, correlate round runs, enable_correlate_subquery restored.
    let in_sql = "SELECT t1.a FROM t1 WHERE t1.a IN (SELECT t2.a FROM t2 WHERE t2.b = 1)";
    let (_ops_in_off, vars_in_off) = plan_sql(in_sql, false);
    assert!(
        !vars_in_off
            .stmt_ctx()
            .alternative_logical_plan_prefer_correlate
    );

    let (ops_in_on, vars_in_on) = plan_sql(in_sql, true);
    assert!(
        vars_in_on
            .stmt_ctx()
            .alternative_logical_plan_prefer_correlate,
        "ON must mark AlternativeLogicalPlanPreferCorrelate on eligible IN subquery"
    );
    assert!(
        !vars_in_on.enable_correlate_subquery,
        "enable_correlate_subquery must be restored to false after correlate round"
    );
    assert!(!ops_in_on.is_empty());
}

#[test]
fn d0913_extract_column_set_uses_fast_int_set() {
    let col = |uid: i64| -> ExprRef {
        Arc::new(Expr::Column(Column {
            unique_id: uid,
            ..Default::default()
        }))
    };
    let set =
        tidb_expression::util::extract_column_set(&[col(100), col(3), col(64), col(3), col(0)]);
    assert!(!set.is_empty());
    assert_eq!(set.len(), 4);
    assert_eq!(set.sorted_array(), vec![0, 3, 64, 100]);
    assert!(tidb_expression::util::extract_column_set(&[]).is_empty());
}
