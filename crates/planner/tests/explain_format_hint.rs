//! Regression tests for `EXPLAIN FORMAT='hint'` preserving original SQL table optimizer hints
//! (Go `pkg/planner/core/common_plans.go:988-992`, #1030 X1).

mod govec_plan;

use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::mysql::{SQLMode, TypeLong};
use tidb_model::{ColumnInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::{FieldType, UnspecifiedLength};
use tidb_parser::{ParseOptions, parse};
use tidb_planner::PlanCtx;
use tidb_planner::core::common_plans::Explain;
use tidb_planner::core::plan_cache_utils::InfoSchemaLookup;
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::optimize::{OptimizedPlan, optimize_stmt};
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

#[derive(Clone)]
struct MockIS {
    tables: HashMap<(String, String), Arc<TableInfo>>,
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
    fn schema_name_by_id(&self, _: i64) -> Option<CIStr> {
        Some(CIStr::new("test"))
    }
    fn schema_meta_version(&self) -> i64 {
        1
    }
    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(self.clone())
    }
}

fn int_col(id: i64, offset: isize, name: &str) -> Arc<ColumnInfo> {
    let mut ft = FieldType::new(TypeLong);
    ft.set_flen(11);
    ft.set_charset("binary");
    ft.set_collate("binary");
    Arc::new(ColumnInfo {
        id,
        name: CIStr::new(name),
        offset,
        field_type: ft,
        state: StatePublic,
        ..Default::default()
    })
}

fn make_index(id: i64, name: &str, cols: &[(&str, isize)]) -> Arc<IndexInfo> {
    Arc::new(IndexInfo {
        id,
        name: CIStr::new(name),
        columns: Some(
            cols.iter()
                .map(|(n, off)| IndexColumn {
                    name: CIStr::new(n),
                    offset: *off,
                    length: UnspecifiedLength,
                    use_changing_type: false,
                })
                .collect(),
        ),
        state: StatePublic,
        ..Default::default()
    })
}

fn make_table_t() -> Arc<TableInfo> {
    let mut t = TableInfo {
        id: 1,
        dbid: 1,
        name: CIStr::new("t"),
        columns: Some(vec![
            int_col(1, 0, "a"),
            int_col(2, 1, "b"),
            int_col(3, 2, "c"),
        ]),
        indices: Some(vec![
            make_index(1, "a", &[("a", 0)]),
            make_index(2, "b", &[("b", 1)]),
            make_index(3, "c", &[("c", 2)]),
            make_index(4, "a_2", &[("a", 0), ("b", 1)]),
        ]),
        state: StatePublic,
        ..Default::default()
    };
    t.charset = "utf8mb4".to_owned();
    t.collate = "utf8mb4_bin".to_owned();
    Arc::new(t)
}

fn explain_hint(sql: &str) -> String {
    let mut vars = SessionVars::new(Box::new(DummyGlobals));
    vars.current_db = "test".to_owned();
    vars.sql_mode = SQLMode::default().0;
    vars.stmt_ctx_mut().in_explain_stmt = true;

    let mut is = MockIS {
        tables: HashMap::new(),
    };
    is.tables
        .insert(("test".into(), "t".into()), make_table_t());

    let mut parsed = parse(sql, &ParseOptions::default()).expect("parse SQL");
    assert_eq!(parsed.stmts.len(), 1);
    let mut node = new_node_w(&mut parsed.stmts[0]);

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
    let (opt, _) = optimize_stmt(&mut ctx, &mut node, &is, None).expect("optimize EXPLAIN");
    let OptimizedPlan::Physical(plan) = opt else {
        panic!("expected physical Explain plan");
    };
    let explain = plan
        .as_any()
        .downcast_ref::<Explain>()
        .expect("Explain plan");
    let rows = explain.render_result(&ctx).expect("render EXPLAIN");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].len(), 1);
    rows[0][0].clone()
}

#[test]
fn explain_format_hint_preserves_original_query_hints() {
    let _ = collate::get_collator("utf8mb4_bin");

    // 1. Join hint from original query (`planner/core/physical_plan:4`)
    let h1 = explain_hint(
        "explain format='hint' select /*+ inl_merge_join(t2) */ * from t t1 inner join t t2 on t1.b = t2.b and t1.c = 1",
    );
    assert!(
        h1.contains("inl_merge_join(`t2`)"),
        "expected original inl_merge_join(`t2`) hint in output, got: {h1}"
    );

    // 2. nth_plan hints (`planner/core/plan:16, 21`)
    let h2 = explain_hint(
        "explain format='hint' select /*+ nth_plan(1) nth_plan(2) */ * from t where a = 1 and b = 1",
    );
    assert!(
        h2.ends_with(", nth_plan(1), nth_plan(2)"),
        "expected nth_plan(1), nth_plan(2) appended, got: {h2}"
    );

    // 3. Deduplication: hint already emitted by plan is not duplicated
    let h3 = explain_hint("explain format='hint' select /*+ hash_agg(@`sel_1`) */ count(1) from t");
    assert_eq!(
        h3.matches("hash_agg(@`sel_1`)").count(),
        1,
        "hash_agg(@`sel_1`) should not be duplicated, got: {h3}"
    );

    // 4. SetOpr (UNION): hints from SELECT branches are preserved
    let h4 = explain_hint(
        "explain format='hint' select /*+ nth_plan(1) */ a from t where a = 1 union all select /*+ nth_plan(2) */ a from t where b = 1",
    );
    assert!(
        h4.contains("nth_plan(1)") && h4.contains("nth_plan(2)"),
        "expected UNION branch hints preserved, got: {h4}"
    );
}
