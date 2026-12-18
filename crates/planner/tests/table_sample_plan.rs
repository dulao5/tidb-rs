//! TABLESAMPLE REGIONS() plans (`buildDataSource` sets `SampleInfo`, `convertToSampleTable`,
//! `validateTableSamplePlan`): the table path becomes a `PhysicalTableSample`, index paths are
//! skipped, the keep-order path is refused and the logical rules are off (`GetOptFlag`).

mod govec_plan;

use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::mysql::{SQLMode, TypeLonglong};
use tidb_model::{ColumnInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
use tidb_parser::ast::SampleMethodType;
use tidb_parser::model::CIStr;
use tidb_parser::types::{FieldType, UnspecifiedLength};
use tidb_parser::{ParseOptions, parse};
use tidb_planner::core::physical_plans::PhysicalTableSample;
use tidb_planner::core::plan_cache_utils::InfoSchemaLookup;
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

fn int_col(id: i64, offset: isize, name: &str) -> Arc<ColumnInfo> {
    let mut ft = FieldType::default();
    ft.set_type(TypeLonglong);
    ft.set_flen(20);
    ft.set_decimal(0);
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

/// `CREATE TABLE t(a BIGINT, b BIGINT, KEY idx(a))`
fn make_t() -> Arc<TableInfo> {
    let idx = Arc::new(IndexInfo {
        id: 1,
        name: CIStr::new("idx"),
        table: CIStr::new("t"),
        columns: Some(vec![IndexColumn {
            name: CIStr::new("a"),
            offset: 0,
            length: UnspecifiedLength,
            use_changing_type: false,
        }]),
        state: StatePublic,
        ..Default::default()
    });
    Arc::new(TableInfo {
        id: 100,
        dbid: 1,
        name: CIStr::new("t"),
        columns: Some(vec![int_col(1, 0, "a"), int_col(2, 1, "b")]),
        indices: Some(vec![idx]),
        state: StatePublic,
        ..Default::default()
    })
}

fn plan_sql(sql: &str) -> Result<Arc<dyn PhysicalPlan>, Error> {
    collate::set_new_collation_enabled_for_test(true);
    let mut tables = HashMap::new();
    tables.insert(("test".to_owned(), "t".to_owned()), make_t());
    let is = Arc::new(MockIS { tables });
    let mut vars = SessionVars::new(Box::new(DummyGlobals));
    vars.current_db = "test".to_owned();
    vars.sql_mode = SQLMode(0).0;
    vars.cost_model_version = 2;
    let mut stmt = parse(sql, &ParseOptions::default())
        .expect("parse")
        .stmts
        .pop()
        .expect("stmt");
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
    let (plan, _) = optimize_stmt(&mut ctx, &mut node, &*is, None)?;
    let OptimizedPlan::Physical(phys) = plan else {
        panic!("expected physical plan");
    };
    Ok(phys)
}

/// The operator kinds from the root down the first-child chain.
fn chain(p: &Arc<dyn PhysicalPlan>) -> Vec<PhysicalKind> {
    let mut out = vec![p.kind()];
    let mut cur = Arc::clone(p);
    while let Some(c) = cur.children().first().cloned() {
        out.push(c.kind());
        cur = c;
    }
    out
}

fn sample_of(p: &Arc<dyn PhysicalPlan>) -> PhysicalTableSample {
    let mut cur = Arc::clone(p);
    loop {
        if let Some(s) = cur.as_any().downcast_ref::<PhysicalTableSample>() {
            return s.clone();
        }
        cur = cur.children().first().cloned().expect("a TableSample leaf");
    }
}

#[test]
fn regions_sample_is_a_table_sample_leaf() {
    let p = plan_sql("select * from t tablesample regions()").unwrap();
    // The logical rules are off, so the column pruning and projection elimination do not run.
    assert_eq!(
        chain(&p),
        vec![PhysicalKind::Projection, PhysicalKind::TableSample]
    );
    let s = sample_of(&p);
    assert_eq!(s.physical_table_id, 100);
    assert!(!s.desc);
    let info = s.table_sample_info.clone().expect("SampleInfo");
    assert_eq!(info.ast_node.sample_method, SampleMethodType::TiDBRegion);
    // a, b and the extra handle _tidb_rowid.
    assert_eq!(info.full_schema.columns.len(), 3);
    assert_eq!(s.base_physical().plan.stats_info().unwrap().row_count, 1.0);
}

#[test]
fn sample_skips_index_paths_and_keep_order() {
    // The selection stays above the sample (no predicate push-down), and the index path
    // is skipped: TableSample does not support index scan.
    let p = plan_sql("select a from t tablesample regions() where a > 1").unwrap();
    let kinds = chain(&p);
    assert_eq!(kinds.last(), Some(&PhysicalKind::TableSample), "{kinds:?}");
    assert!(kinds.contains(&PhysicalKind::Selection), "{kinds:?}");
    assert!(!kinds.contains(&PhysicalKind::IndexReader), "{kinds:?}");
    // ORDER BY: the keep-order sample path is invalid, so a Sort enforces the order.
    let p = plan_sql("select a from t tablesample regions() order by a").unwrap();
    let kinds = chain(&p);
    assert!(kinds.contains(&PhysicalKind::Sort), "{kinds:?}");
    assert_eq!(kinds.last(), Some(&PhysicalKind::TableSample), "{kinds:?}");
}
