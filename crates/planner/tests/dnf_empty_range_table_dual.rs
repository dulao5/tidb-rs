//! Regression tests for #1030 (`planner/core/point_get_plan:311`):
//! When every DNF branch in `detach_dnf_cond_and_build_range_for_index` produces empty ranges
//! (e.g., composite `FLOAT` PK lookup with inexact `DECIMAL`/`DOUBLE` literals), Go returns
//! `[]Expression{nil}` (`len == 1`) so `getMaskAndRanges` marks the DNF predicate covered
//! (`mask |= 1`) with empty ranges and `selectivity = 0.0`, giving `TableDual` `estRows = 0.00`.

mod govec_plan;

use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::mysql::{NotNullFlag, PriKeyFlag, SQLMode, TypeFloat};
use tidb_model::{ColumnInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::{FieldType, UnspecifiedLength};
use tidb_parser::{ParseOptions, parse};
use tidb_planner::core::physical_plans::PhysicalTableDual;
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

fn float_pk_col(id: i64, offset: isize, name: &str) -> Arc<ColumnInfo> {
    let mut ft = FieldType::default();
    ft.set_type(TypeFloat);
    ft.set_flen(12);
    ft.set_decimal(UnspecifiedLength);
    ft.set_charset("binary");
    ft.set_collate("binary");
    ft.add_flag(PriKeyFlag | NotNullFlag);
    Arc::new(ColumnInfo {
        id,
        name: CIStr::new(name),
        offset,
        field_type: ft,
        state: StatePublic,
        ..Default::default()
    })
}

/// `CREATE TABLE t2(a FLOAT, b FLOAT, c FLOAT, PRIMARY KEY(a, b, c) NONCLUSTERED)`
fn make_t2() -> Arc<TableInfo> {
    let pk = Arc::new(IndexInfo {
        id: 1,
        name: CIStr::new("PRIMARY"),
        table: CIStr::new("t2"),
        columns: Some(vec![
            IndexColumn {
                name: CIStr::new("a"),
                offset: 0,
                length: UnspecifiedLength,
                use_changing_type: false,
            },
            IndexColumn {
                name: CIStr::new("b"),
                offset: 1,
                length: UnspecifiedLength,
                use_changing_type: false,
            },
            IndexColumn {
                name: CIStr::new("c"),
                offset: 2,
                length: UnspecifiedLength,
                use_changing_type: false,
            },
        ]),
        state: StatePublic,
        primary: true,
        unique: true,
        ..Default::default()
    });
    Arc::new(TableInfo {
        id: 100,
        dbid: 1,
        name: CIStr::new("t2"),
        columns: Some(vec![
            float_pk_col(1, 0, "a"),
            float_pk_col(2, 1, "b"),
            float_pk_col(3, 2, "c"),
        ]),
        indices: Some(vec![pk]),
        pk_is_handle: false,
        is_common_handle: false,
        state: StatePublic,
        ..Default::default()
    })
}

fn plan_sql(sql: &str) -> Arc<dyn PhysicalPlan> {
    collate::set_new_collation_enabled_for_test(true);
    let mut tables = HashMap::new();
    tables.insert(("test".to_owned(), "t2".to_owned()), make_t2());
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
    let (plan, _) = optimize_stmt(&mut ctx, &mut node, &*is, None).expect("optimize");
    let OptimizedPlan::Physical(phys) = plan else {
        panic!("expected physical plan");
    };
    phys
}

#[test]
fn dnf_all_empty_ranges_produces_zero_est_rows_table_dual() {
    // Exact query from `planner/core/point_get_plan:311` (`TestIssue26638`).
    let plan = plan_sql(
        "SELECT * FROM t2 WHERE (a, b, c) IN ((-1.1, 0, 1.1), (-1.56018e38, -1.96716e38, 9.46347e37))",
    );
    let dual = plan
        .as_any()
        .downcast_ref::<PhysicalTableDual>()
        .expect("expected PhysicalTableDual");
    assert_eq!(dual.row_count, 0);
    let est_rows = dual.stats_count();
    assert_eq!(
        est_rows, 0.0,
        "TableDual estRows must be 0.00 (not 8000.00 from uncovered DNF default selectivity)"
    );
}

#[test]
fn dnf_mixed_empty_and_valid_branch_keeps_point_get() {
    // Line 313 of `point_get_plan.test`: third tuple `(0, 1, 2)` is exact in FLOAT.
    let plan = plan_sql(
        "SELECT * FROM t2 WHERE (a, b, c) IN ((-1.1, 0, 1.1), (-1.56018e38, -1.96716e38, 9.46347e37), (0, 1, 2))",
    );
    assert_eq!(plan.kind(), PhysicalKind::PointGet);
    assert_eq!(plan.stats_count(), 1.0);
}

#[test]
fn dnf_with_non_index_branch_is_not_table_dual() {
    // Second OR branch does not constrain leading PK column `a` -> FullRange, not empty.
    let plan =
        plan_sql("SELECT * FROM t2 WHERE (a = -1.1 AND b = 0 AND c = 1.1) OR (b = 0 AND c = 1)");
    assert_ne!(plan.kind(), PhysicalKind::TableDual);
    assert!(plan.stats_count() > 0.0);
}
