//! End-to-end planner tests for cached table `LogicalUnionScan` / `PhysicalUnionScan`
//! (D06.4 part 2 C3):
//! - Table scan / range scan / index scan / index lookup wrap in `PhysicalUnionScan`
//! - `eliminate_union_scan_and_lock` strips `PhysicalUnionScan` above `PointGet` & `BatchPointGet`
//! - `TableCacheStatusSwitching` does NOT wrap in `PhysicalUnionScan`
//! - `IndexJoin` with cached table on inner side wraps inner reader in `PhysicalUnionScan`
//! - `PhysicalUnionScan` `ExplainInfo`, `CloneForPlanCache`, `MemoryUsage`, `ExtractCorrelatedCols`

mod govec_plan;

use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::mysql::{PriKeyFlag, SQLMode, TypeLonglong, TypeVarchar};
use tidb_model::{
    ColumnInfo, IndexColumn, IndexInfo, StatePublic, TableCacheStatusDisable,
    TableCacheStatusEnable, TableCacheStatusSwitching, TableInfo,
};
use tidb_parser::model::CIStr;
use tidb_parser::types::{FieldType, UnspecifiedLength};
use tidb_parser::{ParseOptions, parse};
use tidb_planner::core::physical_plans::PhysicalUnionScan;
use tidb_planner::core::plan_cache_utils::InfoSchemaLookup;
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::optimize::{OptimizedPlan, optimize_stmt};
use tidb_planner::{PhysicalKind, PhysicalPlan, PhysicalPlanRef, PlanCtx};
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

fn int_col(id: i64, offset: isize, name: &str, pk: bool) -> Arc<ColumnInfo> {
    let mut ft = FieldType::default();
    ft.set_type(TypeLonglong);
    ft.set_flen(20);
    ft.set_decimal(0);
    ft.set_charset("binary");
    ft.set_collate("binary");
    if pk {
        ft.add_flag(PriKeyFlag);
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

fn varchar_col(id: i64, offset: isize, name: &str) -> Arc<ColumnInfo> {
    let mut ft = FieldType::default();
    ft.set_type(TypeVarchar);
    ft.set_flen(32);
    ft.set_decimal(0);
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

fn make_table(
    id: i64,
    name: &str,
    cache_status: tidb_model::TableCacheStatusType,
) -> Arc<TableInfo> {
    let cols = vec![
        int_col(1, 0, "id", true),
        int_col(2, 1, "k", false),
        varchar_col(3, 2, "c"),
    ];
    let idx_k = Arc::new(IndexInfo {
        id: 1,
        name: CIStr::new("idx_k"),
        table: CIStr::new(name),
        columns: Some(vec![IndexColumn {
            name: CIStr::new("k"),
            offset: 1,
            length: UnspecifiedLength,
            ..Default::default()
        }]),
        state: StatePublic,
        ..Default::default()
    });
    Arc::new(TableInfo {
        id,
        name: CIStr::new(name),
        pk_is_handle: true,
        state: StatePublic,
        columns: Some(cols),
        indices: Some(vec![idx_k]),
        table_cache_status_type: cache_status,
        ..Default::default()
    })
}

fn optimize_sql(is: Arc<MockIS>, sql: &str) -> (PhysicalPlanRef, String) {
    collate::set_new_collation_enabled_for_test(true);
    let mut vars = SessionVars::new(Box::new(DummyGlobals));
    vars.current_db = "test".to_owned();
    vars.sql_mode = SQLMode(0).0;
    let eval_ctx = es::new_eval_context(vec![]);
    let expr_ctx = es::new_expr_context(vec![es::with_eval_ctx(eval_ctx)]);
    let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
    ctx.has_dirty_content = Some(Arc::new(|_| false));
    ctx.client = Some(Arc::new(govec_plan::MockClient));
    let mut stmts = parse(sql, &ParseOptions::default()).expect("parse");
    let mut stmt = stmts.stmts.remove(0);
    let mut node_w = new_node_w(&mut stmt);
    let (opt, _) = optimize_stmt(&mut ctx, &mut node_w, is.as_ref(), None).expect("optimize_stmt");
    let OptimizedPlan::Physical(pp) = opt else {
        panic!("expected physical plan for `{sql}`");
    };
    let mut explain = Vec::new();
    collect_kinds(&pp, &ctx, &mut explain);
    (pp, explain.join(" -> "))
}

fn collect_kinds(p: &PhysicalPlanRef, ctx: &PlanCtx<'_>, out: &mut Vec<String>) {
    out.push(format!("{:?}({})", p.kind(), p.explain_info(ctx)));
    for c in p.children() {
        collect_kinds(c, ctx, out);
    }
}

fn has_kind(p: &PhysicalPlanRef, kind: PhysicalKind) -> bool {
    if p.kind() == kind {
        return true;
    }
    p.children().iter().any(|c| has_kind(c, kind))
}

fn find_union_scan(p: &PhysicalPlanRef) -> Option<&PhysicalUnionScan> {
    if let Some(us) = p.as_any().downcast_ref::<PhysicalUnionScan>() {
        return Some(us);
    }
    for c in p.children() {
        if let Some(us) = find_union_scan(c) {
            return Some(us);
        }
    }
    None
}

#[test]
fn cached_table_scan_range_point_get_switching_and_index_join() {
    let mut tables = HashMap::new();
    tables.insert(
        ("test".to_owned(), "tc".to_owned()),
        make_table(100, "tc", TableCacheStatusEnable),
    );
    tables.insert(
        ("test".to_owned(), "ts".to_owned()),
        make_table(101, "ts", TableCacheStatusSwitching),
    );
    tables.insert(
        ("test".to_owned(), "tn".to_owned()),
        make_table(102, "tn", TableCacheStatusDisable),
    );
    let is = Arc::new(MockIS { tables });

    // 1. Full table scan on cached table -> PhysicalUnionScan over TableReader.
    {
        let (pp, tree) = optimize_sql(Arc::clone(&is), "SELECT id, c FROM tc");
        assert!(
            has_kind(&pp, PhysicalKind::UnionScan),
            "expected UnionScan for cached table scan, got: {tree}"
        );
        assert!(
            has_kind(&pp, PhysicalKind::TableReader),
            "expected TableReader under UnionScan, got: {tree}"
        );
        let us = find_union_scan(&pp).unwrap();
        assert!(us.memory_usage() > 0);
        assert!(us.extract_correlated_cols().is_empty());
        assert!(
            us.instance_cacheable(),
            "PhysicalUnionScan over TableReader must be instance_cacheable"
        );
        let standalone = PhysicalUnionScan {
            conditions: us.conditions.clone(),
            handle_cols: us.handle_cols.clone(),
            ..Default::default()
        };
        let cloned = standalone
            .clone_for_plan_cache()
            .expect("PhysicalUnionScan.clone_for_plan_cache");
        assert_eq!(cloned.kind(), PhysicalKind::UnionScan);
    }

    // 2. Range scan with filter on cached table -> UnionScan retains predicate conditions.
    {
        let (pp, tree) = optimize_sql(
            Arc::clone(&is),
            "SELECT id, c FROM tc WHERE id > 5 AND c = 'a'",
        );
        assert!(
            has_kind(&pp, PhysicalKind::UnionScan),
            "expected UnionScan for range scan, got: {tree}"
        );
        let us = find_union_scan(&pp).unwrap();
        assert!(
            !us.conditions.is_empty(),
            "UnionScan must retain filter conditions for cached rows, got: {tree}"
        );
    }

    // 3. PointGet and BatchPointGet on cached table -> UnionScan is eliminated by
    //    eliminateUnionScanAndLock (PointGet/BatchPointGet read cache directly).
    {
        let (pp, tree) = optimize_sql(Arc::clone(&is), "SELECT id, c FROM tc WHERE id = 1");
        assert!(
            has_kind(&pp, PhysicalKind::PointGet),
            "expected PointGet, got: {tree}"
        );
        assert!(
            !has_kind(&pp, PhysicalKind::UnionScan),
            "PointGet must eliminate UnionScan, got: {tree}"
        );
    }
    {
        let (pp, tree) = optimize_sql(Arc::clone(&is), "SELECT id, c FROM tc WHERE id IN (1, 2)");
        assert!(
            has_kind(&pp, PhysicalKind::BatchPointGet),
            "expected BatchPointGet, got: {tree}"
        );
        assert!(
            !has_kind(&pp, PhysicalKind::UnionScan),
            "BatchPointGet must eliminate UnionScan, got: {tree}"
        );
    }

    // 4. TableCacheStatusSwitching -> NO UnionScan (Go logical_plan_builder.go:5437).
    {
        let (pp, tree) = optimize_sql(Arc::clone(&is), "SELECT id, c FROM ts WHERE id > 5");
        assert!(
            !has_kind(&pp, PhysicalKind::UnionScan),
            "Switching table must not wrap UnionScan, got: {tree}"
        );
        assert!(
            has_kind(&pp, PhysicalKind::TableReader),
            "Switching table must use TableReader, got: {tree}"
        );
    }

    // 5. IndexJoin with cached table on inner side -> PhysicalUnionScan on inner child!
    {
        let (pp, tree) = optimize_sql(
            Arc::clone(&is),
            "SELECT /*+ INL_JOIN(tc) */ tn.id, tc.c FROM tn JOIN tc ON tn.id = tc.id",
        );
        assert!(
            has_kind(&pp, PhysicalKind::IndexJoin),
            "expected IndexJoin with INL_JOIN hint, got: {tree}"
        );
        assert!(
            has_kind(&pp, PhysicalKind::UnionScan),
            "expected UnionScan on cached inner table of IndexJoin, got: {tree}"
        );
    }
}
