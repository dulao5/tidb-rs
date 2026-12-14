//! Directed unit tests for `D09.1` `build_data_source` virtual generated column rewriting
//! (including `allow_build_cast_array`) and `D09.13` `GcSubstituter`.

use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_base::mysql::{
    NotNullFlag, PriKeyFlag, SQLMode, TypeJSON, TypeLong, TypeLonglong, TypeVarchar,
};
use tidb_kv::checker::RequestTypeSupportedChecker;
use tidb_kv::kv::{Client, ClientSendOption, Request, Response};
use tidb_model::{ColumnInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::{FieldType, UnspecifiedLength};
use tidb_parser::{ParseOptions, parse};
use tidb_planner::core::physical_plans::{
    PhysicalIndexLookUpReader, PhysicalIndexReader, PhysicalIndexScan, PhysicalTableReader,
};
use tidb_planner::core::plan_cache_utils::InfoSchemaLookup;
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::optimize::{OptimizedPlan, optimize_stmt};
use tidb_planner::{PhysicalPlan, PlanCtx};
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

#[allow(clippy::too_many_arguments)]
fn gen_col(
    id: i64,
    offset: isize,
    name: &str,
    tp: u8,
    flen: isize,
    expr: &str,
    hidden: bool,
    array: bool,
) -> Arc<ColumnInfo> {
    let mut ft = FieldType::default();
    ft.set_type(tp);
    ft.set_flen(flen);
    if tp == TypeVarchar {
        ft.set_charset("utf8mb4");
        ft.set_collate("utf8mb4_bin");
    } else {
        ft.set_charset("binary");
        ft.set_collate("binary");
    }
    ft.set_array(array);
    Arc::new(ColumnInfo {
        id,
        name: CIStr::new(name),
        offset,
        field_type: ft,
        generated_expr_string: expr.to_owned(),
        generated_stored: false,
        hidden,
        state: StatePublic,
        ..Default::default()
    })
}

fn mk_idx(id: i64, name: &str, col_name: &str, offset: isize, mv: bool) -> Arc<IndexInfo> {
    Arc::new(IndexInfo {
        id,
        name: CIStr::new(name),
        columns: Some(vec![IndexColumn {
            name: CIStr::new(col_name),
            offset,
            length: UnspecifiedLength,
            use_changing_type: false,
        }]),
        state: StatePublic,
        mv_index: mv,
        ..Default::default()
    })
}

fn make_is() -> Arc<MockIS> {
    // Plain expression-index table:
    // - `KEY ie((a + 1))` (BIGINT)
    // - `v_int INT AS (a + 2) VIRTUAL` (visible virtual column)
    // - `s VARCHAR(20)` + `v_str VARCHAR(5) AS (LOWER(s)) VIRTUAL` (narrower VARCHAR for
    //   `tidb_enable_unsafe_substitute`)
    let mut s_ft = FieldType::default();
    s_ft.set_type(TypeVarchar);
    s_ft.set_flen(20);
    s_ft.set_charset("utf8mb4");
    s_ft.set_collate("utf8mb4_bin");
    let t_expr = Arc::new(TableInfo {
        id: 100,
        name: CIStr::new("t_expr"),
        pk_is_handle: true,
        state: StatePublic,
        columns: Some(vec![
            int_col(1, 0, "id", true),
            int_col(2, 1, "a", false),
            gen_col(3, 2, "_V$_ie_0", TypeLonglong, 20, "`a` + 1", true, false),
            gen_col(4, 3, "v_int", TypeLong, 11, "`a` + 2", false, false),
            Arc::new(ColumnInfo {
                id: 5,
                name: CIStr::new("s"),
                offset: 4,
                field_type: s_ft,
                state: StatePublic,
                ..Default::default()
            }),
            gen_col(6, 5, "v_str", TypeVarchar, 5, "lower(`s`)", false, false),
        ]),
        indices: Some(vec![
            mk_idx(1, "ie", "_V$_ie_0", 2, false),
            mk_idx(2, "iv_int", "v_int", 3, false),
            mk_idx(3, "iv_str", "v_str", 5, false),
        ]),
        ..Default::default()
    });

    // Table with hidden MVIndex array virtual generated column (`CAST(j AS SIGNED ARRAY)`).
    let mut json_ft = FieldType::default();
    json_ft.set_type(TypeJSON);
    json_ft.set_charset("binary");
    json_ft.set_collate("binary");
    let t_mv_col = Arc::new(TableInfo {
        id: 101,
        name: CIStr::new("t_mv_col"),
        pk_is_handle: true,
        state: StatePublic,
        columns: Some(vec![
            int_col(1, 0, "id", true),
            int_col(2, 1, "a", false),
            Arc::new(ColumnInfo {
                id: 3,
                name: CIStr::new("j"),
                offset: 2,
                field_type: json_ft,
                state: StatePublic,
                ..Default::default()
            }),
            gen_col(
                4,
                3,
                "_V$_imv_0",
                TypeLonglong,
                20,
                "cast(`j` as signed array)",
                true,
                true,
            ),
        ]),
        indices: Some(vec![mk_idx(1, "imv", "_V$_imv_0", 3, true)]),
        ..Default::default()
    });

    let mut tables = HashMap::new();
    tables.insert(("test".to_owned(), "t_expr".to_owned()), t_expr);
    tables.insert(("test".to_owned(), "t_mv_col".to_owned()), t_mv_col);
    Arc::new(MockIS { tables })
}

fn plan_sql(
    sql: &str,
    configure: impl FnOnce(&mut SessionVars),
) -> Result<Arc<dyn PhysicalPlan>, Error> {
    collate::set_new_collation_enabled_for_test(true);
    let is = make_is();
    let mut vars = SessionVars::new(Box::new(DummyGlobals));
    vars.current_db = "test".to_owned();
    vars.sql_mode = SQLMode(0).0;
    configure(&mut vars);
    let ev = es::new_eval_context(vec![]);
    let expr_ctx = es::new_expr_context(vec![es::with_eval_ctx(ev)]);
    let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
    ctx.client = Some(Arc::new(MockClient));
    ctx.has_dirty_content = Some(Arc::new(|_| false));
    let mut stmt = parse(sql, &ParseOptions::default())
        .unwrap()
        .stmts
        .pop()
        .unwrap();
    let mut node = new_node_w(&mut stmt);
    let (plan, _) = optimize_stmt(&mut ctx, &mut node, is.as_ref(), None)?;
    let OptimizedPlan::Physical(phys) = plan else {
        panic!("expected physical plan");
    };
    Ok(phys)
}

fn collect_index_scans(p: &dyn PhysicalPlan, out: &mut Vec<String>) {
    if let Some(is) = p.as_any().downcast_ref::<PhysicalIndexScan>() {
        out.push(is.index.name.o.clone());
    }
    if let Some(ir) = p.as_any().downcast_ref::<PhysicalIndexReader>()
        && let Some(ip) = &ir.index_plan
    {
        collect_index_scans(&**ip, out);
    }
    if let Some(ilu) = p.as_any().downcast_ref::<PhysicalIndexLookUpReader>()
        && let Some(ip) = &ilu.index_plan
    {
        collect_index_scans(&**ip, out);
    }
    for c in p.children() {
        collect_index_scans(&**c, out);
    }
}

#[test]
fn expression_index_predicate_substitutes_and_uses_index() {
    let plan = plan_sql("SELECT id FROM t_expr WHERE a + 1 = 5", |_| {}).unwrap();
    let mut idxs = Vec::new();
    collect_index_scans(&*plan, &mut idxs);
    assert_eq!(
        idxs,
        vec!["ie".to_owned()],
        "expected expression index `ie` after GcSubstituter, got {idxs:?}"
    );
}

#[test]
fn enable_unsafe_substitute_controls_narrow_virtual_column_match() {
    // `LOWER(s)` has flen=20 while `v_str` is VARCHAR(5): PartialEqual(..., false) rejects
    // substitution, whereas `tidb_enable_unsafe_substitute = ON` allows ETString substitution.
    let safe_plan = plan_sql("SELECT id FROM t_expr WHERE LOWER(s) = 'abc'", |_| {}).unwrap();
    let mut safe_idxs = Vec::new();
    collect_index_scans(&*safe_plan, &mut safe_idxs);
    assert!(
        safe_idxs.is_empty(),
        "narrow VARCHAR(5) virtual column must not substitute when enable_unsafe_substitute is OFF, got {safe_idxs:?}"
    );

    let unsafe_plan = plan_sql("SELECT id FROM t_expr WHERE LOWER(s) = 'abc'", |v| {
        v.enable_unsafe_substitute = true;
    })
    .unwrap();
    let mut unsafe_idxs = Vec::new();
    collect_index_scans(&*unsafe_plan, &mut unsafe_idxs);
    assert_eq!(
        unsafe_idxs,
        vec!["iv_str".to_owned()],
        "expected `iv_str` substitution when enable_unsafe_substitute is ON, got {unsafe_idxs:?}"
    );
}

#[test]
fn in_with_mixed_eval_types_does_not_substitute() {
    let plan = plan_sql("SELECT id FROM t_expr WHERE a + 1 IN (1, 2.5)", |_| {}).unwrap();
    let mut idxs = Vec::new();
    collect_index_scans(&*plan, &mut idxs);
    assert!(
        idxs.is_empty(),
        "IN with mixed RHS eval types (INT + DECIMAL) must not substitute, got {idxs:?}"
    );
}

#[test]
fn build_data_source_rewrites_mv_index_cast_as_array_virtual_column() {
    // `t_mv_col` has a hidden virtual column `cast(j as signed array)`. `build_data_source`
    // must rewrite it cleanly with `allow_build_cast_array = true` (no D09.1 block and no
    // `cast_as_array` rejection).
    let plan = plan_sql("SELECT id, a FROM t_mv_col", |_| {}).unwrap();
    assert!(
        plan.as_any()
            .downcast_ref::<PhysicalTableReader>()
            .is_some()
            || !plan.children().is_empty(),
        "expected valid TableReader plan on table with MVIndex virtual array column"
    );
}

#[test]
fn visible_virtual_column_without_base_col_fails_closed_at_d10_1() {
    // Selecting only a visible virtual generated column without its base column `a` leaves
    // `expand_virtual_column` (D10.1, task_base.rs:527) to fail closed cleanly.
    let err = plan_sql("SELECT v_int FROM t_expr", |_| {})
        .expect_err("expected D10.1 expand_virtual_column boundary");
    assert_eq!(blocked_by(&err), Some("D10.1"), "unexpected err: {err}");
}
