//! Directed unit tests for `D09.1` `build_data_source` virtual generated column rewriting
//! (including `allow_build_cast_array`) and `D09.13` `GcSubstituter`.

use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::mysql::{
    NotNullFlag, PriKeyFlag, SQLMode, TypeJSON, TypeLong, TypeLonglong, TypeVarchar,
};
use tidb_expression::ast_funcs as ast;
use tidb_expression::builtin_compare::EQ_CLASS;
use tidb_expression::builtin_registry::FunctionClass;
use tidb_expression::column::Column;
use tidb_expression::constant::Constant;
use tidb_expression::expression::{Expr, ExprRef};
use tidb_expression::scalar_function::ScalarFunction;
use tidb_expression::schema::new_schema;
use tidb_kv::checker::RequestTypeSupportedChecker;
use tidb_kv::kv::{Client, ClientSendOption, Request, Response};
use tidb_model::{ColumnInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::{FieldType, UnspecifiedLength};
use tidb_parser::{ParseOptions, parse};
use tidb_planner::core::physical_plans::{
    PhysicalIndexLookUpReader, PhysicalIndexMergeReader, PhysicalIndexReader, PhysicalIndexScan,
    PhysicalProjection, PhysicalSelection, PhysicalTableReader, PhysicalTableScan,
};
use tidb_planner::core::plan_cache_utils::InfoSchemaLookup;
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::core::rule_generate_column_substitute::substitute_expression_exported;
use tidb_planner::optimize::{OptimizedPlan, optimize_stmt};
use tidb_planner::util::optimizetrace::LogicalOptimizeOp;
use tidb_planner::{PhysicalPlan, PlanCtx};
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::collate;
use tidb_types::datum::{new_int_datum, new_string_datum};
use tidb_types::field_type::new_field_type;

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

    // Table for D10.1 S1 virtual generated column expansion coverage:
    // - stored (`s`) + virtual (`v_mix`, `v_chain`, `v_idx`) mixed columns
    // - secondary index on base columns (`idx_a`, `idx_b` for IndexLookUp / IndexMerge) and on a
    //   virtual generated column (`idx_v`)
    let mut s_stored = (*gen_col(4, 3, "s", TypeLong, 11, "`a` * 2", false, false)).clone();
    s_stored.generated_stored = true;
    let t_mix = Arc::new(TableInfo {
        id: 102,
        name: CIStr::new("t_mix"),
        pk_is_handle: true,
        state: StatePublic,
        columns: Some(vec![
            int_col(1, 0, "id", true),
            int_col(2, 1, "a", false),
            int_col(3, 2, "b", false),
            Arc::new(s_stored),
            gen_col(5, 4, "v_mix", TypeLong, 11, "`a` + `s`", false, false),
            gen_col(6, 5, "v_chain", TypeLong, 11, "`v_mix` + 1", false, false),
            gen_col(7, 6, "v_idx", TypeLong, 11, "`b` * 3", false, false),
        ]),
        indices: Some(vec![
            mk_idx(1, "idx_a", "a", 1, false),
            mk_idx(2, "idx_b", "b", 2, false),
            mk_idx(3, "idx_v", "v_idx", 6, false),
        ]),
        ..Default::default()
    });

    let mut tables = HashMap::new();
    tables.insert(("test".to_owned(), "t_expr".to_owned()), t_expr);
    tables.insert(("test".to_owned(), "t_mv_col".to_owned()), t_mv_col);
    tables.insert(("test".to_owned(), "t_mix".to_owned()), t_mix);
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

fn find_table_reader(p: &dyn PhysicalPlan) -> Option<&PhysicalTableReader> {
    if let Some(tr) = p.as_any().downcast_ref::<PhysicalTableReader>() {
        return Some(tr);
    }
    for c in p.children() {
        if let Some(tr) = find_table_reader(&**c) {
            return Some(tr);
        }
    }
    None
}

fn find_index_lookup(p: &dyn PhysicalPlan) -> Option<&PhysicalIndexLookUpReader> {
    if let Some(il) = p.as_any().downcast_ref::<PhysicalIndexLookUpReader>() {
        return Some(il);
    }
    for c in p.children() {
        if let Some(il) = find_index_lookup(&**c) {
            return Some(il);
        }
    }
    None
}

fn find_index_merge(p: &dyn PhysicalPlan) -> Option<&PhysicalIndexMergeReader> {
    if let Some(im) = p.as_any().downcast_ref::<PhysicalIndexMergeReader>() {
        return Some(im);
    }
    for c in p.children() {
        if let Some(im) = find_index_merge(&**c) {
            return Some(im);
        }
    }
    None
}

fn leaf_scan_col_names(mut p: &dyn PhysicalPlan) -> Vec<String> {
    while !p.children().is_empty() {
        p = &*p.children()[0];
    }
    let ts = p
        .as_any()
        .downcast_ref::<PhysicalTableScan>()
        .expect("expected leaf PhysicalTableScan");
    ts.columns.iter().map(|c| c.name.l.clone()).collect()
}

#[test]
fn visible_virtual_column_without_base_col_plans_cleanly_on_index_and_table_scan() {
    // 1. Indexed virtual column `v_int` can be served by covering IndexReader (`iv_int`).
    let plan = plan_sql("SELECT v_int FROM t_expr", |_| {}).unwrap();
    let mut idxs = Vec::new();
    collect_index_scans(&*plan, &mut idxs);
    assert!(
        idxs.contains(&"iv_int".to_owned()),
        "expected covering index scan on iv_int, got {idxs:?}"
    );

    // 2. Forcing TableScan without selecting base column `a` expands `a` via
    //    `CopTask::convert_to_root_task_impl` and wraps TableReader in an extra Projection.
    let plan = plan_sql(
        "SELECT /*+ IGNORE_INDEX(t_expr, iv_int) */ v_int FROM t_expr",
        |_| {},
    )
    .unwrap();
    let proj = plan
        .as_any()
        .downcast_ref::<PhysicalProjection>()
        .expect("expected extra PhysicalProjection to prune expanded base col `a`");
    assert_eq!(proj.schema().len(), 1);
    let tr = find_table_reader(&*plan).expect("expected PhysicalTableReader");
    let cols = leaf_scan_col_names(&**tr.table_plan.as_ref().unwrap());
    assert_eq!(cols, vec!["v_int", "a"]);
}

#[test]
fn stored_and_virtual_mixed_and_chained_columns_expand_and_prune() {
    // 1. Virtual column depending on normal (`a`) + stored generated (`s`) column.
    let plan = plan_sql("SELECT v_mix FROM t_mix", |_| {}).unwrap();
    assert_eq!(plan.schema().len(), 1);
    assert!(
        plan.as_any().downcast_ref::<PhysicalProjection>().is_some(),
        "expected extra Projection above TableReader"
    );
    let tr = find_table_reader(&*plan).expect("expected PhysicalTableReader");
    let cols = leaf_scan_col_names(&**tr.table_plan.as_ref().unwrap());
    assert!(cols.contains(&"v_mix".to_owned()));
    assert!(cols.contains(&"a".to_owned()));
    assert!(cols.contains(&"s".to_owned()));
    assert!(
        !cols.contains(&"b".to_owned()),
        "unrelated column `b` must stay pruned: {cols:?}"
    );

    // 2. Stored + virtual mixed projection: only `a` needs expansion (`s` is already selected in
    //    table definition order before `v_mix`).
    let plan = plan_sql("SELECT v_mix, s FROM t_mix", |_| {}).unwrap();
    assert_eq!(plan.schema().len(), 2);
    let tr = find_table_reader(&*plan).expect("expected PhysicalTableReader");
    let cols = leaf_scan_col_names(&**tr.table_plan.as_ref().unwrap());
    assert_eq!(cols, vec!["s", "v_mix", "a"]);

    // 3. Chained virtual column (`v_chain = v_mix + 1`, `v_mix = a + s`).
    let plan = plan_sql("SELECT v_chain FROM t_mix", |_| {}).unwrap();
    assert_eq!(plan.schema().len(), 1);
    let tr = find_table_reader(&*plan).expect("expected PhysicalTableReader");
    let cols = leaf_scan_col_names(&**tr.table_plan.as_ref().unwrap());
    assert!(cols.contains(&"v_chain".to_owned()));
    assert!(cols.contains(&"v_mix".to_owned()));
    assert!(cols.contains(&"a".to_owned()));
    assert!(cols.contains(&"s".to_owned()));

    // 4. Pushed-down PhysicalLimit on TableScan with virtual column must refresh Limit schema.
    let plan = plan_sql("SELECT v_mix FROM t_mix LIMIT 5", |_| {}).unwrap();
    assert_eq!(plan.schema().len(), 1);
    let tr = find_table_reader(&*plan).expect("expected PhysicalTableReader");
    assert_eq!(
        tr.schema().len(),
        3,
        "TableReader schema (from pushed-down Limit) must contain [v_mix, a, s]"
    );
}

#[test]
fn index_on_virtual_column_and_index_lookup_and_index_merge_paths() {
    // 1. Covering secondary index on virtual generated column (`idx_v`).
    let plan = plan_sql("SELECT v_idx FROM t_mix WHERE v_idx = 9", |_| {}).unwrap();
    let mut idxs = Vec::new();
    collect_index_scans(&*plan, &mut idxs);
    assert!(
        idxs.contains(&"idx_v".to_owned()),
        "expected index scan on virtual column index idx_v, got {idxs:?}"
    );
    assert!(
        find_table_reader(&*plan).is_none() && find_index_lookup(&*plan).is_none(),
        "covering virtual index query should use IndexReader"
    );

    // 2. IndexLookUp path reading unindexed virtual column `v_mix` via `idx_b`.
    let plan = plan_sql(
        "SELECT /*+ USE_INDEX(t_mix, idx_b) */ v_mix FROM t_mix WHERE b = 2",
        |_| {},
    )
    .unwrap();
    assert_eq!(plan.schema().len(), 1);
    let il = find_index_lookup(&*plan).expect("expected PhysicalIndexLookUpReader");
    let cols = leaf_scan_col_names(&**il.table_plan.as_ref().unwrap());
    assert!(cols.contains(&"v_mix".to_owned()));
    assert!(cols.contains(&"a".to_owned()));
    assert!(cols.contains(&"s".to_owned()));

    // 3. IndexMerge path reading virtual column `v_mix` via `idx_a` OR `idx_b`.
    let plan = plan_sql(
        "SELECT /*+ USE_INDEX_MERGE(t_mix, idx_a, idx_b) */ v_mix FROM t_mix WHERE a = 1 OR b = 2",
        |_| {},
    )
    .unwrap();
    assert_eq!(plan.schema().len(), 1);
    let im = find_index_merge(&*plan).expect("expected PhysicalIndexMergeReader");
    let cols = leaf_scan_col_names(&**im.table_plan.as_ref().unwrap());
    assert!(cols.contains(&"v_mix".to_owned()));
    assert!(cols.contains(&"a".to_owned()));
    assert!(cols.contains(&"s".to_owned()));
}

#[test]
fn projection_and_filter_expressions_referencing_virtual_columns() {
    // Expressions in SELECT projection, WHERE predicate (root_task_conds), and ORDER BY + LIMIT
    // referencing virtual and stored generated columns must rewrite, expand, prune, and resolve
    // indices cleanly.
    let plan = plan_sql(
        "SELECT v_mix + 10, v_chain * 2, s - 1 FROM t_mix WHERE v_mix > 3 ORDER BY v_mix LIMIT 2",
        |_| {},
    )
    .unwrap();
    assert_eq!(plan.schema().len(), 3);
    let tr = find_table_reader(&*plan).expect("expected PhysicalTableReader");
    let cols = leaf_scan_col_names(&**tr.table_plan.as_ref().unwrap());
    assert!(cols.contains(&"v_mix".to_owned()));
    assert!(cols.contains(&"v_chain".to_owned()));
    assert!(cols.contains(&"a".to_owned()));
    assert!(cols.contains(&"s".to_owned()));
    assert!(
        !cols.contains(&"b".to_owned()) && !cols.contains(&"v_idx".to_owned()),
        "unused columns must stay pruned: {cols:?}"
    );
}

#[test]
fn double_converted_cop_task_matches_go_explain_projection_above_topn() {
    // Regression test for #1519 review (D10.1 spec §5 item 1):
    // When `FindBestTask` converts a shared `CopTask` with virtual columns more than once, Go's
    // in-place `ExpandVirtualColumn` (`task_base.go:355-374`) skips adding a duplicate extra
    // `PhysicalProjection` on the 2nd conversion. For both chained (`v_chain`) and single-level
    // (`v_mix`) virtual columns, `SELECT * FROM (SELECT v FROM t_mix ORDER BY v LIMIT 3) x ORDER BY v`
    // must match Go v8.5.8's plan shape: `Projection -> TopN -> TableReader -> TableFullScan`
    // (NOT `TopN -> Projection -> TableReader`).
    for sql in [
        "SELECT * FROM (SELECT v_chain FROM t_mix ORDER BY v_chain LIMIT 3) x ORDER BY v_chain",
        "SELECT * FROM (SELECT v_mix FROM t_mix ORDER BY v_mix LIMIT 3) x ORDER BY v_mix",
    ] {
        let plan = plan_sql(sql, |_| {}).unwrap();
        assert_eq!(
            plan.tp(),
            "Projection",
            "expected Go v8.5.8 top-level Projection for `{sql}`, got {}",
            plan.tp()
        );
        let child = &plan.children()[0];
        assert_eq!(
            child.tp(),
            "TopN",
            "expected TopN directly below Projection for `{sql}`, got {}",
            child.tp()
        );
        let grand = &child.children()[0];
        assert_eq!(
            grand.tp(),
            "TableReader",
            "expected TableReader directly below TopN (no duplicate inner Projection) for `{sql}`, got {}",
            grand.tp()
        );
        assert_eq!(plan.schema().len(), 1);
    }
}

fn collect_selection_conds(p: &dyn PhysicalPlan, out: &mut Vec<String>) {
    let ev = es::new_eval_context(vec![]);
    if let Some(sel) = p.as_any().downcast_ref::<PhysicalSelection>() {
        for c in &sel.conditions {
            out.push(String::from_utf8_lossy(&c.string_with_ctx(&*ev, "OFF")).into_owned());
        }
    }
    if let Some(tr) = p.as_any().downcast_ref::<PhysicalTableReader>()
        && let Some(tp) = &tr.table_plan
    {
        collect_selection_conds(&**tp, out);
    }
    for c in p.children() {
        collect_selection_conds(&**c, out);
    }
}

#[test]
fn derived_table_dropping_virtual_column_does_not_substitute() {
    // Derived table `d` only projects `(id, a)`, dropping the virtual generated column `_V$_ie_0`
    // (`a + 1`). `try_to_substitute_expr`'s `schema.column_index(col) != -1` check must prevent
    // substituting `a + 1` in the outer Selection, so the plan stays a full scan with
    // `eq(plus(test.t_expr.a, 1), 5)` rather than picking expression index `ie`.
    let plan = plan_sql(
        "SELECT id FROM (SELECT id, a FROM t_expr) d WHERE a + 1 = 5",
        |_| {},
    )
    .unwrap();
    let mut idxs = Vec::new();
    collect_index_scans(&*plan, &mut idxs);
    assert!(
        idxs.is_empty(),
        "derived table dropping virtual column must not substitute into index scan, got {idxs:?}"
    );
    let mut conds = Vec::new();
    collect_selection_conds(&*plan, &mut conds);
    assert!(
        conds.iter().any(|c| c.contains("plus(")),
        "expected unsubstituted `plus(...)` predicate on TableReader Selection, got {conds:?}"
    );
}

#[test]
fn substitute_expression_checks_eval_type_match() {
    // Directly exercise `try_to_substitute_expr`'s `candidate_expr.get_type().eval_type() == tp`
    // guard via `substitute_expression_exported`: construct an unwrapped `eq(a_col, '5')` where
    // LHS is `ETInt` and RHS is `ETString`, with `v_col` present in `schema`. Removing the
    // eval_type check would falsely substitute `a_col` -> `v_col`.
    let mut vars = SessionVars::new(Box::new(DummyGlobals));
    vars.current_db = "test".to_owned();
    let ev = es::new_eval_context(vec![]);
    let expr_ctx = es::new_expr_context(vec![es::with_eval_ctx(ev)]);
    let ctx = PlanCtx::new(&mut vars, expr_ctx);

    let mut int_ft = new_field_type(TypeLonglong);
    int_ft.set_flen(20);
    let a_col = Arc::new(Column {
        unique_id: 1,
        id: 1,
        ret_type: Arc::new(int_ft.clone()),
        orig_name: "test.t.a".to_owned(),
        ..Column::default()
    });
    let v_col = Arc::new(Column {
        unique_id: 2,
        id: 2,
        ret_type: Arc::new(int_ft.clone()),
        orig_name: "test.t.v".to_owned(),
        ..Column::default()
    });
    let a_expr: ExprRef = Arc::new(Expr::Column((*a_col).clone()));
    let schema = new_schema(vec![Arc::clone(&a_col), Arc::clone(&v_col)]);
    let expr_to_column = vec![(Arc::clone(&a_expr), Arc::clone(&v_col))];
    let opt = LogicalOptimizeOp::default();

    // Mismatched eval type: LHS is ETInt, RHS is ETString -> must NOT substitute.
    let str_ft = new_field_type(TypeVarchar);
    let str_const: ExprRef = Arc::new(Expr::Constant(Constant::new(
        new_string_datum("5"),
        str_ft.clone(),
    )));
    let bf_mismatch = EQ_CLASS
        .get_function(&*ctx.expr_ctx, vec![Arc::clone(&a_expr), str_const])
        .unwrap();
    // Construct an uncasted ScalarFunction with raw ETInt + ETString args (mirrors Go's direct
    // SubstituteExpression benchmark/unit input before cast wrapping).
    let mut raw_mismatch = bf_mismatch.clone();
    raw_mismatch.args = vec![
        Arc::clone(&a_expr),
        Arc::new(Expr::Constant(Constant::new(new_string_datum("5"), str_ft))),
    ];
    let mut cond_mismatch: ExprRef = Arc::new(Expr::ScalarFunction(ScalarFunction {
        func_name: CIStr::new(ast::EQ),
        function: raw_mismatch,
        hashcode: Default::default(),
        canonicalhashcode: Default::default(),
    }));
    assert!(
        !substitute_expression_exported(
            &ctx,
            &mut cond_mismatch,
            1,
            "Selection",
            &expr_to_column,
            &schema,
            &opt,
        ),
        "mismatched ETInt vs ETString eval_type must not substitute"
    );

    // Matching eval type: LHS is ETInt, RHS is ETInt -> MUST substitute `a_col` -> `v_col`.
    let int_const: ExprRef = Arc::new(Expr::Constant(Constant::new(new_int_datum(5), int_ft)));
    let bf_match = EQ_CLASS
        .get_function(&*ctx.expr_ctx, vec![Arc::clone(&a_expr), int_const])
        .unwrap();
    let mut cond_match: ExprRef = Arc::new(Expr::ScalarFunction(ScalarFunction {
        func_name: CIStr::new(ast::EQ),
        function: bf_match,
        hashcode: Default::default(),
        canonicalhashcode: Default::default(),
    }));
    assert!(
        substitute_expression_exported(
            &ctx,
            &mut cond_match,
            1,
            "Selection",
            &expr_to_column,
            &schema,
            &opt,
        ),
        "matching ETInt eval_type must substitute"
    );
    let Expr::ScalarFunction(sf) = cond_match.as_ref() else {
        panic!("expected ScalarFunction");
    };
    let Expr::Column(substituted) = sf.get_args()[0].as_ref() else {
        panic!("expected substituted Column");
    };
    assert_eq!(substituted.unique_id, v_col.unique_id);
}
