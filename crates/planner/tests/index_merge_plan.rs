//! Directed unit tests for IndexMerge planner path generation and physical conversion
//! (block `D10.7`, slice `IM1b`, `specs/D10.7-index-merge/spec.md`).

mod govec_plan;

use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_base::mysql::{NotNullFlag, PriKeyFlag, SQLMode, TypeJSON, TypeLong, TypeVarchar};
use tidb_model::{ColumnInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::{FieldType, UnspecifiedLength};
use tidb_parser::{ParseOptions, parse};
use tidb_planner::core::physical_plans::{PhysicalIndexMergeReader, PhysicalTopN};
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

fn str_col(id: i64, offset: isize, name: &str) -> Arc<ColumnInfo> {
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

fn json_col(id: i64, offset: isize, name: &str) -> Arc<ColumnInfo> {
    let mut ft = FieldType::default();
    ft.set_type(TypeJSON);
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

fn mk_idx(id: i64, name: &str, cols: &[(&str, isize)], mv: bool) -> Arc<IndexInfo> {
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
        mv_index: mv,
        ..Default::default()
    })
}

fn make_is() -> Arc<MockIS> {
    // Table `t_mv`: has both normal indexes (ia, ib, ica, icb) AND a multi-valued index (idx_mv).
    let t_mv = Arc::new(TableInfo {
        id: 10,
        name: CIStr::new("t_mv"),
        pk_is_handle: true,
        state: StatePublic,
        columns: Some(vec![
            int_col(1, 0, "id", true),
            int_col(2, 1, "a", false),
            int_col(3, 2, "b", false),
            int_col(4, 3, "c", false),
            str_col(5, 4, "s"),
            json_col(6, 5, "j"),
        ]),
        indices: Some(vec![
            mk_idx(1, "ia", &[("a", 1)], false),
            mk_idx(2, "ib", &[("b", 2)], false),
            mk_idx(3, "ica", &[("c", 3), ("a", 1)], false),
            mk_idx(4, "icb", &[("c", 3), ("b", 2)], false),
            mk_idx(5, "idx_mv", &[("j", 5)], true),
        ]),
        ..Default::default()
    });
    let mut tables = HashMap::new();
    tables.insert(("test".into(), "t_mv".into()), t_mv);
    Arc::new(MockIS { tables })
}

fn plan_sql(sql: &str) -> Result<(Arc<dyn PhysicalPlan>, Vec<String>), Error> {
    collate::set_new_collation_enabled_for_test(true);
    let is = make_is();
    let mut vars = SessionVars::new(Box::new(DummyGlobals));
    vars.current_db = "test".to_owned();
    vars.sql_mode = SQLMode(0).0;
    let mut stmt = parse(sql, &ParseOptions::default())
        .unwrap()
        .stmts
        .pop()
        .unwrap();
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
    let warns: Vec<String> = ctx
        .vars
        .stmt_ctx()
        .get_warnings()
        .into_iter()
        .map(|w| w.err.to_string())
        .collect();
    let OptimizedPlan::Physical(phys) = plan else {
        panic!("expected physical plan");
    };
    Ok((phys, warns))
}

fn find_imr(p: &dyn PhysicalPlan) -> Option<&PhysicalIndexMergeReader> {
    if let Some(imr) = p.as_any().downcast_ref::<PhysicalIndexMergeReader>() {
        return Some(imr);
    }
    for c in p.children() {
        if let Some(imr) = find_imr(&**c) {
            return Some(imr);
        }
    }
    None
}

#[test]
fn mv_index_table_does_not_block_normal_or_queries() {
    // Ordinary OR query on a table that also carries an MVIndex must NOT hit D08.10!
    let (plan, warns) = plan_sql("SELECT * FROM t_mv WHERE a = 1 OR b = 2").unwrap();
    assert!(warns.is_empty(), "warns={warns:?}");
    let imr = find_imr(&*plan).expect("expected PhysicalIndexMergeReader on t_mv");
    assert!(!imr.is_intersection_type);
    assert_eq!(imr.partial_plans.len(), 2);
}

#[test]
fn mv_index_json_predicates_hit_d08_10_boundary() {
    // JSON MVIndex predicates on t_mv stop at predicate-level D08.10 (NOT D10.7).
    for sql in [
        "SELECT * FROM t_mv WHERE 1 MEMBER OF (j)",
        "SELECT * FROM t_mv WHERE JSON_CONTAINS(j, '1')",
        "SELECT * FROM t_mv WHERE JSON_OVERLAPS(j, '[1, 2]')",
    ] {
        let err = plan_sql(sql).expect_err("expected D08.10 boundary");
        assert_eq!(blocked_by(&err), Some("D08.10"), "sql={sql}, err={err}");
    }
}

#[test]
fn or_in_and_removes_covered_top_level_filter() {
    // `c = 1 AND (a = 2 OR b = 3)` uses composite indexes `ica(c, a)` and `icb(c, b)`.
    // Because both partial paths cover `c = 1` in AccessConds, global table Selection is omitted.
    let (plan, warns) = plan_sql(
        "SELECT /*+ USE_INDEX_MERGE(t_mv, ica, icb) */ * FROM t_mv WHERE c = 1 AND (a = 2 OR b = 3)",
    )
    .unwrap();
    assert!(warns.is_empty(), "warns={warns:?}");
    let imr = find_imr(&*plan).expect("expected PhysicalIndexMergeReader");
    assert_eq!(imr.partial_plans.len(), 2);
    assert_eq!(
        imr.table_plans.len(),
        1,
        "global table Selection should be removed when c = 1 is covered by all partial paths"
    );
    assert_eq!(imr.table_plans[0].kind(), PhysicalKind::TableScan);
}

#[test]
fn use_index_merge_hints_and_no_index_merge_and_keep_order_and_limit() {
    // Intersection via USE_INDEX_MERGE
    let (plan, warns) =
        plan_sql("SELECT /*+ USE_INDEX_MERGE(t_mv, ia, ib) */ * FROM t_mv WHERE a = 1 AND b = 2")
            .unwrap();
    assert!(warns.is_empty(), "warns={warns:?}");
    let imr = find_imr(&*plan).expect("expected Intersection IndexMerge");
    assert!(imr.is_intersection_type);
    assert_eq!(imr.partial_plans.len(), 2);

    // NO_INDEX_MERGE disables IndexMerge
    let (plan, warns) =
        plan_sql("SELECT /*+ NO_INDEX_MERGE() */ * FROM t_mv WHERE a = 1 OR b = 2").unwrap();
    assert!(warns.is_empty(), "warns={warns:?}");
    assert!(
        find_imr(&*plan).is_none(),
        "NO_INDEX_MERGE must prevent IndexMerge"
    );

    // KeepOrder DESC with Limit: root Limit sinks directly into IndexMergeReader (`sink_into_index_merge`).
    let (plan, warns) =
        plan_sql("SELECT * FROM t_mv WHERE id = 1 OR a = 2 ORDER BY id DESC LIMIT 5").unwrap();
    assert!(warns.is_empty(), "warns={warns:?}");
    assert_eq!(plan.kind(), PhysicalKind::IndexMergeReader);
    let imr = find_imr(&*plan).expect("expected KeepOrder IndexMerge");
    assert!(imr.keep_order);
    assert_eq!(imr.by_items.len(), 1);
    assert!(imr.by_items[0].desc);
    let pushed_lim = imr
        .pushed_limit
        .as_ref()
        .expect("expected sunk PushedDownLimit");
    assert_eq!(pushed_lim.offset, 0);
    assert_eq!(pushed_lim.count, 5);

    // TopN + AdvisorySortItems: `WHERE a = 1 OR b = 2 ORDER BY b LIMIT 5`
    let (plan, warns) =
        plan_sql("SELECT * FROM t_mv WHERE a = 1 OR b = 2 ORDER BY b LIMIT 5").unwrap();
    assert!(warns.is_empty(), "warns={warns:?}");
    assert_eq!(plan.kind(), PhysicalKind::TopN);
    let top_n = plan.as_any().downcast_ref::<PhysicalTopN>().unwrap();
    assert_eq!(top_n.count, 5);
    assert!(find_imr(&*plan).is_some());
}
