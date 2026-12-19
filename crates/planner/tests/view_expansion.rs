//! Unit, privilege (R29/R30), plan-cache, and optimizer integration tests for general view
//! expansion (`PlanBuilder::build_data_source_from_view`, D09.1).

use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_base::gostd::time::utc;
use tidb_base::mysql::{NotNullFlag, PrivilegeType, SQLMode, SelectPriv, ShowViewPriv, TypeLong};
use tidb_kv::checker::RequestTypeSupportedChecker;
use tidb_kv::kv::{Client, ClientSendOption, Request, Response};
use tidb_model::{ColumnInfo, DBInfo, StatePublic, TableInfo, ViewInfo};
use tidb_parser::auth::UserIdentity;
use tidb_parser::model::{
    AlgorithmUndefined, CIStr, SecurityDefiner, SecurityInvoker, ViewSecurity,
};
use tidb_parser::{ParseOptions, parse};
use tidb_planner::core::plan_cache::{check_prepared_priv, get_plan_from_plan_cache_with_privs};
use tidb_planner::core::plan_cache_instance::new_instance_plan_cache;
use tidb_planner::core::plan_cache_utils::{InfoSchemaLookup, generate_plan_cache_stmt_with_ast};
use tidb_planner::core::planbuilder::{PlanBuilderOptNoExecution, new_plan_builder};
use tidb_planner::core::preprocess::{
    InfoSchemaHandle, PreprocessorReturn, preprocess, with_preprocessor_return,
    with_privilege_manager,
};
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::optimize::{optimize_ast_node, optimize_ast_node_with_visit_infos};
use tidb_planner::planctx::{PlanCtx, SessionPlanCtx};
use tidb_privilege::{
    ColumnsPrivRecord, Handle, MySQLPrivilege, PrivilegeManagerRef, TablesPrivRecord,
    UserPrivileges, UserRecord,
};
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::field_type::new_field_type;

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

struct MockIs {
    version: i64,
    tables: Vec<Arc<TableInfo>>,
}

impl MockIs {
    fn new(version: i64, tables: Vec<Arc<TableInfo>>) -> Self {
        Self { version, tables }
    }
}

impl InfoSchemaLookup for MockIs {
    fn schema_meta_version(&self) -> i64 {
        self.version
    }
    fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
        let want_db = match schema.l.as_str() {
            "test" => Some(1),
            "information_schema" => Some(2),
            _ => None,
        };
        if let Some(dbid) = want_db
            && let Some(t) = self
                .tables
                .iter()
                .find(|t| t.dbid == dbid && t.name.l == table.l)
        {
            return Ok(Arc::clone(t));
        }
        Err(tidb_infoschema::error::ErrTableNotExists
            .fast_gen_by_args(tidb_base::go_args![schema.o.clone(), table.o.clone()]))
    }
    fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        Ok(self.tables.iter().find(|t| t.id == id).cloned())
    }
    fn schema_name_by_id(&self, id: i64) -> Option<CIStr> {
        match id {
            1 => Some(CIStr::new("test")),
            2 => Some(CIStr::new("information_schema")),
            _ => None,
        }
    }
    fn schema_by_id(&self, id: i64) -> Option<Arc<DBInfo>> {
        let name = self.schema_name_by_id(id)?;
        Some(Arc::new(DBInfo {
            id,
            name,
            ..Default::default()
        }))
    }
    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(MockIs {
            version: self.version,
            tables: self.tables.clone(),
        })
    }
}

fn int_col(id: i64, offset: isize, name: &str, not_null: bool) -> Arc<ColumnInfo> {
    let mut ft = new_field_type(TypeLong);
    ft.set_flen(11);
    ft.set_charset("binary");
    ft.set_collate("binary");
    if not_null {
        ft.set_flag(NotNullFlag);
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

fn make_table(id: i64, name: &str, cols: Vec<Arc<ColumnInfo>>) -> Arc<TableInfo> {
    Arc::new(TableInfo {
        id,
        dbid: 1,
        name: CIStr::new(name),
        columns: Some(cols),
        state: StatePublic,
        ..Default::default()
    })
}

fn make_view(
    id: i64,
    name: &str,
    col_names: &[&str],
    select_stmt: &str,
    security: ViewSecurity,
    definer_user: &str,
    old_view_cols: Option<&[&str]>,
) -> Arc<TableInfo> {
    let cols = col_names
        .iter()
        .enumerate()
        .map(|(i, n)| int_col((i + 1) as i64, i as isize, n, false))
        .collect();
    Arc::new(TableInfo {
        id,
        dbid: 1,
        name: CIStr::new(name),
        columns: Some(cols),
        state: StatePublic,
        view: Some(Box::new(ViewInfo {
            algorithm: AlgorithmUndefined,
            definer: Some(Box::new(UserIdentity {
                username: definer_user.to_owned(),
                hostname: "%".to_owned(),
                ..Default::default()
            })),
            security,
            select_stmt: select_stmt.to_owned(),
            cols: old_view_cols.map(|xs| xs.iter().map(|s| CIStr::new(s)).collect()),
            ..Default::default()
        })),
        ..Default::default()
    })
}

fn build_is() -> Arc<MockIs> {
    Arc::new(MockIs::new(
        1,
        vec![
            make_table(
                10,
                "t1",
                vec![int_col(1, 0, "a", true), int_col(2, 1, "b", false)],
            ),
            make_table(
                11,
                "t2",
                vec![int_col(1, 0, "a", true), int_col(2, 1, "c", false)],
            ),
            // Standard DEFINER view with column rename.
            make_view(
                20,
                "v_def",
                &["x", "y"],
                "SELECT `test`.`t1`.`a` AS `a`, `test`.`t1`.`b` AS `b` FROM `test`.`t1`",
                SecurityDefiner,
                "definer_ok",
                None,
            ),
            // DEFINER view whose definer lacks privileges on t1.
            make_view(
                21,
                "v_def_bad",
                &["x", "y"],
                "SELECT `test`.`t1`.`a` AS `a`, `test`.`t1`.`b` AS `b` FROM `test`.`t1`",
                SecurityDefiner,
                "definer_no_priv",
                None,
            ),
            // INVOKER view.
            make_view(
                22,
                "v_inv",
                &["x", "y"],
                "SELECT `test`.`t1`.`a` AS `a`, `test`.`t1`.`b` AS `b` FROM `test`.`t1`",
                SecurityInvoker,
                "root",
                None,
            ),
            // Aggregation view (TPC-H Q15 revenue0 shape).
            make_view(
                23,
                "v_agg",
                &["k", "total"],
                "SELECT `test`.`t1`.`a` AS `k`, SUM(`test`.`t1`.`b`) AS `total` FROM `test`.`t1` WHERE `test`.`t1`.`a` > 0 GROUP BY `test`.`t1`.`a`",
                SecurityDefiner,
                "root",
                None,
            ),
            // Nested view v_nested -> v_def -> t1.
            make_view(
                24,
                "v_nested",
                &["nx"],
                "SELECT `test`.`v_def`.`x` AS `nx` FROM `test`.`v_def`",
                SecurityInvoker,
                "root",
                None,
            ),
            // Recursive cycle: v_rec1 -> v_rec2 -> v_rec1.
            make_view(
                25,
                "v_rec1",
                &["a"],
                "SELECT `a` FROM `test`.`v_rec2`",
                SecurityDefiner,
                "root",
                None,
            ),
            make_view(
                26,
                "v_rec2",
                &["a"],
                "SELECT `a` FROM `test`.`v_rec1`",
                SecurityDefiner,
                "root",
                None,
            ),
            // Broken view: references dropped table.
            make_view(
                27,
                "v_broken_tbl",
                &["a"],
                "SELECT `a` FROM `test`.`dropped_tbl`",
                SecurityDefiner,
                "definer_ok",
                None,
            ),
            // Broken view: column count mismatch (view declares 1 col, select returns 2).
            make_view(
                28,
                "v_col_mismatch",
                &["only_one"],
                "SELECT `test`.`t1`.`a`, `test`.`t1`.`b` FROM `test`.`t1`",
                SecurityDefiner,
                "root",
                None,
            ),
            // View with UNION (set operation, D09.5).
            make_view(
                29,
                "v_union",
                &["a"],
                "SELECT `a` FROM `test`.`t1` UNION SELECT `a` FROM `test`.`t2`",
                SecurityDefiner,
                "root",
                None,
            ),
            // View with non-recursive CTE (D09.5): materialized inside a view because preprocess
            // does not count CTE consumers inside view definitions (Go issue #56582).
            make_view(
                31,
                "v_cte",
                &["a"],
                "WITH `c` AS (SELECT `a` FROM `test`.`t1`) SELECT `a` FROM `c`",
                SecurityDefiner,
                "root",
                None,
            ),
            // View with recursive CTE (D09.5).
            make_view(
                33,
                "v_cte_recursive",
                &["a"],
                "WITH RECURSIVE `c` AS (SELECT 1 AS `a` UNION ALL SELECT `a` + 1 FROM `c` WHERE `a` < 3) SELECT `a` FROM `c`",
                SecurityDefiner,
                "root",
                None,
            ),
            // View with an inner locking read (SELECT ... FOR UPDATE -> blocked-by:X, the write path).
            make_view(
                34,
                "v_for_update",
                &["a"],
                "SELECT `a` FROM `test`.`t1` FOR UPDATE",
                SecurityDefiner,
                "root",
                None,
            ),
            // Old-format ViewInfo.cols reordering columns by name.
            make_view(
                30,
                "v_old_cols",
                &["b", "a"],
                "SELECT `test`.`t1`.`a` AS `a`, `test`.`t1`.`b` AS `b` FROM `test`.`t1`",
                SecurityDefiner,
                "root",
                Some(&["orig_b", "orig_a"]),
            ),
            // Information_schema.cluster_info mock table + view referencing it (1227 preservation test).
            Arc::new(TableInfo {
                id: 99,
                dbid: 2,
                name: CIStr::new("cluster_load"),
                columns: Some(vec![int_col(1, 0, "status_address", false)]),
                state: StatePublic,
                ..Default::default()
            }),
            make_view(
                31,
                "v_cluster",
                &["addr"],
                "SELECT `information_schema`.`cluster_load`.`status_address` AS `addr` FROM `information_schema`.`cluster_load`",
                SecurityDefiner,
                "root",
                None,
            ),
        ],
    ))
}

fn new_vars(user: Option<UserIdentity>) -> SessionVars {
    let mut vars = SessionVars::new(Box::new(Acc));
    vars.current_db = "test".to_owned();
    vars.user = user;
    vars
}

fn new_expr_ctx() -> Arc<tidb_sessionctx::exprstatic::ExprContext> {
    let ev = es::new_eval_context(vec![
        es::with_type_flags(tidb_types::context::DefaultStmtFlags),
        es::with_sql_mode(SQLMode(0)),
        es::with_location(Some(utc())),
        es::with_current_db("test".to_owned()),
    ]);
    es::new_expr_context(vec![
        es::with_eval_ctx(ev),
        es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
        es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
    ])
}

fn build_priv_handle(definer_has_t1: bool) -> Arc<Handle> {
    let mut mp = MySQLPrivilege::new();
    mp.add_user(UserRecord::new("%", "root", SelectPriv | ShowViewPriv));

    // Definer with SELECT on t1 (toggleable for revocation tests).
    mp.add_user(UserRecord::new("%", "definer_ok", PrivilegeType(0)));
    if definer_has_t1 {
        mp.add_table_priv(TablesPrivRecord::new(
            "definer_ok",
            "%",
            "test",
            "t1",
            SelectPriv,
        ));
    }

    // Definer with NO privileges.
    mp.add_user(UserRecord::new("%", "definer_no_priv", PrivilegeType(0)));

    // Caller with zero privileges.
    mp.add_user(UserRecord::new("%", "u_none", PrivilegeType(0)));

    // Caller with SELECT on v_def, v_def_bad, v_inv, v_nested (NO privilege on t1).
    mp.add_user(UserRecord::new("%", "u_view_only", PrivilegeType(0)));
    for v in ["v_def", "v_def_bad", "v_inv", "v_nested"] {
        mp.add_table_priv(TablesPrivRecord::new(
            "u_view_only",
            "%",
            "test",
            v,
            SelectPriv,
        ));
    }

    // Caller with SELECT on v_def + SHOW VIEW on v_def.
    mp.add_user(UserRecord::new("%", "u_show_view", PrivilegeType(0)));
    mp.add_table_priv(TablesPrivRecord::new(
        "u_show_view",
        "%",
        "test",
        "v_def",
        SelectPriv | ShowViewPriv,
    ));
    mp.add_table_priv(TablesPrivRecord::new(
        "u_show_view",
        "%",
        "test",
        "v_nested",
        SelectPriv | ShowViewPriv,
    ));

    // Caller with SELECT on v_nested + SHOW VIEW on v_nested, but NO SelectPriv on inner v_def.
    mp.add_user(UserRecord::new("%", "u_nested_no_inner", PrivilegeType(0)));
    mp.add_table_priv(TablesPrivRecord::new(
        "u_nested_no_inner",
        "%",
        "test",
        "v_nested",
        SelectPriv | ShowViewPriv,
    ));

    // Caller with column-level SELECT(x) on v_def only.
    mp.add_user(UserRecord::new("%", "u_colx", PrivilegeType(0)));
    mp.add_column_priv(ColumnsPrivRecord::new(
        "u_colx", "%", "test", "v_def", "x", SelectPriv,
    ));

    // Caller with SELECT on t1 ONLY (no privilege on v_inv).
    mp.add_user(UserRecord::new("%", "u_t1_only", PrivilegeType(0)));
    mp.add_table_priv(TablesPrivRecord::new(
        "u_t1_only",
        "%",
        "test",
        "t1",
        SelectPriv,
    ));

    // Caller with SELECT on both v_inv and t1.
    mp.add_user(UserRecord::new("%", "u_inv_and_t1", PrivilegeType(0)));
    mp.add_table_priv(TablesPrivRecord::new(
        "u_inv_and_t1",
        "%",
        "test",
        "v_inv",
        SelectPriv,
    ));
    mp.add_table_priv(TablesPrivRecord::new(
        "u_inv_and_t1",
        "%",
        "test",
        "t1",
        SelectPriv,
    ));

    Arc::new(Handle::new(mp))
}

fn plan_sql(
    user: Option<&str>,
    sql: &str,
    in_explain: bool,
    priv_handle: Option<Arc<Handle>>,
) -> Result<
    (
        tidb_planner::PhysicalPlanRef,
        tidb_types::field_name::NameSlice,
    ),
    Error,
> {
    let tables = build_is();
    let is_dyn: Arc<dyn InfoSchemaLookup> = Arc::clone(&tables) as Arc<dyn InfoSchemaLookup>;
    let out = parse(sql, &ParseOptions::default()).unwrap_or_else(|e| panic!("parse {sql}: {e}"));
    let mut stmt = out.stmts.into_iter().next().unwrap();
    let mut vars = new_vars(user.map(|u| UserIdentity {
        username: u.to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    }));
    if in_explain {
        vars.stmt_ctx_mut().in_explain_stmt = true;
    }
    let pm: Option<PrivilegeManagerRef> = match (user, priv_handle) {
        (Some(u), Some(h)) => Some(Arc::new(UserPrivileges::new(u, "%", h))),
        _ => None,
    };
    let mut node_w = new_node_w(&mut stmt);
    node_w.set_text(sql);
    let mut opts = vec![with_preprocessor_return(PreprocessorReturn {
        info_schema: Some(InfoSchemaHandle(Arc::clone(&is_dyn))),
        ..Default::default()
    })];
    if let Some(pm_ref) = &pm {
        opts.push(with_privilege_manager(Arc::clone(pm_ref)));
    }
    let (_, res) = preprocess(&mut vars, &mut node_w, opts);
    res?;
    let parts = SessionPlanCtx {
        expr_ctx: new_expr_ctx(),
        refresh_expr_ctx: None,
        client: Some(Arc::new(MockClient)),
        has_dirty_content: Some(Arc::new(|_| false)),
        advise_txn_warmup: None,
        domain_info_schema: Some(Arc::clone(&is_dyn)),
        instance_plan_cache: None,
        privilege_manager: pm,
        session_manager: None,
        domain_accessor: None,
        stats_handle: None,
        eval_subquery_first_row: None,
        plan_cache_stale_read: None,
    };
    optimize_ast_node(&parts, &mut vars, &mut node_w, &*is_dyn)
}

#[test]
fn view_expansion_renames_columns_joins_aggregates_and_nested_views() {
    // Column rename & alias on DEFINER view.
    let (_p, names) = plan_sql(None, "SELECT * FROM v_def", false, None).unwrap();
    let col_names: Vec<&str> = names.iter().map(|n| n.col_name.o.as_str()).collect();
    assert_eq!(col_names, vec!["x", "y"]);
    assert_eq!(names[0].tbl_name.o, "v_def");
    assert_eq!(names[0].orig_col_name.o, "a");

    // View alias overrides TblName.
    let (_p, names) = plan_sql(
        None,
        "SELECT r.x, r.y FROM v_def AS r WHERE r.x > 5",
        false,
        None,
    )
    .unwrap();
    assert_eq!(names[0].col_name.o, "x");
    assert_eq!(names[0].tbl_name.o, "r");

    // Aggregation view joined with base table (TPC-H Q15 revenue0 shape).
    let (_p, names) = plan_sql(
        None,
        "SELECT t2.a, v_agg.total FROM t2 JOIN v_agg ON t2.a = v_agg.k ORDER BY t2.a",
        false,
        None,
    )
    .unwrap();
    let col_names: Vec<&str> = names.iter().map(|n| n.col_name.o.as_str()).collect();
    assert_eq!(col_names, vec!["a", "total"]);

    // Nested view v_nested -> v_def -> t1.
    let (_p, names) = plan_sql(None, "SELECT nx FROM v_nested WHERE nx = 1", false, None).unwrap();
    assert_eq!(names.len(), 1);
    assert_eq!(names[0].col_name.o, "nx");
    assert_eq!(names[0].tbl_name.o, "v_nested");

    // Old-format ViewInfo.cols reorders columns by column name and sets OrigColName.
    let (_p, names) = plan_sql(None, "SELECT * FROM v_old_cols", false, None).unwrap();
    assert_eq!(
        names
            .iter()
            .map(|n| (n.col_name.o.as_str(), n.orig_col_name.o.as_str()))
            .collect::<Vec<_>>(),
        vec![("b", "orig_b"), ("a", "orig_a")]
    );
}

#[test]
fn view_errors_recursive_broken_mismatch_and_unported_boundary() {
    // Recursive view cycle returns 1462 ErrViewRecursive.
    let err = plan_sql(None, "SELECT * FROM v_rec1", false, None).unwrap_err();
    assert_eq!(err.code(), 1462, "{err}");

    // Broken underlying table returns 1356 ErrViewInvalid.
    let err = plan_sql(None, "SELECT * FROM v_broken_tbl", false, None).unwrap_err();
    assert_eq!(err.code(), 1356, "{err}");

    // Column count mismatch returns 1356 ErrViewInvalid.
    let err = plan_sql(None, "SELECT * FROM v_col_mismatch", false, None).unwrap_err();
    assert_eq!(err.code(), 1356, "{err}");

    // View wrapping UNION now plans cleanly.
    let (p, names) = plan_sql(None, "SELECT * FROM v_union", false, None).unwrap();
    assert_eq!(names.len(), 1);
    assert_eq!(names[0].col_name.l, "a");
    assert_eq!(p.tp(), "HashAgg");

    // View wrapping non-recursive CTE now plans cleanly (materialized PhysicalCTE since
    // consumerCount == 0 inside a view, matching Go issue #56582).
    let (p, names) = plan_sql(None, "SELECT * FROM v_cte", false, None).unwrap();
    assert_eq!(names.len(), 1);
    assert_eq!(names[0].col_name.l, "a");
    assert_eq!(p.tp(), "CTEFullScan");

    // View wrapping recursive CTE now plans cleanly as materialized CTEFullScan.
    let (p, names) = plan_sql(None, "SELECT * FROM v_cte_recursive", false, None).unwrap();
    assert_eq!(names.len(), 1);
    assert_eq!(names[0].col_name.l, "a");
    assert_eq!(p.tp(), "CTEFullScan");

    // An inner locking read (FOR UPDATE, the write path X) must stay blocked-by:X, not ErrViewInvalid.
    let err = plan_sql(None, "SELECT * FROM v_for_update", false, None).unwrap_err();
    assert_eq!(blocked_by(&err), Some("X"), "{err}");
}

#[test]
fn view_privileges_r29_r30_definer_invoker_and_explain() {
    let h = build_priv_handle(true);

    // 1. Zero-privilege caller gets 1142 on v_def, v_def_bad, and v_broken_tbl (NO 1356 oracle!).
    for sql in [
        "SELECT 1 FROM v_def",
        "SELECT COUNT(*) FROM v_def",
        "SELECT x FROM v_def",
        "SELECT 1 FROM v_def_bad",
        "SELECT 1 FROM v_broken_tbl",
        "SELECT 1 FROM v_inv",
    ] {
        let err = plan_sql(Some("u_none"), sql, false, Some(Arc::clone(&h))).unwrap_err();
        assert_eq!(err.code(), 1142, "{sql}: {err}");
    }

    // 2. Caller with SELECT on v_def succeeds even with NO privilege on t1.
    for sql in [
        "SELECT 1 FROM v_def",
        "SELECT COUNT(*) FROM v_def",
        "SELECT x, y FROM v_def",
    ] {
        plan_sql(Some("u_view_only"), sql, false, Some(Arc::clone(&h)))
            .unwrap_or_else(|e| panic!("{sql} should succeed: {e}"));
    }

    // 3. Caller with SELECT on v_def_bad gets 1356 because definer lacks privilege on t1.
    let err = plan_sql(
        Some("u_view_only"),
        "SELECT x FROM v_def_bad",
        false,
        Some(Arc::clone(&h)),
    )
    .unwrap_err();
    assert_eq!(err.code(), 1356, "{err}");

    // 4. Column-level SELECT(x) on v_def allows `SELECT x` and `SELECT 1`, denies `SELECT y` (1143).
    plan_sql(
        Some("u_colx"),
        "SELECT x FROM v_def",
        false,
        Some(Arc::clone(&h)),
    )
    .unwrap();
    plan_sql(
        Some("u_colx"),
        "SELECT 1 FROM v_def",
        false,
        Some(Arc::clone(&h)),
    )
    .unwrap();
    let err = plan_sql(
        Some("u_colx"),
        "SELECT y FROM v_def",
        false,
        Some(Arc::clone(&h)),
    )
    .unwrap_err();
    assert_eq!(err.code(), 1143, "{err}");

    // 5. INVOKER view:
    // - u_t1_only has SELECT on t1 only -> denied on v_inv with 1142.
    let err = plan_sql(
        Some("u_t1_only"),
        "SELECT x FROM v_inv",
        false,
        Some(Arc::clone(&h)),
    )
    .unwrap_err();
    assert_eq!(err.code(), 1142, "{err}");
    // - u_view_only has SELECT on v_inv only -> denied with 1356 (never leaks underlying 't1').
    let err = plan_sql(
        Some("u_view_only"),
        "SELECT 1 FROM v_inv",
        false,
        Some(Arc::clone(&h)),
    )
    .unwrap_err();
    assert_eq!(err.code(), 1356, "{err}");
    // - u_inv_and_t1 has SELECT on both -> succeeds.
    plan_sql(
        Some("u_inv_and_t1"),
        "SELECT x, y FROM v_inv",
        false,
        Some(Arc::clone(&h)),
    )
    .unwrap();

    // 6. EXPLAIN on view requires ShowViewPriv (1345 ErrViewNoExplain).
    let err = plan_sql(
        Some("u_view_only"),
        "SELECT x FROM v_def",
        true,
        Some(Arc::clone(&h)),
    )
    .unwrap_err();
    assert_eq!(err.code(), 1345, "{err}");
    plan_sql(
        Some("u_show_view"),
        "SELECT x FROM v_def",
        true,
        Some(Arc::clone(&h)),
    )
    .unwrap();

    // Nested view in EXPLAIN requires SelectPriv on inner view (1345 if missing).
    let err = plan_sql(
        Some("u_nested_no_inner"),
        "SELECT nx FROM v_nested",
        true,
        Some(Arc::clone(&h)),
    )
    .unwrap_err();
    assert_eq!(err.code(), 1345, "{err}");
    plan_sql(
        Some("u_show_view"),
        "SELECT nx FROM v_nested",
        true,
        Some(Arc::clone(&h)),
    )
    .unwrap();
}

#[test]
fn prepared_plan_cache_rechecks_definer_view_privileges_on_revocation() {
    let tables = build_is();
    let is_dyn: Arc<dyn InfoSchemaLookup> = Arc::clone(&tables) as Arc<dyn InfoSchemaLookup>;
    let sql = "SELECT x FROM v_def WHERE x = ?";
    let out = parse(sql, &ParseOptions::default()).unwrap();
    let param_count = out.param_markers;
    let stmt = out.stmts.into_iter().next().unwrap();

    let mut vars = new_vars(Some(UserIdentity {
        username: "u_view_only".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    }));
    let h_ok = build_priv_handle(true);
    let pm_ok: PrivilegeManagerRef = Arc::new(UserPrivileges::new("u_view_only", "%", h_ok));
    let ev = es::new_eval_context(vec![
        es::with_type_flags(tidb_types::context::DefaultStmtFlags),
        es::with_sql_mode(SQLMode(0)),
        es::with_location(Some(utc())),
        es::with_current_db("test".to_owned()),
        es::with_param_list(&[tidb_types::datum::Datum::default()]),
    ]);
    let expr_ctx = es::new_expr_context(vec![
        es::with_eval_ctx(ev),
        es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
        es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
    ]);
    let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
    ctx.client = Some(Arc::new(MockClient));
    ctx.has_dirty_content = Some(Arc::new(|_| false));
    ctx.privilege_manager = Some(Arc::clone(&pm_ok));

    let (prep_stmt, built_info, _) = generate_plan_cache_stmt_with_ast(
        &mut ctx,
        true,
        sql,
        stmt,
        param_count,
        &*is_dyn,
        Some(&*is_dyn),
    )
    .unwrap();
    assert_eq!(built_info.unwrap().output_names[0].col_name.o, "x");
    assert_eq!(prep_stmt.definer_visit_infos.len(), 1);

    // Still passes while definer holds SELECT on t1.
    check_prepared_priv(ctx.vars, &*is_dyn, Some(&*pm_ok), &prep_stmt).unwrap();

    // After revoking definer_ok's SELECT on t1, cached EXECUTE check fails with 1356.
    let h_revoked = build_priv_handle(false);
    let pm_revoked: PrivilegeManagerRef =
        Arc::new(UserPrivileges::new("u_view_only", "%", h_revoked));
    let err = check_prepared_priv(ctx.vars, &*is_dyn, Some(&*pm_revoked), &prep_stmt).unwrap_err();
    assert_eq!(err.code(), 1356, "{err}");
}

#[test]
fn direct_build_data_source_from_view_for_show_columns_schema_lookup() {
    // Matches Go's `tryFillViewColumnType` (`pkg/executor/show.go:2626-2633`).
    let tables = build_is();
    let is_dyn: Arc<dyn InfoSchemaLookup> = Arc::clone(&tables) as Arc<dyn InfoSchemaLookup>;
    let view_info = is_dyn
        .table_by_name(&CIStr::new("test"), &CIStr::new("v_agg"))
        .unwrap();

    let mut vars = new_vars(None);
    let ev = es::new_eval_context(vec![
        es::with_type_flags(tidb_types::context::DefaultStmtFlags),
        es::with_sql_mode(SQLMode(0)),
        es::with_location(Some(utc())),
        es::with_current_db("test".to_owned()),
        es::with_param_list(&[tidb_types::datum::Datum::default()]),
    ]);
    let expr_ctx = es::new_expr_context(vec![
        es::with_eval_ctx(ev),
        es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
        es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
    ]);
    let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
    ctx.client = Some(Arc::new(MockClient));
    ctx.has_dirty_content = Some(Arc::new(|_| false));
    let mut builder = new_plan_builder(&[&PlanBuilderOptNoExecution]);
    let _ = builder.init(ctx.vars, Some(InfoSchemaHandle(Arc::clone(&is_dyn))), None);
    let plan_id = builder
        .build_data_source_from_view(
            &mut ctx,
            CIStr::new("test"),
            view_info,
            HashMap::new(),
            HashMap::new(),
        )
        .unwrap();

    let schema = ctx.arena.get(plan_id).schema(&ctx.arena);
    let names = ctx.arena.get(plan_id).output_names(&ctx.arena);
    assert_eq!(schema.len(), 2);
    assert_eq!(names[0].col_name.o, "k");
    assert_eq!(names[1].col_name.o, "total");
    assert_eq!(names[0].tbl_name.o, "v_agg");
    assert_eq!(schema.columns[0].ret_type.get_type(), TypeLong);
}

#[test]
fn prepared_plan_cache_refreshes_definer_privileges_after_view_redefine() {
    use tidb_sessionctx::context::InstancePlanCache;
    use tidb_sessionctx::stmtctx::new_stmt_ctx;
    use tidb_types::datum::new_int_datum;

    let make_schema = |version: i64, definer: &str, body: &str| -> Arc<dyn InfoSchemaLookup> {
        Arc::new(MockIs::new(
            version,
            vec![
                make_table(
                    10,
                    "t1",
                    vec![int_col(1, 0, "a", true), int_col(2, 1, "b", false)],
                ),
                make_table(
                    11,
                    "t2",
                    vec![int_col(1, 0, "a", true), int_col(2, 1, "c", false)],
                ),
                make_view(
                    40,
                    "v_redef",
                    &["x", "y"],
                    body,
                    SecurityDefiner,
                    definer,
                    None,
                ),
            ],
        ))
    };

    let make_privs = |u1_exists_with_t1: bool, u2_has_t2: bool| -> PrivilegeManagerRef {
        let mut mp = MySQLPrivilege::new();
        mp.add_user(UserRecord::new("%", "u_caller", PrivilegeType(0)));
        mp.add_table_priv(TablesPrivRecord::new(
            "u_caller", "%", "test", "v_redef", SelectPriv,
        ));
        if u1_exists_with_t1 {
            mp.add_user(UserRecord::new("%", "definer_u1", PrivilegeType(0)));
            mp.add_table_priv(TablesPrivRecord::new(
                "definer_u1",
                "%",
                "test",
                "t1",
                SelectPriv,
            ));
        }
        mp.add_user(UserRecord::new("%", "definer_u2", PrivilegeType(0)));
        if u2_has_t2 {
            mp.add_table_priv(TablesPrivRecord::new(
                "definer_u2",
                "%",
                "test",
                "t2",
                SelectPriv,
            ));
        }
        Arc::new(UserPrivileges::new(
            "u_caller",
            "%",
            Arc::new(Handle::new(mp)),
        ))
    };

    let sql = "SELECT x FROM v_redef WHERE x = ?";
    let prepare_at_v1 = |is_v1: &Arc<dyn InfoSchemaLookup>,
                         pm: &PrivilegeManagerRef|
     -> tidb_planner::core::plan_cache_utils::PlanCacheStmt {
        let out = parse(sql, &ParseOptions::default()).unwrap();
        let param_count = out.param_markers;
        let stmt = out.stmts.into_iter().next().unwrap();
        let mut vars = new_vars(Some(UserIdentity {
            username: "u_caller".to_owned(),
            hostname: "%".to_owned(),
            ..Default::default()
        }));
        vars.enable_prepared_plan_cache = true;
        let ev = es::new_eval_context(vec![
            es::with_type_flags(tidb_types::context::DefaultStmtFlags),
            es::with_sql_mode(SQLMode(0)),
            es::with_location(Some(utc())),
            es::with_current_db("test".to_owned()),
            es::with_param_list(&[new_int_datum(1)]),
        ]);
        let expr_ctx = es::new_expr_context(vec![
            es::with_eval_ctx(ev),
            es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
            es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
        ]);
        let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
        ctx.client = Some(Arc::new(MockClient));
        ctx.has_dirty_content = Some(Arc::new(|_| false));
        ctx.privilege_manager = Some(Arc::clone(pm));
        let (prep_stmt, _, _) = generate_plan_cache_stmt_with_ast(
            &mut ctx,
            true,
            sql,
            stmt,
            param_count,
            &**is_v1,
            Some(&**is_v1),
        )
        .unwrap();
        prep_stmt
    };

    let cache: Arc<dyn InstancePlanCache> = Arc::new(new_instance_plan_cache(64 << 20, 64 << 20));
    let exec_once = |vars: &mut SessionVars,
                     prep: &mut tidb_planner::core::plan_cache_utils::PlanCacheStmt,
                     is: &Arc<dyn InfoSchemaLookup>,
                     pm: &PrivilegeManagerRef,
                     param: i64|
     -> Result<bool, Error> {
        let params = [new_int_datum(param)];
        let ev = es::new_eval_context(vec![
            es::with_type_flags(tidb_types::context::DefaultStmtFlags),
            es::with_sql_mode(SQLMode(0)),
            es::with_location(Some(utc())),
            es::with_current_db("test".to_owned()),
            es::with_param_list(&params),
        ]);
        let expr_ctx = es::new_expr_context(vec![
            es::with_eval_ctx(ev),
            es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
            es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
        ]);
        let parts = SessionPlanCtx {
            expr_ctx,
            refresh_expr_ctx: None,
            client: Some(Arc::new(MockClient)),
            has_dirty_content: Some(Arc::new(|_| false)),
            advise_txn_warmup: None,
            domain_info_schema: Some(Arc::clone(is)),
            instance_plan_cache: Some(Arc::clone(&cache)),
            privilege_manager: Some(Arc::clone(pm)),
            session_manager: None,
            domain_accessor: None,
            stats_handle: None,
            eval_subquery_first_row: None,
            plan_cache_stale_read: None,
        };
        vars.set_stmt_ctx(Arc::new(new_stmt_ctx()));
        let param_exprs = tidb_planner::core::plan_cache::datums_to_const_exprs(&params);
        let _ = get_plan_from_plan_cache_with_privs(
            &parts,
            vars,
            false,
            &**is,
            Some(&**is),
            prep,
            &param_exprs,
            &mut |v, n, is_ref| optimize_ast_node_with_visit_infos(&parts, v, n, is_ref),
        )?;
        Ok(vars.found_in_plan_cache)
    };

    // Schema v1: v_redef -> t1 with definer_u1.
    let is_v1 = make_schema(
        1,
        "definer_u1",
        "SELECT `test`.`t1`.`a` AS `a`, `test`.`t1`.`b` AS `b` FROM `test`.`t1`",
    );
    let pm_v1 = make_privs(true, true);
    let mut prep_a = prepare_at_v1(&is_v1, &pm_v1);
    let mut prep_b = prepare_at_v1(&is_v1, &pm_v1);
    assert_eq!(prep_a.definer_visit_infos.len(), 1);
    assert_eq!(
        prep_a.definer_visit_infos[0]
            .definer
            .as_ref()
            .unwrap()
            .username,
        "definer_u1"
    );

    let mut vars_a = new_vars(Some(UserIdentity {
        username: "u_caller".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    }));
    vars_a.enable_prepared_plan_cache = true;

    // Warm v1 cache: miss then hit.
    assert!(!exec_once(&mut vars_a, &mut prep_a, &is_v1, &pm_v1, 1).unwrap());
    assert!(exec_once(&mut vars_a, &mut prep_a, &is_v1, &pm_v1, 2).unwrap());

    // Schema v2: CREATE OR REPLACE DEFINER=definer_u2 VIEW v_redef AS SELECT ... FROM t2,
    // and DROP USER definer_u1 (definer_u1 no longer exists / has no privilege on t1).
    let is_v2 = make_schema(
        2,
        "definer_u2",
        "SELECT `test`.`t2`.`a` AS `a`, `test`.`t2`.`c` AS `c` FROM `test`.`t2`",
    );
    let pm_v2_ok = make_privs(false, true);

    // 1. Redefine-then-hit: first EXECUTE rebuilds at v2 with definer_u2/t2 (cache miss),
    // second EXECUTE hits the v2 cached plan and succeeds (no stale definer_u1 1356).
    assert!(!exec_once(&mut vars_a, &mut prep_a, &is_v2, &pm_v2_ok, 3).unwrap());
    assert_eq!(prep_a.definer_visit_infos.len(), 1);
    assert_eq!(
        prep_a.definer_visit_infos[0]
            .definer
            .as_ref()
            .unwrap()
            .username,
        "definer_u2"
    );
    assert_eq!(prep_a.definer_visit_infos[0].visit_infos[0].table, "t2");
    assert!(exec_once(&mut vars_a, &mut prep_a, &is_v2, &pm_v2_ok, 4).unwrap());

    // 2. Redefine-then-revoke-then-hit: revoke SELECT on t2 from definer_u2; cached EXECUTE fails
    // with 1356 ErrViewInvalid.
    let pm_v2_revoked = make_privs(false, false);
    let err = exec_once(&mut vars_a, &mut prep_a, &is_v2, &pm_v2_revoked, 5).unwrap_err();
    assert_eq!(err.code(), 1356, "{err}");

    // 3. Cross-session hit after redefine: prep_b was prepared at v1 (still holds old schema v1
    // metadata), hits Session A's cached v2 entry directly in InstancePlanCache, and must enforce
    // definer_u2/t2 (succeed when granted, fail 1356 when revoked).
    let mut vars_b = new_vars(Some(UserIdentity {
        username: "u_caller".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    }));
    vars_b.enable_prepared_plan_cache = true;
    let err = exec_once(&mut vars_b, &mut prep_b, &is_v2, &pm_v2_revoked, 6).unwrap_err();
    assert_eq!(err.code(), 1356, "{err}");
    assert!(exec_once(&mut vars_b, &mut prep_b, &is_v2, &pm_v2_ok, 7).unwrap());
    assert_eq!(prep_b.definer_visit_infos.len(), 1);
    assert_eq!(
        prep_b.definer_visit_infos[0]
            .definer
            .as_ref()
            .unwrap()
            .username,
        "definer_u2"
    );
}

#[test]
fn direct_build_data_source_from_view_skip_select_priv_for_show_columns() {
    let tables = build_is();
    let is_dyn: Arc<dyn InfoSchemaLookup> = Arc::clone(&tables) as Arc<dyn InfoSchemaLookup>;
    let view_ok = is_dyn
        .table_by_name(&CIStr::new("test"), &CIStr::new("v_def"))
        .unwrap();
    let view_bad = is_dyn
        .table_by_name(&CIStr::new("test"), &CIStr::new("v_def_bad"))
        .unwrap();

    // Caller has ONLY ShowViewPriv on v_def and v_def_bad (NO SelectPriv).
    let mut mp = MySQLPrivilege::new();
    mp.add_user(UserRecord::new("%", "definer_ok", PrivilegeType(0)));
    mp.add_table_priv(TablesPrivRecord::new(
        "definer_ok",
        "%",
        "test",
        "t1",
        SelectPriv,
    ));
    mp.add_user(UserRecord::new("%", "definer_no_priv", PrivilegeType(0)));
    mp.add_user(UserRecord::new("%", "u_show_only", PrivilegeType(0)));
    for v in ["v_def", "v_def_bad"] {
        mp.add_table_priv(TablesPrivRecord::new(
            "u_show_only",
            "%",
            "test",
            v,
            ShowViewPriv,
        ));
    }
    let pm: PrivilegeManagerRef = Arc::new(UserPrivileges::new(
        "u_show_only",
        "%",
        Arc::new(Handle::new(mp)),
    ));

    let run = |view_info: Arc<TableInfo>, skip_select_priv: bool| -> Result<Vec<String>, Error> {
        let mut vars = new_vars(Some(UserIdentity {
            username: "u_show_only".to_owned(),
            hostname: "%".to_owned(),
            ..Default::default()
        }));
        let mut ctx = PlanCtx::new(&mut vars, new_expr_ctx());
        ctx.client = Some(Arc::new(MockClient));
        ctx.has_dirty_content = Some(Arc::new(|_| false));
        ctx.privilege_manager = Some(Arc::clone(&pm));
        let mut builder = new_plan_builder(&[&PlanBuilderOptNoExecution]);
        let _ = builder.init(ctx.vars, Some(InfoSchemaHandle(Arc::clone(&is_dyn))), None);
        builder.skip_view_select_priv_check = skip_select_priv;
        let plan_id = builder.build_data_source_from_view(
            &mut ctx,
            CIStr::new("test"),
            view_info,
            HashMap::new(),
            HashMap::new(),
        )?;
        Ok(ctx
            .arena
            .get(plan_id)
            .output_names(&ctx.arena)
            .iter()
            .map(|n| n.col_name.o.clone())
            .collect())
    };

    // Without opt-out: denied with 1142 before expanding the view.
    let err = run(Arc::clone(&view_ok), false).unwrap_err();
    assert_eq!(err.code(), 1142, "{err}");

    // With opt-out (SHOW COLUMNS caller already checked ShowViewPriv): succeeds on v_def,
    // and still rejects v_def_bad with 1356 when the definer lacks inner-table privileges.
    assert_eq!(run(view_ok, true).unwrap(), vec!["x", "y"]);
    let err = run(view_bad, true).unwrap_err();
    assert_eq!(err.code(), 1356, "{err}");
}

#[test]
fn view_over_cluster_table_plans_and_defers_process_priv_to_execution() {
    // Caller has SELECT on v_cluster, NO ProcessPriv. With all 6 CLUSTER_* diagnostic tables
    // ported (CSD6 + CSD7a), Go v8.5.8 defers PROCESS privilege enforcement to the execution-time
    // retriever (`clusterServerInfoRetriever.retrieve`) rather than failing at plan time, so
    // planning `SELECT addr FROM v_cluster` succeeds (allowing `EXPLAIN` and `LIMIT 0` parity).
    let mut mp = MySQLPrivilege::new();
    mp.add_user(UserRecord::new("%", "root", SelectPriv | ShowViewPriv));
    mp.add_user(UserRecord::new("%", "u_cluster_view", PrivilegeType(0)));
    mp.add_table_priv(TablesPrivRecord::new(
        "u_cluster_view",
        "%",
        "test",
        "v_cluster",
        SelectPriv,
    ));
    let h = Arc::new(Handle::new(mp));

    let plan = plan_sql(
        Some("u_cluster_view"),
        "SELECT addr FROM v_cluster",
        false,
        Some(h),
    )
    .expect("view over ported information_schema.cluster_load must plan without plan-time 1227");
    let _ = plan;
}
