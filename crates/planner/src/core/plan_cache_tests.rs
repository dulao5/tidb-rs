//! Tests of the plan cache's miss path (`plan_cache.rs`), `GeneratePlanCacheStmtWithAST`
//! and `isPlanCacheable` (D13.1; the AST check has govec vectors, `tests/govec_plancache.rs`).

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_base::dbterror::plannererrors::ErrUnsupportedPs;
use tidb_parser::model::CIStr;
use tidb_parser::{ParseOptions, parse};
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::datum::{Datum, new_int_datum, new_string_datum};

use crate::core::plan_cache::get_plan_from_plan_cache;
use crate::core::plan_cache::plan_cache_preprocess;
use crate::core::plan_cache_utils::{
    InfoSchemaLookup, PlanCacheStmt, generate_plan_cache_stmt_with_ast,
};
use crate::core::plan_cacheable_checker::is_plan_cacheable;
use crate::physicalop::BasePhysicalPlan;
use crate::{PhysicalPlan, PhysicalPlanRef, Schema, physical_plan_boilerplate};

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

fn vars() -> SessionVars {
    let mut v = SessionVars::new(Box::new(Acc));
    v.current_db = "test".to_owned();
    // The defaults of the system variables (a session sets them from the sysvar table).
    v.enable_prepared_plan_cache = true;
    v.enable_plan_cache_for_param_limit = true;
    v.enable_plan_cache_for_subquery = true;
    v.plan_cache_max_plan_size = 2 * 1024 * 1024;
    v
}

/// An InfoSchema without tables, at a version.
struct Is(i64);

impl InfoSchemaLookup for Is {
    fn table_by_name(
        &self,
        schema: &CIStr,
        table: &CIStr,
    ) -> Result<Arc<tidb_model::TableInfo>, Error> {
        Err(tidb_base::errors::new(format!(
            "no table {}.{}",
            schema.o, table.o
        )))
    }
    fn table_by_id(&self, _: i64) -> Result<Option<Arc<tidb_model::TableInfo>>, Error> {
        Ok(None)
    }
    fn schema_name_by_id(&self, _: i64) -> Option<CIStr> {
        None
    }
    fn schema_meta_version(&self) -> i64 {
        self.0
    }
    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(Is(self.0))
    }
}

#[derive(Clone)]
struct Dual {
    base: BasePhysicalPlan,
    schema: Schema,
}

impl PhysicalPlan for Dual {
    physical_plan_boilerplate!(TableDual);
    fn schema(&self) -> &Schema {
        &self.schema
    }
    fn set_schema(&mut self, schema: Schema) {
        self.schema = schema;
    }
}

fn dual() -> PhysicalPlanRef {
    Arc::new(Dual {
        base: BasePhysicalPlan::default(),
        schema: Schema::default(),
    })
}

/// A prepared `sql` as `GeneratePlanCacheStmtWithAST` would build it (the plan builder
/// returns no plan yet, so the fields are set here).
fn stmt(sql: &str, params: Vec<usize>, version: i64) -> PlanCacheStmt {
    let mut s = PlanCacheStmt::default();
    s.prepared_ast.stmt = Box::new(
        parse(sql, &ParseOptions::default())
            .unwrap()
            .stmts
            .remove(0),
    );
    s.prepared_ast.stmt_type = "Select".to_owned();
    s.params = params;
    s.schema_version = version;
    s.stmt_text = sql.to_owned();
    s.stmt_raw_bytes = Arc::from(sql.as_bytes());
    s.stmt_cacheable = true;
    s
}

fn warnings(v: &SessionVars) -> Vec<String> {
    v.stmt_ctx()
        .get_warnings()
        .iter()
        .map(|w| String::from_utf8_lossy(&w.err.error()).into_owned())
        .collect()
}

/// The number of parameter markers the parser built for `sql` (`ParseOutput::param_markers`),
/// what PREPARE passes to `generate_plan_cache_stmt_with_ast`.
fn markers(sql: &str) -> usize {
    parse(sql, &ParseOptions::default()).unwrap().param_markers
}

#[test]
fn prepare_builds_the_plan_after_the_cacheability_warning() {
    let mut v = vars();
    let sql = "select @a, ?";
    let st = parse(sql, &ParseOptions::default())
        .unwrap()
        .stmts
        .remove(0);
    // The plan builder runs (with the statement's planning context) and builds the plan
    // with user variable `@a` ported, while marking the prepared statement un-cacheable.
    let (ps, _, param_count) = generate_plan_cache_stmt_with_ast(
        &mut test_parts().plan_ctx(&mut v),
        true,
        sql,
        st,
        markers(sql),
        &Is(1),
        None,
    )
    .unwrap();
    assert!(!ps.stmt_cacheable);
    assert_eq!(param_count, 1);
    assert_eq!(
        warnings(&v),
        ["skip prepared plan-cache: query has user-defined variables is un-cacheable"]
    );
    // Plan cache off: Go records the reason without a warning.
    let mut v = vars();
    v.enable_prepared_plan_cache = false;
    let st = parse(sql, &ParseOptions::default())
        .unwrap()
        .stmts
        .remove(0);
    let (ps, _, param_count) = generate_plan_cache_stmt_with_ast(
        &mut test_parts().plan_ctx(&mut v),
        true,
        sql,
        st,
        markers(sql),
        &Is(1),
        None,
    )
    .unwrap();
    assert!(!ps.stmt_cacheable);
    assert_eq!(param_count, 1);
    assert!(warnings(&v).is_empty());

    // PlanBuilder.Build is called again: a statement it builds gives PREPARE the plan's
    // schema and output names (the column definitions of the prepare response).
    let mut v = vars();
    let sql = "select ?, 1 as b";
    let st = parse(sql, &ParseOptions::default())
        .unwrap()
        .stmts
        .remove(0);
    let (ps, p, param_count) = generate_plan_cache_stmt_with_ast(
        &mut test_parts().plan_ctx(&mut v),
        true,
        sql,
        st,
        markers(sql),
        &Is(1),
        None,
    )
    .unwrap();
    assert_eq!(param_count, 1);
    assert_eq!(ps.params.len(), 1);
    let p = p.expect("the built plan");
    assert_eq!(p.schema.len(), 2);
    let names: Vec<String> = p
        .output_names
        .iter()
        .map(|n| n.col_name.o.clone())
        .collect();
    assert_eq!(names, ["?", "b"]);
}

#[test]
fn execute_checks_the_parameter_count_and_sets_the_values_in_order() {
    use crate::core::plan_cache::datums_to_const_exprs;
    let mut v = vars();
    let ev = tidb_sessionctx::exprstatic::new_eval_context(vec![]);
    let mut s = stmt("select ?, ?", vec![7, 10], 1);
    let e = plan_cache_preprocess(
        &mut v,
        ev.as_ref(),
        false,
        &Is(1),
        None,
        None,
        None,
        &mut s,
        &datums_to_const_exprs(&[new_int_datum(1)]),
        None,
    )
    .unwrap_err();
    assert_eq!(e.code(), 8112, "{e}"); // ErrWrongParamCount
    plan_cache_preprocess(
        &mut v,
        ev.as_ref(),
        false,
        &Is(1),
        None,
        None,
        None,
        &mut s,
        &datums_to_const_exprs(&[new_int_datum(1), new_string_datum("a")]),
        None,
    )
    .unwrap();
    let vals = v.state.plan_cache_params.lock().all_param_values().to_vec();
    assert_eq!(vals.len(), 2);
    assert_eq!(vals[0].get_int64(), 1);
    assert_eq!(vals[1].get_string(), b"a");
    assert_eq!(v.stmt_ctx().stmt_type(), "Select");
}

/// A schema change between PREPARE and EXECUTE: the statement is preprocessed again (Go's
/// `planCachePreprocess` step 4), the cached point get executor is dropped and the version
/// updated; a preprocess error becomes `ErrSchemaChanged`.
#[test]
fn execute_after_a_schema_change_preprocesses_again() {
    use crate::core::plan_cache::datums_to_const_exprs;
    let mut v = vars();
    let ev = tidb_sessionctx::exprstatic::new_eval_context(vec![]);
    let mut s = stmt("select ?", vec![7], 1);
    s.point_get.executor = Some(Box::new(1u8));
    let ctx_before = Arc::clone(&s.resolve_ctx);
    plan_cache_preprocess(
        &mut v,
        ev.as_ref(),
        false,
        &Is(2),
        None,
        None,
        None,
        &mut s,
        &datums_to_const_exprs(&[Datum::default()]),
        None,
    )
    .unwrap();
    assert_eq!(s.schema_version, 2);
    assert!(s.point_get.executor.is_none());
    assert!(!Arc::ptr_eq(&ctx_before, &s.resolve_ctx));
    // Same version: nothing is redone.
    s.point_get.executor = Some(Box::new(1u8));
    plan_cache_preprocess(
        &mut v,
        ev.as_ref(),
        false,
        &Is(2),
        None,
        None,
        None,
        &mut s,
        &datums_to_const_exprs(&[Datum::default()]),
        None,
    )
    .unwrap();
    assert!(s.point_get.executor.is_some());

    let mut s = stmt("select * from (select 1) a, (select 2) a", vec![], 1);
    let e = plan_cache_preprocess(
        &mut v,
        ev.as_ref(),
        false,
        &Is(2),
        None,
        None,
        None,
        &mut s,
        &[],
        None,
    )
    .unwrap_err();
    assert_eq!(e.code(), 8113, "{e}");
    assert_eq!(
        String::from_utf8_lossy(&e.get_msg()),
        "Schema change caused error: [planner:1066]Not unique table/alias: 'a'"
    );
}

/// The miss path: the plan cache is used for the statement (`UseCache`), the optimizer is
/// called with `InPreparedPlanBuilding`, `isPlanCacheable` decides, and nothing is cached
/// (`FoundInPlanCache` stays false).
#[test]
fn miss_path_checks_the_new_plan() {
    let mut v = vars();
    let mut s = stmt("select ?", vec![7], 1);
    let mut calls = 0;
    let (p, _) = get_plan_from_plan_cache(
        &test_parts(),
        &mut v,
        false,
        &Is(1),
        None,
        &mut s,
        &crate::core::plan_cache::datums_to_const_exprs(&[new_int_datum(1)]),
        &mut |v, _, _| {
            calls += 1;
            assert!(v.stmt_ctx().in_prepared_plan_building);
            Ok((dual(), tidb_types::field_name::NameSlice::new()))
        },
    )
    .unwrap();
    assert_eq!(calls, 1);
    assert_eq!(p.kind(), crate::PhysicalKind::TableDual);
    assert!(!v.stmt_ctx().in_prepared_plan_building);
    assert!(!v.found_in_plan_cache);
    // A table dual with parameters is not cacheable (Go's reason, as the warning).
    assert!(!v.stmt_ctx().plan_cache_tracker.use_cache());
    assert_eq!(
        warnings(&v),
        ["skip prepared plan-cache: get a TableDual plan"]
    );

    // The reason recorded at PREPARE is reported at every EXECUTE.
    let mut v = vars();
    let mut s = stmt("select 1", vec![], 1);
    s.stmt_cacheable = false;
    s.uncacheable_reason = "query has 'version' is un-cacheable".to_owned();
    get_plan_from_plan_cache(
        &test_parts(),
        &mut v,
        false,
        &Is(1),
        None,
        &mut s,
        &[],
        &mut |_, _, _| Ok((dual(), tidb_types::field_name::NameSlice::new())),
    )
    .unwrap();
    assert!(!v.stmt_ctx().plan_cache_tracker.use_cache());
    assert_eq!(
        warnings(&v),
        ["skip prepared plan-cache: query has 'version' is un-cacheable"]
    );

    // The optimizer plans `select 1` through the whole DoOptimize (FindBestTask, D10.2).
    let mut v = vars();
    let mut s = stmt("select 1", vec![], 1);
    get_plan_from_plan_cache(
        &test_parts(),
        &mut v,
        false,
        &Is(1),
        None,
        &mut s,
        &[],
        &mut |vars, node, is| crate::optimize::optimize_ast_node(&test_parts(), vars, node, is),
    )
    .unwrap();
}

#[test]
fn is_plan_cacheable_switches_and_size() {
    let mut v = vars();
    let p = dual();
    assert_eq!(
        is_plan_cacheable(&v, &p, 0, 0, false).unwrap(),
        (true, String::new())
    );
    v.enable_plan_cache_for_param_limit = false;
    assert_eq!(
        is_plan_cacheable(&v, &p, 0, 1, false).unwrap().1,
        "the switch 'tidb_enable_plan_cache_for_param_limit' is off"
    );
    v.enable_plan_cache_for_subquery = false;
    assert_eq!(
        is_plan_cacheable(&v, &p, 0, 0, true).unwrap().1,
        "the switch 'tidb_enable_plan_cache_for_subquery' is off"
    );
    v.plan_cache_max_plan_size = 1;
    assert_eq!(
        is_plan_cacheable(&v, &p, 0, 0, false).unwrap().1,
        "plan is too large(decided by the variable @@tidb_plan_cache_max_plan_size)"
    );
    v.plan_cache_max_plan_size = 0;
    assert_eq!(
        is_plan_cacheable(&v, &p, 1, 0, false).unwrap().1,
        "get a TableDual plan"
    );
}

// ---------------------------------------------------------------- metadata lock

/// An InfoSchema with one table `test.t` (ID 10), at a version.
struct OneTable(i64, Arc<tidb_model::TableInfo>);

impl InfoSchemaLookup for OneTable {
    fn table_by_name(&self, _: &CIStr, table: &CIStr) -> Result<Arc<tidb_model::TableInfo>, Error> {
        if table.l == self.1.name.l {
            return Ok(Arc::clone(&self.1));
        }
        Err(tidb_base::errors::new("no table"))
    }
    fn table_by_id(&self, id: i64) -> Result<Option<Arc<tidb_model::TableInfo>>, Error> {
        Ok((id == self.1.id).then(|| Arc::clone(&self.1)))
    }
    fn schema_name_by_id(&self, _: i64) -> Option<CIStr> {
        None
    }
    fn schema_meta_version(&self) -> i64 {
        self.0
    }
    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(OneTable(self.0, Arc::clone(&self.1)))
    }
}

fn mdl_table(revision: u64) -> tidb_model::TableInfo {
    let col = |id: i64, name: &str| {
        Arc::new(tidb_model::ColumnInfo {
            id,
            name: CIStr::new(name),
            state: tidb_model::StatePublic,
            ..Default::default()
        })
    };
    tidb_model::TableInfo {
        id: 10,
        name: CIStr::new("t"),
        state: tidb_model::StatePublic,
        revision,
        columns: Some(vec![col(1, "a"), col(2, "b")]),
        indices: Some(vec![Arc::new(tidb_model::IndexInfo {
            id: 1,
            name: CIStr::new("ia"),
            state: tidb_model::StatePublic,
            ..Default::default()
        })]),
        ..Default::default()
    }
}

fn mdl_vars(read_only: bool, in_txn: bool) -> SessionVars {
    let mut v = vars();
    v.state.txn_ctx.enable_mdl = true;
    v.stmt_ctx_mut().is_read_only = read_only;
    v.set_in_txn(in_txn);
    v
}

fn mdl_map(v: &SessionVars) -> Vec<(i64, i64)> {
    let mut m: Vec<_> = v
        .state
        .txn_ctx
        .related_table_for_mdl()
        .map(|m| m.0.lock().iter().map(|(k, v)| (*k, *v)).collect())
        .unwrap_or_default();
    m.sort();
    m
}

/// Go's skip conditions, in Go's order: MDL off, InfoSchema version 0, `tidb_snapshot`,
/// stale read, local temporary table, autocommit read-only statement. The statement's
/// related tables are recorded in every case (Go's `defer`), nothing is registered.
#[test]
fn metadata_lock_skips_as_go() {
    use crate::core::preprocess::try_lock_mdl_and_update_schema_if_necessary as lock;
    let db = CIStr::new("test");
    type Setup = fn(&mut SessionVars, &mut tidb_model::TableInfo) -> i64;
    let cases: Vec<(&str, Setup)> = vec![
        ("MDL off", |v, _| {
            v.state.txn_ctx.enable_mdl = false;
            5
        }),
        ("version 0", |_, _| 0),
        ("tidb_snapshot", |v, _| {
            v.state.snapshot_infoschema = Some(
                tidb_sessionctx::variable::session_state::TxnInfoSchema(std::sync::Arc::new(())),
            );
            5
        }),
        ("stale read", |v, _| {
            v.state.txn_ctx.is_staleness = true;
            5
        }),
        ("local temporary table", |_, t| {
            t.temp_table_type = tidb_model::TempTableLocal;
            5
        }),
        ("autocommit read-only", |v, _| {
            v.stmt_ctx_mut().is_read_only = true;
            5
        }),
    ];
    for (name, setup) in cases {
        let mut v = mdl_vars(false, false);
        let mut ti = mdl_table(1);
        let ver = setup(&mut v, &mut ti);
        let ti = Arc::new(ti);
        let r = lock(
            &mut v,
            &db,
            Arc::clone(&ti),
            &OneTable(ver, Arc::clone(&ti)),
            None,
            None,
        )
        .unwrap();
        assert!(Arc::ptr_eq(&r, &ti), "{name}");
        assert_eq!(mdl_map(&v), vec![], "{name}");
        assert!(v.stmt_ctx().related_table_ids.contains(&10), "{name}");
    }
    // A global temporary table (Go: skipLock): skips MDL map writes, succeeds on plain mock
    // when domain matches, fails with Go's non-blocked "InfoSchema is not
    // SessionExtendedInfoSchema" on a plain non-extended lookup when domain has a newer
    // definition, and attaches into `mdl_tables` when wrapped in `SessionExtendedLookup`.
    let mut g = mdl_table(1);
    g.temp_table_type = tidb_model::TempTableGlobal;
    let g = Arc::new(g);
    let g_is = OneTable(5, Arc::clone(&g));
    let mut v = mdl_vars(false, false);
    let r = lock(&mut v, &db, Arc::clone(&g), &g_is, Some(&g_is), None).unwrap();
    assert!(Arc::ptr_eq(&r, &g));
    assert_eq!(mdl_map(&v), vec![]);
    assert!(v.stmt_ctx().related_table_ids.contains(&10));

    let mut g_newer = mdl_table(1);
    g_newer.temp_table_type = tidb_model::TempTableGlobal;
    g_newer.update_ts = 9;
    let g_newer_arc = Arc::new(g_newer);
    let g_newer_is = OneTable(6, Arc::clone(&g_newer_arc));
    let mut v = mdl_vars(false, false);
    let e = lock(&mut v, &db, Arc::clone(&g), &g_is, Some(&g_newer_is), None).unwrap_err();
    assert_eq!(blocked_by(&e), None);
    assert!(
        e.to_string()
            .contains("InfoSchema is not SessionExtendedInfoSchema"),
        "{e}"
    );
    assert_eq!(mdl_map(&v), vec![]);

    // Wrapped in SessionExtendedLookup: attaches newer definition into mdl_tables without writing
    // MDL, and a second call sees it as already attached (Go line 2106).
    let ext_g_is = crate::core::plan_cache_utils::SessionExtendedLookup::empty(Arc::new(OneTable(
        5,
        Arc::clone(&g),
    )));
    let mut v = mdl_vars(false, false);
    let attached = lock(
        &mut v,
        &db,
        Arc::clone(&g),
        &ext_g_is,
        Some(&g_newer_is),
        None,
    )
    .unwrap();
    assert_eq!(attached.update_ts, 9);
    assert_eq!(mdl_map(&v), vec![]);
    assert_eq!(
        ext_g_is
            .table_by_name(&db, &CIStr::new("t"))
            .unwrap()
            .update_ts,
        9
    );
    // Second call hits "Already attach" instead of failing with ErrTableExists.
    let again = lock(
        &mut v,
        &db,
        Arc::clone(&attached),
        &ext_g_is,
        Some(&g_newer_is),
        None,
    )
    .unwrap();
    assert_eq!(again.update_ts, 9);
}

/// A statement that is not an autocommit read (PREPARE's fresh statement context, a
/// statement of an explicit transaction) registers the table at the domain's version; a
/// table already registered is not looked up again. Without a domain InfoSchema or
/// `DomainAccessor`, the statement returns a non-blocked `"domain not found for ctx"` error
/// and deletes the placeholder 0 (Go's `defer`).
#[test]
fn metadata_lock_registers_at_the_domain_version() {
    use crate::core::preprocess::try_lock_mdl_and_update_schema_if_necessary as lock;
    let db = CIStr::new("test");
    let t = Arc::new(mdl_table(1));
    let is = OneTable(5, Arc::clone(&t));
    for (read_only, in_txn) in [(false, false), (true, true), (false, true)] {
        let mut v = mdl_vars(read_only, in_txn);
        let r = lock(&mut v, &db, Arc::clone(&t), &is, Some(&is), None).unwrap();
        assert!(Arc::ptr_eq(&r, &t));
        assert_eq!(mdl_map(&v), vec![(10, 5)]);
        // Registered already: kept as it is, even if the domain moved on.
        let newer = OneTable(6, Arc::new(mdl_table(2)));
        lock(&mut v, &db, Arc::clone(&t), &is, Some(&newer), None).unwrap();
        assert_eq!(mdl_map(&v), vec![(10, 5)]);
    }
    // Neither domain_is nor domain_accessor: non-blocked error, placeholder 0 removed.
    let mut v = mdl_vars(false, false);
    let e = lock(&mut v, &db, Arc::clone(&t), &is, None, None).unwrap_err();
    assert_eq!(blocked_by(&e), None);
    assert!(e.to_string().contains("domain not found for ctx"), "{e}");
    assert_eq!(mdl_map(&v), vec![]);
    // The domain has a newer definition of the table than the transaction's InfoSchema:
    // on a plain non-extended lookup, returns Go's non-blocked error and cleans up placeholder 0.
    let mut n = mdl_table(1);
    n.update_ts = 9;
    let newer = OneTable(6, Arc::new(n));
    let e = lock(&mut v, &db, Arc::clone(&t), &is, Some(&newer), None).unwrap_err();
    assert_eq!(blocked_by(&e), None);
    assert!(
        e.to_string()
            .contains("InfoSchema is not SessionExtendedInfoSchema"),
        "{e}"
    );
    assert_eq!(mdl_map(&v), vec![]);
    // Wrapped in SessionExtendedLookup: succeeds, updates mdl_tables, and shares it across
    // snapshots for later statements in the same transaction.
    let ext_is = crate::core::plan_cache_utils::SessionExtendedLookup::empty(Arc::new(OneTable(
        5,
        Arc::clone(&t),
    )));
    let snap_is = ext_is.snapshot();
    let mut v_ext = mdl_vars(false, true);
    let updated = lock(&mut v_ext, &db, Arc::clone(&t), &ext_is, Some(&newer), None).unwrap();
    assert_eq!(updated.update_ts, 9);
    assert_eq!(mdl_map(&v_ext), vec![(10, 6)]);
    assert_eq!(
        snap_is
            .table_by_name(&db, &CIStr::new("t"))
            .unwrap()
            .update_ts,
        9
    );
    assert_eq!(snap_is.table_by_id(10).unwrap().unwrap().update_ts, 9);
    // A table that is not public: ErrTableNotExists with the database and table names.
    let mut np = mdl_table(1);
    np.state = tidb_model::StateWriteOnly;
    let np = Arc::new(np);
    let mut v = mdl_vars(false, false);
    let d = OneTable(5, Arc::clone(&np));
    let e = lock(&mut v, &db, Arc::clone(&np), &d, Some(&d), None).unwrap_err();
    assert_eq!(e.code(), 1146, "{e}");
    assert_eq!(e.to_string(), "[schema:1146]Table 'test.t' doesn't exist");
    assert_eq!(mdl_map(&v), vec![]);
    assert!(!v.stmt_ctx().related_table_ids.contains(&10));
}

#[test]
fn metadata_lock_falls_back_to_domain_accessor_when_domain_is_none() {
    use crate::core::preprocess::try_lock_mdl_and_update_schema_if_necessary as lock;
    use tidb_sessionctx::context::{DomainAccessor, LatestTableByNameLookup, LatestTableLookup};

    struct MockDomainAccessor {
        ver: i64,
        tbl: Arc<tidb_model::TableInfo>,
    }

    impl DomainAccessor for MockDomainAccessor {
        fn latest_schema_version(&self) -> Option<i64> {
            Some(self.ver)
        }
        fn latest_table_by_id_resident(&self, table_id: i64) -> LatestTableLookup {
            if table_id == self.tbl.id {
                LatestTableLookup::Found(Arc::clone(&self.tbl))
            } else {
                LatestTableLookup::NotFound
            }
        }
        fn latest_table_by_name_resident(
            &self,
            _schema: &CIStr,
            table: &CIStr,
        ) -> LatestTableByNameLookup {
            if table.l == self.tbl.name.l {
                LatestTableByNameLookup::Found(Arc::clone(&self.tbl))
            } else {
                LatestTableByNameLookup::NotFound
            }
        }
    }

    let db = CIStr::new("test");
    let t = Arc::new(mdl_table(1));
    let is = OneTable(5, Arc::clone(&t));
    let accessor = MockDomainAccessor {
        ver: 9,
        tbl: Arc::clone(&t),
    };
    let mut v = mdl_vars(false, false);
    let r = lock(&mut v, &db, Arc::clone(&t), &is, None, Some(&accessor)).unwrap();
    assert!(Arc::ptr_eq(&r, &t));
    assert_eq!(mdl_map(&v), vec![(10, 9)]);
}

/// Regression test for `#1612`: when a statement starts with `domain_is` at schema version `N`
/// and a concurrent DDL advances live `Domain` (`domain_accessor`) to `N+1` before `preprocess`
/// locks MDL, `try_lock_mdl_and_update_schema_if_necessary` must read live `Domain` (`N+1`) after
/// writing `0` into `relatedTableForMDL` (matching Go `preprocess.go:2118-2133`):
/// 1. Unchanged table at `N+1` -> MDL locks `N+1` (not stale `N`).
/// 2. Incompatible column modification at `N+1` -> MDL locks `N+1` and `check_table_change`
///    returns `ErrInfoSchemaChanged` (`8028`).
/// 3. SIEVE-evicted table at `N+1` -> returns typed `ErrLatestTableNotResident` sentinel so the
///    session async retry loop warms the latest table from TiKV.
#[test]
fn issue_1612_mdl_uses_live_domain_accessor_when_domain_advances_past_statement_start() {
    use crate::core::preprocess::try_lock_mdl_and_update_schema_if_necessary as lock;
    use crate::util::domainmisc::is_latest_table_not_resident;
    use tidb_sessionctx::context::{DomainAccessor, LatestTableByNameLookup, LatestTableLookup};

    struct LiveAccessor {
        ver: i64,
        lookup: LatestTableByNameLookup,
    }

    impl DomainAccessor for LiveAccessor {
        fn latest_schema_version(&self) -> Option<i64> {
            Some(self.ver)
        }
        fn latest_table_by_id_resident(&self, _table_id: i64) -> LatestTableLookup {
            LatestTableLookup::NotFound
        }
        fn latest_table_by_name_resident(
            &self,
            _schema: &CIStr,
            _table: &CIStr,
        ) -> LatestTableByNameLookup {
            match &self.lookup {
                LatestTableByNameLookup::Found(t) => LatestTableByNameLookup::Found(Arc::clone(t)),
                LatestTableByNameLookup::NotFound => LatestTableByNameLookup::NotFound,
                LatestTableByNameLookup::NotResident { schema_version } => {
                    LatestTableByNameLookup::NotResident {
                        schema_version: *schema_version,
                    }
                }
                LatestTableByNameLookup::Incompatible(e) => {
                    LatestTableByNameLookup::Incompatible(e.clone())
                }
            }
        }
    }

    let db = CIStr::new("test");
    let t_v10 = Arc::new(mdl_table(1));
    let is_v10 = OneTable(10, Arc::clone(&t_v10));

    // 1. Live Domain advanced to v11 with unchanged table -> MDL must lock v11, not v10.
    let accessor_same = LiveAccessor {
        ver: 11,
        lookup: LatestTableByNameLookup::Found(Arc::clone(&t_v10)),
    };
    let mut v = mdl_vars(false, false);
    let r = lock(
        &mut v,
        &db,
        Arc::clone(&t_v10),
        &is_v10,
        Some(&is_v10),
        Some(&accessor_same),
    )
    .unwrap();
    assert!(Arc::ptr_eq(&r, &t_v10));
    assert_eq!(
        mdl_map(&v),
        vec![(10, 11)],
        "MDL must record live Domain version 11, not statement-start version 10"
    );

    // 2. Live Domain advanced to v11 with an incompatible public column change -> check_table_change
    //    must reject with ErrInfoSchemaChanged (8028), matching Go.
    let mut t_v11_changed = mdl_table(2);
    if let Some(c) = t_v11_changed.columns.as_mut().unwrap().get_mut(0) {
        Arc::make_mut(c).id = 99;
    }
    let accessor_changed = LiveAccessor {
        ver: 11,
        lookup: LatestTableByNameLookup::Found(Arc::new(t_v11_changed)),
    };
    let mut v = mdl_vars(false, false);
    let err = lock(
        &mut v,
        &db,
        Arc::clone(&t_v10),
        &is_v10,
        Some(&is_v10),
        Some(&accessor_changed),
    )
    .unwrap_err();
    assert_eq!(
        err.code(),
        tidb_base::errno::ErrInfoSchemaChanged as isize,
        "incompatible column change at v11 must raise 8028, got: {err}"
    );
    // On error, Go's defer removes the MDL entry (`mdl.Delete(lockedID)`).
    assert_eq!(mdl_map(&v), vec![]);

    // 3. Live Domain advanced to v11 and table is SIEVE-evicted -> returns typed sentinel.
    let accessor_evicted = LiveAccessor {
        ver: 11,
        lookup: LatestTableByNameLookup::NotResident { schema_version: 11 },
    };
    let mut v = mdl_vars(false, false);
    let err = lock(
        &mut v,
        &db,
        Arc::clone(&t_v10),
        &is_v10,
        Some(&is_v10),
        Some(&accessor_evicted),
    )
    .unwrap_err();
    assert_eq!(
        is_latest_table_not_resident(&err),
        Some(10),
        "SIEVE-evicted table at v11 must return ErrLatestTableNotResident, got: {err}"
    );
}

/// The table-change check: an index that became public after the transaction's InfoSchema
/// is hidden in a copy (the shared definition keeps its state), a changed public column ID
/// is 8028 with Go's text.
#[test]
fn metadata_lock_table_change_check() {
    use crate::core::preprocess::check_table_change;
    let old = mdl_table(1);
    let mut new = mdl_table(2);
    new.indices
        .as_mut()
        .unwrap()
        .push(Arc::new(tidb_model::IndexInfo {
            id: 2,
            name: CIStr::new("ib"),
            state: tidb_model::StatePublic,
            ..Default::default()
        }));
    let new = Arc::new(new);
    let r = check_table_change(&old, Arc::clone(&new)).unwrap();
    assert!(!Arc::ptr_eq(&r, &new));
    let states: Vec<_> = r
        .indices
        .as_ref()
        .unwrap()
        .iter()
        .map(|i| i.state)
        .collect();
    assert_eq!(
        states,
        vec![
            tidb_model::StatePublic,
            tidb_model::StateWriteReorganization
        ]
    );
    assert_eq!(
        new.indices.as_ref().unwrap()[1].state,
        tidb_model::StatePublic
    );
    // Nothing new: the same table.
    let same = Arc::new(mdl_table(2));
    assert!(Arc::ptr_eq(
        &check_table_change(&old, Arc::clone(&same)).unwrap(),
        &same
    ));
    // A public column with another ID.
    let mut changed = mdl_table(2);
    Arc::make_mut(&mut changed.columns.as_mut().unwrap()[1]).id = 3;
    let e = check_table_change(&old, Arc::new(changed)).unwrap_err();
    assert_eq!(e.code(), 8028);
    assert_eq!(e.to_string(), "[domain:8028]public column b has changed");
}

/// `GetPreparedStmt`: the statement the node holds, else the one named in the session, else
/// Go's `ErrStmtNotFound` (8111); a value that is not a `PlanCacheStmt` is an error.
#[test]
fn get_prepared_stmt_from_the_node_or_by_name() {
    use crate::core::plan_cache_utils::get_prepared_stmt;
    use tidb_parser::ast::ExecuteStmt;
    let mut v = vars();
    let held = Arc::new(parking_lot::Mutex::new(stmt("select 1", vec![], 1)));
    let node = ExecuteStmt {
        prep_stmt: Some(Arc::clone(&held) as _),
        ..Default::default()
    };
    assert!(Arc::ptr_eq(&get_prepared_stmt(&node, &v).unwrap(), &held));

    let named = Arc::new(parking_lot::Mutex::new(stmt("select 2", vec![], 1)));
    v.add_prepared_stmt(3, Arc::clone(&named) as _).unwrap();
    v.state.prepared_stmt_name_to_id.insert("s".to_owned(), 3);
    let node = ExecuteStmt {
        name: "s".to_owned(),
        ..Default::default()
    };
    assert!(Arc::ptr_eq(&get_prepared_stmt(&node, &v).unwrap(), &named));

    let node = ExecuteStmt {
        name: "nope".to_owned(),
        ..Default::default()
    };
    assert_eq!(get_prepared_stmt(&node, &v).err().unwrap().code(), 8111);
    assert_eq!(
        get_prepared_stmt(&ExecuteStmt::default(), &v)
            .err()
            .unwrap()
            .code(),
        8111
    );
    let node = ExecuteStmt {
        prep_stmt: Some(Arc::new(())),
        ..Default::default()
    };
    assert!(get_prepared_stmt(&node, &v).is_err());
    v.remove_prepared_stmt(3);
}

/// `OptimizeExecStmt`: the `Execute` plan takes the binary arguments and the statement, then
/// the plan cache's miss path runs (the statement's parameters are set) and ends in the
/// statement's `Optimize`, a boundary stub; `EXECUTE ... USING @var` needs the expression
/// rewriter first.
#[test]
fn optimize_exec_stmt_reaches_the_statement_optimizer() {
    use crate::core::planbuilder::new_plan_builder;
    use crate::optimize::optimize_exec_stmt;
    use tidb_parser::ast::{ExecuteStmt, Stmt};
    let mut v = vars();
    let prep = Arc::new(parking_lot::Mutex::new(stmt("select ? + 1", vec![7], 1)));
    let node = ExecuteStmt {
        binary_args: Some(Arc::new(vec![new_int_datum(5)])),
        prep_stmt: Some(Arc::clone(&prep) as _),
        prep_stmt_id: 1,
        ..Default::default()
    };
    let parts = test_parts();
    let exec = new_plan_builder(&[])
        .build_execute(&mut parts.plan_ctx(&mut v), &node)
        .unwrap();
    assert_eq!(exec.params.len(), 1);
    let ev_check = tidb_sessionctx::exprstatic::new_eval_context(vec![]);
    let d0 = exec.params[0]
        .eval(
            ev_check.as_ref(),
            &tidb_expression::EvalState::default(),
            tidb_chunk::Row::default(),
        )
        .unwrap();
    assert_eq!(d0.get_int64(), 5);
    assert!(Arc::ptr_eq(&exec.prep_stmt, &prep));
    assert!(exec.plan.is_none());

    // The session's expression context reads the parameter values (here a static context
    // that holds them, as the session's sessionexpr context will).
    optimize_exec_stmt(
        &mut test_parts_with_params(&[new_int_datum(5)]).plan_ctx(&mut v),
        &node,
        &Is(1),
        None,
    )
    .unwrap();
    // The miss path ran: the parameter values are in the session, and the statement was
    // being planned (the flag is cleared again).
    assert_eq!(v.state.plan_cache_params.lock().all_param_values().len(), 1);
    assert!(!v.stmt_ctx().in_prepared_plan_building);

    // A wrong parameter count is Go's error, before the optimizer.
    let node = ExecuteStmt {
        binary_args: Some(Arc::new(Vec::<Datum>::new())),
        prep_stmt: Some(Arc::clone(&prep) as _),
        ..Default::default()
    };
    let e = optimize_exec_stmt(&mut test_parts().plan_ctx(&mut v), &node, &Is(1), None)
        .err()
        .unwrap();
    assert_eq!(e.code(), 8112, "{e}");

    // EXECUTE s USING @a: the variables go through the expression rewriter, and an unknown
    // prepared statement name returns 8111 (ErrStmtNotFound).
    let Stmt::Execute(node) = parse("EXECUTE s USING @a", &ParseOptions::default())
        .unwrap()
        .stmts
        .remove(0)
    else {
        panic!("not an EXECUTE");
    };
    assert_eq!(node.name, "s");
    assert_eq!(node.using_vars.len(), 1);
    let e = optimize_exec_stmt(&mut test_parts().plan_ctx(&mut v), &node, &Is(1), None)
        .err()
        .unwrap();
    assert_eq!(e.code(), 8111, "{e}");

    // Registering "s" lets `EXECUTE s USING @a` bind `@a` (including binary literal preservation).
    let id = v.get_next_prepared_stmt_id();
    v.state.prepared_stmt_name_to_id.insert("s".to_owned(), id);
    let prep_any: Arc<dyn std::any::Any + Send + Sync> = Arc::clone(&prep) as _;
    v.add_prepared_stmt(id, prep_any).unwrap();
    v.set_user_var_val("a", tidb_types::datum::new_int_datum(42));
    v.state.user_vars.set_user_var_type(
        "a",
        tidb_parser::types::FieldType::new(tidb_base::mysql::TypeLonglong),
    );
    let uv_reader: Arc<dyn tidb_sessionctx::exprctx::UserVarsReader> =
        Arc::clone(&v.state.user_vars) as _;
    let static_sv = Arc::new(tidb_sessionctx::expropt::StaticExprSessionVars::new(
        Arc::clone(&v.state.user_vars),
        "utf8mb4".to_owned(),
        "utf8mb4_bin".to_owned(),
    ));
    let ev_uv = tidb_sessionctx::exprstatic::new_eval_context(vec![
        tidb_sessionctx::exprstatic::with_user_vars_reader(uv_reader),
        tidb_sessionctx::exprstatic::with_param_list(&[new_int_datum(42)]),
        tidb_sessionctx::exprstatic::with_optional_property(vec![Arc::new(
            tidb_sessionctx::expropt::new_session_vars_provider(static_sv),
        )]),
    ]);
    let mut parts_with_uv = test_parts();
    parts_with_uv.expr_ctx = tidb_sessionctx::exprstatic::new_expr_context(vec![
        tidb_sessionctx::exprstatic::with_eval_ctx(ev_uv),
        tidb_sessionctx::exprstatic::with_plan_cache_tracker(Arc::clone(
            &v.stmt_ctx().plan_cache_tracker,
        )),
    ]);
    let (exec_plan, _) =
        optimize_exec_stmt(&mut parts_with_uv.plan_ctx(&mut v), &node, &Is(1), None).unwrap();
    assert_eq!(exec_plan.params.len(), 1);
    let bound = v.state.plan_cache_params.lock().all_param_values().to_vec();
    assert_eq!(bound.len(), 1);
    assert_eq!(bound[0].get_int64(), 42);
}

/// PREPARE builds a statement whose ORDER BY / GROUP BY / GROUP_CONCAT ORDER BY / window
/// ORDER BY item is a `?` (Go's itemTransformer, gbyResolver and aggOrderByResolver turn it
/// into a parameterized `ast.PositionExpr`): the statement is prepared, not stopped at a
/// boundary, and the plan cache skips it for Go's reason (the checker also visits the ORDER
/// BY of an aggregate or a window).
#[test]
fn prepare_builds_parameterized_positions() {
    for (sql, reason) in [
        (
            "select 1 as a, 2 as b order by ?",
            "query has 'order by ?' is un-cacheable",
        ),
        (
            "select 1 as a, count(1) group by ?",
            "query has 'group by ?' is un-cacheable",
        ),
        (
            "select group_concat(1, 2 order by ?)",
            "query has 'order by ?' is un-cacheable",
        ),
        (
            "select row_number() over (order by ?)",
            "query has 'order by ?' is un-cacheable",
        ),
    ] {
        let mut v = vars();
        let st = parse(sql, &ParseOptions::default())
            .unwrap()
            .stmts
            .remove(0);
        let (ps, p, param_count) = generate_plan_cache_stmt_with_ast(
            &mut test_parts().plan_ctx(&mut v),
            true,
            sql,
            st,
            markers(sql),
            &Is(1),
            None,
        )
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(param_count, 1, "{sql}");
        assert!(p.is_some(), "{sql}");
        assert!(!ps.stmt_cacheable, "{sql}");
        assert_eq!(
            warnings(&v),
            [format!("skip prepared plan-cache: {reason}")],
            "{sql}"
        );
    }
}

/// The session's parts of the planning context, for the tests that plan: a static
/// expression context, no store client, no dirty table.
fn test_parts() -> crate::planctx::SessionPlanCtx {
    crate::planctx::SessionPlanCtx {
        // A statement's plan cache tracker (not enabled), as the session's planning context.
        expr_ctx: tidb_sessionctx::exprstatic::new_expr_context(vec![
            tidb_sessionctx::exprstatic::with_plan_cache_tracker(Arc::new(
                tidb_base::contextutil::new_plan_cache_tracker(None),
            )),
        ]),
        refresh_expr_ctx: None,
        client: None,
        has_dirty_content: Some(Arc::new(|_| false)),
        advise_txn_warmup: None,
        domain_info_schema: None,
        instance_plan_cache: None,
        privilege_manager: None,
        session_manager: None,
        domain_accessor: None,
        stats_handle: None,
        eval_subquery_first_row: None,
        plan_cache_stale_read: None,
    }
}

/// [`test_parts`] whose expression context holds the EXECUTE parameter values.
fn test_parts_with_params(params: &[Datum]) -> crate::planctx::SessionPlanCtx {
    use tidb_sessionctx::exprstatic as es;
    let ev = es::new_eval_context(vec![es::with_param_list(params)]);
    crate::planctx::SessionPlanCtx {
        expr_ctx: es::new_expr_context(vec![es::with_eval_ctx(ev)]),
        ..test_parts()
    }
}

/// The `(offset, order)` of every parameter marker of `stmt`, by offset.
fn marker_orders(stmt: &tidb_parser::ast::Stmt) -> Vec<(usize, usize)> {
    use crate::core::plan_cacheable_checker::{CNode, Visit, Walker};
    struct Collect(Vec<(usize, usize)>);
    impl Visit for Collect {
        fn enter(&mut self, _: CNode<'_>) -> bool {
            false
        }
        fn leave(&mut self, n: CNode<'_>) -> bool {
            if let CNode::ParamMarker(x) = n {
                self.0.push((x.offset, x.order()));
            }
            true
        }
        fn fail(&mut self, e: Error) {
            panic!("{e}");
        }
    }
    let mut c = Collect(Vec::new());
    Walker(&mut c).stmt(stmt);
    c.0.sort_unstable();
    c.0
}

/// PREPARE numbers the markers 0..n by position (`GeneratePlanCacheStmtWithAST`'s
/// `SetOrder` loop): the parser leaves every marker at order 0, and without the numbering
/// every `?` read the first parameter (#352). `ExtractAndSortParamMarkers` numbers them the
/// same way, also where the walk meets them out of position (`LIMIT ?, ?`: Go's `Limit`
/// visits the count before the offset).
#[test]
fn prepare_numbers_the_markers_by_position() {
    let parse1 = |sql: &str| {
        parse(sql, &ParseOptions::default())
            .unwrap()
            .stmts
            .remove(0)
    };
    let orders = |m: &[(usize, usize)]| m.iter().map(|&(_, o)| o).collect::<Vec<_>>();

    let sql = "select ? between ? and ?, ? + ?";
    let st = parse1(sql);
    assert_eq!(
        orders(&marker_orders(&st)),
        [0, 0, 0, 0, 0],
        "the parser's order"
    );
    let mut v = vars();
    let (ps, _, param_count) = generate_plan_cache_stmt_with_ast(
        &mut test_parts().plan_ctx(&mut v),
        true,
        sql,
        st,
        markers(sql),
        &Is(1),
        None,
    )
    .unwrap();
    assert_eq!(param_count, 5);
    let m = marker_orders(&ps.prepared_ast.stmt);
    assert_eq!(orders(&m), [0, 1, 2, 3, 4]);
    let offsets: Vec<usize> = m.iter().map(|&(o, _)| o).collect();
    assert_eq!(offsets, ps.params, "Params: the offsets in order");
    assert_eq!(offsets, [7, 17, 23, 26, 30]);

    let st = parse1("select ? from dual limit ?, ?");
    let offsets = crate::core::plan_cache_utils::extract_and_sort_param_markers(&st).unwrap();
    assert_eq!(offsets, [7, 25, 28]);
    assert_eq!(marker_orders(&st), [(7, 0), (25, 1), (28, 2)]);
}

/// Not in Go (#356): PREPARE compares the markers the parser built with the markers its walk
/// found. A difference means the walk missed a marker, which would keep order 0 and read the
/// first parameter (#352), so PREPARE stops at a boundary (the statement falls back) before
/// preprocessing, planning or numbering anything. The test passes a parser count that differs
/// from the walk's, as a node the walk does not reach would.
#[test]
fn prepare_stops_when_the_walk_misses_a_marker() {
    let parse1 = |sql: &str| {
        parse(sql, &ParseOptions::default())
            .unwrap()
            .stmts
            .remove(0)
    };
    let sql = "select ? between ? and ?, ? + ?";
    for parsed in [markers(sql) + 1, markers(sql) - 1] {
        let mut v = vars();
        let e = generate_plan_cache_stmt_with_ast(
            &mut test_parts().plan_ctx(&mut v),
            true,
            sql,
            parse1(sql),
            parsed,
            &Is(1),
            None,
        )
        .err()
        .unwrap();
        assert_eq!(blocked_by(&e), None, "{e}");
        assert!(
            e.to_string()
                .contains("internal: parameter marker walk count mismatch"),
            "{e}"
        );
        // Stopped before preprocess and the cacheability check: no warning.
        assert!(warnings(&v).is_empty());
    }

    // Go's own errors before the count is used still come first.
    let sql = "select ? into outfile '/tmp/x'";
    let mut v = vars();
    let e = generate_plan_cache_stmt_with_ast(
        &mut test_parts().plan_ctx(&mut v),
        true,
        sql,
        parse1(sql),
        markers(sql) + 1,
        &Is(1),
        None,
    )
    .err()
    .unwrap();
    assert_eq!(blocked_by(&e), None, "{e}");
    assert_eq!(e.to_string(), ErrUnsupportedPs.clone().to_string());

    // Statements whose walk reaches every marker prepare as before.
    for (sql, n) in [
        ("select ? between ? and ?, ? + ?", 5),
        ("select ?, 1 as b", 1),
    ] {
        assert_eq!(markers(sql), n);
        let mut v = vars();
        let (ps, _, param_count) = generate_plan_cache_stmt_with_ast(
            &mut test_parts().plan_ctx(&mut v),
            true,
            sql,
            parse1(sql),
            markers(sql),
            &Is(1),
            None,
        )
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(param_count, n);
        let orders: Vec<usize> = marker_orders(&ps.prepared_ast.stmt)
            .iter()
            .map(|&(_, o)| o)
            .collect();
        assert_eq!(orders, (0..n).collect::<Vec<_>>(), "{sql}");
    }
    // Also where the walk meets them out of position (`LIMIT ?, ?`): the count matches,
    // PREPARE succeeds, and the markers are numbered 0..3 by source position.
    let sql = "select ? from dual limit ?, ?";
    assert_eq!(markers(sql), 3);
    let mut v = vars();
    let (ps, _, param_count) = generate_plan_cache_stmt_with_ast(
        &mut test_parts().plan_ctx(&mut v),
        true,
        sql,
        parse1(sql),
        markers(sql),
        &Is(1),
        None,
    )
    .unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(param_count, 3);
    let orders: Vec<usize> = marker_orders(&ps.prepared_ast.stmt)
        .iter()
        .map(|&(_, o)| o)
        .collect();
    assert_eq!(orders, vec![0, 1, 2], "{sql}");
    assert_eq!(ps.limits, 1);
    // `LIMIT ?, ?` is `LIMIT offset, count`; `planCacheStmtProcessor` records count then offset.
    assert_eq!(ps.limit_params, vec![2, 1]);
}

/// `getUintFromNode` for parameter markers: `!in_execute` (PREPARE) returns `(0, false, true)`
/// without reading parameters; `in_execute` (EXECUTE) checks `CheckParamTypeInt64orUint64`
/// when `must_int64_or_uint64` is set and converts the parameter value through
/// `ParamMarkerExpression` / `GetStringFromConstant` / `StrToUint`, matching Go
/// `logical_plan_builder.go:2491-2530`.
#[test]
fn get_uint_from_node_param_marker_matches_go() {
    use crate::core::logical_plan_builder::get_uint_from_node;
    use tidb_parser::ast::{Expr, ParamMarkerExpr};
    use tidb_types::datum::new_uint_datum;

    let m = ParamMarkerExpr::new(0);
    m.set_order(0);
    let expr = Expr::ParamMarker(Box::new(m));

    // PREPARE (`in_execute = false`): succeeds with (0, false, true) even if params hold a
    // non-integer or stale value.
    let parts = test_parts_with_params(&[new_string_datum("bad")]);
    assert_eq!(
        get_uint_from_node(&*parts.expr_ctx, &expr, true, false),
        (0, false, true)
    );
    assert_eq!(
        get_uint_from_node(&*parts.expr_ctx, &expr, false, false),
        (0, false, true)
    );

    // EXECUTE (`in_execute = true`): non-negative int64 and uint64.
    let parts = test_parts_with_params(&[new_int_datum(0)]);
    assert_eq!(
        get_uint_from_node(&*parts.expr_ctx, &expr, true, true),
        (0, false, true)
    );
    let parts = test_parts_with_params(&[new_int_datum(42)]);
    assert_eq!(
        get_uint_from_node(&*parts.expr_ctx, &expr, true, true),
        (42, false, true)
    );
    let parts = test_parts_with_params(&[new_uint_datum(u64::MAX)]);
    assert_eq!(
        get_uint_from_node(&*parts.expr_ctx, &expr, true, true),
        (u64::MAX, false, true)
    );

    // Negative int64: rejected regardless of must_int64_or_uint64.
    let parts = test_parts_with_params(&[new_int_datum(-1)]);
    assert_eq!(
        get_uint_from_node(&*parts.expr_ctx, &expr, true, true),
        (0, false, false)
    );
    assert_eq!(
        get_uint_from_node(&*parts.expr_ctx, &expr, false, true),
        (0, false, false)
    );

    // Numeric string: rejected when must_int64_or_uint64, accepted via StrToUint when false.
    let parts = test_parts_with_params(&[new_string_datum("12")]);
    assert_eq!(
        get_uint_from_node(&*parts.expr_ctx, &expr, true, true),
        (0, false, false)
    );
    assert_eq!(
        get_uint_from_node(&*parts.expr_ctx, &expr, false, true),
        (12, false, true)
    );

    // NULL: rejected when must_int64_or_uint64, returns isNull=true when false.
    let parts = test_parts_with_params(&[Datum::default()]);
    assert_eq!(
        get_uint_from_node(&*parts.expr_ctx, &expr, true, true),
        (0, false, false)
    );
    assert_eq!(
        get_uint_from_node(&*parts.expr_ctx, &expr, false, true),
        (0, true, true)
    );
}

/// #509 / #555: `PlanCacheKey` encodes `parse_sql_mode` (the `sql_mode` active at `PREPARE`)
/// alongside execution-time `vars.sql_mode`, so executing a statement prepared under
/// `ANSI_QUOTES` / `NO_BACKSLASH_ESCAPES` after `SET sql_mode = ''` cannot collide in the
/// instance plan cache with a later `PREPARE` of the same SQL text under `sql_mode = ''`.
#[test]
fn plan_cache_key_distinguishes_parse_sql_mode() {
    use crate::core::plan_cache_utils::{PlanCacheKeyEnv, new_plan_cache_key};
    use tidb_base::mysql::{ModeANSIQuotes, ModeNoBackslashEscapes};

    for parse_mode in [ModeANSIQuotes.0, ModeNoBackslashEscapes.0] {
        let mut s_old = stmt("SELECT id FROM t WHERE \"c\" = 'x'", vec![], 1);
        s_old.parse_sql_mode = parse_mode;
        let mut s_new = stmt("SELECT id FROM t WHERE \"c\" = 'x'", vec![], 1);
        s_new.parse_sql_mode = 0;

        let mut v = vars();
        v.sql_mode = 0; // execution-time sql_mode is '' for both
        let env = PlanCacheKeyEnv {
            domain_is: None,
            stats_handle: None,
            domain_accessor: None,
        };
        let (_, ok1, r1) = new_plan_cache_key(&mut v, &mut s_old, &env).unwrap();
        let (_, ok2, r2) = new_plan_cache_key(&mut v, &mut s_new, &env).unwrap();
        assert!(ok1, "{r1}");
        assert!(ok2, "{r2}");
        assert_ne!(
            s_old.cache_key, s_new.cache_key,
            "same SQL text and exec sql_mode but different parse_sql_mode ({parse_mode} vs 0) must not collide"
        );
    }
}

#[test]
fn statement_table_names_walks_show_stmt() {
    use crate::core::plan_cache_utils::statement_table_names;

    let names_of = |sql: &str| -> Vec<(String, String)> {
        let parsed = parse(sql, &ParseOptions::default()).unwrap();
        statement_table_names(&parsed.stmts[0])
    };

    assert_eq!(
        names_of("SHOW CREATE VIEW s921.v1"),
        vec![("s921".to_owned(), "v1".to_owned())]
    );
    assert_eq!(
        names_of("SHOW CREATE VIEW v1"),
        vec![(String::new(), "v1".to_owned())]
    );
    assert_eq!(
        names_of("SHOW CREATE SEQUENCE s921.seq1"),
        vec![("s921".to_owned(), "seq1".to_owned())]
    );
    assert_eq!(
        names_of("SHOW CREATE TABLE s921.t1"),
        vec![("s921".to_owned(), "t1".to_owned())]
    );
    assert_eq!(
        names_of("SHOW COLUMNS FROM t1 IN db1 WHERE Field IN (SELECT c FROM t2)"),
        vec![
            ("db1".to_owned(), "t1".to_owned()),
            (String::new(), "t2".to_owned()),
        ]
    );
    // `DESC <tbl>` / `EXPLAIN <tbl>` wraps `Stmt::Show(ShowColumns)` inside `Stmt::Explain`.
    let inner_show = parse("SHOW COLUMNS FROM t1 IN db1", &ParseOptions::default())
        .unwrap()
        .stmts
        .remove(0);
    let desc_stmt = tidb_parser::ast::Stmt::Explain(Box::new(tidb_parser::ast::ExplainStmt {
        stmt: inner_show,
        format: "row".to_owned(),
        analyze: false,
    }));
    assert_eq!(
        statement_table_names(&desc_stmt),
        vec![("db1".to_owned(), "t1".to_owned())]
    );
}

#[test]
fn prepare2_parse_param_types_binary_literal_and_nested_ps() {
    use crate::core::common_plans::is_get_var_binary_literal;
    use crate::core::plan_cache::set_parameter_values_into_sctx;
    use crate::core::plan_cache_utils::parse_param_types;
    use tidb_expression::Expr;
    use tidb_expression::scalar_function::new_function;
    use tidb_types::etc::FieldType;

    let mut v = vars();
    let uv_reader: Arc<dyn tidb_sessionctx::exprctx::UserVarsReader> =
        Arc::clone(&v.state.user_vars) as _;
    let ev_uv = tidb_sessionctx::exprstatic::new_eval_context(vec![
        tidb_sessionctx::exprstatic::with_user_vars_reader(uv_reader),
    ]);
    let expr_ctx = tidb_sessionctx::exprstatic::new_expr_context(vec![
        tidb_sessionctx::exprstatic::with_eval_ctx(ev_uv),
    ]);
    let eval_ctx = expr_ctx.get_static_eval_ctx();

    // 1. `parse_param_types` reads `UserVars` type for `GetVar`, falls back to `TypeNull` for
    //    undefined variables, and truncates variable names > 64 bytes via `StringWithCtx`.
    let mut ft_int = FieldType::new(tidb_base::mysql::TypeLonglong);
    ft_int.set_flen(20);
    v.state.user_vars.set_user_var_val("a", new_int_datum(42));
    v.state.user_vars.set_user_var_type("a", ft_int.clone());

    let long_name = "v".repeat(70);
    v.state
        .user_vars
        .set_user_var_val(&long_name, new_int_datum(7));
    v.state
        .user_vars
        .set_user_var_type(&long_name, ft_int.clone());

    let make_get_var = |name: &str| -> tidb_expression::ExprRef {
        let arg = Arc::new(Expr::Constant(tidb_expression::Constant::new(
            new_string_datum(name.as_bytes().to_vec()),
            FieldType::new(tidb_base::mysql::TypeVarString),
        )));
        new_function(
            expr_ctx.as_ref(),
            tidb_parser::ast::funcs::GetVar,
            FieldType::new(tidb_base::mysql::TypeVarString),
            vec![arg],
        )
        .unwrap()
    };

    let mut out_types = Vec::new();
    parse_param_types(
        &v,
        eval_ctx.as_ref(),
        &[
            make_get_var("a"),
            make_get_var("undef"),
            make_get_var(&long_name),
        ],
        &mut out_types,
    );
    assert_eq!(out_types.len(), 3);
    assert_eq!(out_types[0].get_type(), tidb_base::mysql::TypeLonglong);
    assert_eq!(out_types[1].get_type(), tidb_base::mysql::TypeNull);
    // >64-byte variable name is truncated by `StringWithCtx` (`truncated_stringify`) so lookup
    // misses the 70-byte key and falls back to `TypeNull`, matching Go v8.5.8 `parseParamTypes`.
    assert_eq!(out_types[2].get_type(), tidb_base::mysql::TypeNull);

    // 2. `is_get_var_binary_literal` + `set_parameter_values_into_sctx` preserve
    //    `KindBinaryLiteral` for `EXECUTE ... USING @hex_var`.
    let mut bin_d = Datum::default();
    bin_d.set_binary_literal(tidb_types::binary_literal::BinaryLiteral(b"ab".to_vec()));
    v.state.user_vars.set_user_var_val("hexv", bin_d);
    let hex_get_var = make_get_var("hexv");
    let str_get_var = make_get_var("a");
    assert!(is_get_var_binary_literal(
        &v,
        eval_ctx.as_ref(),
        &hex_get_var
    ));
    assert!(!is_get_var_binary_literal(
        &v,
        eval_ctx.as_ref(),
        &str_get_var
    ));

    set_parameter_values_into_sctx(&mut v, eval_ctx.as_ref(), false, &[hex_get_var]).unwrap();
    let stored = v.state.plan_cache_params.lock().all_param_values().to_vec();
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].kind(), tidb_types::datum::KindBinaryLiteral);
    assert_eq!(stored[0].get_bytes(), b"ab");

    // 3. Nested `PREPARE` / `EXECUTE` / `DEALLOCATE` return `ErrUnsupportedPs` (1295).
    let is = Is(1);
    for nested_sql in [
        "PREPARE s2 FROM 'SELECT 1'",
        "EXECUTE s2",
        "DEALLOCATE PREPARE s2",
    ] {
        let p = test_parts();
        let mut pctx = p.plan_ctx(&mut v);
        let parsed = parse(nested_sql, &ParseOptions::default()).unwrap();
        let err = generate_plan_cache_stmt_with_ast(
            &mut pctx,
            true,
            nested_sql,
            parsed.stmts.into_iter().next().unwrap(),
            parsed.param_markers,
            &is,
            None,
        )
        .err()
        .expect("nested prepare/execute/deallocate must return ErrUnsupportedPs");
        assert_eq!(err.code(), 1295, "{nested_sql}: {err}");
    }
}

/// D02.2 Slice 4 (`specs/D02.2-parser-ast/spec.md` §5): Go-`Accept`-faithful parameter marker
/// walk (`BeginStmt.as_of.ts_expr`, `CreateIndexStmt.index_part_specifications[i].expr`, while
/// intentionally NOT visiting `KillStmt.expr` or `IndexOption.condition`), typed non-SELECT
/// admission (`Admin`, `Kill`, `SetSessionStates`, `CreateIndex`, `DropIndex`), and downstream
/// build dispatch.
#[test]
fn d022_slice4_prepare_accept_walk_and_dispatch() {
    use tidb_base::mysql::TypeLong;
    use tidb_model::{ColumnInfo, StatePublic, TableInfo};
    use tidb_parser::types::FieldType;

    struct OneTableIs(Arc<TableInfo>);
    impl InfoSchemaLookup for OneTableIs {
        fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
            if schema.l == "test" && table.l == "t" {
                Ok(Arc::clone(&self.0))
            } else {
                Err(tidb_base::errors::new(format!(
                    "no table {}.{}",
                    schema.o, table.o
                )))
            }
        }
        fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
            Ok((id == self.0.id).then(|| Arc::clone(&self.0)))
        }
        fn schema_name_by_id(&self, id: i64) -> Option<CIStr> {
            (id == 1).then(|| CIStr::new("test"))
        }
        fn schema_meta_version(&self) -> i64 {
            1
        }
        fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
            Arc::new(OneTableIs(Arc::clone(&self.0)))
        }
    }

    let tbl = Arc::new(TableInfo {
        id: 42,
        dbid: 1,
        name: CIStr::new("t"),
        state: StatePublic,
        columns: Some(vec![
            Arc::new(ColumnInfo {
                id: 1,
                name: CIStr::new("a"),
                offset: 0,
                field_type: FieldType::new(TypeLong),
                state: StatePublic,
                ..ColumnInfo::default()
            }),
            Arc::new(ColumnInfo {
                id: 2,
                name: CIStr::new("b"),
                offset: 1,
                field_type: FieldType::new(TypeLong),
                state: StatePublic,
                ..ColumnInfo::default()
            }),
        ]),
        ..TableInfo::default()
    });
    let is = OneTableIs(tbl);

    let run = |sql: &str| {
        let mut v = vars();
        let parsed = parse(sql, &ParseOptions::default()).unwrap();
        let stmt = parsed.stmts.into_iter().next().unwrap();
        let res = generate_plan_cache_stmt_with_ast(
            &mut test_parts().plan_ctx(&mut v),
            true,
            sql,
            stmt,
            parsed.param_markers,
            &is,
            None,
        );
        (res, warnings(&v))
    };

    // 1. BeginStmt.as_of.ts_expr is walked (1 param); without session async prefetch it fails closed.
    let (res, _) = run("START TRANSACTION READ ONLY AS OF TIMESTAMP ?");
    let err = res
        .err()
        .expect("unprefetched AS OF TIMESTAMP ? fails closed");
    assert!(
        blocked_by(&err).is_none() && err.to_string().contains("not prefetched"),
        "{err}"
    );

    // 2. KillStmt.Accept does NOT visit Expr -> succeeds with 0 params (matches Go v8.5.8).
    let (res, _) = run("KILL ABS(?)");
    let (_, _, param_count) = res.expect("PREPARE KILL ABS(?) should succeed");
    assert_eq!(param_count, 0);

    // 3. CreateIndex TYPE HYPO without params succeeds with 0 params.
    let (res, _) = run("CREATE INDEX i ON t(a) TYPE HYPO");
    let (_, _, param_count) = res.expect("PREPARE CREATE INDEX TYPE HYPO should succeed");
    assert_eq!(param_count, 0);

    // 4. CreateIndex expression part with `?` returns ErrPrepareDDL (8116).
    let (res, _) = run("CREATE INDEX i ON t((a + ?)) TYPE HYPO");
    let err = res.err().expect("CREATE INDEX with expr ? must fail");
    assert_eq!(err.code(), 8116, "{err}");

    // 5. CreateIndex TYPE HYPO with IndexOption.condition `?`: Go IndexOption.Accept does NOT
    //    visit Condition -> succeeds with 0 params + skip-plan-cache warning (no 8116).
    let (res, warns) = run("CREATE INDEX i ON t(a) TYPE HYPO WHERE b = ?");
    let (_, _, param_count) = res.expect("CREATE INDEX TYPE HYPO WHERE b=? should succeed");
    assert_eq!(param_count, 0);
    assert!(
        warns.iter().any(|w| w.contains("skip prepared plan-cache")),
        "expected plan-cache skip warning, got {warns:?}"
    );

    // 6. Non-hypothetical CREATE INDEX WHERE b = ? does NOT hit 8116 or D02.2; non-hypo DDL
    //    returns a labelled `blocked-by:D09.17` (and non-hypo DROP INDEX does likewise).
    let (res, _) = run("CREATE INDEX i ON t(a) WHERE b = ?");
    let err = res.err().expect("non-hypo CREATE INDEX should hit D09.17");
    assert_eq!(blocked_by(&err), Some("D09.17"), "{err}");

    let (res, _) = run("DROP INDEX i ON t");
    let err = res.err().expect("non-hypo DROP INDEX should hit D09.17");
    assert_eq!(blocked_by(&err), Some("D09.17"), "{err}");

    // Non-hypothetical CREATE INDEX with an expression-part `?` still hits ErrPrepareDDL (8116)
    // before the D09.17 admission gate, matching Go v8.5.8.
    let (res, _) = run("CREATE INDEX i ON t((a + ?))");
    let err = res
        .err()
        .expect("non-hypo CREATE INDEX with expr ? must hit 8116");
    assert_eq!(err.code(), 8116, "{err}");

    // 7. DROP HYPO INDEX succeeds with 0 params.
    let (res, _) = run("DROP HYPO INDEX i ON t");
    let (_, _, param_count) = res.expect("PREPARE DROP HYPO INDEX should succeed");
    assert_eq!(param_count, 0);

    // 8. ADMIN SHOW DDL / JOBS (with ?) / BDR ROLE, SET SESSION_STATES, and DO all prepare cleanly;
    //    EXPLAIN FOR CONNECTION enters buildExplainFor (returning 1094 when thread id is absent).
    for (sql, want_params) in [
        ("ADMIN SHOW DDL", 0),
        ("ADMIN SHOW DDL JOBS WHERE job_id = ?", 1),
        ("ADMIN SHOW BDR ROLE", 0),
        ("SET SESSION_STATES '{}'", 0),
        ("DO 1", 0),
        ("DO ?", 1),
        ("SHOW PROFILE", 0),
        ("SHOW PROFILE CPU FOR QUERY 1 LIMIT 5", 0),
        // Go `ShowStmt.Accept` (dml.go:3528-3571) does not visit `ShowProfileLimit`, so a
        // `?` in `SHOW PROFILE LIMIT ?` is not extracted as a parameter (0 params).
        ("SHOW PROFILE LIMIT ?", 0),
    ] {
        let (res, _) = run(sql);
        let (_, _, param_count) = res.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(param_count, want_params, "{sql}");
    }
    let (res, _) = run("EXPLAIN FOR CONNECTION 1");
    let err = res
        .err()
        .expect("EXPLAIN FOR CONNECTION 1 with no matching thread id returns 1094");
    assert_eq!(err.code(), 1094, "{err}");

    // 9. Unported statement (e.g. FLUSH TABLES) hits D09.15 (not D02.2).
    let (res, _) = run("FLUSH TABLES");
    let err = res.err().expect("FLUSH TABLES is unported");
    assert_eq!(blocked_by(&err), Some("D09.15"), "{err}");
}

#[test]
fn non_prepared_parameterize_matches_go_test_parameterize() {
    use crate::core::plan_cache::{
        get_param_sql_from_ast, params_to_expressions, parse_parameterized_sql,
    };

    // Port of Go pkg/planner/core/plan_cache_param_test.go:29-121 (all SELECT cases;
    // INSERT is unported Stmt::Unported on the read-only node).
    let cases: &[(&str, &str, Vec<Datum>)] = &[
        (
            "select * from t where a<10",
            "SELECT * FROM `t` WHERE `a`<?",
            vec![new_int_datum(10)],
        ),
        ("select * from t", "SELECT * FROM `t`", vec![]),
        (
            "select * from t where a<10 and b<20 and c=30 and d>40",
            "SELECT * FROM `t` WHERE `a`<? AND `b`<? AND `c`=? AND `d`>?",
            vec![
                new_int_datum(10),
                new_int_datum(20),
                new_int_datum(30),
                new_int_datum(40),
            ],
        ),
        (
            "select * from t where a='a' and b='bbbbbbbbbbbbbbbbbbbbbbbb'",
            "SELECT * FROM `t` WHERE `a`=? AND `b`=?",
            vec![
                new_string_datum("a".to_owned()),
                new_string_datum("bbbbbbbbbbbbbbbbbbbbbbbb".to_owned()),
            ],
        ),
        (
            "select 1, 2, 3 from t where a<10",
            "SELECT 1,2,3 FROM `t` WHERE `a`<?",
            vec![new_int_datum(10)],
        ),
        (
            "select a+1 from t where a<10",
            "SELECT a+1 FROM `t` WHERE `a`<?",
            vec![new_int_datum(10)],
        ),
        (
            r#"select a+ "a b c" from t"#,
            "SELECT a+ \"a b c\" FROM `t`",
            vec![],
        ),
        (
            r#"select a + 'a b c'+"x" from t"#,
            "SELECT a + 'a b c'+\"x\" FROM `t`",
            vec![],
        ),
        (
            r#"select a + 'a b c'+"x" as 'xxx' from t"#,
            "SELECT a + 'a b c'+\"x\" as 'xxx' FROM `t`",
            vec![],
        ),
        (
            "select * from t where a < date_format('2020-02-02', '%Y-%m-%d')",
            "SELECT * FROM `t` WHERE `a`<date_format(?, '%Y-%m-%d')",
            vec![new_string_datum("2020-02-02".to_owned())],
        ),
        (
            "select * from `txu#p#p1`",
            "SELECT * FROM `txu#p#p1`",
            vec![],
        ),
        (
            "select * from t limit 10",
            "SELECT * FROM `t` LIMIT 10",
            vec![],
        ),
        (
            "select * from t limit 10, 20",
            "SELECT * FROM `t` LIMIT 10,20",
            vec![],
        ),
    ];

    let v = vars();
    for (sql, want_sql, want_vals) in cases {
        let stmt = parse(sql, &ParseOptions::default())
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .stmts
            .swap_remove(0);
        let (param_sql, vals) = get_param_sql_from_ast(&stmt, sql.as_bytes(), "")
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(
            String::from_utf8(param_sql.clone()).unwrap(),
            *want_sql,
            "{sql}"
        );
        assert_eq!(vals.len(), want_vals.len(), "{sql}");
        for (got, want) in vals.iter().zip(want_vals.iter()) {
            assert_eq!(got.kind(), want.kind(), "{sql}");
            assert_eq!(got.string(), want.string(), "{sql}");
        }
        // Round-trip through params_to_expressions and parse_parameterized_sql.
        let exprs = params_to_expressions(vals);
        assert_eq!(exprs.len(), want_vals.len(), "{sql}");
        let parsed = parse_parameterized_sql(&v, &param_sql)
            .unwrap_or_else(|e| panic!("reparse {sql}: {e}"));
        assert!(matches!(parsed, tidb_parser::ast::Stmt::Select(_)), "{sql}");
    }
}

#[test]
fn non_prepared_get_param_sql_from_ast_concurrently() {
    use crate::core::plan_cache::get_param_sql_from_ast;

    // Port of Go TestGetParamSQLFromASTConcurrently (plan_cache_param_test.go:123-153):
    // verify read-only parameterization is completely data-race-free across concurrent threads.
    let n = 50usize;
    let items: Arc<Vec<(String, tidb_parser::ast::Stmt)>> = Arc::new(
        (0..n)
            .map(|i| {
                let sql = format!(
                    "select * from t where a = {} and b = {} and c = {}",
                    i * 3,
                    i * 3 + 1,
                    i * 3 + 2
                );
                let stmt = parse(&sql, &ParseOptions::default())
                    .unwrap()
                    .stmts
                    .swap_remove(0);
                (sql, stmt)
            })
            .collect(),
    );

    std::thread::scope(|s| {
        for id in 0..n {
            let items = Arc::clone(&items);
            s.spawn(move || {
                let (sql, stmt) = &items[id];
                for _ in 0..100 {
                    let (param_sql, vals) =
                        get_param_sql_from_ast(stmt, sql.as_bytes(), "test").unwrap();
                    assert_eq!(
                        param_sql,
                        b"SELECT * FROM `test`.`t` WHERE `a`=? AND `b`=? AND `c`=?"
                    );
                    assert_eq!(vals.len(), 3);
                    assert_eq!(vals[0].get_int64(), (id * 3) as i64);
                    assert_eq!(vals[1].get_int64(), (id * 3 + 1) as i64);
                    assert_eq!(vals[2].get_int64(), (id * 3 + 2) as i64);
                }
            });
        }
    });
}

#[test]
fn non_prepared_plan_cacheable_matches_go_test_suite() {
    use std::collections::HashMap;
    use tidb_base::mysql::{TypeBit, TypeEnum, TypeJSON, TypeLong, TypeSet};
    use tidb_model::{
        ColumnInfo, PartitionDefinition, PartitionInfo, StatePublic, TableInfo, ViewInfo,
    };
    use tidb_parser::types::FieldType;

    use crate::core::plan_cacheable_checker::non_prepared_plan_cacheable_with_ctx;

    struct VirtualTbl(tidb_infoschema::table::TableRef);
    impl tidb_infoschema::table::Table for VirtualTbl {
        fn cols(&self) -> &[Arc<tidb_infoschema::table::Column>] {
            self.0.cols()
        }
        fn visible_cols(&self) -> &[Arc<tidb_infoschema::table::Column>] {
            self.0.visible_cols()
        }
        fn hidden_cols(&self) -> &[Arc<tidb_infoschema::table::Column>] {
            self.0.hidden_cols()
        }
        fn writable_cols(&self) -> &[Arc<tidb_infoschema::table::Column>] {
            self.0.writable_cols()
        }
        fn deletable_cols(&self) -> &[Arc<tidb_infoschema::table::Column>] {
            self.0.deletable_cols()
        }
        fn full_hidden_cols_and_visible_cols(&self) -> &[Arc<tidb_infoschema::table::Column>] {
            self.0.full_hidden_cols_and_visible_cols()
        }
        fn indices(&self) -> &[Arc<dyn tidb_infoschema::table::Index>] {
            self.0.indices()
        }
        fn deletable_indices(&self) -> &[Arc<dyn tidb_infoschema::table::Index>] {
            self.0.deletable_indices()
        }
        fn record_prefix(&self) -> &tidb_kv::Key {
            self.0.record_prefix()
        }
        fn index_prefix(&self) -> &tidb_kv::Key {
            self.0.index_prefix()
        }
        fn meta(&self) -> &Arc<TableInfo> {
            self.0.meta()
        }
        fn allocators(&self) -> tidb_infoschema::autoid::Allocators {
            self.0.allocators()
        }
        fn type_(&self) -> tidb_infoschema::table::Type {
            tidb_infoschema::table::VirtualTable
        }
        fn get_partitioned_table(&self) -> Option<&dyn tidb_infoschema::table::PartitionedTable> {
            self.0.get_partitioned_table()
        }
        fn as_physical_table(&self) -> Option<&dyn tidb_infoschema::table::PhysicalTable> {
            self.0.as_physical_table()
        }
        fn as_cached_table(&self) -> Option<&dyn tidb_infoschema::table::CachedTable> {
            self.0.as_cached_table()
        }
        fn mem_size(&self) -> u64 {
            self.0.mem_size()
        }
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
    }

    struct MultiTableIs {
        tables: HashMap<(String, String), Arc<TableInfo>>,
        mem_tables: Vec<(String, String)>,
    }

    impl InfoSchemaLookup for MultiTableIs {
        fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
            self.tables
                .get(&(schema.l.clone(), table.l.clone()))
                .cloned()
                .ok_or_else(|| {
                    tidb_base::errors::new(format!("table {}.{} not found", schema.o, table.o))
                })
        }

        fn full_table_by_name(
            &self,
            schema: &CIStr,
            table: &CIStr,
        ) -> Result<Option<tidb_infoschema::table::TableRef>, Error> {
            let meta = self.table_by_name(schema, table)?;
            let inner = tidb_infoschema::table::mock_table_from_meta(meta);
            if self
                .mem_tables
                .iter()
                .any(|(db, tb)| db == &schema.l && tb == &table.l)
            {
                return Ok(
                    inner.map(|t| Arc::new(VirtualTbl(t)) as tidb_infoschema::table::TableRef)
                );
            }
            Ok(inner)
        }

        fn table_by_id(&self, _: i64) -> Result<Option<Arc<TableInfo>>, Error> {
            Ok(None)
        }
        fn schema_name_by_id(&self, _: i64) -> Option<CIStr> {
            None
        }
        fn schema_meta_version(&self) -> i64 {
            1
        }
        fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
            Arc::new(MultiTableIs {
                tables: self.tables.clone(),
                mem_tables: self.mem_tables.clone(),
            })
        }
    }

    let col = |id: i64, name: &str, tp: u8| {
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset: (id - 1) as isize,
            field_type: FieldType::new(tp),
            state: StatePublic,
            ..ColumnInfo::default()
        })
    };
    let mk_tbl = |id: i64, name: &str, cols: Vec<Arc<ColumnInfo>>, partitioned: bool| {
        Arc::new(TableInfo {
            id,
            name: CIStr::new(name),
            state: StatePublic,
            columns: Some(cols),
            partition: partitioned.then(|| {
                Box::new(PartitionInfo {
                    enable: true,
                    definitions: Some(vec![PartitionDefinition {
                        id: id * 100 + 1,
                        name: CIStr::new("p0"),
                        ..PartitionDefinition::default()
                    }]),
                    ..PartitionInfo::default()
                })
            }),
            ..TableInfo::default()
        })
    };

    let mut tables = HashMap::new();
    tables.insert(
        ("test".to_owned(), "t".to_owned()),
        mk_tbl(
            1,
            "t",
            vec![
                col(1, "a", TypeLong),
                col(2, "b", TypeLong),
                col(3, "c", TypeLong),
                col(4, "d", TypeLong),
            ],
            false,
        ),
    );
    tables.insert(
        ("test".to_owned(), "t1".to_owned()),
        mk_tbl(
            2,
            "t1",
            vec![col(1, "a", TypeLong), col(2, "b", TypeLong)],
            true,
        ),
    );
    tables.insert(
        ("test".to_owned(), "t2".to_owned()),
        mk_tbl(
            3,
            "t2",
            vec![col(1, "a", TypeLong), col(2, "b", TypeLong)],
            true,
        ),
    );
    tables.insert(
        ("test".to_owned(), "t3".to_owned()),
        mk_tbl(
            4,
            "t3",
            vec![col(1, "a", TypeLong), col(2, "b", TypeLong)],
            false,
        ),
    );
    tables.insert(
        ("test".to_owned(), "t_json_guard".to_owned()),
        mk_tbl(
            5,
            "t_json_guard",
            vec![
                col(1, "id", TypeLong),
                col(2, "j", TypeJSON),
                col(3, "e", TypeEnum),
                col(4, "s", TypeSet),
                col(5, "bt", TypeBit),
            ],
            false,
        ),
    );
    tables.insert(
        ("test".to_owned(), "v1".to_owned()),
        Arc::new(TableInfo {
            id: 6,
            name: CIStr::new("v1"),
            state: StatePublic,
            columns: Some(vec![col(1, "a", TypeLong)]),
            view: Some(Box::new(ViewInfo::default())),
            ..TableInfo::default()
        }),
    );
    tables.insert(
        ("test".to_owned(), "mem_t".to_owned()),
        mk_tbl(7, "mem_t", vec![col(1, "a", TypeLong)], false),
    );

    let is = MultiTableIs {
        tables,
        mem_tables: vec![("test".to_owned(), "mem_t".to_owned())],
    };

    let mut v = vars();
    v.state.partition_prune_mode = "dynamic".to_owned();

    // Port of Go TestNonPreparedPlanCacheable supported list (plan_cacheable_checker_test.go:377-415).
    let supported = [
        "select * from test.t where a<10",
        "select * from test.t where a<13 and b<15",
        "select * from test.t where b=13",
        "select * from test.t where c<8",
        "select * from test.t where d>8",
        "select * from test.t where c=8 and d>10",
        "select * from test.t where a<12 and b<13 and c<12 and d>2",
        "select * from test.t where a in (1, 2, 3)",
        "select * from test.t where a<13 or b<15",
        "select * from test.t where a<13 or b<15 and c=13",
        "select * from test.t where a in (1, 2)",
        "select * from test.t where a in (1, 2) and b in (1, 2, 3)",
        "select * from test.t where a in (1, 2) and b < 15",
        "select * from test.t where a between 1 and 10",
        "select * from test.t where a between 1 and 10 and b < 15",
        "select * from test.t where a+b=13",
        "select * from test.t where mod(a, 3)=1",
        "select * from test.t where d>now()",
        "select a+1 from test.t where a<13",
        "select mod(a, 10) from test.t where a<13",
        "select * from test.t limit 1",
        "select distinct a from test.t where a > 1 and b < 2",
        "select distinct a from test.t1 where a > 1 and b < 2",
        "select count(*) from test.t where a > 1 and b < 2 group by a",
        "select count(*) from test.t1 where a > 1 and b < 2 group by a",
        "select * from test.t order by a",
        "select * from test.t1 order by a",
        "select /*+ set_var(max_execution_time=2000) */ * from test.t where a > 1",
        "select /*+ resource_group(rg1) */ * from test.t where a > 1",
        "select * from test.t inner join test.t3 on test.t.a=test.t3.a",
        "select * from test.t inner join test.t3 on test.t.a=test.t3.a where test.t.a<10",
        "select * from test.t, test.t3",
        "select * from test.t, test.t3 where test.t.a=test.t3.a",
        "select * from test.t, test.t3 where test.t.a=test.t3.a and test.t.b=t3.b",
        "select * from test.t, test.t3 where test.t.a=test.t3.a and test.t.a<10",
        // Unqualified table name uses vars.current_db ("test").
        "select * from t where a = 1",
    ];
    for q in supported {
        let stmt = parse(q, &ParseOptions::default())
            .unwrap_or_else(|e| panic!("{q}: {e}"))
            .stmts
            .swap_remove(0);
        let (ok, reason) = non_prepared_plan_cacheable_with_ctx(&v, &stmt, Some(&is))
            .unwrap_or_else(|e| panic!("{q}: {e}"));
        assert!(ok, "expected supported for `{q}`, got reason: {reason}");
    }

    // Port of Go TestNonPreparedPlanCacheable unsupported list (plan_cacheable_checker_test.go:417-449).
    let unsupported = [
        "select a, sum(b) as c from test.t where a > 1 and b < 2 group by a having sum(b) > 1",
        "select a, sum(b) as c from test.t1 where a > 1 and b < 2 group by a having sum(b) > 1",
        "select /*+ use_index(t1, idx_b) */ * from t where a > 1 and b < 2",
        "select /*+ use_index(t, idx_b) */ * from t1 where a > 1 and b < 2",
        "select * from (select * from test.t) t",
        "select * from (select * from test.t1) t",
        "insert into test.t values(1, 1, 1, 1)",
        "insert into test.t1 values(1, 1)",
        "insert into t(a, b) select a, b from test.t",
        "insert into t1(a, b) select a, b from test.t1",
        "update test.t set a = 1 where b = 2",
        "update test.t1 set a = 1 where b = 2",
        "delete from test.t where b = 1",
        "delete from test.t1 where b = 1",
        "select * from test.t for update",
        "select * from test.t1 for update",
        "select * from test.t where a in (select a from t)",
        "select * from test.t1 where a in (select a from t)",
        "select * from test.t where a in (select a from test.t where a > t1.a)",
        "select * from test.t1 where a in (select a from test.t where a > t1.a)",
        "select * from test.t_json_guard where json_extract(j, '$.a') is not null",
    ];
    for q in unsupported {
        let stmt = parse(q, &ParseOptions::default())
            .unwrap_or_else(|e| panic!("{q}: {e}"))
            .stmts
            .swap_remove(0);
        let (ok, _) = non_prepared_plan_cacheable_with_ctx(&v, &stmt, Some(&is))
            .unwrap_or_else(|e| panic!("{q}: {e}"));
        assert!(!ok, "expected unsupported for `{q}`");
    }

    // Specific rejection reasons & edge cases.
    let reason_cases = [
        (
            "select * from test.v1 where a = 1",
            "queries that access views are not supported",
        ),
        (
            "select * from test.mem_t where a = 1",
            "queries that access in-memory tables",
        ),
        (
            "select * from mysql.user where a = 1",
            "access tables in system schema",
        ),
        (
            "select * from test.t where a = null",
            "query has null constants",
        ),
        (
            "select * from test.t where a = b'101'",
            "query has BIT / HEX literals are not supported",
        ),
        (
            "select * from test.t where a = x'0a'",
            "query has BIT / HEX literals are not supported",
        ),
        (
            "select * from test.t where a = _latin1'abc'",
            "query has values with under-score charset",
        ),
        (
            "select * from test.t, test.t2, test.t3",
            "queries that have more than 2 tables are not supported",
        ),
        (
            "select * from test.t as of timestamp '2026-01-01 00:00:00' where a = 1",
            "query has some unsupported Node",
        ),
        (
            "select a from test.t group by 1",
            "only support group by {columns}'",
        ),
        (
            "select a from test.t order by 1",
            "only support order by {columns}'",
        ),
        (
            "select * from test.t_json_guard where j = 1",
            "query has some filters with JSON, Enum, Set or Bit columns",
        ),
        (
            "select * from test.t_json_guard where e = 1",
            "query has some filters with JSON, Enum, Set or Bit columns",
        ),
        (
            "select * from test.t_json_guard where s = 1",
            "query has some filters with JSON, Enum, Set or Bit columns",
        ),
        (
            "select * from test.t_json_guard where bt = 1",
            "query has some filters with JSON, Enum, Set or Bit columns",
        ),
        (
            "select * from test.t where a = last_insert_id()",
            "query has un-cacheable functions",
        ),
    ];
    for (q, want_reason) in reason_cases {
        let stmt = parse(q, &ParseOptions::default())
            .unwrap_or_else(|e| panic!("{q}: {e}"))
            .stmts
            .swap_remove(0);
        let (ok, reason) = non_prepared_plan_cacheable_with_ctx(&v, &stmt, Some(&is))
            .unwrap_or_else(|e| panic!("{q}: {e}"));
        assert!(!ok, "expected unsupported for `{q}`");
        assert_eq!(reason, want_reason, "{q}");
    }

    // Metric increments on checker-walk rejection, NOT on fast-check rejection.
    let before_fast = tidb_metrics::plan_cache_miss_non_prepared_unsupported_total();
    let fast_reject = parse("select * from test.t for update", &ParseOptions::default())
        .unwrap()
        .stmts
        .swap_remove(0);
    let (ok, reason) = non_prepared_plan_cacheable_with_ctx(&v, &fast_reject, Some(&is)).unwrap();
    assert!(!ok);
    assert_eq!(reason, "not a SELECT statement");
    assert_eq!(
        tidb_metrics::plan_cache_miss_non_prepared_unsupported_total(),
        before_fast
    );

    let walk_reject = parse(
        "select * from test.t where a = null",
        &ParseOptions::default(),
    )
    .unwrap()
    .stmts
    .swap_remove(0);
    let (ok, _) = non_prepared_plan_cacheable_with_ctx(&v, &walk_reject, Some(&is)).unwrap();
    assert!(!ok);
    assert!(
        tidb_metrics::plan_cache_miss_non_prepared_unsupported_total() > before_fast,
        "checker-walk rejection must increment non-prepared-unsupported metric"
    );

    // FOR UPDATE & DML with tidb_enable_non_prepared_plan_cache_for_dml = ON.
    v.enable_non_prepared_plan_cache_for_dml = true;
    let (ok, reason) = non_prepared_plan_cacheable_with_ctx(&v, &fast_reject, Some(&is)).unwrap();
    assert!(
        ok,
        "SELECT ... FOR UPDATE should be cacheable when for_dml = ON, got: {reason}"
    );

    let dml = parse(
        "insert into test.t values (1, 2, 3, 4)",
        &ParseOptions::default(),
    )
    .unwrap()
    .stmts
    .swap_remove(0);
    let (ok, reason) = non_prepared_plan_cacheable_with_ctx(&v, &dml, Some(&is)).unwrap();
    assert!(!ok);
    assert_eq!(reason, "not a SELECT/UPDATE/INSERT/DELETE statement");

    // tidb_enable_plan_cache_for_param_limit = OFF rejects LIMIT.
    v.enable_plan_cache_for_param_limit = false;
    let lim = parse("select * from test.t limit 5", &ParseOptions::default())
        .unwrap()
        .stmts
        .swap_remove(0);
    let (ok, _) = non_prepared_plan_cacheable_with_ctx(&v, &lim, Some(&is)).unwrap();
    assert!(!ok);
    v.enable_plan_cache_for_param_limit = true;

    // Max param limit rejects excessive constants.
    v.state
        .optimizer_fix_control
        .insert(crate::util::fixcontrol::Fix44823, "2".to_owned());
    let too_many = parse(
        "select * from test.t where a = 1 and b = 2 and c = 3",
        &ParseOptions::default(),
    )
    .unwrap()
    .stmts
    .swap_remove(0);
    let (ok, reason) = non_prepared_plan_cacheable_with_ctx(&v, &too_many, Some(&is)).unwrap();
    assert!(!ok);
    assert_eq!(reason, "query has too many constants");
}

#[test]
fn preprocessor_propagates_not_resident_before_privilege_denial() {
    use crate::core::plan_cache_utils::{
        InfoSchemaLookup, NotResidentTarget, is_table_not_resident,
        table_not_resident_by_name_error,
    };
    use crate::core::preprocess::{
        InfoSchemaHandle, PreprocessorReturn, preprocess, with_preprocessor_return,
        with_privilege_manager,
    };
    use crate::core::resolve::new_node_w;
    use tidb_base::mysql::{PrivilegeType, SelectPriv};
    use tidb_model::{DBInfo, TableInfo};
    use tidb_parser::auth::UserIdentity;
    use tidb_privilege::{
        ColumnsPrivRecord, Handle, MySQLPrivilege, PrivilegeManagerRef, UserPrivileges, UserRecord,
    };

    struct AlwaysNotResident;
    impl InfoSchemaLookup for AlwaysNotResident {
        fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
            Err(table_not_resident_by_name_error(schema, table, 7))
        }
        fn table_by_id(&self, _id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
            Ok(None)
        }
        fn schema_by_id(&self, _id: i64) -> Option<Arc<DBInfo>> {
            None
        }
        fn schema_name_by_id(&self, _id: i64) -> Option<CIStr> {
            None
        }
        fn schema_meta_version(&self) -> i64 {
            7
        }
        fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
            Arc::new(AlwaysNotResident)
        }
    }

    let mut mp = MySQLPrivilege::new();
    mp.add_user(UserRecord::new("%", "u_cola", PrivilegeType(0)));
    mp.add_column_priv(ColumnsPrivRecord::new(
        "u_cola", "%", "test", "t", "a", SelectPriv,
    ));
    let handle = Arc::new(Handle::new(mp));
    let pm: PrivilegeManagerRef = Arc::new(UserPrivileges::new("u_cola", "%", handle));

    let mut v = vars();
    v.user = Some(UserIdentity {
        username: "u_cola".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });
    let mut stmt = parse("SELECT a FROM test.t", &ParseOptions::default())
        .unwrap()
        .stmts
        .swap_remove(0);
    let mut node_w = new_node_w(&mut stmt);
    let ret = PreprocessorReturn {
        info_schema: Some(InfoSchemaHandle(Arc::new(AlwaysNotResident))),
        ..Default::default()
    };
    let (_, res) = preprocess(
        &mut v,
        &mut node_w,
        vec![with_preprocessor_return(ret), with_privilege_manager(pm)],
    );
    let err = res.expect_err("SIEVE miss must propagate rather than become 1142");
    assert_eq!(
        is_table_not_resident(&err),
        Some(NotResidentTarget::ByName {
            schema: "test".to_owned(),
            table: "t".to_owned(),
            schema_version: 7,
        }),
        "expected NotResidentByName, got: {err}"
    );
}

#[test]
fn stale_read_wrap_preserves_preloaded_pinned_tables() {
    use crate::core::plan_cache_utils::{InfoSchemaLookup, SessionExtendedLookup};
    use tidb_infoschema::infoschema_v2::new_info_schema_v2;
    use tidb_infoschema::{PinnedTables, new_data};
    use tidb_model::{DBInfo, TableInfo};

    let data = new_data();
    let db = Arc::new(DBInfo {
        id: 1,
        name: CIStr::new("test"),
        state: tidb_model::StatePublic,
        ..Default::default()
    });
    let tbl_info = Arc::new(TableInfo {
        id: 42,
        dbid: 1,
        name: CIStr::new("t"),
        state: tidb_model::StatePublic,
        ..Default::default()
    });
    let tbl_ref = tidb_infoschema::table::mock_table_from_meta(Arc::clone(&tbl_info)).unwrap();
    data.add_db_arc(1, Arc::clone(&db));
    data.add(
        tidb_infoschema::infoschema_v2::TableItem {
            db_name: db.name.clone(),
            db_id: 1,
            table_name: tbl_info.name.clone(),
            table_id: 42,
            schema_version: 0,
            tomb: false,
        },
        Arc::clone(&tbl_ref),
    );
    let stale_is = new_info_schema_v2(None, None, data);
    // Evict from SIEVE cache so raw InfoSchemaV2 lookup would fail with NotResident.
    stale_is.evict_table(&CIStr::new("test"), &CIStr::new("t"));
    let stale_arc = Arc::new(stale_is);

    let mut pinned = PinnedTables::default();
    pinned.insert("test", tbl_ref);
    let pinned_arc = Arc::new(pinned);

    let base_empty = Arc::new(new_info_schema_v2(None, None, new_data()));
    let ext = SessionExtendedLookup::empty(base_empty as Arc<dyn InfoSchemaLookup>)
        .with_stale_pinned_lookup(Arc::new(move |ver| {
            (ver == 0).then(|| Arc::clone(&pinned_arc))
        }));

    let wrapped = ext.wrap_stale_info_schema(stale_arc);
    assert!(wrapped.supports_update_table_info());
    let found = wrapped
        .table_by_name(&CIStr::new("test"), &CIStr::new("t"))
        .expect("stale-read overlay must serve pinned table even when evicted from SIEVE");
    assert_eq!(found.id, 42);
}

#[test]
fn skip_mdl_fast_path_refreshes_reloaded_table_info_and_keeps_same_arc() {
    use tidb_infoschema::infoschema_v2::{TableItem, new_info_schema_v2};
    use tidb_infoschema::new_data;
    use tidb_model::{DBInfo, TableInfo};
    use tidb_parser::model::CIStr;

    let data = new_data();
    let db = Arc::new(DBInfo {
        id: 1,
        name: CIStr::new("test"),
        state: tidb_model::StatePublic,
        ..Default::default()
    });
    let tbl_v1 = Arc::new(TableInfo {
        id: 77,
        dbid: 1,
        name: CIStr::new("t_fast"),
        state: tidb_model::StatePublic,
        revision: 3,
        ..Default::default()
    });
    let tbl_ref_v1 = tidb_infoschema::table::mock_table_from_meta(Arc::clone(&tbl_v1)).unwrap();
    data.add_db_arc(0, Arc::clone(&db));
    data.add(
        TableItem {
            db_name: db.name.clone(),
            db_id: 1,
            table_name: tbl_v1.name.clone(),
            table_id: 77,
            schema_version: 0,
            tomb: false,
        },
        tbl_ref_v1,
    );
    let is_v1 = new_info_schema_v2(None, None, Arc::clone(&data));

    let mut v = vars();
    v.state.txn_ctx.enable_mdl = false; // triggers skip_mdl fast path
    let eval_ctx = tidb_sessionctx::exprstatic::new_eval_context(vec![]);
    let mut stmt = PlanCacheStmt {
        db_name: vec![CIStr::new("test")],
        tbls: vec![Arc::clone(&tbl_v1)],
        ..Default::default()
    };

    // 1. Same Arc<TableInfo> in InfoSchema -> fast path matches and keeps exact same Arc pointer.
    plan_cache_preprocess(
        &mut v,
        eval_ctx.as_ref(),
        false,
        &is_v1,
        None,
        None,
        None,
        &mut stmt,
        &[],
        None,
    )
    .unwrap();
    assert!(Arc::ptr_eq(&stmt.tbls[0], &tbl_v1));
    assert_eq!(stmt.relate_version.get(&77), Some(&3));

    // 2. Replace SIEVE entry with a brand-new Arc<TableInfo> carrying the same (id=77, revision=3)
    //    (simulating SIEVE eviction + TiKV reload). Fast path must refresh stmt.tbls[0] to the new Arc.
    let tbl_reloaded = Arc::new((*tbl_v1).clone());
    assert!(!Arc::ptr_eq(&tbl_v1, &tbl_reloaded));
    let tbl_ref_reloaded =
        tidb_infoschema::table::mock_table_from_meta(Arc::clone(&tbl_reloaded)).unwrap();
    data.add(
        TableItem {
            db_name: db.name.clone(),
            db_id: 1,
            table_name: tbl_reloaded.name.clone(),
            table_id: 77,
            schema_version: 0,
            tomb: false,
        },
        tbl_ref_reloaded,
    );
    plan_cache_preprocess(
        &mut v,
        eval_ctx.as_ref(),
        false,
        &is_v1,
        None,
        None,
        None,
        &mut stmt,
        &[],
        None,
    )
    .unwrap();
    assert!(
        Arc::ptr_eq(&stmt.tbls[0], &tbl_reloaded),
        "skip_mdl fast path must refresh stmt.tbls[i] when InfoSchema holds a reloaded Arc<TableInfo>"
    );
}
