//! End-to-end global SQL binding tests (`D13.2`, `#832`):
//! - Exact-DB and wildcard (`*`) matching with `leastWildcards` precedence
//! - Applying optimizer hints (`USE_INDEX`, `MERGE_JOIN`, `HASH_JOIN`, `LEADING`, `STREAM_AGG`,
//!   `HASH_AGG`) and table index hints (`FORCE INDEX`)
//! - Inline hint replacement, `"The system ignores the hints..."` warning, `"Using the bindSQL: ..."`
//!   note / extra-note, `found_in_binding`, and unconditional AST `originHints` restoration
//! - `EXPLAIN` and `EXPLAIN FORMAT='verbose'` (applied once, no double-matching)
//! - `SET_VAR` / `MAX_EXECUTION_TIME` / `IGNORE_PLAN_CACHE` inside `bind_sql`
//! - `PREPARE` / `EXECUTE` plan cache key differentiation and `IGNORE_PLAN_CACHE`
//! - Invalid binding skipping, `RESOURCE_GROUP` binding planning (D15.2), and clean propagation of
//!   boundary blocks (`D09.17`) without leaking `SET_VAR`

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_base::gostd::time::utc;
use tidb_base::mysql::{NotNullFlag, PriKeyFlag, SQLMode, TypeLong, TypeVarchar};
use tidb_kv::checker::RequestTypeSupportedChecker;
use tidb_kv::kv::{Client, ClientSendOption, Request, Response};
use tidb_model::{ColumnInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_parser::{ParseOptions, collect_table_names, normalize_stmt_for_binding, parse};
use tidb_planner::core::common_plans::Explain;
use tidb_planner::core::physical_plans::{
    PhysicalIndexLookUpReader, PhysicalIndexMergeReader, PhysicalIndexReader, PhysicalIndexScan,
    PhysicalTableReader, PhysicalTableScan,
};
use tidb_planner::core::plan_cache_utils::{
    InfoSchemaLookup, PlanCacheKeyEnv, generate_plan_cache_stmt_with_ast, new_plan_cache_key,
};
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::hint::collect_hint;
use tidb_planner::optimize::{OptimizedPlan, optimize_stmt};
use tidb_planner::planctx::SessionPlanCtx;
use tidb_planner::{PhysicalPlan, PlanCtx};
use tidb_sessionctx::context::{
    DomainAccessor, LatestTableByNameLookup, LatestTableLookup, SqlBindingEntry, SqlBindingLookup,
};
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::stmtctx::new_stmt_ctx_with_time_zone;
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

impl MockIS {
    fn new() -> Self {
        let mut tables = HashMap::new();
        for (db_offset, db) in ["test", "other_db"].iter().enumerate() {
            let base = (db_offset as i64) * 10;
            tables.insert(((*db).into(), "t1".into()), make_table(base + 1, "t1"));
            tables.insert(((*db).into(), "t2".into()), make_table(base + 2, "t2"));
            tables.insert(((*db).into(), "t3".into()), make_table(base + 3, "t3"));
        }
        Self { tables }
    }
}

impl InfoSchemaLookup for MockIS {
    fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
        self.tables
            .get(&(schema.l.clone(), table.l.clone()))
            .map(Arc::clone)
            .ok_or_else(|| {
                tidb_infoschema::error::ErrTableNotExists
                    .gen_with_stack_by_args(tidb_base::go_args![schema.o.clone(), table.o.clone()])
            })
    }
    fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        Ok(self.tables.values().find(|t| t.id == id).map(Arc::clone))
    }
    fn schema_name_by_id(&self, id: i64) -> Option<CIStr> {
        if id <= 10 {
            Some(CIStr::new("test"))
        } else {
            Some(CIStr::new("other_db"))
        }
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

fn make_int_col(id: i64, offset: isize, name: &str, pk: bool) -> Arc<ColumnInfo> {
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

fn make_str_col(id: i64, offset: isize, name: &str) -> Arc<ColumnInfo> {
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

fn make_table(id: i64, name: &str) -> Arc<TableInfo> {
    let cols = vec![
        make_int_col(1, 0, "id", true),
        make_int_col(2, 1, "a", false),
        make_int_col(3, 2, "b", false),
        make_str_col(4, 3, "c"),
    ];
    let idx_a = Arc::new(IndexInfo {
        id: 1,
        name: CIStr::new("idx_a"),
        table: CIStr::new(name),
        columns: Some(vec![IndexColumn {
            name: CIStr::new("a"),
            offset: 1,
            length: tidb_parser::types::UnspecifiedLength,
            ..Default::default()
        }]),
        state: StatePublic,
        ..Default::default()
    });
    let idx_b = Arc::new(IndexInfo {
        id: 2,
        name: CIStr::new("idx_b"),
        table: CIStr::new(name),
        columns: Some(vec![IndexColumn {
            name: CIStr::new("b"),
            offset: 2,
            length: tidb_parser::types::UnspecifiedLength,
            ..Default::default()
        }]),
        state: StatePublic,
        ..Default::default()
    });
    Arc::new(TableInfo {
        id,
        name: CIStr::new(name),
        columns: Some(cols),
        indices: Some(vec![idx_a, idx_b]),
        pk_is_handle: true,
        state: StatePublic,
        ..Default::default()
    })
}

struct MockBindingsDomain {
    fuzzy_entries: HashMap<String, Vec<Arc<SqlBindingEntry>>>,
    exact_entries: HashMap<String, Arc<SqlBindingEntry>>,
    invalid_queued: std::sync::atomic::AtomicUsize,
}

impl MockBindingsDomain {
    fn from_specs(specs: &[(&str, &str, &str)]) -> Arc<Self> {
        let mut fuzzy_entries: HashMap<String, Vec<Arc<SqlBindingEntry>>> = HashMap::new();
        let mut exact_entries: HashMap<String, Arc<SqlBindingEntry>> = HashMap::new();
        for (orig_sql, bind_sql, default_db) in specs {
            let db_lower = default_db.to_lowercase();
            let orig_stmt = parse(orig_sql, &ParseOptions::default())
                .unwrap()
                .stmts
                .pop()
                .unwrap();
            let (orig_norm, exact_digest) =
                normalize_stmt_for_binding(&orig_stmt, &db_lower, false).unwrap();
            let parsed_for_fuzzy = parse(bind_sql, &ParseOptions::default())
                .ok()
                .and_then(|mut o| o.stmts.pop())
                .unwrap_or(orig_stmt);
            let (_, fuzzy_digest) =
                normalize_stmt_for_binding(&parsed_for_fuzzy, "", true).unwrap();
            let table_names = collect_table_names(&parsed_for_fuzzy);
            let is_universal = db_lower == "*" || table_names.iter().any(|(s, _)| s == "*");
            let entry = Arc::new(SqlBindingEntry {
                original_sql: orig_norm,
                bind_sql: (*bind_sql).to_owned(),
                default_db: db_lower,
                status: "enabled".to_owned(),
                create_time: Default::default(),
                update_time: Default::default(),
                charset: "utf8mb4".to_owned(),
                collation: "utf8mb4_bin".to_owned(),
                source: "manual".to_owned(),
                sql_digest: exact_digest.clone(),
                raw_sql_digest: exact_digest.clone(),
                plan_digest: String::new(),
                fuzzy_digest: fuzzy_digest.clone(),
                table_names,
                is_universal,
                unported_ast: false,
                invalid: std::sync::atomic::AtomicBool::new(false),
                compiled_hints: OnceLock::new(),
                compiled_id: OnceLock::new(),
            });
            fuzzy_entries
                .entry(fuzzy_digest)
                .or_default()
                .push(Arc::clone(&entry));
            if !is_universal {
                exact_entries.insert(exact_digest, entry);
            }
        }
        Arc::new(Self {
            fuzzy_entries,
            exact_entries,
            invalid_queued: std::sync::atomic::AtomicUsize::new(0),
        })
    }
}

impl DomainAccessor for MockBindingsDomain {
    fn latest_schema_version(&self) -> Option<i64> {
        Some(1)
    }
    fn latest_table_by_id_resident(&self, _: i64) -> LatestTableLookup {
        LatestTableLookup::NotFound
    }
    fn latest_table_by_name_resident(&self, _: &CIStr, _: &CIStr) -> LatestTableByNameLookup {
        LatestTableByNameLookup::NotFound
    }
    fn has_any_enabled_sql_binding(&self) -> bool {
        !self.fuzzy_entries.is_empty() || !self.exact_entries.is_empty()
    }
    fn sql_binding_candidates(
        &self,
        exact_digest: Option<&str>,
        fuzzy_digest: Option<&str>,
    ) -> SqlBindingLookup {
        let by_fuzzy = fuzzy_digest
            .and_then(|fd| self.fuzzy_entries.get(fd))
            .cloned()
            .unwrap_or_default();
        let exact_fallback = exact_digest
            .and_then(|ed| self.exact_entries.get(ed))
            .cloned();
        if by_fuzzy.is_empty() && exact_fallback.is_none() {
            SqlBindingLookup::None
        } else {
            SqlBindingLookup::Candidates {
                by_fuzzy,
                exact_fallback,
            }
        }
    }
    fn add_invalid_global_binding(&self, _entry: Arc<SqlBindingEntry>) {
        self.invalid_queued
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

fn make_vars(db: &str) -> SessionVars {
    let mut vars = SessionVars::new(Box::new(DummyGlobals));
    vars.current_db = db.to_owned();
    vars.sql_mode = SQLMode(0).0;
    vars.set_system_var("div_precision_increment", "4").unwrap();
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

fn make_plan_ctx<'a>(vars: &'a mut SessionVars, domain: Arc<dyn DomainAccessor>) -> PlanCtx<'a> {
    let expr_ctx = build_expr_ctx(vars);
    let mut ctx = PlanCtx::new(vars, expr_ctx);
    ctx.refresh_expr_ctx = Some(Arc::new(|v| build_expr_ctx(v)));
    ctx.client = Some(Arc::new(MockClient));
    ctx.has_dirty_content = Some(Arc::new(|_| false));
    ctx.domain_accessor = Some(domain);
    ctx
}

fn collect_ops(p: &dyn PhysicalPlan, out: &mut Vec<String>) {
    if let Some(e) = p.as_any().downcast_ref::<Explain>() {
        if let Some(target) = &e.target_plan {
            collect_ops(&**target, out);
        }
        return;
    }
    let mut label = p.tp().to_owned();
    if let Some(scan) = p.as_any().downcast_ref::<PhysicalIndexScan>() {
        label.push('(');
        label.push_str(&scan.index.name.o);
        label.push(')');
    } else if let Some(scan) = p.as_any().downcast_ref::<PhysicalTableScan>() {
        label.push('(');
        label.push_str(&scan.table.name.o);
        label.push(')');
    }
    out.push(label);
    for ch in p.children() {
        collect_ops(&**ch, out);
    }
    if let Some(r) = p.as_any().downcast_ref::<PhysicalTableReader>()
        && let Some(tp) = &r.table_plan
    {
        collect_ops(&**tp, out);
    } else if let Some(r) = p.as_any().downcast_ref::<PhysicalIndexReader>()
        && let Some(ip) = &r.index_plan
    {
        collect_ops(&**ip, out);
    } else if let Some(r) = p.as_any().downcast_ref::<PhysicalIndexLookUpReader>() {
        if let Some(ip) = &r.index_plan {
            collect_ops(&**ip, out);
        }
        if let Some(tp) = &r.table_plan {
            collect_ops(&**tp, out);
        }
    } else if let Some(r) = p.as_any().downcast_ref::<PhysicalIndexMergeReader>() {
        if r.is_intersection_type {
            out.push("IndexMergeType(intersection)".to_owned());
        }
        for pp in &r.partial_plans {
            collect_ops(&**pp, out);
        }
        if let Some(tp) = &r.table_plan {
            collect_ops(&**tp, out);
        }
    }
}

fn plan_with_binding(
    sql: &str,
    db: &str,
    domain: Arc<dyn DomainAccessor>,
    configure: impl FnOnce(&mut SessionVars),
) -> (Vec<String>, SessionVars, tidb_parser::ast::Stmt) {
    collate::set_new_collation_enabled_for_test(true);
    let is = MockIS::new();
    let mut vars = make_vars(db);
    configure(&mut vars);
    let mut stmt = parse(sql, &ParseOptions::default())
        .unwrap()
        .stmts
        .pop()
        .unwrap();
    let ops = {
        let mut ctx = make_plan_ctx(&mut vars, domain);
        let mut node = new_node_w(&mut stmt);
        let (plan, _) = optimize_stmt(&mut ctx, &mut node, &is, None)
            .unwrap_or_else(|e| panic!("optimize failed for `{sql}`: {e}"));
        let OptimizedPlan::Physical(p) = plan else {
            panic!("expected physical plan");
        };
        let mut ops = Vec::new();
        collect_ops(&*p, &mut ops);
        ops
    };
    (ops, vars, stmt)
}

#[test]
fn exact_db_binding_applies_use_index_force_index_join_and_agg_hints() {
    // 1. USE_INDEX optimizer hint + single-element IN-list normalization.
    let domain_idx = MockBindingsDomain::from_specs(&[(
        "SELECT * FROM `test`.`t1` WHERE `a` IN (1, 2) AND `b` = 3",
        "SELECT /*+ USE_INDEX(t1, idx_a) */ * FROM `test`.`t1` WHERE `a` IN (1, 2) AND `b` = 3",
        "test",
    )]);
    let (ops_a, vars_a, _) = plan_with_binding(
        "SELECT * FROM t1 WHERE a IN (42) AND b = 9",
        "test",
        Arc::clone(&domain_idx) as Arc<dyn DomainAccessor>,
        |_| {},
    );
    assert!(
        ops_a.iter().any(|o| o.contains("Scan(idx_a)")),
        "expected index scan on idx_a, got {ops_a:?}"
    );
    assert!(vars_a.found_in_binding);
    assert!(
        vars_a
            .stmt_ctx()
            .get_extra_warnings()
            .iter()
            .any(|w| w.err.to_string().contains("Using the bindSQL:")),
        "expected Using the bindSQL extra note"
    );

    // Turning off `tidb_use_plan_baselines` skips the binding.
    let (_, vars_off, _) = plan_with_binding(
        "SELECT * FROM t1 WHERE a IN (42) AND b = 9",
        "test",
        Arc::clone(&domain_idx) as Arc<dyn DomainAccessor>,
        |v| v.use_plan_baselines = false,
    );
    assert!(!vars_off.found_in_binding);

    // Different database (`other_db`) does NOT match `test.t1` binding.
    let (_, vars_other, _) = plan_with_binding(
        "SELECT * FROM t1 WHERE a IN (42) AND b = 9",
        "other_db",
        domain_idx,
        |_| {},
    );
    assert!(!vars_other.found_in_binding);

    // 2. Table index hint (`FORCE INDEX`) without `USE db` (explicitly qualified `test.t1`).
    let domain_force = MockBindingsDomain::from_specs(&[(
        "SELECT * FROM `test`.`t1` WHERE `b` = 1",
        "SELECT * FROM `test`.`t1` FORCE INDEX (`idx_b`) WHERE `b` = 1",
        "test",
    )]);
    let (ops_force, vars_force, _) = plan_with_binding(
        "SELECT * FROM test.t1 WHERE b = 7",
        "",
        domain_force,
        |_| {},
    );
    assert!(
        ops_force.iter().any(|o| o.contains("Scan(idx_b)")),
        "expected index scan on idx_b from FORCE INDEX binding, got {ops_force:?}"
    );
    assert!(vars_force.found_in_binding);

    // 3. MERGE_JOIN vs HASH_JOIN binding on a two-table join.
    let domain_mj = MockBindingsDomain::from_specs(&[(
        "SELECT * FROM `test`.`t1` JOIN `test`.`t2` ON `t1`.`a` = `t2`.`a`",
        "SELECT /*+ MERGE_JOIN(t1, t2) */ * FROM `test`.`t1` JOIN `test`.`t2` ON `t1`.`a` = `t2`.`a`",
        "test",
    )]);
    let (ops_mj, vars_mj, _) = plan_with_binding(
        "SELECT * FROM t1 JOIN t2 ON t1.a = t2.a",
        "test",
        domain_mj,
        |_| {},
    );
    assert!(
        ops_mj.iter().any(|o| o == "MergeJoin"),
        "expected MergeJoin from binding, got {ops_mj:?}"
    );
    assert!(vars_mj.found_in_binding);

    // 4. STREAM_AGG binding.
    let domain_agg = MockBindingsDomain::from_specs(&[(
        "SELECT `a`, COUNT(*) FROM `test`.`t1` GROUP BY `a`",
        "SELECT /*+ STREAM_AGG() */ `a`, COUNT(*) FROM `test`.`t1` GROUP BY `a`",
        "test",
    )]);
    let (ops_agg, vars_agg, _) = plan_with_binding(
        "SELECT a, COUNT(*) FROM t1 GROUP BY a",
        "test",
        domain_agg,
        |_| {},
    );
    assert!(
        ops_agg.iter().any(|o| o == "StreamAgg"),
        "expected StreamAgg from binding, got {ops_agg:?}"
    );
    assert!(vars_agg.found_in_binding);
}

#[test]
fn cross_db_leading_binding_keeps_empty_db_and_applies_join_order() {
    // Regression test for Go v8.5.8 `ParseHintsSet` parity: `LEADING(y, x)` must NOT get the
    // default DB (`test`) filled into `HintData::Leading`, so cross-DB aliases (`other_db.t1 y`)
    // match and apply the join order cleanly without `1815 leading hint is inapplicable`.
    collate::set_new_collation_enabled_for_test(true);
    let is = MockIS::new();
    let domain = MockBindingsDomain::from_specs(&[(
        "SELECT `x`.`c` FROM `test`.`t1` AS `x` JOIN `other_db`.`t1` AS `y` ON `x`.`a` = `y`.`a`",
        "SELECT /*+ LEADING(y, x) HASH_JOIN(x) */ `x`.`c` FROM `test`.`t1` AS `x` JOIN `other_db`.`t1` AS `y` ON `x`.`a` = `y`.`a`",
        "test",
    )]);
    let mut vars = make_vars("test");
    vars.enable_advanced_join_hint = true; // Go v8.5.8 default: tidb_opt_advanced_join_hint = ON
    let mut stmt = parse(
        "SELECT x.c FROM t1 x JOIN other_db.t1 y ON x.a = y.a",
        &ParseOptions::default(),
    )
    .unwrap()
    .stmts
    .pop()
    .unwrap();
    let explain_info = {
        let mut ctx = make_plan_ctx(&mut vars, domain as Arc<dyn DomainAccessor>);
        let mut node = new_node_w(&mut stmt);
        let (plan, _) = optimize_stmt(&mut ctx, &mut node, &is, None).unwrap();
        let OptimizedPlan::Physical(p) = plan else {
            panic!("expected physical plan");
        };
        fn find_hj_info(p: &dyn PhysicalPlan, ctx: &PlanCtx<'_>) -> Option<String> {
            if p.tp() == "HashJoin" {
                return Some(p.explain_info(ctx));
            }
            for ch in p.children() {
                if let Some(info) = find_hj_info(&**ch, ctx) {
                    return Some(info);
                }
            }
            None
        }
        find_hj_info(&*p, &ctx).expect("expected HashJoin")
    };
    assert!(vars.found_in_binding);
    assert!(
        explain_info.contains("eq(other_db.t1.a, test.t1.a)"),
        "expected LEADING(y, x) join order with other_db.t1 on left, got: {explain_info}"
    );
    let warns: Vec<String> = vars
        .stmt_ctx()
        .get_warnings()
        .iter()
        .map(|w| w.err.to_string())
        .collect();
    assert!(
        !warns
            .iter()
            .any(|w| w.contains("leading hint is inapplicable")),
        "cross-DB LEADING binding must not warn inapplicable: {warns:?}"
    );
}

#[test]
fn wildcard_binding_respects_fuzzy_flag_and_least_wildcards_precedence() {
    let domain = MockBindingsDomain::from_specs(&[
        // Wildcard binding (`*.t1`, 1 wildcard) forces idx_b.
        (
            "SELECT * FROM `*`.`t1` WHERE `a` = 1 AND `b` = 2",
            "SELECT /*+ USE_INDEX(t1, idx_b) */ * FROM `*`.`t1` WHERE `a` = 1 AND `b` = 2",
            "*",
        ),
        // Exact DB binding (`test.t1`, 0 wildcards) forces idx_a.
        (
            "SELECT * FROM `test`.`t1` WHERE `a` = 1 AND `b` = 2",
            "SELECT /*+ USE_INDEX(t1, idx_a) */ * FROM `test`.`t1` WHERE `a` = 1 AND `b` = 2",
            "test",
        ),
    ]);

    // In `other_db` with `enable_fuzzy_binding = OFF`: wildcard binding is NOT applied.
    let (_, vars_no_fuzzy, _) = plan_with_binding(
        "SELECT * FROM t1 WHERE a = 5 AND b = 6",
        "other_db",
        Arc::clone(&domain) as Arc<dyn DomainAccessor>,
        |v| v.enable_fuzzy_binding = false,
    );
    assert!(!vars_no_fuzzy.found_in_binding);

    // In `other_db` with `enable_fuzzy_binding = ON`: wildcard binding IS applied (idx_b).
    let (ops_fuzzy, vars_fuzzy, _) = plan_with_binding(
        "SELECT * FROM t1 WHERE a = 5 AND b = 6",
        "other_db",
        Arc::clone(&domain) as Arc<dyn DomainAccessor>,
        |v| v.enable_fuzzy_binding = true,
    );
    assert!(vars_fuzzy.found_in_binding);
    assert!(
        ops_fuzzy.iter().any(|o| o.contains("Scan(idx_b)")),
        "expected wildcard idx_b in other_db, got {ops_fuzzy:?}"
    );

    // In `test` with `enable_fuzzy_binding = ON`: exact binding (0 wildcards) MUST beat wildcard (1 wildcard)!
    let (ops_exact, vars_exact, _) = plan_with_binding(
        "SELECT * FROM t1 WHERE a = 5 AND b = 6",
        "test",
        domain,
        |v| v.enable_fuzzy_binding = true,
    );
    assert!(vars_exact.found_in_binding);
    assert!(
        ops_exact.iter().any(|o| o.contains("Scan(idx_a)")),
        "exact binding must beat wildcard binding, got {ops_exact:?}"
    );
}

#[test]
fn inline_hints_replaced_with_warning_and_origin_ast_restored() {
    let bind_sql =
        "SELECT /*+ USE_INDEX(t1, idx_a) */ * FROM `test`.`t1` WHERE `a` = 1 AND `b` = 2";
    let domain = MockBindingsDomain::from_specs(&[(
        "SELECT * FROM `test`.`t1` WHERE `a` = 1 AND `b` = 2",
        bind_sql,
        "test",
    )]);

    let (ops, vars, stmt) = plan_with_binding(
        "SELECT /*+ USE_INDEX(t1, idx_b) */ * FROM t1 WHERE a = 5 AND b = 6",
        "test",
        domain,
        |_| {},
    );
    assert!(vars.found_in_binding);
    assert!(
        ops.iter().any(|o| o.contains("Scan(idx_a)")),
        "binding hint idx_a must override inline hint idx_b, got {ops:?}"
    );
    assert!(
        vars.stmt_ctx().get_warnings().iter().any(|w| w.err.to_string().contains(
            "The system ignores the hints in the current query and uses the hints specified in the bindSQL:"
        )),
        "expected inline-hint-ignored warning, got {:?}",
        vars.stmt_ctx().get_warnings()
    );
    // Caller's AST must be restored to its original inline hint after optimize_stmt!
    assert_eq!(
        collect_hint(&stmt).restore().unwrap(),
        "use_index(`t1` `idx_b`)",
        "originHints must be restored on the AST"
    );
}

#[test]
fn explain_and_verbose_explain_apply_binding_once_with_expected_notes() {
    let bind_sql =
        "SELECT /*+ USE_INDEX(t1, idx_a) */ * FROM `test`.`t1` WHERE `a` = 1 AND `b` = 2";
    let domain = MockBindingsDomain::from_specs(&[(
        "SELECT * FROM `test`.`t1` WHERE `a` = 1 AND `b` = 2",
        bind_sql,
        "test",
    )]);

    // 1. Standard EXPLAIN: binding applied once, Using the bindSQL in extra_warnings, no ignores warning.
    let (ops, vars, _) = plan_with_binding(
        "EXPLAIN SELECT * FROM t1 WHERE a = 5 AND b = 6",
        "test",
        Arc::clone(&domain) as Arc<dyn DomainAccessor>,
        |_| {},
    );
    assert!(vars.found_in_binding);
    assert!(
        ops.iter().any(|o| o.contains("Scan(idx_a)")),
        "EXPLAIN must apply binding, got {ops:?}"
    );
    let extra_bind_notes = vars
        .stmt_ctx()
        .get_extra_warnings()
        .iter()
        .filter(|w| w.err.to_string().contains("Using the bindSQL:"))
        .count();
    assert_eq!(
        extra_bind_notes, 1,
        "EXPLAIN must emit Using the bindSQL exactly once"
    );
    assert!(
        !vars
            .stmt_ctx()
            .get_warnings()
            .iter()
            .any(|w| w.err.to_string().contains("ignores the hints")),
        "EXPLAIN without inline hints must not warn about ignoring hints"
    );

    // 2. EXPLAIN FORMAT='verbose': executor::select::reset_context_of_stmt sets in_verbose_explain;
    //    Using the bindSQL appears once in warnings/notes (not extra_warnings).
    let (ops_v, vars_v, _) = plan_with_binding(
        "EXPLAIN FORMAT='verbose' SELECT * FROM t1 WHERE a = 5 AND b = 6",
        "test",
        domain,
        |v| v.stmt_ctx_mut().in_verbose_explain = true,
    );
    assert!(vars_v.found_in_binding);
    assert!(ops_v.iter().any(|o| o.contains("Scan(idx_a)")));
    let verbose_bind_notes = vars_v
        .stmt_ctx()
        .get_warnings()
        .iter()
        .filter(|w| w.err.to_string().contains("Using the bindSQL:"))
        .count();
    assert_eq!(
        verbose_bind_notes, 1,
        "EXPLAIN FORMAT='verbose' must emit Using the bindSQL note exactly once"
    );
}

#[test]
fn set_var_and_stmt_hints_inside_binding_apply_and_record_restore() {
    let domain = MockBindingsDomain::from_specs(&[(
        "SELECT 1 / 3 FROM `test`.`t1` WHERE `a` = 1",
        "SELECT /*+ SET_VAR(div_precision_increment=8) MAX_EXECUTION_TIME(1234) */ 1 / 3 FROM `test`.`t1` WHERE `a` = 1",
        "test",
    )]);

    let (_, vars, _) =
        plan_with_binding("SELECT 1 / 3 FROM t1 WHERE a = 5", "test", domain, |_| {});
    assert!(vars.found_in_binding);
    assert_eq!(vars.div_precision_increment, 8);
    assert_eq!(vars.stmt_ctx().stmt_hints.max_execution_time, 1234);
    assert_eq!(
        vars.stmt_ctx()
            .set_var_hint_restore
            .as_ref()
            .and_then(|m| m.get("div_precision_increment"))
            .map(String::as_str),
        Some("4"),
        "original div_precision_increment must be recorded for post-statement restore"
    );
}

#[test]
fn prepared_plan_cache_key_includes_binding_and_respects_ignore_plan_cache() {
    let is = MockIS::new();
    let sql = "SELECT * FROM t1 WHERE a = ?";
    let stmt = parse(sql, &ParseOptions::default())
        .unwrap()
        .stmts
        .pop()
        .unwrap();
    let mut vars = make_vars("test");
    let parts = SessionPlanCtx {
        expr_ctx: build_expr_ctx(&vars),
        refresh_expr_ctx: None,
        client: Some(Arc::new(MockClient)),
        advise_txn_warmup: None,
        has_dirty_content: Some(Arc::new(|_| false)),
        instance_plan_cache: None,
        domain_info_schema: None,
        stats_handle: None,
        domain_accessor: None,
        privilege_manager: None,
        session_manager: None,
        eval_subquery_first_row: None,
        plan_cache_stale_read: None,
    };
    let mut plan_ctx = parts.plan_ctx(&mut vars);
    let (mut pc_stmt, _, _) =
        generate_plan_cache_stmt_with_ast(&mut plan_ctx, false, sql, stmt, 1, &is, None).unwrap();

    // 1. Different bindings produce different plan cache keys.
    let dom1 = MockBindingsDomain::from_specs(&[(
        "SELECT * FROM `test`.`t1` WHERE `a` = 1",
        "SELECT /*+ USE_INDEX(t1, idx_a) */ * FROM `test`.`t1` WHERE `a` = 1",
        "test",
    )]);
    let dom2 = MockBindingsDomain::from_specs(&[(
        "SELECT * FROM `test`.`t1` WHERE `a` = 1",
        "SELECT /*+ USE_INDEX(t1, idx_b) */ * FROM `test`.`t1` WHERE `a` = 1",
        "test",
    )]);
    let (binding1, cacheable1, reason1) = new_plan_cache_key(
        &mut vars,
        &mut pc_stmt,
        &PlanCacheKeyEnv {
            domain_is: None,
            stats_handle: None,
            domain_accessor: Some(dom1.as_ref()),
        },
    )
    .unwrap();
    let key1 = pc_stmt.cache_key.clone();
    let (binding2, cacheable2, reason2) = new_plan_cache_key(
        &mut vars,
        &mut pc_stmt,
        &PlanCacheKeyEnv {
            domain_is: None,
            stats_handle: None,
            domain_accessor: Some(dom2.as_ref()),
        },
    )
    .unwrap();
    let key2 = pc_stmt.cache_key.clone();
    assert!(cacheable1 && reason1.is_empty());
    assert!(cacheable2 && reason2.is_empty());
    assert_ne!(binding1, binding2);
    assert_ne!(
        key1, key2,
        "different BindSQL must yield different plan cache keys"
    );

    // 2. ignore_plan_cache() in binding skips plan cache with Go's reason.
    let dom_ignore = MockBindingsDomain::from_specs(&[(
        "SELECT * FROM `test`.`t1` WHERE `a` = 1",
        "SELECT /*+ ignore_plan_cache() */ * FROM `test`.`t1` WHERE `a` = 1",
        "test",
    )]);
    vars.set_stmt_ctx(Arc::new(new_stmt_ctx_with_time_zone(utc())));
    let (binding_ign, cacheable_ign, reason_ign) = new_plan_cache_key(
        &mut vars,
        &mut pc_stmt,
        &PlanCacheKeyEnv {
            domain_is: None,
            stats_handle: None,
            domain_accessor: Some(dom_ignore.as_ref()),
        },
    )
    .unwrap();
    assert!(!binding_ign.is_empty());
    assert!(
        !cacheable_ign,
        "IGNORE_PLAN_CACHE binding must mark statement uncacheable"
    );
    assert_eq!(reason_ign, "ignore plan cache by binding");
}

#[test]
fn invalid_binding_is_skipped_and_boundary_block_propagates_without_leaking_set_var() {
    // 1. Completely invalid hint in bind_sql (`non_exist_hint()`) is skipped like Go prepareHints.
    let dom_invalid = MockBindingsDomain::from_specs(&[(
        "SELECT * FROM `test`.`t1` WHERE `a` = 1",
        "SELECT /*+ non_exist_hint() */ * FROM `test`.`t1` WHERE `a` = 1",
        "test",
    )]);
    let (_, vars_inv, _) =
        plan_with_binding("SELECT * FROM t1 WHERE a = 9", "test", dom_invalid, |_| {});
    assert!(
        !vars_inv.found_in_binding,
        "invalid hint binding must be skipped"
    );

    // 2. Binding with RESOURCE_GROUP + SET_VAR now plans cleanly (D15.2 S1), matching Go v8.5.8
    //    (sets `found_in_binding` and emits warning 8250 for unknown resource group `rg1`).
    let is = MockIS::new();
    let dom_rg = MockBindingsDomain::from_specs(&[(
        "SELECT * FROM `test`.`t1` WHERE `a` = 1",
        "SELECT /*+ SET_VAR(div_precision_increment=9) RESOURCE_GROUP(rg1) */ * FROM `test`.`t1` WHERE `a` = 1",
        "test",
    )]);
    let (_, vars_rg, _) = plan_with_binding(
        "SELECT * FROM t1 WHERE a = 9",
        "test",
        dom_rg as Arc<dyn DomainAccessor>,
        |_| {},
    );
    assert!(
        vars_rg.found_in_binding,
        "RESOURCE_GROUP + SET_VAR binding must apply cleanly under D15.2 S1"
    );
    assert!(
        vars_rg
            .stmt_ctx()
            .get_warnings()
            .iter()
            .any(|w| w.err.code() == 8250),
        "expected warning 8250 for unknown resource group 'rg1', got {:?}",
        vars_rg.stmt_ctx().get_warnings()
    );

    // 3. Binding that hits a boundary block (here cascades planner, D09.17) must propagate the
    //    block cleanly and NOT leak an earlier `SET_VAR` value into `SessionVars`.
    let dom_blocked = MockBindingsDomain::from_specs(&[(
        "SELECT * FROM `test`.`t1` WHERE `a` = 1",
        "SELECT /*+ SET_VAR(div_precision_increment=9) SET_VAR(tidb_enable_cascades_planner=ON) */ * FROM `test`.`t1` WHERE `a` = 1",
        "test",
    )]);
    let mut vars = make_vars("test");
    assert_eq!(vars.div_precision_increment, 4);
    let mut stmt = parse("SELECT * FROM t1 WHERE a = 9", &ParseOptions::default())
        .unwrap()
        .stmts
        .pop()
        .unwrap();
    let err = {
        let mut ctx = make_plan_ctx(&mut vars, dom_blocked as Arc<dyn DomainAccessor>);
        let mut node = new_node_w(&mut stmt);
        optimize_stmt(&mut ctx, &mut node, &is, None)
            .err()
            .expect("cascades binding must fail closed at D09.17")
    };
    assert_eq!(blocked_by(&err), Some("D09.17"), "unexpected error: {err}");
    assert_eq!(
        vars.div_precision_increment, 4,
        "SET_VAR must be reverted when binding hits a boundary block"
    );
}

#[test]
fn use_index_merge_global_binding_applies_intersection_plan() {
    // Regression for `planner/core/indexmerge_intersection:12`: a global binding carrying
    // `USE_INDEX_MERGE` must force an intersection IndexMerge plan for both bare queries and
    // `EXPLAIN`, matching the explicit inline hint while leaving the unbound query on a single
    // access path.
    let empty_domain = MockBindingsDomain::from_specs(&[]);
    let (ops_unbound, vars_unbound, _) = plan_with_binding(
        "EXPLAIN SELECT * FROM t1 WHERE a = 10 AND b = 20",
        "test",
        Arc::clone(&empty_domain) as Arc<dyn DomainAccessor>,
        |_| {},
    );
    assert!(
        !vars_unbound.found_in_binding,
        "unbound query must not match a binding"
    );
    assert!(
        !ops_unbound.iter().any(|o| o.contains("IndexMerge")),
        "baseline query without binding should not pick IndexMerge, got {ops_unbound:?}"
    );

    let (ops_inline, _, _) = plan_with_binding(
        "EXPLAIN SELECT /*+ USE_INDEX_MERGE(t1, idx_a, idx_b) */ * FROM t1 WHERE a = 10 AND b = 20",
        "test",
        empty_domain as Arc<dyn DomainAccessor>,
        |_| {},
    );

    let bind_sql = "SELECT /*+ USE_INDEX_MERGE(t1, idx_a, idx_b) */ * FROM `test`.`t1` WHERE `a` = 10 AND `b` = 20";
    let domain = MockBindingsDomain::from_specs(&[(
        "SELECT * FROM `test`.`t1` WHERE `a` = 10 AND `b` = 20",
        bind_sql,
        "test",
    )]);
    let (ops_bound, vars_bound, stmt_after) = plan_with_binding(
        "EXPLAIN SELECT * FROM t1 WHERE a = 99 AND b = 42",
        "test",
        domain as Arc<dyn DomainAccessor>,
        |_| {},
    );
    assert!(vars_bound.found_in_binding);
    assert_eq!(
        ops_bound, ops_inline,
        "global USE_INDEX_MERGE binding must produce the same plan as the inline hint"
    );
    assert!(
        ops_bound.iter().any(|o| o == "IndexMerge"),
        "expected IndexMerge root operator, got {ops_bound:?}"
    );
    assert!(
        ops_bound
            .iter()
            .any(|o| o == "IndexMergeType(intersection)"),
        "expected intersection IndexMerge, got {ops_bound:?}"
    );
    assert!(
        ops_bound.iter().any(|o| o.contains("Scan(idx_a)")),
        "expected partial scan on idx_a, got {ops_bound:?}"
    );
    assert!(
        ops_bound.iter().any(|o| o.contains("Scan(idx_b)")),
        "expected partial scan on idx_b, got {ops_bound:?}"
    );
    assert!(
        ops_bound.iter().any(|o| o.contains("Scan(t1)")),
        "expected table rowid scan on t1, got {ops_bound:?}"
    );
    assert!(
        vars_bound
            .stmt_ctx()
            .get_extra_warnings()
            .iter()
            .any(|w| w.err.to_string().contains("Using the bindSQL:")),
        "expected `Using the bindSQL:` extra warning, got {:?}",
        vars_bound.stmt_ctx().get_extra_warnings()
    );
    assert!(
        collect_hint(&stmt_after).restore().unwrap().is_empty(),
        "original AST hints must be restored after optimization"
    );
}

#[test]
fn d132_s2_param_marker_checker_detects_placeholders() {
    use tidb_planner::session_binding::stmt_has_param_marker;

    let with_param = parse("SELECT * FROM t1 WHERE a = ?", &ParseOptions::default())
        .unwrap()
        .stmts
        .pop()
        .unwrap();
    assert!(stmt_has_param_marker(&with_param));

    let without_param = parse("SELECT * FROM t1 WHERE a = 1", &ParseOptions::default())
        .unwrap()
        .stmts
        .pop()
        .unwrap();
    assert!(!stmt_has_param_marker(&without_param));
}

#[test]
fn d132_s2_session_binding_handle_crud_and_session_overrides_global() {
    use tidb_base::gostd::time::utc;
    use tidb_parser::digest_normalized;
    use tidb_planner::session_binding::{SessionBindingSpec, new_session_binding_handle};
    use tidb_sessionctx::session_binding::SessionBindingStore as _;

    // Exact global binding on `test.t1` forcing `idx_a`.
    let global_domain = MockBindingsDomain::from_specs(&[(
        "SELECT * FROM `test`.`t1` WHERE `a` = 1 AND `b` = 2",
        "SELECT /*+ USE_INDEX(t1, idx_a) */ * FROM `test`.`t1` WHERE `a` = 1 AND `b` = 2",
        "test",
    )]);

    // Universal (`*.t1`) session binding forcing `idx_b`. Even though the session binding has
    // MORE wildcards than the exact global binding, Go `matchSQLBinding` (`binding_match.go:82-92`)
    // unconditionally prefers any matched session binding over global bindings.
    let session_handle = Arc::new(new_session_binding_handle());
    let (norm_orig, _) = normalize_stmt_for_binding(
        &parse(
            "SELECT * FROM *.t1 WHERE a = 1 AND b = 2",
            &ParseOptions::default(),
        )
        .unwrap()
        .stmts[0],
        "",
        true,
    )
    .unwrap();
    session_handle
        .create_session_binding(
            vec![SessionBindingSpec {
                original_sql: norm_orig.clone(),
                bind_sql: "SELECT /*+ USE_INDEX(t1, idx_b) */ * FROM *.t1 WHERE a = 1 AND b = 2"
                    .to_owned(),
                default_db: "*".to_owned(),
                status: "enabled".to_owned(),
                source: "manual".to_owned(),
                ..Default::default()
            }],
            &utc(),
        )
        .expect("create_session_binding succeeds");

    assert!(session_handle.has_any_enabled());
    assert_eq!(session_handle.get_all_session_bindings().len(), 1);

    // With `enable_fuzzy_binding == false`, the wildcard session binding does not match, so the
    // exact global binding (`idx_a`) applies.
    let sh_for_plan_off: Arc<dyn tidb_sessionctx::session_binding::SessionBindingStore> =
        Arc::clone(&session_handle) as _;
    let (ops_off, vars_off, _) = plan_with_binding(
        "SELECT * FROM t1 WHERE a = 10 AND b = 20",
        "test",
        Arc::clone(&global_domain) as Arc<dyn DomainAccessor>,
        move |v| {
            v.enable_fuzzy_binding = false;
            v.state.session_binding_handle = Some(sh_for_plan_off);
        },
    );
    assert!(vars_off.found_in_binding);
    assert!(
        ops_off.iter().any(|o| o.contains("Scan(idx_a)")),
        "fuzzy session binding must be skipped when enable_fuzzy_binding=false, got {ops_off:?}"
    );

    // With `enable_fuzzy_binding == true`, the wildcard session binding (`idx_b`) unconditionally
    // overrides the exact global binding (`idx_a`) even though it has more wildcards.
    let sh_for_plan: Arc<dyn tidb_sessionctx::session_binding::SessionBindingStore> =
        Arc::clone(&session_handle) as _;
    let (ops_sess, vars_sess, _) = plan_with_binding(
        "SELECT * FROM t1 WHERE a = 10 AND b = 20",
        "test",
        Arc::clone(&global_domain) as Arc<dyn DomainAccessor>,
        move |v| {
            v.enable_fuzzy_binding = true;
            v.state.session_binding_handle = Some(sh_for_plan);
        },
    );
    assert!(vars_sess.found_in_binding);
    assert!(
        ops_sess.iter().any(|o| o.contains("Scan(idx_b)")),
        "session binding must override global binding unconditionally, got {ops_sess:?}"
    );

    // DropSessionBinding rejects empty digest (Go `session_handle.go:103-105`).
    let empty_err = session_handle
        .drop_session_binding(&[String::new()])
        .expect_err("empty sql digest must fail");
    assert!(
        empty_err.to_string().contains("sql digest is empty"),
        "unexpected error: {empty_err}"
    );

    // Dropping the session binding falls back to the global binding (`idx_a`).
    let digest = digest_normalized(&norm_orig).string().to_owned();
    session_handle
        .drop_session_binding(&[digest])
        .expect("drop_session_binding succeeds");
    assert!(!session_handle.has_any_enabled());

    let sh_after_drop: Arc<dyn tidb_sessionctx::session_binding::SessionBindingStore> =
        Arc::clone(&session_handle) as _;
    let (ops_global, vars_global, _) = plan_with_binding(
        "SELECT * FROM t1 WHERE a = 10 AND b = 20",
        "test",
        global_domain as Arc<dyn DomainAccessor>,
        move |v| {
            v.state.session_binding_handle = Some(sh_after_drop);
        },
    );
    assert!(vars_global.found_in_binding);
    assert!(
        ops_global.iter().any(|o| o.contains("Scan(idx_a)")),
        "after dropping session binding, global binding idx_a must apply, got {ops_global:?}"
    );

    // Close clears all entries cleanly.
    session_handle
        .create_session_binding(
            vec![SessionBindingSpec {
                original_sql: norm_orig,
                bind_sql: "SELECT /*+ USE_INDEX(t1, idx_b) */ * FROM *.t1 WHERE a = 1 AND b = 2"
                    .to_owned(),
                default_db: "*".to_owned(),
                ..Default::default()
            }],
            &utc(),
        )
        .unwrap();
    assert_eq!(session_handle.get_all_session_bindings().len(), 1);
    session_handle.close();
    assert!(session_handle.get_all_session_bindings().is_empty());
}

#[test]
fn d132_s2_session_states_encode_decode_new_old_style_and_unported_classification() {
    use tidb_base::blocked::blocked_by;
    use tidb_base::gostd::time::utc;
    use tidb_planner::session_binding::{
        SessionBindingSpec, decode_session_bindings_for_validation, new_session_binding_handle,
    };
    use tidb_sessionctx::sessionstates::SessionStates;

    // Empty / null / [] are no-ops.
    assert!(
        decode_session_bindings_for_validation("")
            .unwrap()
            .is_none()
    );
    assert!(
        decode_session_bindings_for_validation("null")
            .unwrap()
            .is_none()
    );
    assert!(
        decode_session_bindings_for_validation("[]")
            .unwrap()
            .is_none()
    );

    // EncodeSessionStates produces exact Go field names and round-trips through DecodeSessionStates.
    let handle = new_session_binding_handle();
    handle
        .create_session_binding(
            vec![
                SessionBindingSpec {
                    original_sql: "select * from `test` . `t1` where `a` = ?".to_owned(),
                    bind_sql: "SELECT /*+ USE_INDEX(t1, idx_a) */ * FROM test.t1 WHERE a = 1"
                        .to_owned(),
                    default_db: "test".to_owned(),
                    status: "enabled".to_owned(),
                    source: "manual".to_owned(),
                    charset: "utf8mb4".to_owned(),
                    collation: "utf8mb4_bin".to_owned(),
                    sql_digest: "abc123".to_owned(),
                    plan_digest: "def456".to_owned(),
                },
                SessionBindingSpec {
                    original_sql: "select * from * . `t1` where `b` = ?".to_owned(),
                    bind_sql: "SELECT /*+ USE_INDEX(t1, idx_b) */ * FROM *.t1 WHERE b = 1"
                        .to_owned(),
                    default_db: "*".to_owned(),
                    status: "enabled".to_owned(),
                    source: "manual".to_owned(),
                    ..Default::default()
                },
                SessionBindingSpec {
                    original_sql: "select * from `test` . `t1` where `a` = ? and `b` = ?"
                        .to_owned(),
                    bind_sql:
                        "SELECT /*+ USE_INDEX(t1, idx_a) */ * FROM test.t1 WHERE a = ? AND b = 2"
                            .to_owned(),
                    default_db: "test".to_owned(),
                    status: "enabled".to_owned(),
                    source: "manual".to_owned(),
                    ..Default::default()
                },
            ],
            &utc(),
        )
        .unwrap();

    let mut states = SessionStates::default();
    handle.encode_session_states(&mut states).unwrap();
    assert!(states.bindings.contains("\"OriginalSQL\":"));
    assert!(states.bindings.contains("\"BindSQL\":"));
    assert!(states.bindings.contains("\"CreateTime\":"));
    assert!(states.bindings.contains("\"UpdateTime\":"));
    assert!(states.bindings.contains("\"SQLDigest\":\"abc123\""));

    let decoded = decode_session_bindings_for_validation(&states.bindings)
        .unwrap()
        .expect("3 bindings decoded");
    assert_eq!(decoded.len(), 3);
    // Exact parameter-free binding needs EXPLAIN validation; universal `*` and param-marker skip it.
    let mut needs_explain = 0usize;
    let mut skips_explain = 0usize;
    for d in &decoded {
        if d.needs_explain_validation {
            needs_explain += 1;
            assert!(d.entry.bind_sql.contains("WHERE a = 1"));
        } else {
            skips_explain += 1;
        }
    }
    assert_eq!(needs_explain, 1);
    assert_eq!(skips_explain, 2);

    // Pre-v8.0.0 old-style `{OriginalSQL, Db, Bindings: [...]}` format decodes and preserves `using`.
    let old_style = r#"[{"OriginalSQL":"select * from `test` . `t1` where `a` = ?","Db":"test","Bindings":[{"BindSQL":"SELECT /*+ USE_INDEX(t1, idx_a) */ * FROM test.t1 WHERE a = 1","Status":"using","CreateTime":0,"UpdateTime":0,"Charset":"utf8mb4","Collation":"utf8mb4_bin"}]}]"#;
    let old_decoded = decode_session_bindings_for_validation(old_style)
        .unwrap()
        .expect("old-style decoded");
    assert_eq!(old_decoded.len(), 1);
    assert_eq!(old_decoded[0].entry.default_db, "test");
    assert_eq!(old_decoded[0].entry.status, "using");
    assert!(old_decoded[0].entry.is_binding_enabled());
    assert!(old_decoded[0].needs_explain_validation);

    // Comment-prefixed, CTE-wrapped, conditional-comment, and EXPLAIN-wrapped DML bindings all
    // return explicit `blocked("D09.15")` via parsed AST kind inspection.
    for dml_bind_sql in [
        "/* lead */ INSERT INTO test.t1 VALUES (1)",
        "/*!50000 INSERT INTO test.t1 VALUES (1) */",
        "WITH cte AS (SELECT 1 AS a) UPDATE test.t1 SET a = 2",
        "EXPLAIN INSERT INTO test.t1 VALUES (1)",
    ] {
        let dml_json = format!(
            r#"[{{"OriginalSQL":"{dml_bind_sql}","Db":"test","BindSQL":"{dml_bind_sql}","Status":"enabled"}}]"#
        );
        let dml_err = decode_session_bindings_for_validation(&dml_json).unwrap_err();
        assert_eq!(
            blocked_by(&dml_err),
            Some("D09.15"),
            "DML session binding `{dml_bind_sql}` must return blocked-by:D09.15, got: {dml_err}"
        );
    }
}

#[test]
fn d132_s2_session_lru_eviction_promotes_on_read() {
    use tidb_base::gostd::time::utc;
    use tidb_planner::session_binding::{SessionBindingHandle, SessionBindingSpec};
    use tidb_sessionctx::session_binding::SessionBindingStore as _;

    // Each binding is ~200 bytes; capacity 480 fits 2 bindings but evicts 1 on the 3rd.
    let handle = SessionBindingHandle::with_mem_capacity(480);
    let make_spec = |col: &str| {
        let sql = format!("SELECT * FROM `test`.`t1` WHERE `{col}` = 1");
        let (norm, _) = normalize_stmt_for_binding(
            &parse(&sql, &ParseOptions::default()).unwrap().stmts[0],
            "",
            true,
        )
        .unwrap();
        SessionBindingSpec {
            original_sql: norm,
            bind_sql: format!(
                "SELECT /*+ USE_INDEX(t1, idx_a) */ * FROM `test`.`t1` WHERE `{col}` = 1"
            ),
            default_db: "test".to_owned(),
            status: "enabled".to_owned(),
            source: "manual".to_owned(),
            ..Default::default()
        }
    };

    handle
        .create_session_binding(vec![make_spec("a"), make_spec("b")], &utc())
        .unwrap();
    assert_eq!(handle.get_all_session_bindings().len(), 2);

    // Read/match binding `a` so `a` becomes MRU and `b` becomes LRU.
    let stmt_a = parse(
        "SELECT * FROM `test`.`t1` WHERE `a` = 99",
        &ParseOptions::default(),
    )
    .unwrap()
    .stmts
    .pop()
    .unwrap();
    let (_, fuzzy_a) = normalize_stmt_for_binding(&stmt_a, "", true).unwrap();
    let lookup_a = handle.lookup_candidates(None, Some(&fuzzy_a));
    assert!(matches!(
        lookup_a,
        tidb_sessionctx::context::SqlBindingLookup::Candidates { .. }
    ));

    // Inserting binding `c` must evict LRU (`b`), keeping `a` and `c`.
    handle
        .create_session_binding(vec![make_spec("c")], &utc())
        .unwrap();
    let remaining: Vec<String> = handle
        .get_all_session_bindings()
        .into_iter()
        .map(|e| e.bind_sql.clone())
        .collect();
    assert_eq!(
        remaining.len(),
        2,
        "expected 2 entries after LRU eviction: {remaining:?}"
    );
    assert!(
        remaining.iter().any(|s| s.contains("`a` = 1")),
        "recently read binding `a` must survive LRU eviction: {remaining:?}"
    );
    assert!(
        remaining.iter().any(|s| s.contains("`c` = 1")),
        "newly inserted binding `c` must be present: {remaining:?}"
    );
    assert!(
        !remaining.iter().any(|s| s.contains("`b` = 1")),
        "least-recently-used binding `b` must be evicted: {remaining:?}"
    );
}

#[test]
fn d132_s3_admin_reload_bindings_plan_needs_no_super_priv() {
    use tidb_planner::base::PhysicalKind;
    use tidb_planner::core::common_plans::{SQLBindOpType, SQLBindPlan};
    use tidb_planner::optimize::{OptimizedPlan, ast_is_read_only, optimize_stmt};
    use tidb_privilege::{Handle as PrivHandle, MySQLPrivilege, UserPrivileges, UserRecord};

    let is = MockIS::new();
    let domain = MockBindingsDomain::from_specs(&[]);
    let mut snap = MySQLPrivilege::new();
    snap.add_user(UserRecord::new(
        "%",
        "unpriv",
        tidb_base::mysql::PrivilegeType(0),
    ));
    let priv_handle = Arc::new(PrivHandle::new(snap));
    let pm = Arc::new(UserPrivileges::new("unpriv", "%", priv_handle));

    let mut stmt = parse("ADMIN RELOAD BINDINGS", &ParseOptions::default())
        .unwrap()
        .stmts
        .pop()
        .unwrap();
    // Matches Go `ast.IsReadOnly` (`pkg/parser/ast/util.go:59-67`): `AdminReloadBindings` is false.
    assert!(!ast_is_read_only(&stmt).unwrap());

    let mut vars = make_vars("test");
    vars.user = Some(tidb_parser::auth::UserIdentity {
        username: "unpriv".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });
    let mut ctx = make_plan_ctx(&mut vars, domain as Arc<dyn DomainAccessor>);
    ctx.privilege_manager = Some(pm);

    // Must succeed for an unprivileged user (Go `planbuilder.go:1728-1729` returns before SuperPriv).
    let mut node = new_node_w(&mut stmt);
    let (plan, _) = optimize_stmt(&mut ctx, &mut node, &is, None)
        .expect("ADMIN RELOAD BINDINGS must not require SuperPriv");
    let OptimizedPlan::Physical(p) = plan else {
        panic!("expected physical SQLBindPlan");
    };
    assert_eq!(p.kind(), PhysicalKind::SQLBindPlan);
    assert!(p.schema().is_empty());
    let bind_plan = p
        .as_any()
        .downcast_ref::<SQLBindPlan>()
        .expect("SQLBindPlan");
    assert_eq!(bind_plan.sql_bind_op, SQLBindOpType::OpReloadBindings);
}

#[test]
fn deleted_binding_skips_prepare_hints_and_keeps_empty_compiled_id() {
    use std::sync::OnceLock;
    use std::sync::atomic::AtomicBool;
    use tidb_sessionctx::context::{SqlBindingEntry, merge_bindings, remove_deleted_bindings};

    let mk = |bind_sql: &str, status: &str| {
        Arc::new(SqlBindingEntry {
            original_sql: "select * from `test` . `t1` where `a` = ?".to_owned(),
            bind_sql: bind_sql.to_owned(),
            default_db: "test".to_owned(),
            status: status.to_owned(),
            create_time: Default::default(),
            update_time: Default::default(),
            charset: "utf8mb4".to_owned(),
            collation: "utf8mb4_bin".to_owned(),
            source: "manual".to_owned(),
            sql_digest: "d1".to_owned(),
            raw_sql_digest: "d1".to_owned(),
            plan_digest: String::new(),
            fuzzy_digest: String::new(),
            table_names: vec![],
            is_universal: false,
            unported_ast: false,
            invalid: AtomicBool::new(false),
            compiled_id: OnceLock::new(),
            compiled_hints: OnceLock::new(),
        })
    };

    let enabled = mk(
        "SELECT /*+ USE_INDEX(t1, idx_a) */ * FROM `test`.`t1` WHERE `a` = 1",
        "enabled",
    );
    let deleted_diff_text = mk(
        "SELECT /*+ USE_INDEX(t1, idx_a) */ * FROM `t1` WHERE `a` = 1",
        "deleted",
    );
    assert!(tidb_planner::bindinfo::prepare_entry_hints(&enabled).is_ok());
    assert!(!enabled.id().is_empty());
    // Go pkg/bindinfo/binding.go:142 skips prepareHints for deleted bindings so compiled_id stays
    // empty and `is_same` falls back to exact `bind_sql` text equality.
    assert!(tidb_planner::bindinfo::prepare_entry_hints(&deleted_diff_text).is_err());
    assert!(deleted_diff_text.id().is_empty());
    assert!(!enabled.is_same(&deleted_diff_text));

    let surviving = remove_deleted_bindings(merge_bindings(
        &[Arc::clone(&enabled)],
        &[deleted_diff_text],
    ));
    assert_eq!(surviving.len(), 1);
    assert_eq!(surviving[0].status, "enabled");
}

#[test]
fn invalid_global_binding_plan_failure_stays_in_memory_without_queueing_delete() {
    use std::sync::atomic::{AtomicBool, Ordering};

    // InfoSchema wrapper that injects a Rust-only plain error on the first `table_by_name` call
    // (simulating an unported path / Rust-only planning error during the bound optimize pass),
    // then delegates normally so the unbound fallback succeeds.
    struct FailOnceIS {
        inner: MockIS,
        failed_once: Arc<AtomicBool>,
    }
    impl InfoSchemaLookup for FailOnceIS {
        fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
            if !self.failed_once.swap(true, Ordering::SeqCst) {
                return Err(Error::plain("simulated rust-only planning failure"));
            }
            self.inner.table_by_name(schema, table)
        }
        fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
            self.inner.table_by_id(id)
        }
        fn schema_name_by_id(&self, id: i64) -> Option<CIStr> {
            self.inner.schema_name_by_id(id)
        }
        fn schema_meta_version(&self) -> i64 {
            self.inner.schema_meta_version()
        }
        fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
            Arc::new(Self {
                inner: MockIS {
                    tables: self.inner.tables.clone(),
                },
                failed_once: Arc::clone(&self.failed_once),
            })
        }
    }

    let dom = MockBindingsDomain::from_specs(&[(
        "SELECT * FROM `test`.`t1` WHERE `a` = 1",
        "SELECT /*+ USE_INDEX(t1, idx_a) */ * FROM `test`.`t1` WHERE `a` = 1",
        "test",
    )]);
    let entry = Arc::clone(dom.exact_entries.values().next().expect("1 binding"));
    assert!(!entry.invalid.load(Ordering::Acquire));

    let failed_once = Arc::new(AtomicBool::new(false));
    let is = FailOnceIS {
        inner: MockIS::new(),
        failed_once: Arc::clone(&failed_once),
    };
    let mut vars = make_vars("test");
    let mut stmt = parse("SELECT * FROM t1 WHERE a = 9", &ParseOptions::default())
        .unwrap()
        .stmts
        .pop()
        .unwrap();
    {
        let mut ctx = make_plan_ctx(&mut vars, Arc::clone(&dom) as Arc<dyn DomainAccessor>);
        let mut node = new_node_w(&mut stmt);
        optimize_stmt(&mut ctx, &mut node, &is, None)
            .expect("fallback after binding planning failure must succeed");
    }

    assert!(
        failed_once.load(Ordering::SeqCst),
        "binding optimize pass must have hit the injected failure"
    );
    assert!(!vars.found_in_binding);
    assert!(
        entry.invalid.load(Ordering::Acquire),
        "failed global binding must remain marked invalid in node-local memory"
    );
    let warns: Vec<String> = vars
        .stmt_ctx()
        .get_warnings()
        .into_iter()
        .map(|w| w.err.to_string())
        .collect();
    assert!(
        warns
            .iter()
            .any(|w| w.contains("no plan generated from bindings")),
        "expected 'no plan generated from bindings' warning, got {warns:?}"
    );
    assert_eq!(
        dom.invalid_queued.load(Ordering::SeqCst),
        0,
        "Rust-side planning failure must NOT queue persistent deletion to mysql.bind_info (#1406)"
    );
}

/// D09.13 (`handleInvalidBinding`, Go `pkg/planner/optimize.go:839-851`): when planning with a
/// matched **session** SQL binding fails with a non-boundary error, `handle_invalid_binding`
/// drops the invalid session binding from `SessionBindingHandle`, emits the `"no plan generated
/// from bindings"` warning, and falls back to planning without the binding.
#[test]
fn d0913_invalid_session_binding_drops_from_session_handle_and_warns() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use tidb_planner::session_binding::{SessionBindingSpec, new_session_binding_handle};

    struct FailOnceIS {
        inner: MockIS,
        failed_once: Arc<AtomicBool>,
    }
    impl InfoSchemaLookup for FailOnceIS {
        fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
            if !self.failed_once.swap(true, Ordering::SeqCst) {
                return Err(Error::plain("simulated binding planning failure"));
            }
            self.inner.table_by_name(schema, table)
        }
        fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
            self.inner.table_by_id(id)
        }
        fn schema_name_by_id(&self, id: i64) -> Option<CIStr> {
            self.inner.schema_name_by_id(id)
        }
        fn schema_meta_version(&self) -> i64 {
            self.inner.schema_meta_version()
        }
        fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
            Arc::new(Self {
                inner: MockIS {
                    tables: self.inner.tables.clone(),
                },
                failed_once: Arc::clone(&self.failed_once),
            })
        }
    }

    let session_handle = Arc::new(new_session_binding_handle());
    let orig = "SELECT * FROM `test`.`t1` WHERE `a` = 1";
    let bind = "SELECT /*+ USE_INDEX(t1, idx_a) */ * FROM `test`.`t1` WHERE `a` = 1";
    let orig_stmt = parse(orig, &ParseOptions::default())
        .unwrap()
        .stmts
        .pop()
        .unwrap();
    let (norm, digest) = normalize_stmt_for_binding(&orig_stmt, "test", false).unwrap();
    session_handle
        .create_session_binding(
            vec![SessionBindingSpec {
                original_sql: norm,
                bind_sql: bind.to_owned(),
                default_db: "test".to_owned(),
                status: "enabled".to_owned(),
                charset: "utf8mb4".to_owned(),
                collation: "utf8mb4_bin".to_owned(),
                source: "manual".to_owned(),
                sql_digest: digest,
                plan_digest: String::new(),
            }],
            &utc(),
        )
        .expect("create_session_binding succeeds");
    assert_eq!(session_handle.get_all_session_bindings().len(), 1);

    let dom = MockBindingsDomain::from_specs(&[]);
    let failed_once = Arc::new(AtomicBool::new(false));
    let is = FailOnceIS {
        inner: MockIS::new(),
        failed_once: Arc::clone(&failed_once),
    };
    let mut vars = make_vars("test");
    vars.state.session_binding_handle = Some(Arc::clone(&session_handle)
        as Arc<dyn tidb_sessionctx::session_binding::SessionBindingStore>);

    let mut stmt = parse("SELECT * FROM t1 WHERE a = 9", &ParseOptions::default())
        .unwrap()
        .stmts
        .pop()
        .unwrap();
    {
        let mut ctx = make_plan_ctx(&mut vars, Arc::clone(&dom) as Arc<dyn DomainAccessor>);
        let mut node = new_node_w(&mut stmt);
        optimize_stmt(&mut ctx, &mut node, &is, None)
            .expect("fallback after session binding failure must succeed");
    }

    assert!(
        failed_once.load(Ordering::SeqCst),
        "session binding optimize pass must have hit the injected failure"
    );
    assert!(!vars.found_in_binding);
    assert!(
        session_handle.get_all_session_bindings().is_empty(),
        "invalid session binding must be dropped by handleInvalidBinding"
    );
    let warns: Vec<String> = vars
        .stmt_ctx()
        .get_warnings()
        .into_iter()
        .map(|w| w.err.to_string())
        .collect();
    assert!(
        warns
            .iter()
            .any(|w| w.contains("no plan generated from bindings")),
        "expected 'no plan generated from bindings' warning, got {warns:?}"
    );
}

#[test]
fn d132_s5_erase_last_semicolon_and_check_bind_grammar() {
    use tidb_model::TempTableLocal;
    use tidb_planner::core::preprocess::erase_last_semicolon;

    // 1. `erase_last_semicolon` strips only a trailing semicolon (matching Go `EraseLastSemicolon`).
    let mut s = "SELECT * FROM t1;".to_owned();
    erase_last_semicolon(&mut s);
    assert_eq!(s, "SELECT * FROM t1");
    let mut s2 = "SELECT * FROM t1".to_owned();
    erase_last_semicolon(&mut s2);
    assert_eq!(s2, "SELECT * FROM t1");
    let mut s3 = "SELECT ';' FROM t1;;".to_owned();
    erase_last_semicolon(&mut s3);
    assert_eq!(s3, "SELECT ';' FROM t1;");

    let is = MockIS::new();
    let run_preprocess = |sql: &str, is_ref: &MockIS| -> Result<(), tidb_base::Error> {
        use tidb_planner::core::preprocess::{
            InfoSchemaHandle, PreprocessorReturn, preprocess, with_preprocessor_return,
        };
        let mut vars = make_vars("test");
        let mut stmt = parse(sql, &ParseOptions::default())
            .unwrap()
            .stmts
            .pop()
            .unwrap();
        let mut node = new_node_w(&mut stmt);
        let ret = PreprocessorReturn {
            info_schema: Some(InfoSchemaHandle(is_ref.snapshot())),
            ..Default::default()
        };
        preprocess(&mut vars, &mut node, vec![with_preprocessor_return(ret)]).1
    };

    // 2. Valid SELECT binding passes `check_bind_grammar`.
    run_preprocess(
        "CREATE SESSION BINDING FOR SELECT * FROM t1 WHERE a = 1 USING SELECT /*+ USE_INDEX(t1, idx_a) */ * FROM t1 WHERE a = 1",
        &is,
    )
    .expect("valid SELECT binding must pass preprocess");

    // 3. Different query types (SELECT vs SetOpr) fail with Go's exact message.
    let err = run_preprocess(
        "CREATE SESSION BINDING FOR SELECT * FROM t1 USING SELECT * FROM t1 UNION SELECT * FROM t1",
        &is,
    )
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("hinted sql and original sql have different query types"),
        "unexpected error: {err}"
    );

    // 4. Hint-stripped SQL mismatch fails with Go's exact message.
    let err = run_preprocess(
        "CREATE SESSION BINDING FOR SELECT * FROM t1 WHERE a = 1 USING SELECT * FROM t1 WHERE b = 1",
        &is,
    )
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("hinted sql and origin sql don't match when hinted sql erase the hint info"),
        "unexpected error: {err}"
    );

    // 5. Temporary table rejected with `ErrOptOnTemporaryTable`.
    let mut temp_tbl = (*is
        .tables
        .get(&("test".into(), "t1".into()))
        .unwrap()
        .clone())
    .clone();
    temp_tbl.temp_table_type = TempTableLocal;
    let mut temp_is = MockIS::new();
    temp_is
        .tables
        .insert(("test".into(), "t1".into()), Arc::new(temp_tbl));
    let err = run_preprocess(
        "CREATE SESSION BINDING FOR SELECT * FROM t1 USING SELECT * FROM t1",
        &temp_is,
    )
    .unwrap_err();
    assert!(
        tidb_base::dbterror::plannererrors::ErrOptOnTemporaryTable.equal(&err),
        "expected ErrOptOnTemporaryTable, got {err}"
    );

    // 6. Dropped/nonexistent table is allowed in `DROP BINDING FOR ...` (`preprocess.go:585`).
    run_preprocess(
        "DROP GLOBAL BINDING FOR SELECT * FROM dropped_tbl USING SELECT * FROM dropped_tbl",
        &is,
    )
    .expect("DROP BINDING for dropped table must pass preprocess");

    // 7. DML binding fails closed with `blocked-by:D09.15`.
    let err = run_preprocess(
        "CREATE GLOBAL BINDING FOR UPDATE t1 SET b = 1 WHERE a = 1 USING UPDATE t1 SET b = 1 WHERE a = 1",
        &is,
    )
    .unwrap_err();
    assert_eq!(blocked_by(&err), Some("D09.15"), "unexpected error: {err}");
}

#[test]
fn d132_s5_binding_ddl_plan_privs_hints_digests_and_admin_evolve() {
    use tidb_planner::core::common_plans::{SQLBindOpType, SQLBindPlan};
    use tidb_planner::core::planbuilder::check_hinted_sql;
    use tidb_planner::optimize::OptimizedPlan;
    use tidb_privilege::{Handle as PrivHandle, MySQLPrivilege, UserPrivileges, UserRecord};

    let is = MockIS::new();
    let dom = MockBindingsDomain::from_specs(&[]);

    let mut snap = MySQLPrivilege::new();
    snap.add_user(UserRecord::new(
        "%",
        "unpriv",
        tidb_base::mysql::PrivilegeType(0),
    ));
    snap.add_user(UserRecord::new(
        "%",
        "root",
        tidb_base::mysql::SuperPriv | tidb_base::mysql::SelectPriv,
    ));
    let priv_handle = Arc::new(PrivHandle::new(snap));
    let pm_unpriv: Arc<dyn tidb_privilege::PrivilegeManager> =
        Arc::new(UserPrivileges::new("unpriv", "%", Arc::clone(&priv_handle)));
    let pm_root: Arc<dyn tidb_privilege::PrivilegeManager> =
        Arc::new(UserPrivileges::new("root", "%", priv_handle));

    // 1. `check_hinted_sql`: no hint OK, valid hint OK, totally-invalid hint escalates to error.
    check_hinted_sql("SELECT * FROM t1", "utf8mb4", "utf8mb4_bin", "test")
        .expect("hintless SQL must pass check_hinted_sql");
    check_hinted_sql(
        "SELECT /*+ use_index(t1, idx_a) */ * FROM t1",
        "utf8mb4",
        "utf8mb4_bin",
        "test",
    )
    .expect("valid hint must pass check_hinted_sql");
    let err = check_hinted_sql(
        "SELECT /*+ non_exist_hint() */ * FROM t1",
        "utf8mb4",
        "utf8mb4_bin",
        "test",
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("non_exist_hint") || err.to_string().contains("syntax"),
        "expected invalid hint warning escalated to error, got {err}"
    );

    let plan_sql = |sql: &str,
                    as_root: bool,
                    setup: &dyn Fn(&mut tidb_sessionctx::variable::session::SessionVars)|
     -> Result<tidb_planner::PhysicalPlanRef, tidb_base::Error> {
        let mut vars = make_vars("test");
        vars.user = Some(tidb_parser::auth::UserIdentity {
            username: if as_root { "root" } else { "unpriv" }.to_owned(),
            hostname: "%".to_owned(),
            ..Default::default()
        });
        setup(&mut vars);
        let mut stmt = parse(sql, &ParseOptions::default())
            .unwrap()
            .stmts
            .pop()
            .unwrap();
        let mut node = new_node_w(&mut stmt);
        let ret = tidb_planner::core::preprocess::PreprocessorReturn {
            info_schema: Some(tidb_planner::core::preprocess::InfoSchemaHandle(
                is.snapshot(),
            )),
            ..Default::default()
        };
        let (_, pp_res) = tidb_planner::core::preprocess::preprocess(
            &mut vars,
            &mut node,
            vec![tidb_planner::core::preprocess::with_preprocessor_return(
                ret,
            )],
        );
        pp_res?;
        let mut ctx = make_plan_ctx(&mut vars, Arc::clone(&dom) as Arc<dyn DomainAccessor>);
        ctx.privilege_manager = Some(if as_root {
            Arc::clone(&pm_root)
        } else {
            Arc::clone(&pm_unpriv)
        });
        let (opt_plan, _) = optimize_stmt(&mut ctx, &mut node, &is, None)?;
        match opt_plan {
            OptimizedPlan::Physical(p) => Ok(p),
            _ => panic!("expected Physical SQLBindPlan for `{sql}`"),
        }
    };

    // 2. CREATE / DROP / SET require `SuperPriv` (rejected for unpriv, allowed for root).
    for (sql, want_op, want_global) in [
        (
            "CREATE GLOBAL BINDING FOR SELECT * FROM t1 WHERE a = 1 USING SELECT /*+ use_index(t1, idx_a) */ * FROM t1 WHERE a = 1",
            SQLBindOpType::OpSQLBindCreate,
            true,
        ),
        (
            "CREATE SESSION BINDING USING SELECT * FROM t1 WHERE a = 1",
            SQLBindOpType::OpSQLBindCreate,
            false,
        ),
        (
            "DROP GLOBAL BINDING FOR SELECT * FROM t1 WHERE a = 1",
            SQLBindOpType::OpSQLBindDrop,
            true,
        ),
        (
            "DROP SESSION BINDING FOR SQL DIGEST 'd1, d2'",
            SQLBindOpType::OpSQLBindDropByDigest,
            false,
        ),
        (
            "SET BINDING DISABLED FOR SELECT * FROM t1 WHERE a = 1",
            SQLBindOpType::OpSetBindingStatus,
            true,
        ),
        (
            "SET BINDING ENABLED FOR SQL DIGEST 'deadbeef'",
            SQLBindOpType::OpSetBindingStatusByDigest,
            true,
        ),
    ] {
        let err = plan_sql(sql, false, &|_| {})
            .err()
            .unwrap_or_else(|| panic!("`{sql}` must be rejected without SuperPriv"));
        assert!(
            err.to_string().contains("privilege check for 'Super'")
                || err.to_string().contains("Access denied"),
            "unexpected unpriv error for `{sql}`: {err}"
        );

        let plan =
            plan_sql(sql, true, &|_| {}).unwrap_or_else(|e| panic!("root `{sql}` failed: {e}"));
        let bp = plan
            .as_any()
            .downcast_ref::<SQLBindPlan>()
            .expect("SQLBindPlan");
        assert_eq!(bp.sql_bind_op, want_op, "{sql}");
        assert_eq!(bp.is_global, want_global, "{sql}");
    }

    // 3. ADMIN FLUSH / CAPTURE / RELOAD require NO `SuperPriv` (succeed for unpriv).
    for (sql, want_op) in [
        ("ADMIN FLUSH BINDINGS", SQLBindOpType::OpFlushBindings),
        ("ADMIN CAPTURE BINDINGS", SQLBindOpType::OpCaptureBindings),
        ("ADMIN RELOAD BINDINGS", SQLBindOpType::OpReloadBindings),
    ] {
        let plan =
            plan_sql(sql, false, &|_| {}).unwrap_or_else(|e| panic!("unpriv `{sql}` failed: {e}"));
        let bp = plan
            .as_any()
            .downcast_ref::<SQLBindPlan>()
            .expect("SQLBindPlan");
        assert_eq!(bp.sql_bind_op, want_op, "{sql}");
    }

    // 4. ADMIN EVOLVE BINDINGS returns Go's exact not-GA error (even for unpriv, before SuperPriv).
    let err = plan_sql("ADMIN EVOLVE BINDINGS", false, &|_| {}).unwrap_err();
    assert_eq!(
        err.to_string(),
        "Cannot enable baseline evolution feature, it is not generally available now"
    );

    // 5. Empty digests, @user_var resolution, and missing @user_var.
    assert_eq!(
        plan_sql("DROP GLOBAL BINDING FOR SQL DIGEST ' , '", true, &|_| {})
            .unwrap_err()
            .to_string(),
        "sql digest is empty"
    );
    assert_eq!(
        plan_sql("SET BINDING ENABLED FOR SQL DIGEST ''", true, &|_| {})
            .unwrap_err()
            .to_string(),
        "sql digest is empty"
    );
    assert_eq!(
        plan_sql(
            "CREATE GLOBAL BINDING FROM HISTORY USING PLAN DIGEST ''",
            true,
            &|_| {}
        )
        .unwrap_err()
        .to_string(),
        "plan digest is empty"
    );
    let err = plan_sql(
        "CREATE GLOBAL BINDING FROM HISTORY USING PLAN DIGEST 'abc123'",
        true,
        &|_| {},
    )
    .unwrap_err();
    assert_eq!(err.to_string(), "can't find any plans for 'abc123'");

    let plan = plan_sql(
        "DROP SESSION BINDING FOR SQL DIGEST @digs, 'd3'",
        true,
        &|vars| {
            vars.set_string_user_var("digs", b" d1 , d2 , ", "");
        },
    )
    .expect("@user_var digest list must resolve");
    let bp = plan.as_any().downcast_ref::<SQLBindPlan>().unwrap();
    let digs: Vec<&str> = bp.details.iter().map(|d| d.sql_digest.as_str()).collect();
    assert_eq!(digs, vec!["d1", "d2", "d3"]);

    let err = plan_sql(
        "DROP SESSION BINDING FOR SQL DIGEST @missing",
        true,
        &|_| {},
    )
    .unwrap_err();
    assert_eq!(
        err.to_string(),
        "can't find specified user variable: missing"
    );

    // 6. #1407 Nit 1: different query types (SELECT vs DELETE) reports Go's 1105 error before
    //    falling into the unported DML boundary error.
    let err = plan_sql(
        "CREATE GLOBAL BINDING FOR SELECT * FROM t1 WHERE a = 1 USING DELETE FROM t1 WHERE a = 1",
        true,
        &|_| {},
    )
    .unwrap_err();
    assert_eq!(
        err.to_string(),
        "hinted sql and original sql have different query types"
    );

    // 7. #1407 B1: statement_table_names walks CREATE/DROP/SET BINDING origin + hinted + shorthand.
    for (sql, want_tables) in [
        (
            "CREATE GLOBAL BINDING FOR SELECT * FROM t1 USING SELECT /*+ use_index(t1, idx_a) */ * FROM t1",
            vec![("", "t1"), ("", "t1")],
        ),
        (
            "CREATE SESSION BINDING USING SELECT /*+ use_index(t1, idx_a) */ * FROM test.t1",
            vec![("test", "t1")],
        ),
        (
            "SET BINDING DISABLED FOR SELECT * FROM t1",
            vec![("", "t1")],
        ),
        (
            "DROP GLOBAL BINDING FOR SELECT * FROM t1 USING SELECT * FROM t1",
            vec![("", "t1"), ("", "t1")],
        ),
    ] {
        let stmt = tidb_parser::parse(sql, &tidb_parser::ParseOptions::default())
            .unwrap()
            .stmts
            .remove(0);
        let got: Vec<(String, String)> =
            tidb_planner::core::plan_cache_utils::statement_table_names(&stmt);
        let want: Vec<(String, String)> = want_tables
            .into_iter()
            .map(|(s, t)| (s.to_owned(), t.to_owned()))
            .collect();
        assert_eq!(got, want, "statement_table_names mismatch for `{sql}`");
    }

    // 8. #1407 B2: CREATE BINDING preserves as-typed hint and function names in bind_sql.
    let plan = plan_sql(
        "CREATE SESSION BINDING FOR SELECT a, Count(*) FROM t1 GROUP BY a USING SELECT /*+ Use_Index(t1, idx_a) HASH_AGG() */ a, Count(*) FROM t1 GROUP BY a",
        true,
        &|_| {},
    )
    .expect("mixed-case CREATE SESSION BINDING must plan");
    let bp = plan.as_any().downcast_ref::<SQLBindPlan>().unwrap();
    assert_eq!(
        bp.details[0].bind_sql,
        "SELECT /*+ Use_Index(`t1` `idx_a`) HASH_AGG()*/ `a`,Count(1) FROM `test`.`t1` GROUP BY `a`"
    );
}

#[test]
fn d132_s6_from_history_plan_builder_and_completeness_checks() {
    use std::collections::HashMap;
    use tidb_planner::core::common_plans::{SQLBindOpType, SQLBindPlan};
    use tidb_planner::hint::check_binding_from_history_complete;
    use tidb_sessionctx::session_binding::HistoryBindableStmt;

    // 1. `check_binding_from_history_complete`: TiFlash, subquery, >= 3 tables vs complete 2-table join.
    let parse_one = |sql: &str| {
        parse(sql, &ParseOptions::default())
            .unwrap()
            .stmts
            .pop()
            .unwrap()
    };
    let (ok, reason) = check_binding_from_history_complete(
        &parse_one("SELECT * FROM t1 WHERE a = 1"),
        "read_from_storage(tiflash[t1])",
    );
    assert!(!ok);
    assert!(reason.contains("TiFlash"), "got: {reason}");

    let (ok, reason) = check_binding_from_history_complete(
        &parse_one("SELECT * FROM t1 WHERE a IN (SELECT a FROM t2)"),
        "use_index(@`sel_1` `test`.`t1` `idx_a`)",
    );
    assert!(!ok);
    assert!(reason.contains("sub queries"), "got: {reason}");

    let (ok, reason) = check_binding_from_history_complete(
        &parse_one("SELECT * FROM t1 JOIN t2 ON t1.a = t2.a JOIN t3 ON t2.a = t3.a"),
        "hash_join(@`sel_1` `test`.`t1`, `test`.`t2`)",
    );
    assert!(!ok);
    assert!(reason.contains("3 table join"), "got: {reason}");

    let (ok, reason) = check_binding_from_history_complete(
        &parse_one("SELECT * FROM t1 JOIN t2 ON t1.a = t2.a"),
        "hash_join(@`sel_1` `test`.`t1`, `test`.`t2`)",
    );
    assert!(ok && reason.is_empty(), "expected complete, got: {reason}");

    // 2. PlanBuilder FROM HISTORY with prefetched records: deduplication, warnings, SuperPriv, unported DML.
    use tidb_planner::optimize::OptimizedPlan;
    use tidb_privilege::{Handle as PrivHandle, MySQLPrivilege, UserPrivileges, UserRecord};
    let is = MockIS::new();
    let dom = MockBindingsDomain::from_specs(&[]);
    let mut snap = MySQLPrivilege::new();
    snap.add_user(UserRecord::new(
        "%",
        "unpriv",
        tidb_base::mysql::PrivilegeType(0),
    ));
    snap.add_user(UserRecord::new(
        "%",
        "root",
        tidb_base::mysql::SuperPriv | tidb_base::mysql::SelectPriv,
    ));
    let priv_handle = Arc::new(PrivHandle::new(snap));
    let pm_unpriv: Arc<dyn tidb_privilege::PrivilegeManager> =
        Arc::new(UserPrivileges::new("unpriv", "%", Arc::clone(&priv_handle)));
    let pm_root: Arc<dyn tidb_privilege::PrivilegeManager> =
        Arc::new(UserPrivileges::new("root", "%", priv_handle));

    let plan_history =
        |sql: &str,
         as_root: bool,
         prefetched: HashMap<String, Option<HistoryBindableStmt>>,
         setup_vars: &dyn Fn(&mut tidb_sessionctx::variable::session::SessionVars)|
         -> Result<(SQLBindPlan, Vec<String>), tidb_base::Error> {
            let mut vars = make_vars("test");
            vars.user = Some(tidb_parser::auth::UserIdentity {
                username: if as_root { "root" } else { "unpriv" }.to_owned(),
                hostname: "%".to_owned(),
                ..Default::default()
            });
            vars.state.prefetched_history_bindings = Some(prefetched);
            setup_vars(&mut vars);
            let mut stmt = parse_one(sql);
            let mut node = new_node_w(&mut stmt);
            let mut ctx = make_plan_ctx(&mut vars, Arc::clone(&dom) as Arc<dyn DomainAccessor>);
            ctx.privilege_manager = Some(if as_root {
                Arc::clone(&pm_root)
            } else {
                Arc::clone(&pm_unpriv)
            });
            let (opt_plan, _) = optimize_stmt(&mut ctx, &mut node, &is, None)?;
            let warnings: Vec<String> = vars
                .stmt_ctx()
                .get_warnings()
                .into_iter()
                .map(|w| w.err.to_string())
                .collect();
            match opt_plan {
                OptimizedPlan::Physical(p) => {
                    let bp = p.as_any().downcast_ref::<SQLBindPlan>().unwrap().clone();
                    Ok((bp, warnings))
                }
                _ => panic!("expected SQLBindPlan"),
            }
        };

    let mut pre = HashMap::new();
    pre.insert(
        "p1".to_owned(),
        Some(HistoryBindableStmt {
            schema: "test".to_owned(),
            query: "SELECT * FROM t1 WHERE a = 1".to_owned(),
            plan_hint: "use_index(@`sel_1` `test`.`t1` `idx_a`)".to_owned(),
            charset: "utf8mb4".to_owned(),
            collation: "utf8mb4_bin".to_owned(),
        }),
    );
    pre.insert(
        "p2".to_owned(),
        Some(HistoryBindableStmt {
            schema: "test".to_owned(),
            query: "SELECT * FROM t1 WHERE a = 99".to_owned(),
            plan_hint: "table_full_scan(@`sel_1` `test`.`t1`)".to_owned(),
            charset: "utf8mb4".to_owned(),
            collation: "utf8mb4_bin".to_owned(),
        }),
    );
    pre.insert(
        "p_tiflash".to_owned(),
        Some(HistoryBindableStmt {
            schema: "test".to_owned(),
            query: "SELECT b FROM t1 WHERE b = 5".to_owned(),
            plan_hint: "read_from_storage(tiflash[`t1`])".to_owned(),
            charset: "utf8mb4".to_owned(),
            collation: "utf8mb4_bin".to_owned(),
        }),
    );
    pre.insert(
        "p_dml".to_owned(),
        Some(HistoryBindableStmt {
            schema: "test".to_owned(),
            query: "DELETE FROM t1 WHERE a = 1".to_owned(),
            plan_hint: "use_index(@`del_1` `test`.`t1` `idx_a`)".to_owned(),
            charset: "utf8mb4".to_owned(),
            collation: "utf8mb4_bin".to_owned(),
        }),
    );

    // Valid + duplicate SQL digest + TiFlash warning via @user_var list.
    let (bp, warns) = plan_history(
        "CREATE GLOBAL BINDING FROM HISTORY USING PLAN DIGEST 'p1', @rest",
        true,
        pre.clone(),
        &|vars| {
            vars.set_string_user_var("rest", b"p2, p_tiflash", "");
        },
    )
    .expect("FROM HISTORY must build SQLBindPlan");
    assert_eq!(bp.sql_bind_op, SQLBindOpType::OpSQLBindCreate);
    assert!(bp.is_global);
    assert_eq!(bp.details.len(), 2, "p2 must be deduplicated against p1");
    assert_eq!(bp.details[0].source, "history");
    assert_eq!(bp.details[0].plan_digest, "p1");
    assert!(
        bp.details[0]
            .bind_sql
            .starts_with("SELECT /*+ use_index(@`sel_1` `test`.`t1` `idx_a`)*/"),
        "got bind_sql: {}",
        bp.details[0].bind_sql
    );
    assert_eq!(bp.details[1].plan_digest, "p_tiflash");
    assert!(
        warns
            .iter()
            .any(|w| w.contains("p2 is ignored because it corresponds to the same SQL digest")),
        "expected duplicate digest warning, got {warns:?}"
    );
    assert!(
        warns.iter().any(|w| w.contains("TiFlash")),
        "expected TiFlash incompleteness warning, got {warns:?}"
    );

    // Non-SUPER user rejected.
    let err = plan_history(
        "CREATE GLOBAL BINDING FROM HISTORY USING PLAN DIGEST 'p1'",
        false,
        pre.clone(),
        &|_| {},
    )
    .err()
    .expect("non-SUPER user must be rejected");
    assert!(
        err.to_string().contains("Super") || err.to_string().contains("Access denied"),
        "expected SuperPriv error, got {err}"
    );

    // Unported DML in history fails closed with blocked-by:D09.15.
    let err = plan_history(
        "CREATE SESSION BINDING FROM HISTORY USING PLAN DIGEST 'p_dml'",
        true,
        pre.clone(),
        &|_| {},
    )
    .err()
    .expect("unported DML must fail closed");
    assert_eq!(blocked_by(&err), Some("D09.15"), "unexpected error: {err}");

    // Empty plan_hint (e.g. `select @@version_comment limit 1`) and non-1-stmt original SQL
    // must match Go's `ParseOneStmt` `parser.ErrSyntax` (1149) error text verbatim.
    let expected_1149 = "[parser:1149]You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use";
    for (digest, query, plan_hint) in [
        ("p_empty_hint", "select @@version_comment limit 1", ""),
        (
            "p_empty_orig",
            "",
            "use_index(@`sel_1` `test`.`t1` `idx_a`)",
        ),
        (
            "p_multi_orig",
            "SELECT 1; SELECT 2",
            "use_index(@`sel_1` `test`.`t1` `idx_a`)",
        ),
    ] {
        let mut cases = HashMap::new();
        cases.insert(
            digest.to_owned(),
            Some(HistoryBindableStmt {
                schema: "test".to_owned(),
                query: query.to_owned(),
                plan_hint: plan_hint.to_owned(),
                charset: "utf8mb4".to_owned(),
                collation: "utf8mb4_bin".to_owned(),
            }),
        );
        let sql = format!("CREATE GLOBAL BINDING FROM HISTORY USING PLAN DIGEST '{digest}'");
        let err = plan_history(&sql, true, cases, &|_| {})
            .err()
            .unwrap_or_else(|| panic!("{digest} must fail with ErrSyntax"));
        assert_eq!(
            err.to_string(),
            format!("binding failed: {expected_1149}. Plan Digest: {digest}"),
            "unexpected error text for {digest}"
        );
    }
}
