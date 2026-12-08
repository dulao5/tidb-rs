//! Planner SQL-binding fallback tests: verifies that when `mysql.bind_info` has an enabled
//! global binding matching a statement (and `tidb_use_plan_baselines = ON`), `optimize_stmt`
//! and `new_plan_cache_key` return `blocked-by:D13.2` before any side effect (`advise_txn_warmup`,
//! `try_add_extra_limit`, plan cache hit, or optimization).

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_base::gostd::time::utc;
use tidb_base::mysql::{NotNullFlag, TypeLong};
use tidb_kv::checker::RequestTypeSupportedChecker;
use tidb_kv::kv::{Client, ClientSendOption, Request, Response};
use tidb_model::{ColumnInfo, StatePublic, TableInfo};
use tidb_parser::ast::Stmt;
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_parser::{ParseOptions, parse};
use tidb_planner::core::plan_cache_utils::{
    InfoSchemaLookup, PlanCacheKeyEnv, generate_plan_cache_stmt_with_ast, new_plan_cache_key,
};
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::optimize::optimize_stmt;
use tidb_planner::planctx::{PlanCtx, SessionPlanCtx};
use tidb_sessionctx::context::{DomainAccessor, LatestTableByNameLookup, LatestTableLookup};
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::stmtctx::new_stmt_ctx_with_time_zone;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};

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

struct MockIs(Vec<Arc<TableInfo>>);
impl InfoSchemaLookup for MockIs {
    fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
        if (schema.l == "test" || schema.l == "other_db")
            && let Some(t) = self.0.iter().find(|t| t.name.l == table.l)
        {
            return Ok(Arc::clone(t));
        }
        Err(
            tidb_infoschema::error::ErrTableNotExists.fast_gen_by_args(vec![
                tidb_base::gofmt::Arg::from(schema.o.clone()),
                tidb_base::gofmt::Arg::from(table.o.clone()),
            ]),
        )
    }
    fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        Ok(self.0.iter().find(|t| t.id == id).cloned())
    }
    fn schema_name_by_id(&self, id: i64) -> Option<CIStr> {
        (id == 1).then(|| CIStr::new("test"))
    }
    fn schema_meta_version(&self) -> i64 {
        1
    }
    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(MockIs(self.0.clone()))
    }
}

struct MockBindingDomain {
    exact_digests: HashSet<String>,
    fuzzy_wildcard_digests: HashSet<String>,
}

impl MockBindingDomain {
    fn with_exact(sql: &str) -> Arc<Self> {
        let (_, digest) = tidb_parser::normalize_digest_for_binding(sql);
        let mut exact_digests = HashSet::new();
        exact_digests.insert(digest.string().to_owned());
        Arc::new(Self {
            exact_digests,
            fuzzy_wildcard_digests: HashSet::new(),
        })
    }

    fn with_wildcard_fuzzy(sql_without_db: &str) -> Arc<Self> {
        let (_, digest) = tidb_parser::normalize_digest_for_binding(sql_without_db);
        let mut fuzzy_wildcard_digests = HashSet::new();
        fuzzy_wildcard_digests.insert(digest.string().to_owned());
        Arc::new(Self {
            exact_digests: HashSet::new(),
            fuzzy_wildcard_digests,
        })
    }
}

impl DomainAccessor for MockBindingDomain {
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
        !self.exact_digests.is_empty() || !self.fuzzy_wildcard_digests.is_empty()
    }
    fn has_enabled_sql_binding(
        &self,
        exact_digest: Option<&str>,
        fuzzy_digest: Option<&str>,
        _current_db: &str,
        _stmt_tables: &[(String, String)],
        enable_fuzzy_binding: bool,
    ) -> bool {
        if enable_fuzzy_binding
            && let Some(fd) = fuzzy_digest
            && self.fuzzy_wildcard_digests.contains(fd)
        {
            return true;
        }
        exact_digest.is_some_and(|ed| self.exact_digests.contains(ed))
    }
}

fn make_table_t() -> Arc<TableInfo> {
    let col = |id: i64, offset: isize, name: &str| {
        let mut ft = FieldType::new(TypeLong);
        ft.set_flen(11);
        ft.set_flag(NotNullFlag);
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset,
            field_type: ft,
            state: StatePublic,
            ..Default::default()
        })
    };
    Arc::new(TableInfo {
        id: 100,
        dbid: 1,
        name: CIStr::new("t"),
        columns: Some(vec![col(1, 0, "id"), col(2, 1, "a")]),
        state: StatePublic,
        version: 5,
        max_column_id: 2,
        ..Default::default()
    })
}

fn make_vars(db: &str) -> SessionVars {
    let mut vars = SessionVars::new(Box::new(Acc));
    vars.current_db = db.to_owned();
    vars.set_stmt_ctx(Arc::new(new_stmt_ctx_with_time_zone(utc())));
    vars
}

fn make_expr_ctx(vars: &SessionVars) -> tidb_sessionctx::exprctx::ExprContextRef {
    let ev = es::new_eval_context(vec![]);
    es::new_expr_context(vec![
        es::with_eval_ctx(ev),
        es::with_plan_cache_tracker(Arc::clone(&vars.stmt_ctx().plan_cache_tracker)),
    ])
}

fn make_plan_ctx<'a>(
    vars: &'a mut SessionVars,
    domain: Arc<dyn DomainAccessor>,
    warmup_called: Option<Arc<AtomicBool>>,
) -> PlanCtx<'a> {
    let expr_ctx = make_expr_ctx(vars);
    let mut ctx = PlanCtx::new(vars, expr_ctx);
    ctx.client = Some(Arc::new(MockClient));
    ctx.has_dirty_content = Some(Arc::new(|_| false));
    ctx.domain_accessor = Some(domain);
    if let Some(flag) = warmup_called {
        ctx.advise_txn_warmup = Some(Arc::new(move || {
            flag.store(true, Ordering::SeqCst);
            Ok(())
        }));
    }
    ctx
}

#[test]
fn optimize_stmt_blocks_matching_binding_before_side_effects() {
    let is = MockIs(vec![make_table_t()]);
    let domain = MockBindingDomain::with_exact("SELECT * FROM `test`.`t` WHERE `a` = 1");

    // 1. Matching query with `sql_select_limit = 5` and a txn warmup callback:
    //    must return blocked-by:D13.2 BEFORE warming up txn or mutating AST with extra LIMIT.
    let mut vars = make_vars("test");
    vars.select_limit = 5;
    let warmup_called = Arc::new(AtomicBool::new(false));
    let mut stmt = parse("SELECT * FROM t WHERE a = 99", &ParseOptions::default())
        .unwrap()
        .stmts
        .pop()
        .unwrap();
    let err = {
        let mut ctx = make_plan_ctx(
            &mut vars,
            Arc::clone(&domain) as Arc<dyn DomainAccessor>,
            Some(Arc::clone(&warmup_called)),
        );
        let mut node = new_node_w(&mut stmt);
        optimize_stmt(&mut ctx, &mut node, &is, None)
            .err()
            .expect("matching binding must block")
    };
    assert_eq!(blocked_by(&err), Some("D13.2"), "unexpected error: {err}");
    assert!(
        !warmup_called.load(Ordering::SeqCst),
        "advise_txn_warmup must not run before binding fallback"
    );
    match &stmt {
        Stmt::Select(sel) => assert!(
            sel.limit.is_none(),
            "try_add_extra_limit must not mutate AST before binding fallback"
        ),
        other => panic!("expected SelectStmt, got {other:?}"),
    }

    // 2. Same query with `tidb_use_plan_baselines = OFF`: must NOT block on D13.2.
    let mut vars_off = make_vars("test");
    vars_off.use_plan_baselines = false;
    let mut stmt_off = parse("SELECT * FROM t WHERE a = 99", &ParseOptions::default())
        .unwrap()
        .stmts
        .pop()
        .unwrap();
    let res_off = {
        let mut ctx = make_plan_ctx(
            &mut vars_off,
            Arc::clone(&domain) as Arc<dyn DomainAccessor>,
            None,
        );
        let mut node = new_node_w(&mut stmt_off);
        optimize_stmt(&mut ctx, &mut node, &is, None)
    };
    assert!(
        res_off.is_ok(),
        "tidb_use_plan_baselines=OFF should plan normally, got: {:?}",
        res_off.err()
    );

    // 3. Different database (`other_db`): must NOT match binding for `test.t`.
    let mut vars_other = make_vars("other_db");
    let mut stmt_other = parse("SELECT * FROM t WHERE a = 99", &ParseOptions::default())
        .unwrap()
        .stmts
        .pop()
        .unwrap();
    let res_other = {
        let mut ctx = make_plan_ctx(
            &mut vars_other,
            Arc::clone(&domain) as Arc<dyn DomainAccessor>,
            None,
        );
        let mut node = new_node_w(&mut stmt_other);
        optimize_stmt(&mut ctx, &mut node, &is, None)
    };
    assert!(
        res_other.is_ok(),
        "binding on test.t must not block other_db.t, got: {:?}",
        res_other.err()
    );
}

#[test]
fn optimize_stmt_handles_single_in_list_and_fuzzy_binding_flag() {
    let is = MockIs(vec![make_table_t()]);

    // 1. Binding created for `IN (1, 2)` must block `IN (42)`.
    let in_domain = MockBindingDomain::with_exact("SELECT * FROM `test`.`t` WHERE `a` IN (1, 2)");
    let mut vars = make_vars("test");
    let mut stmt = parse("SELECT * FROM t WHERE a IN (42)", &ParseOptions::default())
        .unwrap()
        .stmts
        .pop()
        .unwrap();
    let err = {
        let mut ctx = make_plan_ctx(&mut vars, in_domain as Arc<dyn DomainAccessor>, None);
        let mut node = new_node_w(&mut stmt);
        optimize_stmt(&mut ctx, &mut node, &is, None)
            .err()
            .expect("single-element IN list must match binding")
    };
    assert_eq!(blocked_by(&err), Some("D13.2"));

    // 2. Universal/fuzzy binding respects `tidb_opt_enable_fuzzy_binding`.
    let fuzzy_domain = MockBindingDomain::with_wildcard_fuzzy("SELECT * FROM `t` WHERE `a` = 1");
    let mut vars_no_fuzzy = make_vars("other_db");
    vars_no_fuzzy.enable_fuzzy_binding = false;
    let mut stmt1 = parse("SELECT * FROM t WHERE a = 7", &ParseOptions::default())
        .unwrap()
        .stmts
        .pop()
        .unwrap();
    {
        let mut ctx = make_plan_ctx(
            &mut vars_no_fuzzy,
            Arc::clone(&fuzzy_domain) as Arc<dyn DomainAccessor>,
            None,
        );
        let mut node = new_node_w(&mut stmt1);
        assert!(optimize_stmt(&mut ctx, &mut node, &is, None).is_ok());
    }

    let mut vars_fuzzy = make_vars("other_db");
    vars_fuzzy.enable_fuzzy_binding = true;
    let mut stmt2 = parse("SELECT * FROM t WHERE a = 7", &ParseOptions::default())
        .unwrap()
        .stmts
        .pop()
        .unwrap();
    let err_fuzzy = {
        let mut ctx = make_plan_ctx(
            &mut vars_fuzzy,
            fuzzy_domain as Arc<dyn DomainAccessor>,
            None,
        );
        let mut node = new_node_w(&mut stmt2);
        optimize_stmt(&mut ctx, &mut node, &is, None)
            .err()
            .expect("fuzzy binding must block when tidb_opt_enable_fuzzy_binding=ON")
    };
    assert_eq!(blocked_by(&err_fuzzy), Some("D13.2"));
}

#[test]
fn new_plan_cache_key_blocks_prepared_stmt_when_binding_enabled() {
    let is = MockIs(vec![make_table_t()]);
    let sql = "SELECT * FROM t WHERE a = ?";
    let stmt = parse(sql, &ParseOptions::default())
        .unwrap()
        .stmts
        .pop()
        .unwrap();
    let mut vars = make_vars("test");
    let parts = SessionPlanCtx {
        expr_ctx: make_expr_ctx(&vars),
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
    };
    let mut plan_ctx = parts.plan_ctx(&mut vars);
    let (mut pc_stmt, _, _) =
        generate_plan_cache_stmt_with_ast(&mut plan_ctx, false, sql, stmt, 1, &is, None)
            .expect("prepare should succeed without bindings");

    let domain = MockBindingDomain::with_exact("SELECT * FROM `test`.`t` WHERE `a` = 1");
    let err = new_plan_cache_key(
        &mut vars,
        &mut pc_stmt,
        &PlanCacheKeyEnv {
            domain_is: None,
            stats_handle: None,
            domain_accessor: Some(domain.as_ref()),
        },
    )
    .expect_err("new_plan_cache_key must block on enabled global binding");
    assert_eq!(blocked_by(&err), Some("D13.2"));

    // Turning off `tidb_use_plan_baselines` allows the prepared statement to proceed.
    vars.use_plan_baselines = false;
    let res = new_plan_cache_key(
        &mut vars,
        &mut pc_stmt,
        &PlanCacheKeyEnv {
            domain_is: None,
            stats_handle: None,
            domain_accessor: Some(domain.as_ref()),
        },
    );
    assert!(res.is_ok(), "unexpected error: {:?}", res.err());
}
