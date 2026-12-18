//! Fail-closed `D13.2` SQL-binding boundary tests: verifies that when `mysql.bind_info` has not
//! completed its initial load yet (`SqlBindingLookup::CacheNotLoaded`) or a matching binding uses
//! an unported AST (`SqlBindingEntry::unported_ast`), `optimize_stmt` and `new_plan_cache_key`
//! return `blocked-by:D13.2` before any side effect (`advise_txn_warmup`, `try_add_extra_limit`,
//! or optimization), while `tidb_use_plan_baselines = OFF` bypasses binding lookup cleanly.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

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
use tidb_parser::{ParseOptions, collect_table_names, normalize_stmt_for_binding, parse};
use tidb_planner::core::plan_cache_utils::{
    InfoSchemaLookup, PlanCacheKeyEnv, generate_plan_cache_stmt_with_ast, new_plan_cache_key,
};
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::optimize::optimize_stmt;
use tidb_planner::planctx::{PlanCtx, SessionPlanCtx};
use tidb_sessionctx::context::{
    DomainAccessor, LatestTableByNameLookup, LatestTableLookup, SqlBindingEntry, SqlBindingLookup,
};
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

enum MockBoundaryMode {
    CacheNotLoaded,
    UnportedEntry(Arc<SqlBindingEntry>),
}

struct MockBoundaryDomain {
    mode: MockBoundaryMode,
}

impl DomainAccessor for MockBoundaryDomain {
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
        true
    }
    fn sql_binding_candidates(
        &self,
        exact_digest: Option<&str>,
        fuzzy_digest: Option<&str>,
    ) -> SqlBindingLookup {
        match &self.mode {
            MockBoundaryMode::CacheNotLoaded => SqlBindingLookup::CacheNotLoaded,
            MockBoundaryMode::UnportedEntry(entry) => {
                let by_fuzzy = if fuzzy_digest == Some(entry.fuzzy_digest.as_str()) {
                    vec![Arc::clone(entry)]
                } else {
                    Vec::new()
                };
                let exact_fallback = if exact_digest == Some(entry.sql_digest.as_str()) {
                    Some(Arc::clone(entry))
                } else {
                    None
                };
                if by_fuzzy.is_empty() && exact_fallback.is_none() {
                    SqlBindingLookup::None
                } else {
                    SqlBindingLookup::Candidates {
                        by_fuzzy,
                        exact_fallback,
                    }
                }
            }
        }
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
fn cache_not_loaded_blocks_before_side_effects_and_respects_flag() {
    let is = MockIs(vec![make_table_t()]);
    let domain = Arc::new(MockBoundaryDomain {
        mode: MockBoundaryMode::CacheNotLoaded,
    });

    // 1. With `sql_select_limit = 5` and a txn warmup callback: CacheNotLoaded must fail closed
    //    at D13.2 BEFORE warming up txn or mutating AST with extra LIMIT.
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
            .expect("CacheNotLoaded must fail closed")
    };
    assert_eq!(blocked_by(&err), Some("D13.2"), "unexpected error: {err}");
    assert!(
        !warmup_called.load(Ordering::SeqCst),
        "advise_txn_warmup must not run before D13.2 boundary"
    );
    match &stmt {
        Stmt::Select(sel) => assert!(
            sel.limit.is_none(),
            "try_add_extra_limit must not mutate AST before D13.2 boundary"
        ),
        other => panic!("expected SelectStmt, got {other:?}"),
    }

    // 2. With `tidb_use_plan_baselines = OFF`: must NOT block on D13.2.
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
}

#[test]
fn unported_ast_binding_fails_closed_at_d13_2() {
    let is = MockIs(vec![make_table_t()]);
    let parsed_orig = parse(
        "SELECT * FROM `test`.`t` WHERE `a` = 1",
        &ParseOptions::default(),
    )
    .unwrap()
    .stmts
    .pop()
    .unwrap();
    let (orig_norm, exact_digest) =
        normalize_stmt_for_binding(&parsed_orig, "test", false).unwrap();
    let (_, fuzzy_digest) = normalize_stmt_for_binding(&parsed_orig, "", true).unwrap();
    let entry = Arc::new(SqlBindingEntry {
        original_sql: orig_norm,
        bind_sql: "SELECT * FROM `test`.`t` WHERE `a` = 1".to_owned(),
        default_db: "test".to_owned(),
        status: "enabled".to_owned(),
        create_time: Default::default(),
        update_time: Default::default(),
        charset: "utf8mb4".to_owned(),
        collation: "utf8mb4_bin".to_owned(),
        source: "manual".to_owned(),
        sql_digest: exact_digest.clone(),
        raw_sql_digest: exact_digest,
        plan_digest: String::new(),
        fuzzy_digest,
        table_names: collect_table_names(&parsed_orig),
        is_universal: false,
        unported_ast: true,
        invalid: AtomicBool::new(false),
        compiled_hints: OnceLock::new(),
    });
    let domain = Arc::new(MockBoundaryDomain {
        mode: MockBoundaryMode::UnportedEntry(entry),
    });

    let mut vars = make_vars("test");
    let mut stmt = parse("SELECT * FROM t WHERE a = 42", &ParseOptions::default())
        .unwrap()
        .stmts
        .pop()
        .unwrap();
    let err = {
        let mut ctx = make_plan_ctx(&mut vars, domain as Arc<dyn DomainAccessor>, None);
        let mut node = new_node_w(&mut stmt);
        optimize_stmt(&mut ctx, &mut node, &is, None)
            .err()
            .expect("unported AST binding must fail closed")
    };
    assert_eq!(blocked_by(&err), Some("D13.2"), "unexpected error: {err}");
}

#[test]
fn unnormalizable_stmt_fails_closed_when_bindings_exist() {
    // When at least one enabled global binding exists and the incoming SELECT contains an
    // unported AST node that causes `normalize_stmt_for_binding` to fail, `match_sql_binding`
    // must fail closed with D13.2 rather than silently running without bindings.
    let parsed_orig = parse(
        "SELECT * FROM `test`.`t` WHERE `a` = 1",
        &ParseOptions::default(),
    )
    .unwrap()
    .stmts
    .pop()
    .unwrap();
    let (orig_norm, exact_digest) =
        normalize_stmt_for_binding(&parsed_orig, "test", false).unwrap();
    let (_, fuzzy_digest) = normalize_stmt_for_binding(&parsed_orig, "", true).unwrap();
    let entry = Arc::new(SqlBindingEntry {
        original_sql: orig_norm,
        bind_sql: "SELECT * FROM `test`.`t` WHERE `a` = 1".to_owned(),
        default_db: "test".to_owned(),
        status: "enabled".to_owned(),
        create_time: Default::default(),
        update_time: Default::default(),
        charset: "utf8mb4".to_owned(),
        collation: "utf8mb4_bin".to_owned(),
        source: "manual".to_owned(),
        sql_digest: exact_digest.clone(),
        raw_sql_digest: exact_digest,
        plan_digest: String::new(),
        fuzzy_digest,
        table_names: collect_table_names(&parsed_orig),
        is_universal: false,
        unported_ast: false,
        invalid: AtomicBool::new(false),
        compiled_hints: OnceLock::new(),
    });
    let domain = Arc::new(MockBoundaryDomain {
        mode: MockBoundaryMode::UnportedEntry(entry),
    });

    // Construct a SelectStmt containing an Unported expression so restore_without_db returns Err.
    let mut stmt = parse("SELECT * FROM t WHERE a = 1", &ParseOptions::default())
        .unwrap()
        .stmts
        .pop()
        .unwrap();
    if let Stmt::Select(sel) = &mut stmt {
        sel.where_ = Some(tidb_parser::ast::Expr::Unported(Box::new(
            tidb_parser::Node {
                kind: "TestUnportedExpr",
                span: tidb_parser::Span::new(0, 0),
                children: Vec::new(),
            },
        )));
    }
    let vars = make_vars("test");
    let err = tidb_planner::bindinfo::match_sql_binding(&vars, Some(domain.as_ref()), &stmt, None)
        .expect_err("unnormalizable SELECT must fail closed when enabled bindings exist");
    assert_eq!(blocked_by(&err), Some("D13.2"), "unexpected error: {err}");
}

#[test]
fn new_plan_cache_key_blocks_when_cache_not_loaded() {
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
        eval_subquery_first_row: None,
        plan_cache_stale_read: None,
    };
    let mut plan_ctx = parts.plan_ctx(&mut vars);
    let (mut pc_stmt, _, _) =
        generate_plan_cache_stmt_with_ast(&mut plan_ctx, false, sql, stmt, 1, &is, None)
            .expect("prepare should succeed without bindings");

    let domain = Arc::new(MockBoundaryDomain {
        mode: MockBoundaryMode::CacheNotLoaded,
    });
    let err = new_plan_cache_key(
        &mut vars,
        &mut pc_stmt,
        &PlanCacheKeyEnv {
            domain_is: None,
            stats_handle: None,
            domain_accessor: Some(domain.as_ref()),
        },
    )
    .expect_err("new_plan_cache_key must fail closed when bind_info cache is not loaded");
    assert_eq!(blocked_by(&err), Some("D13.2"));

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
