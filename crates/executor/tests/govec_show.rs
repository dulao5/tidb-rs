//! Replays the govec `show` vectors (tidb-rs-tracker `govec/domains/show.go`, `SHOW1A`,
//! `specs/D12.12-show/spec.md`) against Go TiDB v8.5.8:
//!
//! - `plan_schema`: parses `SHOW ...`, checks `ShowStmt::need_limit_rs_row` + `try_add_extra_limit`,
//!   runs `preprocess` + `PlanBuilder::build` + `do_optimize_plan` over the mock `InfoSchemaV2`
//!   (`tbl_base`, `v_alg`, `v_noauth`, `seq_1`, `seq\`nocache` in `test`), and asserts exact parity
//!   on `needLimit`, `hasLimit`, `resolvedDB`, `resolvedSchema`, output columns/types/flags/lengths/
//!   charsets/collations, top physical plan `TP()`, `ShowBaseExtractor` (`explain`, `field`,
//!   `FieldPatternLike` probe matches), and `PhysicalShow.MemoryUsage()`.
//! - `create_db`: `construct_result_of_show_create_database` across `SQLMode`, charsets, collations,
//!   placement policies, and `IF NOT EXISTS`.
//! - `exec_create`: plans, builds, and executes `ShowExec` (`Open` / `Next` / `Close`) for
//!   `SHOW CREATE VIEW`, `SHOW CREATE SEQUENCE`, and `SHOW CREATE DATABASE [IF NOT EXISTS]`,
//!   verifying both the DDL output rows, post-`Next` dynamic `VARCHAR` `Flen` widening on the
//!   executor's runtime schema (while the cached `PhysicalShow` schema stays immutable), and
//!   error codes (`1049`, `1146`, `1347`).

use std::io::Read;
use std::sync::Arc;
use std::time::SystemTime;

use futures::future::BoxFuture;
use serde_json::{Value, json};
use tidb_base::Error;
use tidb_base::contextutil::new_static_warn_handler;
use tidb_base::gostd::time::utc;
use tidb_base::mysql::{self, SQLMode};
use tidb_chunk::chunk::new_chunk_with_capacity;
use tidb_executor::adapter::TelemetryInfo;
use tidb_executor::builder::new_executor_builder;
use tidb_executor::exec::ExecCtx;
use tidb_executor::glue::{InfoSchemaRef, Plan, SessionContext};
use tidb_executor::internal::exec::executor as exec;
use tidb_executor::show::{
    construct_result_of_show_create_database, construct_result_of_show_create_table,
};
use tidb_infoschema::InfoSchemaV2;
use tidb_infoschema::autoid::{
    Allocator, AllocatorType, AutoIncrementType, AutoRandomType, RowIDAllocType, SequenceType,
    new_allocators,
};
use tidb_infoschema::builder::new_builder;
use tidb_infoschema::infoschema_v2::{TableItem, new_data, new_info_schema_v2};
use tidb_infoschema::metrics_schema::{get_metric_table_def, is_metric_table};
use tidb_infoschema::perfschema;
use tidb_infoschema::tables::{mock_table_from_meta, table_from_meta};
use tidb_kv::kv::Snapshot;
use tidb_memory::sqlkiller::SqlKiller;
use tidb_model::{
    AnyValue, ColumnInfo, ColumnInfoVersion1, DBInfo, IndexColumn, IndexInfo, PolicyRefInfo,
    SequenceInfo, StatePublic, StateWriteOnly, TableInfo, TableInfoVersion5, TempTableGlobal,
    ViewInfo,
};
use tidb_parser::ast::{ShowStmt, ShowStmtType, Stmt};
use tidb_parser::auth::UserIdentity;
use tidb_parser::model::{
    AlgorithmMerge, AlgorithmUndefined, CIStr, IndexTypeBtree, IndexTypeHash, SecurityDefiner,
    SecurityInvoker,
};
use tidb_parser::{ParseOptions, parse};
use tidb_planner::core::optimizer::do_optimize_plan;
use tidb_planner::core::physical_plans::PhysicalShow;
use tidb_planner::core::plan_cache_utils::InfoSchemaLookup;
use tidb_planner::core::planbuilder::new_plan_builder;
use tidb_planner::core::preprocess::{
    InfoSchemaHandle, PreprocessorReturn, preprocess, try_add_extra_limit, with_preprocessor_return,
};
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::core::rule::logical_rules::{
    FlagCollectPredicateColumnsPoint, FlagSyncWaitStatsLoadPoint,
};
use tidb_planner::hint::hint_query_block::new_qb_hint_handler;
use tidb_planner::{PhysicalKind, PhysicalPlan, PlanCtx};
use tidb_sessionctx::exprctx::ExprContextRef;
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::collate;
use tidb_types::field_type::new_field_type;

const GO_TARGET: &str = if cfg!(target_arch = "x86_64") {
    "amd64"
} else if cfg!(target_arch = "aarch64") {
    "arm64"
} else {
    "unsupported"
};

fn read_records(path: &str) -> Vec<String> {
    let mut gz = flate2::read::GzDecoder::new(std::fs::File::open(path).expect("show vectors"));
    let mut text = String::new();
    gz.read_to_string(&mut text).unwrap();
    let mut lines = text.lines();
    let header: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(header["domain"], "show");
    lines.map(str::to_owned).collect()
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn gs(b: &[u8]) -> Value {
    match std::str::from_utf8(b) {
        Ok(s) => json!(s),
        Err(_) => json!({ "hex": hex(b) }),
    }
}

fn err_out(e: &Error) -> Value {
    json!({
        "code": e.code(),
        "err": gs(&e.error()),
    })
}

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

struct FixedNextAlloc {
    tp: AllocatorType,
    next: i64,
}

impl Allocator for FixedNextAlloc {
    fn base(&self) -> i64 {
        self.next - 1
    }
    fn end(&self) -> i64 {
        self.next - 1
    }
    fn get_type(&self) -> AllocatorType {
        self.tp
    }
    fn next_global_auto_id(&self) -> BoxFuture<'_, Result<i64, Error>> {
        let next = self.next;
        Box::pin(async move { Ok(next) })
    }
    fn transfer(&self, _: i64, _: i64) -> Result<(), Error> {
        Ok(())
    }
}

struct MockSession {
    vars: SessionVars,
    killer: Arc<SqlKiller>,
    expr_ctx: ExprContextRef,
    domain_is: Option<InfoSchemaRef>,
    privilege_manager: Option<tidb_privilege::PrivilegeManagerRef>,
    global_bindings: Vec<Arc<tidb_sessionctx::context::SqlBindingEntry>>,
}

impl SessionContext for MockSession {
    fn get_session_vars(&self) -> &SessionVars {
        &self.vars
    }
    fn get_session_vars_mut(&mut self) -> &mut SessionVars {
        &mut self.vars
    }
    fn sql_killer(&self) -> Arc<SqlKiller> {
        Arc::clone(&self.killer)
    }
    fn get_stmt_read_ts(&mut self) -> BoxFuture<'_, Result<u64, Error>> {
        Box::pin(async { Ok(u64::MAX) })
    }
    fn get_txn_info_schema(&mut self) -> Option<InfoSchemaRef> {
        None
    }
    fn get_domain_info_schema(&self) -> Option<InfoSchemaRef> {
        self.domain_is.as_ref().map(Arc::clone)
    }
    fn get_txn_scope(&self) -> String {
        "global".to_owned()
    }
    fn get_read_replica_scope(&self) -> String {
        "global".to_owned()
    }
    fn is_stmt_staleness(&self) -> bool {
        false
    }
    fn txn_start_ts(&mut self) -> Result<Option<u64>, Error> {
        Ok(None)
    }
    fn set_process_info(&mut self, _: &str, _: SystemTime, _: u8, _: u64) {}
    fn advise_optimize_with_plan_and_then_warm_up(&mut self, _: &Plan) -> Result<(), Error> {
        Ok(())
    }
    fn get_expr_ctx(&self) -> ExprContextRef {
        Arc::clone(&self.expr_ctx)
    }
    fn get_dist_sql_ctx(&self) -> Arc<tidb_sessionctx::distsql_ctx::DistSQLContext> {
        Arc::new(tidb_sessionctx::distsql_ctx::DistSQLContext::default())
    }
    fn get_build_pb_ctx(&self) -> Result<Arc<tidb_sessionctx::planctx::BuildPBContext>, Error> {
        Err(Error::plain("govec_show: BuildPBContext unused"))
    }
    fn get_ranger_ctx(&self) -> Arc<tidb_sessionctx::ranger::context::RangerContext> {
        let sc = self.vars.stmt_ctx();
        Arc::new(tidb_sessionctx::ranger::context::RangerContext {
            type_ctx: sc.type_ctx(),
            err_ctx: sc.err_ctx(),
            expr_ctx: Arc::clone(&self.expr_ctx) as tidb_sessionctx::exprctx::BuildContextRef,
            range_fallback_handler: Arc::clone(&sc.range_fallback_handler),
            plan_cache_tracker: Arc::clone(&sc.plan_cache_tracker),
            optimizer_fix_control: std::collections::HashMap::new(),
            use_cache: false,
            in_prepared_plan_building: false,
            regard_null_as_point: false,
            opt_prefix_index_single_scan: false,
        })
    }
    fn get_plan_ctx(&self) -> tidb_planner::planctx::SessionPlanCtx {
        tidb_planner::planctx::SessionPlanCtx {
            expr_ctx: Arc::clone(&self.expr_ctx),
            refresh_expr_ctx: None,
            client: None,
            has_dirty_content: None,
            advise_txn_warmup: None,
            domain_info_schema: None,
            instance_plan_cache: None,
            privilege_manager: self.privilege_manager.clone(),
            session_manager: None,
            domain_accessor: None,
            stats_handle: None,
            eval_subquery_first_row: None,
        }
    }
    fn get_snapshot_with_stmt_read_ts(
        &mut self,
    ) -> BoxFuture<'_, Result<Arc<dyn Snapshot>, Error>> {
        Box::pin(async { Err(Error::plain("govec_show: Snapshot unused")) })
    }
    fn get_all_global_bindings(
        &mut self,
    ) -> BoxFuture<'_, Result<Vec<Arc<tidb_sessionctx::context::SqlBindingEntry>>, Error>> {
        let out = self.global_bindings.clone();
        Box::pin(async move { Ok(out) })
    }
}

fn new_session(current_db: &str, sql_mode: SQLMode, select_limit: u64) -> MockSession {
    new_session_with_tz(current_db, sql_mode, select_limit, None)
}

fn new_session_with_tz(
    current_db: &str,
    sql_mode: SQLMode,
    select_limit: u64,
    tz_name: Option<&str>,
) -> MockSession {
    collate::set_new_collation_enabled_for_test(true);
    let loc = match tz_name {
        Some(tz) if !tz.is_empty() => {
            tidb_base::gostd::time::load_location(tz).expect("load_location")
        }
        _ => utc(),
    };
    let wh = Arc::new(new_static_warn_handler(0));
    let ev = es::new_eval_context(vec![
        es::with_type_flags(tidb_types::context::DefaultStmtFlags),
        es::with_sql_mode(sql_mode),
        es::with_location(Some(Arc::clone(&loc))),
        es::with_current_db(current_db.to_owned()),
        es::with_warn_handler(Some(wh)),
    ]);
    let expr_ctx = es::new_expr_context(vec![
        es::with_eval_ctx(ev),
        es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
        es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
    ]);
    let mut vars = SessionVars::new(Box::new(Acc));
    vars.current_db = current_db.to_owned();
    vars.sql_mode = sql_mode.0;
    vars.select_limit = select_limit;
    vars.time_zone = Some(Arc::clone(&loc));
    vars.stmt_ctx_mut().set_time_zone(loc);
    MockSession {
        vars,
        killer: SqlKiller::new(),
        expr_ctx,
        domain_is: None,
        privilege_manager: None,
        global_bindings: Vec::new(),
    }
}

fn col_info(id: i64, name: &str, offset: isize, tp: u8) -> Arc<ColumnInfo> {
    Arc::new(ColumnInfo {
        id,
        name: CIStr::new(name),
        offset,
        state: StatePublic,
        field_type: new_field_type(tp),
        ..Default::default()
    })
}

fn show_mock_is() -> Arc<InfoSchemaV2> {
    let data = new_data();
    let db_id = 1;
    data.add_db(
        0,
        DBInfo {
            id: db_id,
            name: CIStr::new("test"),
            charset: "utf8mb4".to_owned(),
            collate: "utf8mb4_bin".to_owned(),
            state: StatePublic,
            ..Default::default()
        },
    );

    let mut ft_id = new_field_type(mysql::TypeLong);
    ft_id.set_flen(11);
    ft_id.set_flag(mysql::NotNullFlag | mysql::PriKeyFlag);
    let col_id = Arc::new(ColumnInfo {
        id: 1,
        name: CIStr::new("id"),
        offset: 0,
        state: StatePublic,
        field_type: ft_id,
        ..Default::default()
    });
    let mut ft_name = new_field_type(mysql::TypeVarchar);
    ft_name.set_flen(64);
    ft_name.set_charset("utf8mb4");
    ft_name.set_collate("utf8mb4_bin");
    let col_name = Arc::new(ColumnInfo {
        id: 2,
        name: CIStr::new("val`col"),
        offset: 1,
        state: StatePublic,
        field_type: ft_name,
        ..Default::default()
    });
    let base_tbl = Arc::new(TableInfo {
        id: 101,
        name: CIStr::new("tbl_base"),
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_bin".to_owned(),
        pk_is_handle: true,
        state: StatePublic,
        version: TableInfoVersion5,
        columns: Some(vec![col_id, col_name]),
        ..Default::default()
    });
    let view1 = Arc::new(TableInfo {
        id: 102,
        name: CIStr::new("v_alg"),
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_general_ci".to_owned(),
        state: StatePublic,
        columns: Some(vec![
            col_info(1, "c1", 0, mysql::TypeLong),
            col_info(2, "c`2", 1, mysql::TypeVarchar),
        ]),
        view: Some(Box::new(ViewInfo {
            algorithm: AlgorithmMerge,
            definer: Some(Box::new(UserIdentity {
                username: "alice".to_owned(),
                hostname: "127.0.0.1".to_owned(),
                current_user: false,
                auth_username: "alice_auth".to_owned(),
                auth_hostname: "%".to_owned(),
                auth_plugin: String::new(),
            })),
            security: SecurityInvoker,
            select_stmt:
                "SELECT `id` AS `c1`, `val``col` AS `c``2` FROM `test`.`tbl_base` WHERE `id` > 0"
                    .to_owned(),
            ..Default::default()
        })),
        ..Default::default()
    });
    let view2 = Arc::new(TableInfo {
        id: 103,
        name: CIStr::new("v_noauth"),
        charset: "latin1".to_owned(),
        collate: "latin1_bin".to_owned(),
        state: StatePublic,
        columns: Some(vec![col_info(1, "x", 0, mysql::TypeLong)]),
        view: Some(Box::new(ViewInfo {
            algorithm: AlgorithmUndefined,
            definer: Some(Box::new(UserIdentity {
                username: "root".to_owned(),
                hostname: "localhost".to_owned(),
                current_user: false,
                auth_username: String::new(),
                auth_hostname: String::new(),
                auth_plugin: String::new(),
            })),
            security: SecurityDefiner,
            select_stmt: "SELECT 1 AS `x`".to_owned(),
            ..Default::default()
        })),
        ..Default::default()
    });
    let seq1 = Arc::new(TableInfo {
        id: 104,
        name: CIStr::new("seq_1"),
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_bin".to_owned(),
        state: StatePublic,
        columns: Some(vec![col_info(
            1,
            "next_not_cached_value",
            0,
            mysql::TypeLonglong,
        )]),
        sequence: Some(Box::new(SequenceInfo {
            start: 10,
            increment: 5,
            min_value: 1,
            max_value: 999_999,
            cache: true,
            cache_value: 100,
            cycle: true,
            comment: "it's a\nseq\rwith\x00escapes".to_owned(),
        })),
        ..Default::default()
    });
    let seq_nocache = Arc::new(TableInfo {
        id: 105,
        name: CIStr::new("seq`nocache"),
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_bin".to_owned(),
        state: StatePublic,
        columns: Some(vec![col_info(
            1,
            "next_not_cached_value",
            0,
            mysql::TypeLonglong,
        )]),
        sequence: Some(Box::new(SequenceInfo {
            start: -100,
            increment: -2,
            min_value: -10_000,
            max_value: -1,
            cache: false,
            cache_value: 1000,
            cycle: false,
            comment: String::new(),
        })),
        ..Default::default()
    });

    for ti in [base_tbl, view1, view2, seq1, seq_nocache] {
        let item = TableItem {
            db_name: CIStr::new("test"),
            db_id,
            table_name: ti.name.clone(),
            table_id: ti.id,
            schema_version: 0,
            tomb: false,
        };
        let tbl = mock_table_from_meta(ti).expect("mock_table_from_meta");
        data.add(item, tbl);
    }

    Arc::new(new_info_schema_v2(None, None, data))
}

fn find_physical_show(p: &dyn PhysicalPlan) -> Option<&PhysicalShow> {
    if p.kind() == PhysicalKind::Show {
        return p.as_any().downcast_ref::<PhysicalShow>();
    }
    for c in p.children() {
        if let Some(ps) = find_physical_show(&**c) {
            return Some(ps);
        }
    }
    None
}

fn inner_show(stmt: &Stmt) -> Option<&ShowStmt> {
    match stmt {
        Stmt::Show(sh) => Some(sh),
        Stmt::Explain(ex) => match &ex.stmt {
            Stmt::Show(sh) => Some(sh),
            _ => None,
        },
        _ => None,
    }
}

fn replay_plan_schema(args: &[Value]) -> Value {
    let sql = args[0].as_str().unwrap();
    let current_db = args[1].as_str().unwrap();
    let select_limit = args[2].as_u64().unwrap();
    let limit_val = if select_limit > 0 {
        select_limit
    } else {
        u64::MAX
    };
    let mut sess = new_session(current_db, SQLMode(0), limit_val);
    let mut stmt = match parse(sql, &ParseOptions::default()) {
        Ok(mut out) if !out.stmts.is_empty() => out.stmts.remove(0),
        Err(e) => panic!("parse error for {sql}: {e:?}"),
        _ => panic!("empty parse for {sql}"),
    };
    let need_limit = inner_show(&stmt).is_some_and(ShowStmt::need_limit_rs_row);
    try_add_extra_limit(&sess.vars, &mut stmt);
    let has_limit = inner_show(&stmt).is_some_and(|sh| sh.limit.is_some());
    let is = show_mock_is();
    let is_handle = InfoSchemaHandle(Arc::clone(&is) as Arc<dyn InfoSchemaLookup>);
    let resolve_ctx = {
        let mut node = new_node_w(&mut stmt);
        let (_, res) = preprocess(
            &mut sess.vars,
            &mut node,
            vec![with_preprocessor_return(PreprocessorReturn {
                info_schema: Some(is_handle.clone()),
                ..Default::default()
            })],
        );
        if let Err(e) = res {
            return err_out(&e);
        }
        node.get_resolve_context()
    };
    let (resolved_db, resolved_schema) = match inner_show(&stmt) {
        Some(sh) => (
            sh.db_name.clone(),
            sh.table
                .as_ref()
                .map(|t| t.schema.o.clone())
                .unwrap_or_default(),
        ),
        None => (String::new(), String::new()),
    };

    let mut hp = new_qb_hint_handler();
    if let Err(e) = hp.accept(&stmt, Some(sess.vars.stmt_ctx())) {
        return err_out(&e);
    }
    let mut builder = new_plan_builder(&[]);
    builder.init(&mut sess.vars, Some(is_handle), Some(Arc::new(hp)));
    builder.resolve_ctx = Some(resolve_ctx);

    let expr_ctx = Arc::clone(&sess.expr_ctx);
    let mut pctx = PlanCtx::new(&mut sess.vars, expr_ctx);
    let (names, phys): (
        tidb_types::field_name::NameSlice,
        tidb_planner::PhysicalPlanRef,
    ) = if let Stmt::Show(ref sh) = stmt
        && sh.tp == ShowStmtType::TableNextRowId
    {
        let plan = builder.build_show_next_row_id_plan(&mut pctx, sh);
        let names = plan.output_names();
        (names, Arc::new(plan))
    } else {
        let lp = match builder.build(&mut pctx, &stmt) {
            Ok(lp) => lp,
            Err(e) => return err_out(&e),
        };
        let names = pctx.arena.get(lp).output_names(&pctx.arena).clone();
        let flag = builder.get_opt_flag()
            & !(FlagCollectPredicateColumnsPoint | FlagSyncWaitStatsLoadPoint);
        let phys = match do_optimize_plan(&mut pctx, flag, lp) {
            Ok((phys, _)) => phys,
            Err(e) => return err_out(&e),
        };
        (names, phys)
    };

    let cols: Vec<Value> = phys
        .schema()
        .columns
        .iter()
        .enumerate()
        .map(|(i, col)| {
            let ft = &col.ret_type;
            let fnm = &names[i];
            json!({
                "col": fnm.col_name.o,
                "tbl": fnm.tbl_name.o,
                "db": fnm.db_name.o,
                "tp": ft.get_type() as i64,
                "flag": ft.get_flag() as u32,
                "flen": ft.get_flen(),
                "decimal": ft.get_decimal(),
                "charset": ft.get_charset(),
                "collate": ft.get_collate(),
            })
        })
        .collect();

    let mut ext_out = Value::Null;
    let mut pat_matches = Value::Null;
    let mut mem_phys = 0i64;
    if let Some(ps) = find_physical_show(&*phys) {
        mem_phys = ps.memory_usage();
        if let Some(ref ext) = ps.extractor {
            ext_out = json!({
                "explain": ext.explain_info(),
                "field": ext.field(),
            });
            if let Some(wp) = ext.field_pattern_like() {
                let matches: Vec<bool> = [
                    "tbl_base",
                    "v_alg",
                    "seq_1",
                    "tidb_mem_quota_query",
                    "utf8mb4_bin",
                    "test",
                ]
                .iter()
                .map(|probe| wp.do_match(probe.as_bytes()))
                .collect();
                pat_matches = json!(matches);
            }
        }
    }

    json!({
        "needLimit": need_limit,
        "hasLimit": has_limit,
        "resolvedDB": resolved_db,
        "resolvedSchema": resolved_schema,
        "cols": cols,
        "topTp": phys.tp(),
        "extractor": ext_out,
        "patternMatches": pat_matches,
        "memPhys": mem_phys,
    })
}

fn replay_create_db(args: &[Value]) -> Value {
    let mode = args[0].as_u64().unwrap() as i64;
    let db_name = args[1].as_str().unwrap();
    let chs = args[2].as_str().unwrap();
    let coll = args[3].as_str().unwrap();
    let policy = args[4].as_str().unwrap();
    let if_not_exists = args[5].as_bool().unwrap();

    let db_info = DBInfo {
        id: 10,
        name: CIStr::new(db_name),
        charset: chs.to_owned(),
        collate: coll.to_owned(),
        state: StatePublic,
        placement_policy_ref: if policy.is_empty() {
            None
        } else {
            Some(Box::new(PolicyRefInfo {
                id: 7,
                name: CIStr::new(policy),
            }))
        },
        ..Default::default()
    };
    let mut buf = String::new();
    match construct_result_of_show_create_database(SQLMode(mode), &db_info, if_not_exists, &mut buf)
    {
        Ok(()) => json!({ "ddl": gs(buf.as_bytes()) }),
        Err(e) => err_out(&e),
    }
}

fn replay_create_table(args: &[Value]) -> Value {
    let tbl_json = args[0].as_str().unwrap();
    let db_name = args[1].as_str().unwrap();
    let mode = args[2].as_u64().unwrap() as i64;
    let tz_name = args[3].as_str().unwrap();
    let auto_inc_next = args[4].as_i64().unwrap();
    let auto_rand_next = args[5].as_i64().unwrap();

    let mut tbl_info = TableInfo::default();
    tbl_info
        .unmarshal_json(tbl_json.as_bytes())
        .expect("TableInfo::unmarshal_json");

    let mut sess = new_session_with_tz("test", SQLMode(mode), u64::MAX, Some(tz_name));
    let mut allocs: Vec<Arc<dyn Allocator>> = Vec::new();
    if auto_inc_next > 0 {
        allocs.push(Arc::new(FixedNextAlloc {
            tp: AutoIncrementType,
            next: auto_inc_next,
        }));
    }
    if auto_rand_next > 0 {
        allocs.push(Arc::new(FixedNextAlloc {
            tp: AutoRandomType,
            next: auto_rand_next,
        }));
    }
    let alloc_set = new_allocators(true, allocs);

    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();

    if db_name.is_empty() {
        return rt.block_on(async {
            let mut buf = String::new();
            match construct_result_of_show_create_table(
                &*sess.expr_ctx,
                SQLMode(mode),
                &tbl_info,
                &alloc_set,
                &mut buf,
            )
            .await
            {
                Ok(()) => json!({ "ddl": gs(buf.as_bytes()) }),
                Err(e) => err_out(&e),
            }
        });
    }

    let data = new_data();
    data.add_db(
        0,
        DBInfo {
            id: 1,
            name: CIStr::new("test"),
            charset: "utf8mb4".to_owned(),
            collate: "utf8mb4_bin".to_owned(),
            state: StatePublic,
            ..Default::default()
        },
    );
    let tbl_arc = Arc::new(tbl_info);
    let tbl = table_from_meta(alloc_set, Arc::clone(&tbl_arc)).expect("table_from_meta");
    data.add(
        TableItem {
            db_name: CIStr::new("test"),
            db_id: 1,
            table_name: tbl_arc.name.clone(),
            table_id: tbl_arc.id,
            schema_version: 0,
            tomb: false,
        },
        tbl,
    );
    let is = Arc::new(new_info_schema_v2(None, None, data));
    let is_handle = InfoSchemaHandle(Arc::clone(&is) as Arc<dyn InfoSchemaLookup>);

    let sql = format!("SHOW CREATE TABLE `{}`", tbl_arc.name.o.replace('`', "``"));
    let mut stmt = parse(&sql, &ParseOptions::default())
        .unwrap()
        .stmts
        .remove(0);
    let resolve_ctx = {
        let mut node = new_node_w(&mut stmt);
        let (_, res) = preprocess(
            &mut sess.vars,
            &mut node,
            vec![with_preprocessor_return(PreprocessorReturn {
                info_schema: Some(is_handle.clone()),
                ..Default::default()
            })],
        );
        if let Err(e) = res {
            return err_out(&e);
        }
        node.get_resolve_context()
    };
    if let Stmt::Show(ref mut sh) = stmt {
        sh.db_name = db_name.to_owned();
    }
    let mut hp = new_qb_hint_handler();
    let _ = hp.accept(&stmt, Some(sess.vars.stmt_ctx()));
    let mut builder = new_plan_builder(&[]);
    builder.init(&mut sess.vars, Some(is_handle), Some(Arc::new(hp)));
    builder.resolve_ctx = Some(resolve_ctx);
    let expr_ctx = Arc::clone(&sess.expr_ctx);
    let phys = {
        let mut pctx = PlanCtx::new(&mut sess.vars, expr_ctx);
        let lp = match builder.build(&mut pctx, &stmt) {
            Ok(lp) => lp,
            Err(e) => return err_out(&e),
        };
        let flag = builder.get_opt_flag()
            & !(FlagCollectPredicateColumnsPoint | FlagSyncWaitStatsLoadPoint);
        match do_optimize_plan(&mut pctx, flag, lp) {
            Ok((phys, _)) => phys,
            Err(e) => return err_out(&e),
        }
    };
    rt.block_on(async {
        let mut eb = new_executor_builder(
            &sess,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let mut e = eb.build(&mut sess, Some(&phys)).await.expect("ShowExec");
        let ectx = ExecCtx::new(sess.vars.stmt_ctx_arc());
        if let Err(err) = exec::open(&ectx, e.as_mut()).await {
            return err_out(&err);
        }
        let fts: Vec<_> = e.ret_field_types().iter().map(|f| (**f).clone()).collect();
        let mut chk = new_chunk_with_capacity(&fts, 4);
        if let Err(err) = exec::next(&ectx, e.as_mut(), &mut chk).await {
            let _ = exec::close(e.as_mut()).await;
            return err_out(&err);
        }
        let _ = exec::close(e.as_mut()).await;
        json!({ "ddl": gs(chk.get_row(0).get_bytes(1)) })
    })
}

fn show_next_row_id_mock_is() -> Arc<InfoSchemaV2> {
    let data = new_data();
    let db_id = 1;
    data.add_db(
        0,
        DBInfo {
            id: db_id,
            name: CIStr::new("test"),
            charset: "utf8mb4".to_owned(),
            collate: "utf8mb4_bin".to_owned(),
            state: StatePublic,
            ..Default::default()
        },
    );
    let mk_col = |id: i64, name: &str, tp: u8, flag: usize| -> Arc<ColumnInfo> {
        let mut ft = new_field_type(tp);
        ft.set_flag(flag);
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset: (id - 1) as isize,
            state: StatePublic,
            field_type: ft,
            ..Default::default()
        })
    };

    let t_pk_auto = Arc::new(TableInfo {
        id: 201,
        name: CIStr::new("t_pk_auto"),
        pk_is_handle: true,
        state: StatePublic,
        version: TableInfoVersion5,
        columns: Some(vec![mk_col(
            1,
            "id",
            mysql::TypeLong,
            mysql::PriKeyFlag | mysql::AutoIncrementFlag | mysql::NotNullFlag,
        )]),
        ..Default::default()
    });
    let t_nonpk_auto = Arc::new(TableInfo {
        id: 202,
        name: CIStr::new("t_nonpk_auto"),
        pk_is_handle: false,
        state: StatePublic,
        version: TableInfoVersion5,
        auto_id_cache: 2,
        columns: Some(vec![mk_col(
            1,
            "a",
            mysql::TypeLong,
            mysql::AutoIncrementFlag | mysql::NotNullFlag,
        )]),
        ..Default::default()
    });
    let t_autorand = Arc::new(TableInfo {
        id: 203,
        name: CIStr::new("t_autorand"),
        pk_is_handle: true,
        state: StatePublic,
        auto_random_bits: 5,
        version: TableInfoVersion5,
        columns: Some(vec![mk_col(
            1,
            "rid",
            mysql::TypeLonglong,
            mysql::PriKeyFlag | mysql::NotNullFlag,
        )]),
        ..Default::default()
    });
    let t_seq = Arc::new(TableInfo {
        id: 204,
        name: CIStr::new("t_seq"),
        state: StatePublic,
        columns: Some(vec![mk_col(
            1,
            "next_not_cached_value",
            mysql::TypeLonglong,
            0,
        )]),
        sequence: Some(Box::new(SequenceInfo {
            start: 1,
            increment: 1,
            min_value: 1,
            max_value: 1000,
            cache: true,
            cache_value: 10,
            ..Default::default()
        })),
        ..Default::default()
    });
    let t_gtemp = Arc::new(TableInfo {
        id: 205,
        name: CIStr::new("t_gtemp"),
        pk_is_handle: true,
        state: StatePublic,
        temp_table_type: TempTableGlobal,
        auto_inc_id: 100,
        version: TableInfoVersion5,
        columns: Some(vec![mk_col(
            1,
            "gid",
            mysql::TypeLong,
            mysql::PriKeyFlag | mysql::AutoIncrementFlag | mysql::NotNullFlag,
        )]),
        ..Default::default()
    });
    let t_bad_alloc = Arc::new(TableInfo {
        id: 206,
        name: CIStr::new("t_bad_alloc"),
        pk_is_handle: false,
        state: StatePublic,
        version: TableInfoVersion5,
        columns: Some(vec![mk_col(1, "v", mysql::TypeLong, 0)]),
        ..Default::default()
    });

    let entries: Vec<(Arc<TableInfo>, _)> = vec![
        (
            t_pk_auto,
            new_allocators(
                false,
                vec![
                    Arc::new(FixedNextAlloc {
                        tp: RowIDAllocType,
                        next: 30001,
                    }),
                    Arc::new(FixedNextAlloc {
                        tp: AutoIncrementType,
                        next: 1,
                    }),
                ],
            ),
        ),
        (
            t_nonpk_auto,
            new_allocators(
                true,
                vec![
                    Arc::new(FixedNextAlloc {
                        tp: RowIDAllocType,
                        next: 5001,
                    }),
                    Arc::new(FixedNextAlloc {
                        tp: AutoIncrementType,
                        next: 42,
                    }),
                ],
            ),
        ),
        (
            t_autorand,
            new_allocators(
                false,
                vec![Arc::new(FixedNextAlloc {
                    tp: AutoRandomType,
                    next: 9001,
                })],
            ),
        ),
        (
            t_seq,
            new_allocators(
                false,
                vec![Arc::new(FixedNextAlloc {
                    tp: SequenceType,
                    next: 11,
                })],
            ),
        ),
        (
            t_gtemp,
            new_allocators(
                false,
                vec![
                    Arc::new(FixedNextAlloc {
                        tp: RowIDAllocType,
                        next: 1,
                    }),
                    Arc::new(FixedNextAlloc {
                        tp: AutoIncrementType,
                        next: 1,
                    }),
                ],
            ),
        ),
        (
            t_bad_alloc,
            new_allocators(
                false,
                vec![Arc::new(FixedNextAlloc {
                    tp: AllocatorType(99),
                    next: 7,
                })],
            ),
        ),
    ];

    for (ti, allocs) in entries {
        let item = TableItem {
            db_name: CIStr::new("test"),
            db_id,
            table_name: ti.name.clone(),
            table_id: ti.id,
            schema_version: 0,
            tomb: false,
        };
        let tbl = table_from_meta(allocs, ti).expect("table_from_meta");
        data.add(item, tbl);
    }

    Arc::new(new_info_schema_v2(None, None, data))
}

fn replay_next_row_id(args: &[Value]) -> Value {
    let sql = args[0].as_str().unwrap();
    let current_db = args[1].as_str().unwrap();
    let drop_after_plan = args[2].as_bool().unwrap();

    let mut sess = new_session(current_db, SQLMode(0), u64::MAX);
    let is = show_next_row_id_mock_is();
    sess.domain_is = Some(Arc::clone(&is));
    let is_handle = InfoSchemaHandle(Arc::clone(&is) as Arc<dyn InfoSchemaLookup>);

    let mut stmt = parse(sql, &ParseOptions::default())
        .unwrap()
        .stmts
        .remove(0);
    let resolve_ctx = {
        let mut node = new_node_w(&mut stmt);
        let (_, res) = preprocess(
            &mut sess.vars,
            &mut node,
            vec![with_preprocessor_return(PreprocessorReturn {
                info_schema: Some(is_handle.clone()),
                ..Default::default()
            })],
        );
        if let Err(e) = res {
            return err_out(&e);
        }
        node.get_resolve_context()
    };

    let mut hp = new_qb_hint_handler();
    let _ = hp.accept(&stmt, Some(sess.vars.stmt_ctx()));
    let mut builder = new_plan_builder(&[]);
    builder.init(&mut sess.vars, Some(is_handle), Some(Arc::new(hp)));
    builder.resolve_ctx = Some(resolve_ctx);
    let expr_ctx = Arc::clone(&sess.expr_ctx);
    let (names, phys): (
        tidb_types::field_name::NameSlice,
        tidb_planner::PhysicalPlanRef,
    ) = {
        let mut pctx = PlanCtx::new(&mut sess.vars, expr_ctx);
        let Stmt::Show(ref sh) = stmt else {
            unreachable!()
        };
        let plan = builder.build_show_next_row_id_plan(&mut pctx, sh);
        let names = plan.output_names();
        (names, Arc::new(plan))
    };

    if drop_after_plan {
        let empty_data = new_data();
        empty_data.add_db(
            0,
            DBInfo {
                id: 1,
                name: CIStr::new("test"),
                charset: "utf8mb4".to_owned(),
                collate: "utf8mb4_bin".to_owned(),
                state: StatePublic,
                ..Default::default()
            },
        );
        sess.domain_is = Some(Arc::new(new_info_schema_v2(None, None, empty_data)));
    }

    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut eb = new_executor_builder(
            &sess,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let mut e = eb
            .build(&mut sess, Some(&phys))
            .await
            .expect("ShowNextRowIDExec");
        let ectx = ExecCtx::new(sess.vars.stmt_ctx_arc());
        if let Err(err) = exec::open(&ectx, e.as_mut()).await {
            return err_out(&err);
        }
        let fts: Vec<_> = e.ret_field_types().iter().map(|f| (**f).clone()).collect();
        let mut chk = new_chunk_with_capacity(&fts, 32);
        let mut rows = Vec::new();
        loop {
            if let Err(err) = exec::next(&ectx, e.as_mut(), &mut chk).await {
                let _ = exec::close(e.as_mut()).await;
                return err_out(&err);
            }
            if chk.num_rows() == 0 {
                break;
            }
            for i in 0..chk.num_rows() {
                let r = chk.get_row(i);
                rows.push(json!([
                    gs(r.get_string(0)),
                    gs(r.get_string(1)),
                    gs(r.get_string(2)),
                    r.get_int64(3),
                    gs(r.get_string(4)),
                ]));
            }
        }
        if let Err(err) = exec::close(e.as_mut()).await {
            return err_out(&err);
        }
        let rt_schema = e.runtime_schema();
        let cols: Vec<Value> = rt_schema
            .columns
            .iter()
            .enumerate()
            .map(|(i, col)| {
                json!([
                    names[i].col_name.o,
                    col.ret_type.get_type() as i64,
                    col.ret_type.get_flen(),
                ])
            })
            .collect();
        json!({
            "cols": cols,
            "rows": rows,
        })
    })
}

fn replay_exec_create(args: &[Value]) -> Value {
    let sql = args[0].as_str().unwrap();
    let current_db = args[1].as_str().unwrap();
    let mode = args[2].as_u64().unwrap() as i64;

    let mut sess = new_session(current_db, SQLMode(mode), u64::MAX);
    let mut stmt = match parse(sql, &ParseOptions::default()) {
        Ok(mut out) if !out.stmts.is_empty() => out.stmts.remove(0),
        Err(e) => panic!("parse error for {sql}: {e:?}"),
        _ => panic!("empty parse for {sql}"),
    };
    let is = show_mock_is();
    let is_handle = InfoSchemaHandle(Arc::clone(&is) as Arc<dyn InfoSchemaLookup>);
    let resolve_ctx = {
        let mut node = new_node_w(&mut stmt);
        let (_, res) = preprocess(
            &mut sess.vars,
            &mut node,
            vec![with_preprocessor_return(PreprocessorReturn {
                info_schema: Some(is_handle.clone()),
                ..Default::default()
            })],
        );
        if let Err(e) = res {
            return err_out(&e);
        }
        node.get_resolve_context()
    };

    let mut hp = new_qb_hint_handler();
    if let Err(e) = hp.accept(&stmt, Some(sess.vars.stmt_ctx())) {
        return err_out(&e);
    }
    let mut builder = new_plan_builder(&[]);
    builder.init(&mut sess.vars, Some(is_handle), Some(Arc::new(hp)));
    builder.resolve_ctx = Some(resolve_ctx);

    let expr_ctx = Arc::clone(&sess.expr_ctx);
    let (names, phys) = {
        let mut pctx = PlanCtx::new(&mut sess.vars, expr_ctx);
        let lp = match builder.build(&mut pctx, &stmt) {
            Ok(lp) => lp,
            Err(e) => return err_out(&e),
        };
        let names = pctx.arena.get(lp).output_names(&pctx.arena).clone();
        let flag = builder.get_opt_flag()
            & !(FlagCollectPredicateColumnsPoint | FlagSyncWaitStatsLoadPoint);
        let phys = match do_optimize_plan(&mut pctx, flag, lp) {
            Ok((phys, _)) => phys,
            Err(e) => return err_out(&e),
        };
        (names, phys)
    };

    // Snapshot the pre-execution physical plan schema flens to ensure ShowExec dynamic widening
    // never mutates the shared PhysicalShow plan schema!
    let pre_plan_flens: Vec<isize> = phys
        .schema()
        .columns
        .iter()
        .map(|c| c.ret_type.get_flen())
        .collect();

    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let out = rt.block_on(async {
        let mut eb = new_executor_builder(
            &sess,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let e = eb.build(&mut sess, Some(&phys)).await;
        if let Some(err) = eb.err {
            return err_out(&err);
        }
        let mut e = e.expect("ShowExec built");
        let ectx = ExecCtx::new(sess.vars.stmt_ctx_arc());
        if let Err(err) = exec::open(&ectx, e.as_mut()).await {
            return err_out(&err);
        }
        let fts: Vec<_> = e.ret_field_types().iter().map(|f| (**f).clone()).collect();
        let mut chk = new_chunk_with_capacity(&fts, 32);
        let mut rows = Vec::new();
        loop {
            if let Err(err) = exec::next(&ectx, e.as_mut(), &mut chk).await {
                let _ = exec::close(e.as_mut()).await;
                return err_out(&err);
            }
            if chk.num_rows() == 0 {
                break;
            }
            let n_cols = e.runtime_schema().len();
            for i in 0..chk.num_rows() {
                let r = chk.get_row(i);
                let mut vals = Vec::with_capacity(n_cols);
                for c in 0..n_cols {
                    if r.is_null(c) {
                        vals.push(Value::Null);
                    } else {
                        vals.push(gs(r.get_bytes(c)));
                    }
                }
                rows.push(Value::Array(vals));
            }
        }
        if let Err(err) = exec::close(e.as_mut()).await {
            return err_out(&err);
        }
        let rt_schema = e.runtime_schema();
        let cols: Vec<Value> = rt_schema
            .columns
            .iter()
            .enumerate()
            .map(|(i, col)| {
                json!([
                    names[i].col_name.o,
                    col.ret_type.get_type() as i64,
                    col.ret_type.get_flen(),
                ])
            })
            .collect();
        json!({
            "cols": cols,
            "rows": rows,
        })
    });

    let post_plan_flens: Vec<isize> = phys
        .schema()
        .columns
        .iter()
        .map(|c| c.ret_type.get_flen())
        .collect();
    assert_eq!(
        pre_plan_flens, post_plan_flens,
        "ShowExec dynamic VARCHAR widening must not mutate the PhysicalShow plan schema"
    );

    out
}

async fn show_catalog_mock_is() -> Arc<InfoSchemaV2> {
    let mk_ft = |tp: u8, flen: isize, dec: isize, flag: usize, chs: &str, coll: &str| {
        let mut ft = new_field_type(tp);
        ft.set_flen(flen);
        ft.set_decimal(dec);
        ft.set_flag(flag);
        ft.set_charset(chs);
        ft.set_collate(coll);
        ft
    };
    let str_val = |s: &str| AnyValue::Value(tidb_base::gostd::json::Value::String(s.to_owned()));

    let t_upper = Arc::new(TableInfo {
        id: 501,
        name: CIStr::new("t_upper"),
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_bin".to_owned(),
        pk_is_handle: true,
        state: StatePublic,
        version: TableInfoVersion5,
        columns: Some(vec![Arc::new(ColumnInfo {
            id: 1,
            name: CIStr::new("id"),
            offset: 0,
            state: StatePublic,
            field_type: mk_ft(
                mysql::TypeLong,
                11,
                0,
                mysql::PriKeyFlag | mysql::NotNullFlag,
                "binary",
                "binary",
            ),
            ..Default::default()
        })]),
        ..Default::default()
    });
    let mut db_a_upper = DBInfo {
        id: 10,
        name: CIStr::new("A_DB"),
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_bin".to_owned(),
        state: StatePublic,
        ..Default::default()
    };
    db_a_upper.deprecated.tables = Some(vec![t_upper]);

    let db_empty = DBInfo {
        id: 11,
        name: CIStr::new("empty_db"),
        charset: "latin1".to_owned(),
        collate: "latin1_bin".to_owned(),
        state: StatePublic,
        ..Default::default()
    };

    let c_bit = Arc::new(ColumnInfo {
        id: 4,
        name: CIStr::new("b_raw"),
        offset: 3,
        state: StatePublic,
        field_type: mk_ft(mysql::TypeBit, 8, 0, 0, "binary", "binary"),
        default_value_bit: Some(Box::new([0x81])),
        ..Default::default()
    });
    let t_cols = Arc::new(TableInfo {
        id: 510,
        name: CIStr::new("t_cols"),
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_bin".to_owned(),
        pk_is_handle: true,
        state: StatePublic,
        version: TableInfoVersion5,
        columns: Some(vec![
            Arc::new(ColumnInfo {
                id: 1,
                name: CIStr::new("id"),
                offset: 0,
                state: StatePublic,
                field_type: mk_ft(
                    mysql::TypeLonglong,
                    20,
                    0,
                    mysql::PriKeyFlag
                        | mysql::AutoIncrementFlag
                        | mysql::NotNullFlag
                        | mysql::UnsignedFlag,
                    "binary",
                    "binary",
                ),
                comment: "pk cmt".to_owned(),
                ..Default::default()
            }),
            Arc::new(ColumnInfo {
                id: 2,
                name: CIStr::new("u_code"),
                offset: 1,
                state: StatePublic,
                field_type: mk_ft(
                    mysql::TypeVarchar,
                    32,
                    0,
                    mysql::NotNullFlag | mysql::UniqueKeyFlag,
                    "utf8mb4",
                    "utf8mb4_bin",
                ),
                default_value: str_val("abc"),
                ..Default::default()
            }),
            Arc::new(ColumnInfo {
                id: 3,
                name: CIStr::new("m_tag"),
                offset: 2,
                state: StatePublic,
                field_type: mk_ft(
                    mysql::TypeVarchar,
                    24,
                    0,
                    mysql::MultipleKeyFlag,
                    "utf8mb4",
                    "utf8mb4_general_ci",
                ),
                ..Default::default()
            }),
            c_bit,
            Arc::new(ColumnInfo {
                id: 5,
                name: CIStr::new("ts_now3"),
                offset: 4,
                state: StatePublic,
                field_type: mk_ft(
                    mysql::TypeTimestamp,
                    23,
                    3,
                    mysql::NotNullFlag | mysql::OnUpdateNowFlag,
                    "binary",
                    "binary",
                ),
                default_value: str_val("CURRENT_TIMESTAMP"),
                ..Default::default()
            }),
            Arc::new(ColumnInfo {
                id: 6,
                name: CIStr::new("ts_fixed"),
                offset: 5,
                state: StatePublic,
                version: ColumnInfoVersion1,
                field_type: mk_ft(mysql::TypeTimestamp, 19, 0, 0, "binary", "binary"),
                default_value: str_val("2024-06-01 00:00:00"),
                ..Default::default()
            }),
            Arc::new(ColumnInfo {
                id: 7,
                name: CIStr::new("v_expr"),
                offset: 6,
                state: StatePublic,
                field_type: mk_ft(mysql::TypeVarchar, 32, 0, 0, "utf8mb4", "utf8mb4_bin"),
                default_value: str_val("concat(_utf8mb4'a', _utf8mb4'b')"),
                default_is_expr: true,
                ..Default::default()
            }),
            Arc::new(ColumnInfo {
                id: 8,
                name: CIStr::new("g_virt"),
                offset: 7,
                state: StatePublic,
                field_type: mk_ft(mysql::TypeLong, 11, 0, 0, "binary", "binary"),
                generated_expr_string: "`id` + 1".to_owned(),
                generated_stored: false,
                ..Default::default()
            }),
            Arc::new(ColumnInfo {
                id: 9,
                name: CIStr::new("g_stor"),
                offset: 8,
                state: StatePublic,
                field_type: mk_ft(
                    mysql::TypeLong,
                    11,
                    0,
                    mysql::NotNullFlag,
                    "binary",
                    "binary",
                ),
                generated_expr_string: "`id` * 2".to_owned(),
                generated_stored: true,
                ..Default::default()
            }),
            Arc::new(ColumnInfo {
                id: 10,
                name: CIStr::new("_V$_idx_expr_0"),
                offset: 9,
                state: StatePublic,
                hidden: true,
                field_type: mk_ft(mysql::TypeLonglong, 20, 0, 0, "binary", "binary"),
                generated_expr_string: "`id` + 10".to_owned(),
                ..Default::default()
            }),
        ]),
        indices: Some(vec![
            Arc::new(IndexInfo {
                id: 1,
                name: CIStr::new("uk_code"),
                table: CIStr::new("t_cols"),
                unique: true,
                tp: IndexTypeBtree,
                comment: "uk cmt".to_owned(),
                state: StatePublic,
                columns: Some(vec![IndexColumn {
                    name: CIStr::new("u_code"),
                    offset: 1,
                    length: tidb_types::field_type::UnspecifiedLength,
                    ..Default::default()
                }]),
                ..Default::default()
            }),
            Arc::new(IndexInfo {
                id: 2,
                name: CIStr::new("idx_multi_inv"),
                table: CIStr::new("t_cols"),
                unique: false,
                invisible: true,
                global: true,
                tp: IndexTypeHash,
                state: StatePublic,
                columns: Some(vec![
                    IndexColumn {
                        name: CIStr::new("m_tag"),
                        offset: 2,
                        length: 8,
                        ..Default::default()
                    },
                    IndexColumn {
                        name: CIStr::new("u_code"),
                        offset: 1,
                        length: tidb_types::field_type::UnspecifiedLength,
                        ..Default::default()
                    },
                ]),
                ..Default::default()
            }),
            Arc::new(IndexInfo {
                id: 3,
                name: CIStr::new("idx_expr"),
                table: CIStr::new("t_cols"),
                unique: false,
                tp: IndexTypeBtree,
                state: StatePublic,
                columns: Some(vec![IndexColumn {
                    name: CIStr::new("_V$_idx_expr_0"),
                    offset: 9,
                    length: tidb_types::field_type::UnspecifiedLength,
                    ..Default::default()
                }]),
                ..Default::default()
            }),
            Arc::new(IndexInfo {
                id: 4,
                name: CIStr::new("idx_writeonly"),
                table: CIStr::new("t_cols"),
                unique: false,
                tp: IndexTypeBtree,
                state: StateWriteOnly,
                columns: Some(vec![IndexColumn {
                    name: CIStr::new("m_tag"),
                    offset: 2,
                    length: tidb_types::field_type::UnspecifiedLength,
                    ..Default::default()
                }]),
                ..Default::default()
            }),
        ]),
        ..Default::default()
    });

    let t_common = Arc::new(TableInfo {
        id: 511,
        name: CIStr::new("t_common"),
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_bin".to_owned(),
        is_common_handle: true,
        common_handle_version: 1,
        state: StatePublic,
        version: TableInfoVersion5,
        columns: Some(vec![
            Arc::new(ColumnInfo {
                id: 1,
                name: CIStr::new("k1"),
                offset: 0,
                state: StatePublic,
                field_type: mk_ft(
                    mysql::TypeVarchar,
                    16,
                    0,
                    mysql::PriKeyFlag | mysql::NotNullFlag,
                    "utf8mb4",
                    "utf8mb4_bin",
                ),
                ..Default::default()
            }),
            Arc::new(ColumnInfo {
                id: 2,
                name: CIStr::new("k2"),
                offset: 1,
                state: StatePublic,
                field_type: mk_ft(
                    mysql::TypeVarchar,
                    32,
                    0,
                    mysql::PriKeyFlag | mysql::NotNullFlag,
                    "utf8mb4",
                    "utf8mb4_bin",
                ),
                ..Default::default()
            }),
        ]),
        indices: Some(vec![Arc::new(IndexInfo {
            id: 1,
            name: CIStr::new("PRIMARY"),
            table: CIStr::new("t_common"),
            primary: true,
            unique: true,
            tp: IndexTypeBtree,
            state: StatePublic,
            columns: Some(vec![
                IndexColumn {
                    name: CIStr::new("k1"),
                    offset: 0,
                    length: tidb_types::field_type::UnspecifiedLength,
                    ..Default::default()
                },
                IndexColumn {
                    name: CIStr::new("k2"),
                    offset: 1,
                    length: 10,
                    ..Default::default()
                },
            ]),
            ..Default::default()
        })]),
        ..Default::default()
    });

    let t_nonclust = Arc::new(TableInfo {
        id: 512,
        name: CIStr::new("t_nonclust"),
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_bin".to_owned(),
        pk_is_handle: false,
        is_common_handle: false,
        state: StatePublic,
        version: TableInfoVersion5,
        columns: Some(vec![Arc::new(ColumnInfo {
            id: 1,
            name: CIStr::new("id"),
            offset: 0,
            state: StatePublic,
            field_type: mk_ft(
                mysql::TypeLong,
                11,
                0,
                mysql::PriKeyFlag | mysql::NotNullFlag,
                "binary",
                "binary",
            ),
            ..Default::default()
        })]),
        indices: Some(vec![Arc::new(IndexInfo {
            id: 1,
            name: CIStr::new("PRIMARY"),
            table: CIStr::new("t_nonclust"),
            primary: true,
            unique: true,
            tp: IndexTypeBtree,
            state: StatePublic,
            columns: Some(vec![IndexColumn {
                name: CIStr::new("id"),
                offset: 0,
                length: tidb_types::field_type::UnspecifiedLength,
                ..Default::default()
            }]),
            ..Default::default()
        })]),
        ..Default::default()
    });

    let v_cat = Arc::new(TableInfo {
        id: 513,
        name: CIStr::new("v_cat"),
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_bin".to_owned(),
        state: StatePublic,
        columns: Some(vec![Arc::new(ColumnInfo {
            id: 1,
            name: CIStr::new("c1"),
            offset: 0,
            state: StatePublic,
            field_type: mk_ft(mysql::TypeLong, 11, 0, 0, "binary", "binary"),
            ..Default::default()
        })]),
        view: Some(Box::new(ViewInfo {
            algorithm: AlgorithmUndefined,
            definer: Some(Box::new(UserIdentity {
                username: "root".to_owned(),
                hostname: "localhost".to_owned(),
                ..Default::default()
            })),
            security: SecurityDefiner,
            select_stmt: "SELECT 1 AS `c1`".to_owned(),
            ..Default::default()
        })),
        ..Default::default()
    });

    let seq_cat = Arc::new(TableInfo {
        id: 514,
        name: CIStr::new("seq_cat"),
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_bin".to_owned(),
        state: StatePublic,
        columns: Some(vec![Arc::new(ColumnInfo {
            id: 1,
            name: CIStr::new("next_not_cached_value"),
            offset: 0,
            state: StatePublic,
            field_type: mk_ft(mysql::TypeLonglong, 20, 0, 0, "binary", "binary"),
            ..Default::default()
        })]),
        sequence: Some(Box::new(SequenceInfo {
            start: 1,
            increment: 1,
            min_value: 1,
            max_value: 1000,
            cache: true,
            cache_value: 10,
            ..Default::default()
        })),
        ..Default::default()
    });

    let mut db_test = DBInfo {
        id: 1,
        name: CIStr::new("test"),
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_bin".to_owned(),
        state: StatePublic,
        ..Default::default()
    };
    db_test.deprecated.tables = Some(vec![t_cols, t_common, t_nonclust, v_cat, seq_cat]);

    let data = new_data();
    let mut b = new_builder(None, None, data);
    b.init_with_db_infos(vec![db_a_upper, db_empty, db_test], vec![], vec![], 1)
        .await
        .expect("init_with_db_infos");
    Arc::new(b.build(1).await)
}

fn replay_exec_catalog(args: &[Value]) -> Value {
    let sql = args[0].as_str().unwrap();
    let current_db = args[1].as_str().unwrap();
    let mode = args[2].as_u64().unwrap() as i64;
    let tz_name = args[3].as_str().unwrap();

    let mut sess = new_session_with_tz(current_db, SQLMode(mode), u64::MAX, Some(tz_name));
    sess.vars.state.txn_ctx.start_ts = 445_566_778_899;

    let mut stmt = match parse(sql, &ParseOptions::default()) {
        Ok(mut out) if !out.stmts.is_empty() => out.stmts.remove(0),
        Err(e) => panic!("parse error for {sql}: {e:?}"),
        _ => panic!("empty parse for {sql}"),
    };

    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let is = rt.block_on(show_catalog_mock_is());
    let is_handle = InfoSchemaHandle(Arc::clone(&is) as Arc<dyn InfoSchemaLookup>);
    let resolve_ctx = {
        let mut node = new_node_w(&mut stmt);
        let (_, res) = preprocess(
            &mut sess.vars,
            &mut node,
            vec![with_preprocessor_return(PreprocessorReturn {
                info_schema: Some(is_handle.clone()),
                ..Default::default()
            })],
        );
        if let Err(e) = res {
            return err_out(&e);
        }
        node.get_resolve_context()
    };

    let mut hp = new_qb_hint_handler();
    if let Err(e) = hp.accept(&stmt, Some(sess.vars.stmt_ctx())) {
        return err_out(&e);
    }
    let mut builder = new_plan_builder(&[]);
    builder.init(&mut sess.vars, Some(is_handle), Some(Arc::new(hp)));
    builder.resolve_ctx = Some(resolve_ctx);

    let expr_ctx = Arc::clone(&sess.expr_ctx);
    let (names, phys) = {
        let mut pctx = PlanCtx::new(&mut sess.vars, expr_ctx);
        let lp = match builder.build(&mut pctx, &stmt) {
            Ok(lp) => lp,
            Err(e) => return err_out(&e),
        };
        let names = pctx.arena.get(lp).output_names(&pctx.arena).clone();
        let flag = builder.get_opt_flag()
            & !(FlagCollectPredicateColumnsPoint | FlagSyncWaitStatsLoadPoint);
        let phys = match do_optimize_plan(&mut pctx, flag, lp) {
            Ok((phys, _)) => phys,
            Err(e) => return err_out(&e),
        };
        (names, phys)
    };

    let pre_plan_flens: Vec<isize> = phys
        .schema()
        .columns
        .iter()
        .map(|c| c.ret_type.get_flen())
        .collect();

    let out = rt.block_on(async {
        let mut eb = new_executor_builder(
            &sess,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let e = eb.build(&mut sess, Some(&phys)).await;
        if let Some(err) = eb.err {
            return err_out(&err);
        }
        let mut e = e.expect("ShowExec built");
        let ectx = ExecCtx::new(sess.vars.stmt_ctx_arc());
        if let Err(err) = exec::open(&ectx, e.as_mut()).await {
            return err_out(&err);
        }
        let fts: Vec<_> = e.ret_field_types().iter().map(|f| (**f).clone()).collect();
        let mut chk = new_chunk_with_capacity(&fts, 64);
        let mut rows = Vec::new();
        loop {
            if let Err(err) = exec::next(&ectx, e.as_mut(), &mut chk).await {
                let _ = exec::close(e.as_mut()).await;
                return err_out(&err);
            }
            if chk.num_rows() == 0 {
                break;
            }
            let rt_schema = e.runtime_schema();
            for i in 0..chk.num_rows() {
                let r = chk.get_row(i);
                let mut vals = Vec::with_capacity(rt_schema.len());
                for (c, col) in rt_schema.columns.iter().enumerate() {
                    if r.is_null(c) {
                        vals.push(Value::Null);
                        continue;
                    }
                    match col.ret_type.get_type() {
                        mysql::TypeLong | mysql::TypeLonglong => {
                            if mysql::has_unsigned_flag(col.ret_type.get_flag()) {
                                vals.push(json!(r.get_uint64(c)));
                            } else {
                                vals.push(json!(r.get_int64(c)));
                            }
                        }
                        _ => vals.push(gs(r.get_bytes(c))),
                    }
                }
                rows.push(Value::Array(vals));
            }
        }
        if let Err(err) = exec::close(e.as_mut()).await {
            return err_out(&err);
        }
        let rt_schema = e.runtime_schema();
        let cols: Vec<Value> = rt_schema
            .columns
            .iter()
            .enumerate()
            .map(|(i, col)| {
                json!([
                    names[i].col_name.o,
                    col.ret_type.get_type() as i64,
                    col.ret_type.get_flen(),
                ])
            })
            .collect();
        json!({
            "cols": cols,
            "rows": rows,
        })
    });

    let post_plan_flens: Vec<isize> = phys
        .schema()
        .columns
        .iter()
        .map(|c| c.ret_type.get_flen())
        .collect();
    assert_eq!(
        pre_plan_flens, post_plan_flens,
        "ShowExec dynamic VARCHAR widening must not mutate the PhysicalShow plan schema"
    );

    out
}

fn replay_metrics_def(args: &[Value]) -> Value {
    use std::collections::{HashMap, HashSet};
    let name = args[0].as_str().unwrap();
    let range_dur = args[1].as_i64().unwrap();
    let mut labels: HashMap<String, HashSet<String>> = HashMap::new();
    if let Some(obj) = args[2].as_object() {
        for (k, vs) in obj {
            let set: HashSet<String> = vs
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap().to_owned())
                .collect();
            labels.insert(k.clone(), set);
        }
    }
    let quantile = args[3].as_f64().unwrap();

    perfschema::init();
    let is_perf = perfschema::is_predefined_table(name);
    let is_metric = is_metric_table(name);
    match get_metric_table_def(name) {
        Err(err) => json!({
            "isPerf": is_perf,
            "isMetric": is_metric,
            "err": String::from_utf8_lossy(&err.error()),
        }),
        Ok(def) => {
            let mut q = quantile;
            if q <= 0.0 && def.quantile > 0.0 {
                q = def.quantile;
            }
            let lbls = if def.labels.is_empty() {
                Value::Null
            } else {
                json!(def.labels)
            };
            let q_val = if def.quantile == 0.0 {
                json!(0)
            } else {
                json!(def.quantile)
            };
            json!({
                "isPerf": is_perf,
                "isMetric": is_metric,
                "labels": lbls,
                "quantile": q_val,
                "comment": def.comment,
                "promql": def.gen_prom_ql(range_dur, &labels, q),
            })
        }
    }
}

struct MockBindPrivMgr {
    allowed: std::collections::HashSet<(String, String)>,
}

impl tidb_privilege::PrivilegeManager for MockBindPrivMgr {
    fn request_verification(
        &self,
        _active_roles: &[tidb_parser::auth::RoleIdentity],
        db: &str,
        table: &str,
        _column: &str,
        priv_: mysql::PrivilegeType,
    ) -> bool {
        priv_ == mysql::SelectPriv
            && self
                .allowed
                .contains(&(db.to_ascii_lowercase(), table.to_ascii_lowercase()))
    }

    fn request_verification_with_user(
        &self,
        db: &str,
        table: &str,
        column: &str,
        priv_: mysql::PrivilegeType,
        _user: Option<&UserIdentity>,
    ) -> bool {
        self.request_verification(&[], db, table, column, priv_)
    }

    fn request_dynamic_verification(
        &self,
        _active_roles: &[tidb_parser::auth::RoleIdentity],
        _priv_name: &str,
        _grantable: bool,
    ) -> bool {
        false
    }

    fn request_dynamic_verification_with_user(
        &self,
        _priv_name: &str,
        _grantable: bool,
        _user: Option<&UserIdentity>,
    ) -> bool {
        false
    }

    fn db_is_visible(&self, _active_roles: &[tidb_parser::auth::RoleIdentity], db: &str) -> bool {
        let lower = db.to_ascii_lowercase();
        self.allowed.iter().any(|(d, _)| d == &lower)
    }
}

fn must_bind_time(s: &str) -> tidb_types::time::Time {
    let (t, err) = tidb_types::time::parse_time(
        &tidb_types::context::DefaultStmtNoWarningContext,
        s.as_bytes(),
        mysql::TypeTimestamp,
        3,
    );
    assert!(err.is_ok(), "parse_time({s}): {err:?}");
    t
}

async fn show_bindings_mock_is() -> Arc<InfoSchemaV2> {
    let mk_simple_tbl = |id: i64, name: &str| {
        let mut ft_id = new_field_type(mysql::TypeLong);
        ft_id.set_flen(11);
        let mut ft_v = new_field_type(mysql::TypeVarchar);
        ft_v.set_flen(32);
        ft_v.set_charset("utf8mb4");
        ft_v.set_collate("utf8mb4_bin");
        Arc::new(TableInfo {
            id,
            name: CIStr::new(name),
            charset: "utf8mb4".to_owned(),
            collate: "utf8mb4_bin".to_owned(),
            state: StatePublic,
            version: TableInfoVersion5,
            columns: Some(vec![
                Arc::new(ColumnInfo {
                    id: 1,
                    name: CIStr::new("id"),
                    offset: 0,
                    state: StatePublic,
                    field_type: ft_id,
                    ..Default::default()
                }),
                Arc::new(ColumnInfo {
                    id: 2,
                    name: CIStr::new("v"),
                    offset: 1,
                    state: StatePublic,
                    field_type: ft_v,
                    ..Default::default()
                }),
            ]),
            ..Default::default()
        })
    };

    let mut db_test = DBInfo {
        id: 1,
        name: CIStr::new("test"),
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_bin".to_owned(),
        state: StatePublic,
        ..Default::default()
    };
    db_test.deprecated.tables = Some(vec![
        mk_simple_tbl(601, "t_pub"),
        mk_simple_tbl(602, "t_secret"),
        mk_simple_tbl(603, "t_join"),
    ]);

    let mut db_other = DBInfo {
        id: 2,
        name: CIStr::new("other_db"),
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_bin".to_owned(),
        state: StatePublic,
        ..Default::default()
    };
    db_other.deprecated.tables = Some(vec![mk_simple_tbl(604, "t_shared")]);

    let mut db_secret = DBInfo {
        id: 3,
        name: CIStr::new("secret_db"),
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_bin".to_owned(),
        state: StatePublic,
        ..Default::default()
    };
    db_secret.deprecated.tables = Some(vec![mk_simple_tbl(605, "t_priv")]);

    let data = new_data();
    let mut b = new_builder(None, None, data);
    b.init_with_db_infos(vec![db_test, db_other, db_secret], vec![], vec![], 1)
        .await
        .expect("init_with_db_infos");
    Arc::new(b.build(1).await)
}

fn show_global_bindings_fixture(
    priv_mode: &str,
) -> Vec<Arc<tidb_sessionctx::context::SqlBindingEntry>> {
    use std::sync::OnceLock;
    use std::sync::atomic::AtomicBool;
    use tidb_sessionctx::context::SqlBindingEntry;

    if priv_mode == "empty" {
        return Vec::new();
    }
    let mk = |orig: &str,
              bind: &str,
              db: &str,
              status: &str,
              ct: &str,
              ut: &str,
              cs: &str,
              coll: &str,
              src: &str,
              sql_dig: &str,
              plan_dig: &str| {
        Arc::new(SqlBindingEntry {
            original_sql: orig.to_owned(),
            bind_sql: bind.to_owned(),
            default_db: db.to_owned(),
            status: status.to_owned(),
            create_time: must_bind_time(ct),
            update_time: must_bind_time(ut),
            charset: cs.to_owned(),
            collation: coll.to_owned(),
            source: src.to_owned(),
            sql_digest: sql_dig.to_owned(),
            raw_sql_digest: sql_dig.to_owned(),
            plan_digest: plan_dig.to_owned(),
            fuzzy_digest: String::new(),
            table_names: Vec::new(),
            is_universal: false,
            unported_ast: false,
            invalid: AtomicBool::new(false),
            compiled_hints: OnceLock::new(),
        })
    };
    if priv_mode == "bad_sql" {
        return vec![mk(
            "select * from `test` . `t_pub`",
            "SELECT FROM WHERE {{{",
            "test",
            "enabled",
            "2026-03-04 05:00:01.000",
            "2026-03-04 05:10:00.000",
            "utf8mb4",
            "utf8mb4_bin",
            "manual",
            "bad00000",
            "",
        )];
    }
    if priv_mode == "multi_sql" {
        return vec![mk(
            "select * from `test` . `t_pub`",
            "SELECT 1; SELECT 2",
            "test",
            "enabled",
            "2026-03-04 05:00:01.000",
            "2026-03-04 05:10:00.000",
            "utf8mb4",
            "utf8mb4_bin",
            "manual",
            "multi000",
            "",
        )];
    }
    let mut out = vec![
        mk(
            "select * from `test` . `t_pub` where `id` = ?",
            "SELECT /*+ USE_INDEX(`t_pub`) */ * FROM `test`.`t_pub` WHERE `id` = 1",
            "test",
            "enabled",
            "2026-03-04 05:00:01.000",
            "2026-03-04 05:10:00.250",
            "utf8mb4",
            "utf8mb4_general_ci",
            "manual",
            "1111aaaa",
            "plan_1111",
        ),
        mk(
            "select * from `test` . `t_secret`",
            "SELECT * FROM `t_secret`",
            "test",
            "enabled",
            "2026-03-04 05:03:00.000",
            "2026-03-04 05:12:00.000",
            "utf8mb4",
            "utf8mb4_bin",
            "capture",
            "3333cccc",
            "plan_3333",
        ),
        mk(
            "select * from `test` . `t_pub` where `v` = ?",
            "SELECT * FROM `t_pub` WHERE `v` = 'abc'",
            "test",
            "disabled",
            "2026-03-04 05:02:00.500",
            "2026-03-04 05:10:00.250",
            "latin1",
            "latin1_bin",
            "manual",
            "2222bbbb",
            "",
        ),
        mk(
            "select * from `test` . `t_pub` join `secret_db` . `t_priv` on `t_pub` . `id` = `t_priv` . `id`",
            "SELECT * FROM `test`.`t_pub` JOIN `secret_db`.`t_priv` ON `t_pub`.`id` = `t_priv`.`id`",
            "test",
            "enabled",
            "2026-03-04 05:05:00.000",
            "2026-03-04 05:16:00.000",
            "utf8mb4",
            "utf8mb4_bin",
            "manual",
            "5555eeee",
            "",
        ),
        mk(
            "select * from `test` . `t_pub` join `other_db` . `t_shared` on `t_pub` . `id` = `t_shared` . `id`",
            "SELECT /*+ HASH_JOIN(`t_pub`, `t_shared`) */ * FROM `t_pub` JOIN `other_db`.`t_shared` ON `t_pub`.`id` = `t_shared`.`id`",
            "test",
            "enabled",
            "2026-03-04 05:04:00.000",
            "2026-03-04 05:15:00.750",
            "utf8mb4",
            "utf8mb4_bin",
            "manual",
            "4444dddd",
            "plan_4444",
        ),
        mk(
            "select * from `test` . `t_pub` where `id` in ( select `id` from `test` . `t_secret` )",
            "SELECT * FROM `t_pub` WHERE `id` IN (SELECT `id` FROM `test`.`t_secret`)",
            "test",
            "enabled",
            "2026-03-04 05:06:00.000",
            "2026-03-04 05:18:00.000",
            "utf8mb4",
            "utf8mb4_bin",
            "history",
            "",
            "plan_6666",
        ),
        mk(
            "with `cte_1` as ( select `id` from `test` . `t_pub` ) select * from `cte_1`",
            "WITH `cte_1` AS (SELECT `id` FROM `t_pub`) SELECT * FROM `cte_1`",
            "test",
            "enabled",
            "2026-03-04 05:07:00.000",
            "2026-03-04 05:20:00.125",
            "utf8mb4",
            "utf8mb4_bin",
            "manual",
            "7777ffff",
            "",
        ),
        mk(
            "with `cte_1` as ( select `id` from `test` . `t_secret` ) select * from `cte_1`",
            "WITH `cte_1` AS (SELECT `id` FROM `t_secret`) SELECT * FROM `cte_1`",
            "test",
            "enabled",
            "2026-03-04 05:08:00.000",
            "2026-03-04 05:21:00.000",
            "utf8mb4",
            "utf8mb4_bin",
            "manual",
            "88880000",
            "",
        ),
        mk(
            "select * from `test` . `t_dropped`",
            "SELECT * FROM `t_dropped`",
            "test",
            "disabled",
            "2026-03-04 05:09:00.000",
            "2026-03-04 05:25:00.999",
            "utf8mb4",
            "utf8mb4_0900_ai_ci",
            "manual",
            "99991111",
            "",
        ),
        mk(
            "select * from `other_db` . `t_shared` as of timestamp ( select ? from `secret_db` . `t_priv` )",
            "SELECT * FROM `t_shared` AS OF TIMESTAMP (SELECT '2026-03-04 00:00:00' FROM `secret_db`.`t_priv`)",
            "other_db",
            "enabled",
            "2026-03-04 05:09:30.000",
            "2026-03-04 05:26:00.000",
            "utf8mb4",
            "utf8mb4_bin",
            "manual",
            "aaaa2222",
            "plan_asof",
        ),
        mk(
            "select `id` from `test` . `t_pub` union select `id` from `other_db` . `t_shared`",
            "SELECT `id` FROM `t_pub` UNION SELECT `id` FROM `other_db`.`t_shared`",
            "test",
            "enabled",
            "2026-03-04 05:09:45.000",
            "2026-03-04 05:27:00.000",
            "utf8mb4",
            "utf8mb4_bin",
            "manual",
            "bbbb3333",
            "",
        ),
    ];
    // Fulfill `SessionContext::get_all_global_bindings` / `BindInfoSnapshot::all_bindings`
    // contract: sorted descending by `(update_time, create_time)`.
    out.sort_by(|a, b| {
        let cmp_u = b.update_time.compare(&a.update_time);
        if cmp_u != 0 {
            return cmp_u.cmp(&0);
        }
        b.create_time.compare(&a.create_time).cmp(&0)
    });
    out
}

fn replay_exec_bindings(args: &[Value]) -> Value {
    let sql = args[0].as_str().unwrap();
    let current_db = args[1].as_str().unwrap();
    let priv_mode = args[2].as_str().unwrap();
    let limit = args[3].as_u64().unwrap();
    let sel_limit = if limit > 0 { limit } else { u64::MAX };

    let mut sess = new_session_with_tz(current_db, SQLMode(0), sel_limit, Some("UTC"));
    sess.global_bindings = show_global_bindings_fixture(priv_mode);
    sess.privilege_manager = match priv_mode {
        "root" | "empty" | "bad_sql" | "multi_sql" => None,
        "limited" => {
            let mut allowed = std::collections::HashSet::new();
            allowed.insert(("test".to_owned(), "t_pub".to_owned()));
            allowed.insert(("other_db".to_owned(), "t_shared".to_owned()));
            Some(Arc::new(MockBindPrivMgr { allowed }))
        }
        "none" => Some(Arc::new(MockBindPrivMgr {
            allowed: std::collections::HashSet::new(),
        })),
        other => panic!("unknown priv_mode {other}"),
    };

    let mut stmt = match parse(sql, &ParseOptions::default()) {
        Ok(mut out) if !out.stmts.is_empty() => out.stmts.remove(0),
        Err(e) => panic!("parse error for {sql}: {e:?}"),
        _ => panic!("empty parse for {sql}"),
    };
    try_add_extra_limit(&sess.vars, &mut stmt);

    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let is = rt.block_on(show_bindings_mock_is());
    let is_handle = InfoSchemaHandle(Arc::clone(&is) as Arc<dyn InfoSchemaLookup>);
    let resolve_ctx = {
        let mut node = new_node_w(&mut stmt);
        let (_, res) = preprocess(
            &mut sess.vars,
            &mut node,
            vec![with_preprocessor_return(PreprocessorReturn {
                info_schema: Some(is_handle.clone()),
                ..Default::default()
            })],
        );
        if let Err(e) = res {
            return err_out(&e);
        }
        node.get_resolve_context()
    };

    let mut hp = new_qb_hint_handler();
    if let Err(e) = hp.accept(&stmt, Some(sess.vars.stmt_ctx())) {
        return err_out(&e);
    }
    let mut builder = new_plan_builder(&[]);
    builder.init(&mut sess.vars, Some(is_handle), Some(Arc::new(hp)));
    builder.resolve_ctx = Some(resolve_ctx);

    let expr_ctx = Arc::clone(&sess.expr_ctx);
    let (names, phys) = {
        let mut pctx = PlanCtx::new(&mut sess.vars, expr_ctx);
        let lp = match builder.build(&mut pctx, &stmt) {
            Ok(lp) => lp,
            Err(e) => return err_out(&e),
        };
        let names = pctx.arena.get(lp).output_names(&pctx.arena).clone();
        let flag = builder.get_opt_flag()
            & !(FlagCollectPredicateColumnsPoint | FlagSyncWaitStatsLoadPoint);
        let phys = match do_optimize_plan(&mut pctx, flag, lp) {
            Ok((phys, _)) => phys,
            Err(e) => return err_out(&e),
        };
        (names, phys)
    };

    rt.block_on(async {
        let mut eb = new_executor_builder(
            &sess,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let e = eb.build(&mut sess, Some(&phys)).await;
        if let Some(err) = eb.err {
            return err_out(&err);
        }
        let mut e = e.expect("ShowExec built");
        let ectx = ExecCtx::new(sess.vars.stmt_ctx_arc());
        if let Err(err) = exec::open(&ectx, e.as_mut()).await {
            return err_out(&err);
        }
        let fts: Vec<_> = e.ret_field_types().iter().map(|f| (**f).clone()).collect();
        let mut chk = new_chunk_with_capacity(&fts, 64);
        let mut rows = Vec::new();
        loop {
            if let Err(err) = exec::next(&ectx, e.as_mut(), &mut chk).await {
                let _ = exec::close(e.as_mut()).await;
                return err_out(&err);
            }
            if chk.num_rows() == 0 {
                break;
            }
            let rt_schema = e.runtime_schema();
            for i in 0..chk.num_rows() {
                let r = chk.get_row(i);
                let mut vals = Vec::with_capacity(rt_schema.len());
                for (c, col) in rt_schema.columns.iter().enumerate() {
                    if r.is_null(c) {
                        vals.push(Value::Null);
                        continue;
                    }
                    match col.ret_type.get_type() {
                        mysql::TypeLong | mysql::TypeLonglong => {
                            if mysql::has_unsigned_flag(col.ret_type.get_flag()) {
                                vals.push(json!(r.get_uint64(c)));
                            } else {
                                vals.push(json!(r.get_int64(c)));
                            }
                        }
                        mysql::TypeDatetime | mysql::TypeTimestamp | mysql::TypeDate => {
                            vals.push(gs(&r.get_time(c).string()));
                        }
                        _ => vals.push(gs(r.get_bytes(c))),
                    }
                }
                rows.push(Value::Array(vals));
            }
        }
        if let Err(err) = exec::close(e.as_mut()).await {
            return err_out(&err);
        }
        let rt_schema = e.runtime_schema();
        let cols: Vec<Value> = rt_schema
            .columns
            .iter()
            .enumerate()
            .map(|(i, col)| {
                json!([
                    names[i].col_name.o,
                    col.ret_type.get_type() as i64,
                    col.ret_type.get_flen(),
                ])
            })
            .collect();
        json!({
            "cols": cols,
            "rows": rows,
        })
    })
}

#[test]
fn govec_show() {
    let files: Vec<String> = match std::env::var("GOVEC_SHOW_FILES") {
        Ok(s) if !s.trim().is_empty() => s.split(',').map(|p| p.trim().to_owned()).collect(),
        _ => vec![format!(
            "{}/tests/vectors/v8.5.8/{GO_TARGET}/show.jsonl.gz",
            env!("CARGO_MANIFEST_DIR")
        )],
    };
    let mut total = 0usize;
    let mut diffs = Vec::new();
    for path in &files {
        for (idx, line) in read_records(path).into_iter().enumerate() {
            total += 1;
            let rec: Value = serde_json::from_str(&line).unwrap();
            let op = rec["op"].as_str().unwrap();
            let args = rec["args"].as_array().unwrap();
            let want = &rec["out"];
            let got = match op {
                "plan_schema" => replay_plan_schema(args),
                "create_db" => replay_create_db(args),
                "create_table" => replay_create_table(args),
                "exec_create" => replay_exec_create(args),
                "exec_catalog" => replay_exec_catalog(args),
                "metrics_def" => replay_metrics_def(args),
                "next_row_id" => replay_next_row_id(args),
                "exec_bindings" => replay_exec_bindings(args),
                other => panic!("unknown show govec op {other}"),
            };
            if &got != want {
                diffs.push(format!(
                    "record #{} ({op} {args:?}):\n  got : {got}\n  want: {want}",
                    idx + 1
                ));
            }
        }
    }
    assert!(
        diffs.is_empty(),
        "govec_show: {} / {total} records differed:\n{}",
        diffs.len(),
        diffs.join("\n")
    );
    assert!(
        total >= 100,
        "govec_show: expected >= 100 records, got {total}"
    );
}

#[test]
fn default_runtime_schema_only_widens_varchar_flen_without_replacing_metadata() {
    use async_trait::async_trait;
    use tidb_chunk::Chunk;
    use tidb_executor::ExecCtx;
    use tidb_executor::internal::exec::executor::{BaseExecutorV2, Executor, new_base_executor_v2};
    use tidb_expression::{Column, Schema, new_schema};

    struct DummyExec {
        base: BaseExecutorV2,
        rt_schema: Option<Schema>,
    }

    #[async_trait]
    impl Executor for DummyExec {
        fn base(&self) -> &BaseExecutorV2 {
            &self.base
        }
        fn base_mut(&mut self) -> &mut BaseExecutorV2 {
            &mut self.base
        }
        fn runtime_schema(&self) -> Schema {
            if let Some(s) = &self.rt_schema {
                return s.clone();
            }
            let mut schema = self.schema();
            if let [child] = self.all_children() {
                let child_schema = child.runtime_schema();
                for col in &mut schema.columns {
                    if tidb_types::etc::is_type_varchar(col.ret_type.get_type())
                        && let Some(c_col) = child_schema
                            .columns
                            .iter()
                            .find(|c| c.unique_id == col.unique_id)
                        && c_col.ret_type.get_flen() > col.ret_type.get_flen()
                    {
                        let c = Arc::make_mut(col);
                        Arc::make_mut(&mut c.ret_type).set_flen(c_col.ret_type.get_flen());
                    }
                }
            }
            schema
        }
        async fn next(&mut self, _: &ExecCtx, _: &mut Chunk) -> Result<(), Error> {
            Ok(())
        }
    }

    struct PassThroughExec {
        base: BaseExecutorV2,
    }

    #[async_trait]
    impl Executor for PassThroughExec {
        fn base(&self) -> &BaseExecutorV2 {
            &self.base
        }
        fn base_mut(&mut self) -> &mut BaseExecutorV2 {
            &mut self.base
        }
        async fn next(&mut self, _: &ExecCtx, _: &mut Chunk) -> Result<(), Error> {
            Ok(())
        }
    }

    // Child has VARCHAR(96) without NotNullFlag and INT(11) without NotNullFlag.
    let mut child_vc = new_field_type(mysql::TypeVarchar);
    child_vc.set_flen(96);
    child_vc.set_charset("utf8mb4");
    child_vc.set_collate("utf8mb4_bin");
    let mut child_int = new_field_type(mysql::TypeLong);
    child_int.set_flen(20);

    let child_schema = new_schema(vec![
        Arc::new(Column {
            unique_id: 1,
            index: 0,
            ret_type: Arc::new(child_vc),
            ..Default::default()
        }),
        Arc::new(Column {
            unique_id: 2,
            index: 1,
            ret_type: Arc::new(child_int),
            ..Default::default()
        }),
    ]);

    // Parent keeps same unique_ids [1, 2], has NotNullFlag + utf8mb4_general_ci on col 1
    // (flen=5) and NotNullFlag + flen=11 on INT col 2.
    let mut parent_vc = new_field_type(mysql::TypeVarchar);
    parent_vc.set_flen(5);
    parent_vc.set_flag(mysql::NotNullFlag);
    parent_vc.set_charset("utf8mb4");
    parent_vc.set_collate("utf8mb4_general_ci");
    let mut parent_int = new_field_type(mysql::TypeLong);
    parent_int.set_flen(11);
    parent_int.set_flag(mysql::NotNullFlag);

    let parent_schema = new_schema(vec![
        Arc::new(Column {
            unique_id: 1,
            index: 0,
            ret_type: Arc::new(parent_vc),
            ..Default::default()
        }),
        Arc::new(Column {
            unique_id: 2,
            index: 1,
            ret_type: Arc::new(parent_int),
            ..Default::default()
        }),
    ]);

    let vars = SessionVars::new(Box::new(Acc));
    let killer = Arc::new(SqlKiller::default());
    let child = DummyExec {
        base: new_base_executor_v2(&vars, &killer, Some(child_schema.clone()), 1, vec![]),
        rt_schema: Some(child_schema.clone()),
    };
    let parent = PassThroughExec {
        base: new_base_executor_v2(
            &vars,
            &killer,
            Some(parent_schema.clone()),
            2,
            vec![Box::new(child)],
        ),
    };

    // Call the default `Executor::runtime_schema` on `PassThroughExec`:
    // - VARCHAR flen widens 5 -> 96, while parent's NotNullFlag and utf8mb4_general_ci stay intact!
    // - Non-VARCHAR INT column keeps parent's flen=11 and NotNullFlag untouched!
    let got = parent.runtime_schema();
    assert_eq!(got.columns[0].ret_type.get_flen(), 96);
    assert_eq!(got.columns[0].ret_type.get_flag(), mysql::NotNullFlag);
    assert_eq!(got.columns[0].ret_type.get_collate(), "utf8mb4_general_ci");
    assert_eq!(got.columns[1].ret_type.get_flen(), 11);
    assert_eq!(got.columns[1].ret_type.get_flag(), mysql::NotNullFlag);

    // Multi-child join operator (`all_children().len() == 2`) also widens VARCHAR flen:
    let probe_child = DummyExec {
        base: new_base_executor_v2(&vars, &killer, Some(child_schema.clone()), 3, vec![]),
        rt_schema: Some(child_schema),
    };
    let build_child = DummyExec {
        base: new_base_executor_v2(&vars, &killer, Some(new_schema(vec![])), 4, vec![]),
        rt_schema: None,
    };
    let join_parent = PassThroughExec {
        base: new_base_executor_v2(
            &vars,
            &killer,
            Some(parent_schema.clone()),
            5,
            vec![Box::new(probe_child), Box::new(build_child)],
        ),
    };
    let join_got = join_parent.runtime_schema();
    assert_eq!(join_got.columns[0].ret_type.get_flen(), 96);

    // Task-moved join operator (`all_children().is_empty()` after `HashJoinV1Exec` spawns workers)
    // still widens VARCHAR flen via `ExecCtx::{enable,record,apply}_show_widened_flens`:
    let mut ctx = ExecCtx::new(vars.stmt_ctx_arc());
    ctx.enable_show_widened_flens();
    ctx.record_show_widened_flen(1, 11);
    ctx.record_show_widened_flen(2, 99); // INT col 2 must ignore VARCHAR flen widening
    let mut task_moved_schema = parent_schema;
    ctx.apply_show_widened_flens(&mut task_moved_schema);
    assert_eq!(task_moved_schema.columns[0].ret_type.get_flen(), 11);
    assert_eq!(
        task_moved_schema.columns[0].ret_type.get_flag(),
        mysql::NotNullFlag
    );
    assert_eq!(task_moved_schema.columns[1].ret_type.get_flen(), 11);
}
