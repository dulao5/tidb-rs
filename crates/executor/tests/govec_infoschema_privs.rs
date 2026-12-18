//! Replays the govec `infoschema_privs` vectors (tidb-rs-tracker
//! `govec/domains/infoschema_privs.go`, `D12.13 SM4`,
//! `specs/D12.13-infoschema-reader/static-meta-spec.md` §3.4 & §4) against Go TiDB v8.5.8.
//!
//! Covers:
//! - `USER_PRIVILEGES` (global privs, `USAGE`, `GRANT OPTION`, dynamic privs, `SELECT ON mysql.*`)
//! - `SCHEMA_PRIVILEGES` (schema privs, `GRANT OPTION`, `GrantPriv`-only skip, `SELECT ON mysql.db`, `user == None`)
//! - `TABLE_PRIVILEGES` (table privs, `GRANT OPTION`, empty/`GrantPriv`-only skip, `SELECT ON mysql.tables_priv`)
//! - `COLUMN_PRIVILEGES` (column privs, `IS_GRANTABLE` from `mysql.tables_priv`, `SELECT ON mysql.columns_priv && mysql.tables_priv`)
//! - `UserAttrFilter` (`SELECT`/`UPDATE ON mysql.user`, `CREATE USER + SYSTEM_USER`, `CREATE USER` only, self-only, active roles, empty viewer, `pm == None`)

use std::collections::HashMap;
use std::io::Read;
use std::sync::Arc;
use std::time::SystemTime;

use futures::future::BoxFuture;
use serde_json::{Value, json};
use tidb_base::Error;
use tidb_base::contextutil::new_static_warn_handler;
use tidb_base::gostd::time::utc;
use tidb_base::mysql::{
    CreateUserPriv, GrantPriv, InsertPriv, PrivilegeType, SQLMode, SelectPriv, SuperPriv,
    UpdatePriv,
};
use tidb_chunk::chunk::new_chunk_with_capacity;
use tidb_executor::adapter::TelemetryInfo;
use tidb_executor::builder::new_executor_builder;
use tidb_executor::exec::ExecCtx;
use tidb_executor::glue::{InfoSchemaRef, Plan, SessionContext};
use tidb_executor::internal::exec::executor as exec;
use tidb_infoschema::builder::new_builder;
use tidb_infoschema::infoschema_v2::new_data;
use tidb_kv::kv::Snapshot;
use tidb_memory::sqlkiller::SqlKiller;
use tidb_parser::auth::{RoleIdentity, UserIdentity};
use tidb_parser::{ParseOptions, parse};
use tidb_planner::PlanCtx;
use tidb_planner::core::optimizer::do_optimize_plan;
use tidb_planner::core::plan_cache_utils::InfoSchemaLookup;
use tidb_planner::core::planbuilder::new_plan_builder;
use tidb_planner::core::preprocess::{
    InfoSchemaHandle, PreprocessorReturn, preprocess, with_preprocessor_return,
};
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::core::rule::logical_rules::{
    FlagCollectPredicateColumnsPoint, FlagSyncWaitStatsLoadPoint,
};
use tidb_planner::hint::hint_query_block::new_qb_hint_handler;
use tidb_privilege::{
    ColumnsPrivRecord, DbRecord, DynamicPrivRecord, Handle, MySQLPrivilege, PrivilegeManager,
    PrivilegeManagerRef, TablesPrivRecord, UserPrivileges, UserRecord, new_user_attr_filter,
};
use tidb_sessionctx::exprctx::ExprContextRef;
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::collate;

const GO_TARGET: &str = if cfg!(target_arch = "x86_64") {
    "amd64"
} else if cfg!(target_arch = "aarch64") {
    "arm64"
} else {
    "unsupported"
};

fn read_records(path: &str) -> Vec<String> {
    let mut gz =
        flate2::read::GzDecoder::new(std::fs::File::open(path).expect("infoschema_privs vectors"));
    let mut text = String::new();
    gz.read_to_string(&mut text).unwrap();
    let mut lines = text.lines();
    let header: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(header["domain"], "infoschema_privs");
    lines.map(str::to_owned).collect()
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

struct MockSession {
    vars: SessionVars,
    killer: Arc<SqlKiller>,
    expr_ctx: ExprContextRef,
    domain_is: Option<InfoSchemaRef>,
    privilege_manager: Option<PrivilegeManagerRef>,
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
        Err(Error::plain(
            "govec_infoschema_privs: BuildPBContext unused",
        ))
    }
    fn get_ranger_ctx(&self) -> Arc<tidb_sessionctx::ranger::context::RangerContext> {
        let sc = self.vars.stmt_ctx();
        Arc::new(tidb_sessionctx::ranger::context::RangerContext {
            type_ctx: sc.type_ctx(),
            err_ctx: sc.err_ctx(),
            expr_ctx: Arc::clone(&self.expr_ctx) as tidb_sessionctx::exprctx::BuildContextRef,
            range_fallback_handler: Arc::clone(&sc.range_fallback_handler),
            plan_cache_tracker: Arc::clone(&sc.plan_cache_tracker),
            optimizer_fix_control: HashMap::new(),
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
            plan_cache_stale_read: None,
        }
    }
    fn get_snapshot_with_stmt_read_ts(
        &mut self,
    ) -> BoxFuture<'_, Result<Arc<dyn Snapshot>, Error>> {
        Box::pin(async { Err(Error::plain("govec_infoschema_privs: Snapshot unused")) })
    }
}

fn new_session() -> MockSession {
    collate::set_new_collation_enabled_for_test(true);
    let loc = utc();
    let wh = Arc::new(new_static_warn_handler(0));
    let ev = es::new_eval_context(vec![
        es::with_type_flags(tidb_types::context::DefaultStmtFlags),
        es::with_sql_mode(SQLMode(0)),
        es::with_location(Some(Arc::clone(&loc))),
        es::with_current_db(String::new()),
        es::with_warn_handler(Some(wh)),
    ]);
    let expr_ctx = es::new_expr_context(vec![
        es::with_eval_ctx(ev),
        es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
        es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
    ]);
    let mut vars = SessionVars::new(Box::new(Acc));
    vars.time_zone = Some(Arc::clone(&loc));
    vars.stmt_ctx_mut().set_time_zone(loc);
    vars.select_limit = u64::MAX;
    MockSession {
        vars,
        killer: Arc::new(SqlKiller::default()),
        expr_ctx,
        domain_is: None,
        privilege_manager: None,
    }
}

fn build_fixture_priv_handle() -> Arc<Handle> {
    let mut mp = MySQLPrivilege::new();
    let zero = PrivilegeType(0);
    // Users (exact match with govec/domains/infoschema_privs.go)
    mp.add_user(UserRecord::new(
        "%",
        "root",
        SelectPriv | InsertPriv | SuperPriv | CreateUserPriv | GrantPriv,
    ));
    mp.add_user(UserRecord::new("%", "u_usage", zero));
    mp.add_user(UserRecord::new("%", "u_db_grant", zero));
    mp.add_user(UserRecord::new("%", "u_col_only", zero));
    mp.add_user(UserRecord::new("%", "u_grant_only", zero));
    mp.add_user(UserRecord::new("%", "u_dyn", zero));
    mp.add_user(UserRecord::new("%", "u_cu_only", CreateUserPriv));
    mp.add_user(UserRecord::new("%", "u_cu_sys", CreateUserPriv));
    mp.add_user(UserRecord::new("%", "u_mysql_user_upd", zero));
    mp.add_user(UserRecord::new("%", "u_mysql_db", zero));
    mp.add_user(UserRecord::new("%", "u_mysql_tbl", zero));
    mp.add_user(UserRecord::new("%", "u_mysql_col_tbl", zero));
    mp.add_user(UserRecord::new("%", "u_role_holder", zero));
    mp.add_user(UserRecord::new("%", "r_cu", CreateUserPriv));

    // Global dynamic grants
    mp.add_dynamic_priv(DynamicPrivRecord::new("u_dyn", "%", "SYSTEM_USER", true));
    mp.add_dynamic_priv(DynamicPrivRecord::new("u_dyn", "%", "BACKUP_ADMIN", false));
    mp.add_dynamic_priv(DynamicPrivRecord::new(
        "u_cu_sys",
        "%",
        "SYSTEM_USER",
        false,
    ));

    // DB grants
    mp.add_db(DbRecord::new(
        "u_db_grant",
        "%",
        "db1",
        SelectPriv | InsertPriv | GrantPriv,
    ));
    mp.add_db(DbRecord::new("u_usage", "%", "db2", SelectPriv));
    mp.add_db(DbRecord::new(
        "u_grant_only",
        "%",
        "db_grant_only",
        GrantPriv,
    ));

    // Table grants
    mp.add_table_priv(TablesPrivRecord::new(
        "u_db_grant",
        "%",
        "db1",
        "t1",
        SelectPriv | InsertPriv | GrantPriv,
    ));
    mp.add_table_priv(TablesPrivRecord::new("u_col_only", "%", "db1", "t1", zero));
    mp.add_table_priv(TablesPrivRecord::new(
        "u_grant_only",
        "%",
        "db1",
        "t1",
        GrantPriv,
    ));
    mp.add_table_priv(TablesPrivRecord::new(
        "u_mysql_user_upd",
        "%",
        "mysql",
        "user",
        UpdatePriv,
    ));
    mp.add_table_priv(TablesPrivRecord::new(
        "u_mysql_db",
        "%",
        "mysql",
        "db",
        SelectPriv,
    ));
    mp.add_table_priv(TablesPrivRecord::new(
        "u_mysql_tbl",
        "%",
        "mysql",
        "tables_priv",
        SelectPriv,
    ));
    mp.add_table_priv(TablesPrivRecord::new(
        "u_mysql_col_tbl",
        "%",
        "mysql",
        "tables_priv",
        SelectPriv,
    ));
    mp.add_table_priv(TablesPrivRecord::new(
        "u_mysql_col_tbl",
        "%",
        "mysql",
        "columns_priv",
        SelectPriv,
    ));

    // Column grants
    mp.add_column_priv(ColumnsPrivRecord::new(
        "u_db_grant",
        "%",
        "db1",
        "t1",
        "c1",
        SelectPriv | UpdatePriv,
    ));
    mp.add_column_priv(ColumnsPrivRecord::new(
        "u_col_only",
        "%",
        "db1",
        "t1",
        "c2",
        SelectPriv,
    ));

    // Role edge: r_cu@% -> u_role_holder@%
    mp.add_role_edge("r_cu", "%", "u_role_holder", "%");

    Arc::new(Handle::new(mp))
}

async fn build_fixture_is() -> InfoSchemaRef {
    let mut b = new_builder(None, None, new_data());
    b.init_with_db_infos(Vec::new(), Vec::new(), Vec::new(), 1)
        .await
        .expect("init SM4 fixture InfoSchemaV2");
    Arc::new(b.build(u64::MAX).await)
}

async fn run_query(arg: &Value, is: &InfoSchemaRef, handle: &Arc<Handle>) -> Value {
    let sql = arg["sql"].as_str().unwrap();
    let nil_user = arg
        .get("nil_user")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let no_pm = arg.get("no_pm").and_then(Value::as_bool).unwrap_or(false);
    let user_s = arg.get("user").and_then(Value::as_str).unwrap_or("");
    let host_s = arg.get("host").and_then(Value::as_str).unwrap_or("");

    let mut sess = new_session();
    sess.domain_is = Some(Arc::clone(is));
    if !nil_user {
        sess.vars.user = Some(UserIdentity {
            username: user_s.to_owned(),
            hostname: host_s.to_owned(),
            auth_username: user_s.to_owned(),
            auth_hostname: host_s.to_owned(),
            ..UserIdentity::default()
        });
    }
    if !no_pm {
        let up = if nil_user {
            UserPrivileges::new("", "", Arc::clone(handle))
        } else {
            UserPrivileges::new(user_s, host_s, Arc::clone(handle))
        };
        sess.privilege_manager = Some(Arc::new(up));
    }

    let mut parsed = parse(sql, &ParseOptions::default()).unwrap();
    let mut stmt = parsed.stmts.remove(0);
    let is_handle = InfoSchemaHandle(Arc::clone(is) as Arc<dyn InfoSchemaLookup>);
    let resolve_ctx = {
        let mut node = new_node_w(&mut stmt);
        let mut opts = vec![with_preprocessor_return(PreprocessorReturn {
            info_schema: Some(is_handle.clone()),
            ..Default::default()
        })];
        if let Some(pm) = &sess.privilege_manager {
            opts.push(tidb_planner::core::preprocess::with_privilege_manager(
                Arc::clone(pm),
            ));
        }
        let (_, res) = preprocess(&mut sess.vars, &mut node, opts);
        res.unwrap();
        node.get_resolve_context()
    };
    let mut hp = new_qb_hint_handler();
    hp.accept(&stmt, Some(sess.vars.stmt_ctx())).unwrap();
    let mut pb = new_plan_builder(&[]);
    pb.init(&mut sess.vars, Some(is_handle), Some(Arc::new(hp)));
    pb.resolve_ctx = Some(resolve_ctx);
    let expr_ctx = Arc::clone(&sess.expr_ctx);
    let (out_names, phys) = {
        let mut pctx = PlanCtx::new(&mut sess.vars, expr_ctx);
        let lp = pb.build(&mut pctx, &stmt).unwrap();
        let names: Vec<String> = pctx
            .arena
            .get(lp)
            .output_names(&pctx.arena)
            .iter()
            .map(|n| n.col_name.o.clone())
            .collect();
        let flag =
            pb.get_opt_flag() & !(FlagCollectPredicateColumnsPoint | FlagSyncWaitStatsLoadPoint);
        let (phys, _) = do_optimize_plan(&mut pctx, flag, lp).unwrap();
        (names, phys)
    };

    let mut eb = new_executor_builder(
        &sess,
        Some(Arc::clone(is)),
        Arc::new(TelemetryInfo::default()),
    );
    let mut exec_box = eb
        .build(&mut sess, Some(&phys))
        .await
        .unwrap_or_else(|| panic!("ExecutorBuilder::build failed for `{sql}`: {:?}", eb.err));

    let exec_ctx = ExecCtx::new(sess.vars.stmt_ctx_arc());
    exec::open(&exec_ctx, exec_box.as_mut()).await.unwrap();
    let ret_types: Vec<_> = exec_box
        .ret_field_types()
        .iter()
        .map(|t| t.as_ref().clone())
        .collect();
    let mut chk = new_chunk_with_capacity(&ret_types, 64);
    let mut rows = Vec::new();
    loop {
        exec_box.next(&exec_ctx, &mut chk).await.unwrap();
        if chk.num_rows() == 0 {
            break;
        }
        for i in 0..chk.num_rows() {
            let r = chk.get_row(i);
            let mut vals = Vec::with_capacity(ret_types.len());
            for (col_idx, ft) in ret_types.iter().enumerate() {
                if r.is_null(col_idx) {
                    vals.push(Value::Null);
                } else {
                    let s = String::from_utf8(r.get_datum(col_idx, ft).string()).unwrap();
                    vals.push(Value::String(s));
                }
            }
            rows.push(Value::Array(vals));
        }
    }
    exec_box.close().await.unwrap();

    let cols: Vec<Value> = (0..ret_types.len())
        .map(|i| Value::String(out_names.get(i).cloned().unwrap_or_default()))
        .collect();
    json!({
        "cols": cols,
        "rows": rows,
    })
}

fn run_user_attr_filter(arg: &Value, handle: &Arc<Handle>) -> Value {
    let viewer_user = arg["viewer_user"].as_str().unwrap();
    let viewer_host = arg["viewer_host"].as_str().unwrap();
    let no_pm = arg.get("no_pm").and_then(Value::as_bool).unwrap_or(false);
    let roles: Vec<RoleIdentity> = arg
        .get("active_roles")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .map(|v| {
                    let s = v.as_str().unwrap();
                    let (u, h) = s.split_once('@').unwrap();
                    RoleIdentity {
                        username: u.to_owned(),
                        hostname: h.to_owned(),
                    }
                })
                .collect()
        })
        .unwrap_or_default();
    let up = UserPrivileges::new(viewer_user, viewer_host, Arc::clone(handle));
    let pm: Option<&dyn PrivilegeManager> = if no_pm { None } else { Some(&up) };
    let filter = new_user_attr_filter(&roles, viewer_user, viewer_host, pm);
    let vis: Vec<bool> = arg["targets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| {
            let s = t.as_str().unwrap();
            let (u, h) = s.split_once('@').unwrap();
            filter.visible(u, h)
        })
        .collect();
    json!({ "visible": vis })
}

#[tokio::test]
async fn govec_infoschema_privs_replay() {
    let path = format!(
        "{}/tests/vectors/v8.5.8/{GO_TARGET}/infoschema_privs.jsonl.gz",
        env!("CARGO_MANIFEST_DIR")
    );
    let records = read_records(&path);
    assert!(
        records.len() >= 30,
        "expected >= 30 infoschema_privs vectors, got {}",
        records.len()
    );

    let is = build_fixture_is().await;
    let handle = build_fixture_priv_handle();
    let mut diffs = Vec::new();

    for (idx, line) in records.iter().enumerate() {
        let rec: Value = serde_json::from_str(line).unwrap();
        let op = rec["op"].as_str().unwrap();
        let arg = &rec["args"][0];
        let expected = &rec["out"];
        assert!(
            rec["err"].is_null(),
            "record #{idx} had unexpected Go err: {}",
            rec["err"]
        );

        let actual = match op {
            "query" => run_query(arg, &is, &handle).await,
            "user_attr_filter" => run_user_attr_filter(arg, &handle),
            other => panic!("unknown infoschema_privs op: {other}"),
        };
        if &actual != expected {
            diffs.push(format!(
                "record #{idx} ({op} {arg}):\n  expected: {expected}\n  actual:   {actual}"
            ));
        }
    }

    assert!(
        diffs.is_empty(),
        "infoschema_privs govec diffs ({}/{}):\n{}",
        diffs.len(),
        records.len(),
        diffs.into_iter().take(5).collect::<Vec<_>>().join("\n\n")
    );
}
