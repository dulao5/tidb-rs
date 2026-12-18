//! Replays the govec `infoschema_runtime_local` vectors (tidb-rs-tracker
//! `govec/domains/infoschema_runtime_local.go`, `D12.13 RL1`,
//! `specs/D12.13-infoschema-reader/runtime-local-diag-spec.md` §4.2) against Go TiDB v8.5.8.
//!
//! Also includes dedicated tests for populated `MEMORY_USAGE_OPS_HISTORY` (empty `DB` -> `NULL`,
//! empty `SQL_TEXT` -> `""`, 256-char truncation) and verifying that `EXPLAIN` on
//! `CLIENT_ERRORS_SUMMARY_{GLOBAL,BY_HOST}` succeeds without `PROCESS` (1227 only at execution).

use std::collections::HashMap;
use std::io::Read;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::future::BoxFuture;
use serde_json::{Value, json};
use tidb_base::Error;
use tidb_base::contextutil::new_static_warn_handler;
use tidb_base::errno;
use tidb_base::gostd::time::{Location, load_location, local, utc};
use tidb_base::mysql::{
    ComQuery, ComSleep, PrivilegeType, SQLMode, ServerStatusAutocommit, ServerStatusInTrans,
};
use tidb_chunk::chunk::new_chunk_with_capacity;
use tidb_execdetails::ppcpuusage::{CPUUsages, SQLCPUUsages};
use tidb_executor::adapter::TelemetryInfo;
use tidb_executor::builder::new_executor_builder;
use tidb_executor::exec::ExecCtx;
use tidb_executor::glue::{
    InfoSchemaRef, MemoryUsageOpsHistoryEntry, MemoryUsageSnapshot, Plan, SessionContext,
};
use tidb_executor::internal::exec::executor as exec;
use tidb_infoschema::builder::new_builder;
use tidb_infoschema::infoschema_v2::new_data;
use tidb_kv::kv::Snapshot;
use tidb_memory::sqlkiller::SqlKiller;
use tidb_memory::tracker::{
    MemoryLimitGCLast, MemoryLimitGCTotal, QueryForceDisk, ServerMemoryLimit, TriggerMemoryLimitGC,
    new_tracker,
};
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
use tidb_privilege::{PrivilegeManager, PrivilegeManagerRef};
use tidb_sessionctx::exprctx::ExprContextRef;
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::session_mgr::{ProcessInfo, SessionManager, TxnInfoSnapshot};
use tidb_sessionctx::stmtctx::new_stmt_ctx;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::collate;

static TEST_GLOBAL_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

const GO_TARGET: &str = if cfg!(target_arch = "x86_64") {
    "amd64"
} else if cfg!(target_arch = "aarch64") {
    "arm64"
} else {
    "unsupported"
};

fn read_records(path: &str) -> Vec<String> {
    let mut gz = flate2::read::GzDecoder::new(
        std::fs::File::open(path).expect("infoschema_runtime_local vectors"),
    );
    let mut text = String::new();
    gz.read_to_string(&mut text).unwrap();
    let mut lines = text.lines();
    let header: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(header["domain"], "infoschema_runtime_local");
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

struct Rl1PrivMgr {
    has_process: bool,
}

impl PrivilegeManager for Rl1PrivMgr {
    fn request_verification(
        &self,
        _: &[RoleIdentity],
        db: &str,
        _: &str,
        _: &str,
        priv_: PrivilegeType,
    ) -> bool {
        if db.eq_ignore_ascii_case("information_schema") {
            return true;
        }
        let _ = priv_;
        self.has_process
    }
    fn request_verification_with_user(
        &self,
        db: &str,
        _: &str,
        _: &str,
        _: PrivilegeType,
        _: Option<&UserIdentity>,
    ) -> bool {
        db.eq_ignore_ascii_case("information_schema") || self.has_process
    }
    fn request_dynamic_verification(&self, _: &[RoleIdentity], _: &str, _: bool) -> bool {
        self.has_process
    }
    fn request_dynamic_verification_with_user(
        &self,
        _: &str,
        _: bool,
        _: Option<&UserIdentity>,
    ) -> bool {
        self.has_process
    }
    fn db_is_visible(&self, _: &[RoleIdentity], _: &str) -> bool {
        true
    }
    fn find_edge(&self, _: &RoleIdentity, _: &UserIdentity) -> bool {
        false
    }
}

struct Rl1SessionMgr {
    procs: HashMap<u64, Arc<ProcessInfo>>,
    txns: Vec<TxnInfoSnapshot>,
}

impl SessionManager for Rl1SessionMgr {
    fn show_process_list(&self) -> HashMap<u64, Arc<ProcessInfo>> {
        self.procs.clone()
    }
    fn get_process_info(&self, id: u64) -> Option<Arc<ProcessInfo>> {
        self.procs.get(&id).cloned()
    }
    fn show_txn_list(&self) -> Vec<TxnInfoSnapshot> {
        self.txns.clone()
    }
    fn kill(&self, _: u64, _: bool, _: bool, _: bool) {}
    fn kill_all_connections(&self) {}
    fn server_id(&self) -> u64 {
        1
    }
}

fn build_txn_list() -> Vec<TxnInfoSnapshot> {
    let fixed_ts1 = (1781526645123u64 << 18) | 7;
    let fixed_ts2 = (1781526700456u64 << 18) | 3;
    vec![
        TxnInfoSnapshot {
            connection_id: 101,
            username: "alice".to_owned(),
            current_db: "app_db".to_owned(),
            start_ts: fixed_ts1,
            state: "Running".to_owned(),
            running_state: tidb_sessionctx::txninfo::TxnRunning,
            current_sql_digest: "d1a2b3c4".to_owned(),
            all_sql_digests: vec!["begin_dig".to_owned(), "d1a2b3c4".to_owned()],
            related_table_ids: std::collections::BTreeSet::from([101]),
            entries_count: 4,
            block_start_time: None,
            process_info: Some(Arc::new(ProcessInfo {
                id: 101,
                user: "alice".to_owned(),
                db: "app_db".to_owned(),
                ..ProcessInfo::default()
            })),
        },
        TxnInfoSnapshot {
            connection_id: 102,
            username: "bob".to_owned(),
            current_db: String::new(),
            start_ts: fixed_ts2,
            state: "Idle".to_owned(),
            running_state: tidb_sessionctx::txninfo::TxnIdle,
            current_sql_digest: String::new(),
            all_sql_digests: vec!["sel_dig".to_owned()],
            related_table_ids: std::collections::BTreeSet::new(),
            entries_count: 0,
            block_start_time: None,
            process_info: Some(Arc::new(ProcessInfo {
                id: 102,
                user: "bob".to_owned(),
                db: String::new(),
                ..ProcessInfo::default()
            })),
        },
    ]
}

struct MockSession {
    vars: SessionVars,
    killer: Arc<SqlKiller>,
    expr_ctx: ExprContextRef,
    domain_is: Option<InfoSchemaRef>,
    privilege_manager: Option<PrivilegeManagerRef>,
    session_manager: Option<Arc<dyn SessionManager>>,
    mem_snap: MemoryUsageSnapshot,
    mem_ops: Vec<MemoryUsageOpsHistoryEntry>,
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
    fn session_manager(&self) -> Option<Arc<dyn SessionManager>> {
        self.session_manager.clone()
    }
    fn memory_usage_snapshot(&self) -> MemoryUsageSnapshot {
        self.mem_snap.clone()
    }
    fn memory_usage_ops_history(&self) -> Vec<MemoryUsageOpsHistoryEntry> {
        self.mem_ops.clone()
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
            "govec_infoschema_runtime_local: BuildPBContext unused",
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
            session_manager: self.session_manager.clone(),
            domain_accessor: None,
            stats_handle: None,
            eval_subquery_first_row: None,
            plan_cache_stale_read: None,
        }
    }
    fn get_snapshot_with_stmt_read_ts(
        &mut self,
    ) -> BoxFuture<'_, Result<Arc<dyn Snapshot>, Error>> {
        Box::pin(async {
            Err(Error::plain(
                "govec_infoschema_runtime_local: Snapshot unused",
            ))
        })
    }
}

fn new_session(loc: Arc<Location>) -> MockSession {
    collate::set_new_collation_enabled_for_test(true);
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
        session_manager: None,
        mem_snap: MemoryUsageSnapshot::default(),
        mem_ops: Vec::new(),
    }
}

async fn build_fixture_is() -> InfoSchemaRef {
    let mut b = new_builder(None, None, new_data());
    b.init_with_db_infos(Vec::new(), Vec::new(), Vec::new(), 1)
        .await
        .expect("init RL1 fixture InfoSchemaV2");
    Arc::new(b.build(u64::MAX).await)
}

async fn build_deadlock_fixture_is() -> InfoSchemaRef {
    let mut ft = tidb_types::field_type::new_field_type(tidb_base::mysql::TypeLonglong);
    ft.add_flag(tidb_base::mysql::PriKeyFlag | tidb_base::mysql::NotNullFlag);
    let col_id = Arc::new(tidb_model::ColumnInfo {
        id: 1,
        name: tidb_parser::model::CIStr::new("id"),
        offset: 0,
        field_type: ft,
        state: tidb_model::StatePublic,
        ..tidb_model::ColumnInfo::default()
    });
    let col_name = Arc::new(tidb_model::ColumnInfo {
        id: 2,
        name: tidb_parser::model::CIStr::new("name"),
        offset: 1,
        field_type: tidb_types::field_type::new_field_type(tidb_base::mysql::TypeVarchar),
        state: tidb_model::StatePublic,
        ..tidb_model::ColumnInfo::default()
    });
    let idx_name = Arc::new(tidb_model::IndexInfo {
        id: 1,
        name: tidb_parser::model::CIStr::new("idx_name"),
        table: tidb_parser::model::CIStr::new("t_dl"),
        unique: true,
        state: tidb_model::StatePublic,
        columns: Some(vec![tidb_model::IndexColumn {
            name: tidb_parser::model::CIStr::new("name"),
            offset: 1,
            length: tidb_parser::types::UnspecifiedLength,
            use_changing_type: false,
        }]),
        ..tidb_model::IndexInfo::default()
    });
    let tbl = Arc::new(tidb_model::TableInfo {
        id: 101,
        dbid: 10,
        name: tidb_parser::model::CIStr::new("t_dl"),
        columns: Some(vec![col_id, col_name]),
        indices: Some(vec![idx_name]),
        pk_is_handle: true,
        state: tidb_model::StatePublic,
        ..tidb_model::TableInfo::default()
    });
    let mut db = tidb_model::DBInfo {
        id: 10,
        name: tidb_parser::model::CIStr::new("db_dl"),
        state: tidb_model::StatePublic,
        ..tidb_model::DBInfo::default()
    };
    db.deprecated.tables = Some(vec![tbl]);
    let mut b = new_builder(None, None, new_data());
    b.init_with_db_infos(vec![db], Vec::new(), Vec::new(), 1)
        .await
        .expect("init RL4 deadlock fixture InfoSchemaV2");
    Arc::new(b.build(u64::MAX).await)
}

fn build_process_list() -> HashMap<u64, Arc<ProcessInfo>> {
    let sc1 = new_stmt_ctx();
    sc1.set_affected_rows(5);
    let mem1 = new_tracker(-1, -1);
    mem1.consume(4096).unwrap();
    let disk1 = new_tracker(-1, -1);
    disk1.consume(1024).unwrap();
    let cpu1 = Arc::new(SQLCPUUsages::default());
    cpu1.set_cpu_usages(CPUUsages {
        tidb_cpu_time: Duration::from_micros(1500),
        tikv_cpu_time: Duration::from_micros(2500),
    });
    let fixed_ts = (1781526645123u64 << 18) | 7;
    let pi1 = Arc::new(ProcessInfo {
        id: 101,
        user: "alice".to_owned(),
        host: "127.0.0.1".to_owned(),
        port: "40001".to_owned(),
        db: "app_db".to_owned(),
        command: ComQuery,
        time: SystemTime::now(),
        state: ServerStatusAutocommit | ServerStatusInTrans,
        info: "SELECT * FROM orders WHERE id = 1".to_owned(),
        digest: "abcdef0123456789".to_owned(),
        mem_tracker: Some(mem1),
        disk_tracker: Some(disk1),
        stmt_ctx: Some(Arc::new(sc1)),
        has_stmt_ctx: true,
        cur_txn_start_ts: fixed_ts,
        resource_group_name: "rg1".to_owned(),
        session_alias: "alias_a".to_owned(),
        sql_cpu_usage: Some(cpu1),
        ..ProcessInfo::default()
    });

    let pi2 = Arc::new(ProcessInfo {
        id: 102,
        user: "bob".to_owned(),
        host: "::1".to_owned(),
        port: "40002".to_owned(),
        db: String::new(),
        command: ComSleep,
        time: SystemTime::now(),
        state: ServerStatusAutocommit,
        info: String::new(),
        digest: String::new(),
        stmt_ctx: Some(Arc::new(new_stmt_ctx())),
        has_stmt_ctx: true,
        resource_group_name: "default".to_owned(),
        session_alias: String::new(),
        ..ProcessInfo::default()
    });

    let pi3 = Arc::new(ProcessInfo {
        id: 103,
        user: "root".to_owned(),
        host: "10.0.0.5".to_owned(),
        port: String::new(),
        db: "mysql".to_owned(),
        command: ComQuery,
        time: SystemTime::now(),
        state: 0,
        info: "SELECT 1".to_owned(),
        digest: "11112222".to_owned(),
        stmt_ctx: None,
        has_stmt_ctx: false,
        resource_group_name: "default".to_owned(),
        ..ProcessInfo::default()
    });

    HashMap::from([(101, pi1), (102, pi2), (103, pi3)])
}

fn err_to_json(err: &Error) -> Value {
    let code = tidb_base::terror::to_sql_error(err).code;
    json!({
        "code": code,
        "err": err.to_string(),
    })
}

async fn run_query(mut sess: MockSession, is: &InfoSchemaRef, sql: &str) -> Value {
    sess.domain_is = Some(Arc::clone(is));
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
        if let Err(err) = res {
            return err_to_json(&err);
        }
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
        let lp = match pb.build(&mut pctx, &stmt) {
            Ok(lp) => lp,
            Err(err) => return err_to_json(&err),
        };
        let names: Vec<String> = pctx
            .arena
            .get(lp)
            .output_names(&pctx.arena)
            .iter()
            .map(|n| n.col_name.o.clone())
            .collect();
        let flag =
            pb.get_opt_flag() & !(FlagCollectPredicateColumnsPoint | FlagSyncWaitStatsLoadPoint);
        match do_optimize_plan(&mut pctx, flag, lp) {
            Ok((phys, _)) => (names, phys),
            Err(err) => return err_to_json(&err),
        }
    };

    let mut eb = new_executor_builder(
        &sess,
        Some(Arc::clone(is)),
        Arc::new(TelemetryInfo::default()),
    );
    let Some(mut exec_box) = eb.build(&mut sess, Some(&phys)).await else {
        return err_to_json(eb.err.as_ref().expect("builder error"));
    };

    let exec_ctx = ExecCtx::new(sess.vars.stmt_ctx_arc());
    if let Err(err) = exec::open(&exec_ctx, exec_box.as_mut()).await {
        return err_to_json(&err);
    }
    let ret_types: Vec<_> = exec_box
        .ret_field_types()
        .iter()
        .map(|t| t.as_ref().clone())
        .collect();
    let sql_lower = sql.to_ascii_lowercase();
    let is_memory_usage = sql_lower.contains("information_schema.memory_usage")
        && !sql_lower.contains("information_schema.memory_usage_ops_history");
    let is_tidb_trx = sql_lower.contains("information_schema.tidb_trx");

    let mut chk = new_chunk_with_capacity(&ret_types, 64);
    let mut rows = Vec::new();
    loop {
        if let Err(err) = exec_box.next(&exec_ctx, &mut chk).await {
            let _ = exec_box.close().await;
            return err_to_json(&err);
        }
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
                    let mut datum = r.get_datum(col_idx, ft);
                    // Go formats MEMORY_USAGE.SESSION_KILL_LAST (`time.Unix`) and
                    // TIDB_TRX.{START_TIME,WAITING_START_TIME} (`oracle.GetTimeFromTS`) in the
                    // process local timezone (`time.Local`). The govec vectors were recorded under
                    // TZ=UTC, so convert those process-local timestamps from `local()` to `utc()`
                    // while leaving session-TZ columns (e.g. DEADLOCKS.OCCUR_TIME) untouched.
                    // NOTE: Any future govec vectors added here that include other `time.Local`
                    // timestamp columns must also be added to `is_process_local_ts` below.
                    let col_name = out_names.get(col_idx).map(String::as_str).unwrap_or("");
                    let is_process_local_ts = (is_memory_usage
                        && col_name.eq_ignore_ascii_case("SESSION_KILL_LAST"))
                        || (is_tidb_trx
                            && (col_name.eq_ignore_ascii_case("START_TIME")
                                || col_name.eq_ignore_ascii_case("WAITING_START_TIME")));
                    if is_process_local_ts && datum.kind() == tidb_types::datum::KindMysqlTime {
                        let tm = datum.get_mysql_time();
                        if !tm.is_zero() {
                            let (gt, res) = tm.go_time(&local());
                            res.expect("go_time in local");
                            let utc_gt = gt.in_loc(&utc());
                            datum = tidb_types::datum::new_time_datum(tidb_types::time::new_time(
                                tidb_types::time::from_go_time(&utc_gt),
                                tm.tp(),
                                tm.fsp(),
                            ));
                        }
                    }
                    let s = String::from_utf8(datum.string()).unwrap();
                    vals.push(Value::String(s));
                }
            }
            rows.push(Value::Array(vals));
        }
    }
    if let Err(err) = exec_box.close().await {
        return err_to_json(&err);
    }

    let cols: Vec<Value> = (0..ret_types.len())
        .map(|i| Value::String(out_names.get(i).cloned().unwrap_or_default()))
        .collect();
    json!({
        "cols": cols,
        "rows": rows,
    })
}

#[tokio::test]
async fn govec_infoschema_runtime_local_replay() {
    let _guard = TEST_GLOBAL_LOCK.lock().await;
    let path = format!(
        "{}/tests/vectors/v8.5.8/{GO_TARGET}/infoschema_runtime_local.jsonl.gz",
        env!("CARGO_MANIFEST_DIR")
    );
    let records = read_records(&path);
    assert!(
        records.len() >= 18,
        "expected >= 18 infoschema_runtime_local vectors, got {}",
        records.len()
    );

    let is = build_fixture_is().await;
    let dl_is = build_deadlock_fixture_is().await;
    let mut diffs = Vec::new();

    for (idx, line) in records.iter().enumerate() {
        let rec: Value = serde_json::from_str(line).unwrap();
        let op = rec["op"].as_str().unwrap();
        assert_eq!(op, "query");
        let arg = &rec["args"][0];
        let sql = arg["sql"].as_str().unwrap();
        let user = arg.get("user").and_then(Value::as_str).unwrap_or("");
        let host = arg.get("host").and_then(Value::as_str).unwrap_or("");
        let priv_mode = arg.get("priv_mode").and_then(Value::as_str).unwrap_or("");
        let tz_name = arg.get("tz").and_then(Value::as_str).unwrap_or("UTC");
        let fixture = arg.get("fixture").and_then(Value::as_str).unwrap_or("");

        // Reset global state before each vector.
        ServerMemoryLimit.store(0, Ordering::SeqCst);
        QueryForceDisk.store(0, Ordering::SeqCst);
        TriggerMemoryLimitGC.store(false, Ordering::SeqCst);
        MemoryLimitGCLast.store(None);
        MemoryLimitGCTotal.store(0, Ordering::SeqCst);
        errno::flush_stats();
        tidb_sessionctx::txninfo::RECORDER.resize_summaries(0);
        tidb_sessionctx::txninfo::RECORDER.clean();
        tidb_sessionctx::txninfo::RECORDER.set_min_duration(Duration::from_secs(1));
        tidb_executor::deadlock_history::GlobalDeadlockHistory.clear();
        tidb_executor::deadlock_history::GlobalDeadlockHistory.resize(10);

        let loc = if tz_name == "UTC" {
            utc()
        } else {
            load_location(tz_name).unwrap()
        };
        let mut sess = new_session(loc);
        if !user.is_empty() {
            sess.vars.user = Some(UserIdentity {
                username: user.to_owned(),
                hostname: host.to_owned(),
                auth_username: user.to_owned(),
                auth_hostname: host.to_owned(),
                ..UserIdentity::default()
            });
        }
        match priv_mode {
            "process" => sess.privilege_manager = Some(Arc::new(Rl1PrivMgr { has_process: true })),
            "no_process" => {
                sess.privilege_manager = Some(Arc::new(Rl1PrivMgr { has_process: false }))
            }
            "nil_pm" => sess.privilege_manager = None,
            other => panic!("unexpected priv_mode: {other}"),
        }

        match fixture {
            "processlist" => {
                sess.session_manager = Some(Arc::new(Rl1SessionMgr {
                    procs: build_process_list(),
                    txns: Vec::new(),
                }));
            }
            "tidb_trx" => {
                sess.session_manager = Some(Arc::new(Rl1SessionMgr {
                    procs: HashMap::new(),
                    txns: build_txn_list(),
                }));
            }
            "trx_summary" => {
                tidb_sessionctx::txninfo::RECORDER.clean();
                tidb_sessionctx::txninfo::RECORDER.resize_summaries(4);
                tidb_sessionctx::txninfo::RECORDER.set_min_duration(Duration::ZERO);
                let old_ts = (1700000000000u64 << 18) | 1;
                tidb_sessionctx::txninfo::RECORDER
                    .on_trx_end(old_ts, &["dig_a".to_owned(), "dig_b".to_owned()]);
                tidb_sessionctx::txninfo::RECORDER.on_trx_end(old_ts, &["dig_c".to_owned()]);
            }
            "deadlocks" => {
                use tidb_executor::deadlock_history::{
                    DeadlockRecord, GlobalDeadlockHistory, WaitChainItem,
                };
                GlobalDeadlockHistory.clear();
                GlobalDeadlockHistory.resize(4);
                let row_key = tidb_tablecodec::encode_row_key_with_handle(
                    101,
                    &tidb_kv::key::Handle::Int(tidb_kv::key::IntHandle(42)),
                );
                GlobalDeadlockHistory.push(DeadlockRecord {
                    occur_time: tidb_base::gostd::time::unix(1781526645, 123456000).in_loc(&utc()),
                    is_retryable: false,
                    wait_chain: vec![
                        WaitChainItem {
                            sql_digest: "a1b2c3d4".to_owned(),
                            key: row_key.0,
                            all_sql_digests: Vec::new(),
                            try_lock_txn: 1001,
                            txn_holding_lock: 1002,
                        },
                        WaitChainItem {
                            sql_digest: String::new(),
                            key: Vec::new(),
                            all_sql_digests: Vec::new(),
                            try_lock_txn: 1002,
                            txn_holding_lock: 1001,
                        },
                    ],
                    id: 0,
                });
                let mut encoded_idx_vals = Vec::new();
                tidb_codec::encode_key(
                    &utc(),
                    &mut encoded_idx_vals,
                    &[
                        tidb_types::datum::new_bytes_datum(b"\x4e\x8c".to_vec()),
                        tidb_types::datum::new_bytes_datum(b"\x04\x08\x0c".to_vec()),
                        tidb_types::datum::new_bytes_datum(b"\xf0\x9f\x98".to_vec()),
                    ],
                )
                .unwrap();
                let idx_key = tidb_tablecodec::encode_index_seek_key(101, 1, &encoded_idx_vals);
                GlobalDeadlockHistory.push(DeadlockRecord {
                    occur_time: tidb_base::gostd::time::unix(1781526700, 500000000).in_loc(&utc()),
                    is_retryable: true,
                    wait_chain: vec![
                        WaitChainItem {
                            sql_digest: "deadbeef".to_owned(),
                            key: vec![0x01, 0x02],
                            all_sql_digests: Vec::new(),
                            try_lock_txn: 2001,
                            txn_holding_lock: 2002,
                        },
                        WaitChainItem {
                            sql_digest: "c0ffee01".to_owned(),
                            key: idx_key.0,
                            all_sql_digests: Vec::new(),
                            try_lock_txn: 2002,
                            txn_holding_lock: 2001,
                        },
                    ],
                    id: 0,
                });
            }
            "mem_default" => {
                ServerMemoryLimit.store(1 << 30, Ordering::SeqCst);
            }
            "mem_shrink" => {
                ServerMemoryLimit.store(2 << 30, Ordering::SeqCst);
                sess.mem_snap = MemoryUsageSnapshot {
                    memory_max_used: 512 << 20,
                    session_kill_last: Some(UNIX_EPOCH + Duration::from_secs(1781526645)),
                    session_kill_total: 3,
                    is_killing: true,
                };
                QueryForceDisk.store(2, Ordering::SeqCst);
            }
            "ops_empty" => {}
            "client_errors" => {
                errno::increment_error(1054, "alice", "127.0.0.1");
                errno::increment_error(1054, "alice", "127.0.0.1");
                errno::increment_warning(1054, "alice", "127.0.0.1");
                errno::increment_error(1146, "bob", "10.0.0.2");
            }
            other => panic!("unexpected fixture: {other}"),
        }

        let active_is = if fixture == "deadlocks" { &dl_is } else { &is };
        let got = run_query(sess, active_is, sql).await;
        let expected = &rec["out"];
        if got != *expected {
            diffs.push(format!(
                "case #{idx} ({fixture}/{priv_mode} `{sql}`):\n  expected: {expected}\n  got:      {got}"
            ));
        }
    }

    // Restore globals cleanly.
    ServerMemoryLimit.store(0, Ordering::SeqCst);
    QueryForceDisk.store(0, Ordering::SeqCst);
    errno::flush_stats();
    tidb_executor::deadlock_history::GlobalDeadlockHistory.clear();
    tidb_executor::deadlock_history::GlobalDeadlockHistory.resize(10);

    assert!(
        diffs.is_empty(),
        "govec_infoschema_runtime_local had {} diffs out of {}:\n{}",
        diffs.len(),
        records.len(),
        diffs.join("\n")
    );
}

#[test]
fn govec_infoschema_runtime_local_replay_under_non_utc_tz() {
    if std::env::var_os("TIDB_RS_GOVEC_TZ_CHILD").is_some() {
        return;
    }
    let exe = std::env::current_exe().expect("current_exe");
    for tz in ["Asia/Tokyo", "America/New_York"] {
        let out = std::process::Command::new(&exe)
            .env("TZ", tz)
            .env("TIDB_RS_GOVEC_TZ_CHILD", "1")
            .args([
                "--exact",
                "govec_infoschema_runtime_local_replay",
                "--nocapture",
            ])
            .output()
            .unwrap_or_else(|e| panic!("spawn TZ={tz} child: {e}"));
        assert!(
            out.status.success(),
            "govec_infoschema_runtime_local_replay failed under TZ={tz}:\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr),
        );
    }
}

#[tokio::test]
async fn rl1_memory_ops_history_null_db_and_empty_sql_text() {
    let _guard = TEST_GLOBAL_LOCK.lock().await;
    let is = build_fixture_is().await;
    let mut sess = new_session(utc());
    sess.mem_ops = vec![
        MemoryUsageOpsHistoryEntry {
            time: UNIX_EPOCH + Duration::from_secs(1781526645),
            ops: "SessionKill",
            memory_limit: 1 << 30,
            memory_current: 900 << 20,
            process_id: 201,
            mem: 8192,
            disk: 2048,
            client: "127.0.0.1:50001".to_owned(),
            db: "shop".to_owned(),
            user: "alice".to_owned(),
            sql_digest: "digest_a".to_owned(),
            sql_text: "x".repeat(256),
        },
        MemoryUsageOpsHistoryEntry {
            time: UNIX_EPOCH + Duration::from_secs(1781526700),
            ops: "SessionKill",
            memory_limit: 1 << 30,
            memory_current: 950 << 20,
            process_id: 202,
            mem: 0,
            disk: 0,
            client: "10.0.0.9".to_owned(),
            db: String::new(),
            user: "bob".to_owned(),
            sql_digest: String::new(),
            sql_text: String::new(),
        },
    ];
    let got = run_query(
        sess,
        &is,
        "SELECT OPS, MEMORY_LIMIT, MEMORY_CURRENT, PROCESSID, MEM, DISK, CLIENT, DB, USER, SQL_DIGEST, SQL_TEXT FROM information_schema.memory_usage_ops_history",
    )
    .await;
    let rows = got["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    // Row 0: DB = "shop", SQL_TEXT = 256 'x'
    assert_eq!(rows[0][7], Value::String("KindString shop".to_owned()));
    assert_eq!(
        rows[0][10],
        Value::String(format!("KindString {}", "x".repeat(256)))
    );
    // Row 1: empty DB -> NULL, empty SQL_TEXT -> "" (non-NULL)
    assert_eq!(rows[1][7], Value::Null);
    assert_eq!(rows[1][10], Value::String("KindString ".to_owned()));
}

#[tokio::test]
async fn rl1_client_errors_explain_does_not_fail_1227_at_plan_time() {
    let _guard = TEST_GLOBAL_LOCK.lock().await;
    let is = build_fixture_is().await;
    for tbl in [
        "client_errors_summary_global",
        "client_errors_summary_by_host",
    ] {
        let mut sess = new_session(utc());
        sess.privilege_manager = Some(Arc::new(Rl1PrivMgr { has_process: false }));
        sess.vars.user = Some(UserIdentity {
            username: "alice".to_owned(),
            hostname: "127.0.0.1".to_owned(),
            ..UserIdentity::default()
        });
        let sql = format!("SELECT * FROM information_schema.{tbl}");
        let mut parsed = parse(&sql, &ParseOptions::default()).unwrap();
        let mut stmt = parsed.stmts.remove(0);
        let is_handle = InfoSchemaHandle(Arc::clone(&is) as Arc<dyn InfoSchemaLookup>);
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
        let mut pctx = PlanCtx::new(&mut sess.vars, expr_ctx);
        // Planning must succeed without 1227 (matches Go EXPLAIN behavior).
        let lp = pb.build(&mut pctx, &stmt).unwrap();
        let flag =
            pb.get_opt_flag() & !(FlagCollectPredicateColumnsPoint | FlagSyncWaitStatsLoadPoint);
        do_optimize_plan(&mut pctx, flag, lp).unwrap();
    }
}
