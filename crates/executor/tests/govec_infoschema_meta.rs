//! Replays the govec `infoschema_meta` vectors (tidb-rs-tracker
//! `govec/domains/infoschema_meta.go`, `D12.13 SM3`,
//! `specs/D12.13-infoschema-reader/static-meta-spec.md` §3.3 & §4) against Go TiDB v8.5.8.
//!
//! Covers all 6 `SM3` tables & 5 predicate extractors:
//! - `VIEWS` (incl. default charset/collation fallback, `None` definer, `LIKE`, `SkipRequest`, `AllPrivMask`)
//! - `SEQUENCES` (incl. `LIKE`, negative increment / cycle, `AllPrivMask`)
//! - `TABLE_CONSTRAINTS` (`PKIsHandle`, common-handle `PRIMARY`, `UNIQUE`, `FOREIGN KEY`, non-pattern `constraint_name`, `constraint_schema`, `AllPrivMask`)
//! - `CHECK_CONSTRAINTS` (`StatePublic` vs `StateDeleteOnly`, `SelectPriv` vs `InsertPriv`-only)
//! - `TIDB_CHECK_CONSTRAINTS` (`table_id` extractor, `table_name`, `constraint_name`, `SelectPriv`)
//! - `PLACEMENT_POLICIES` (`followers == 0` -> `2`, explicit followers/learners/regions/constraints)

use std::collections::HashMap;
use std::io::Read;
use std::sync::Arc;
use std::time::SystemTime;

use futures::future::BoxFuture;
use serde_json::{Value, json};
use tidb_base::Error;
use tidb_base::contextutil::new_static_warn_handler;
use tidb_base::gostd::time::utc;
use tidb_base::mysql::{self, PrivilegeType, SQLMode};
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
use tidb_model::{
    ColumnInfo, ConstraintInfo, DBInfo, FKInfo, IndexColumn, IndexInfo, PlacementSettings,
    PolicyInfo, SequenceInfo, StateDeleteOnly, StatePublic, TableInfo, ViewInfo,
};
use tidb_parser::auth::{RoleIdentity, UserIdentity};
use tidb_parser::model::{
    AlgorithmMerge, AlgorithmUndefined, CIStr, CheckOptionCascaded, CheckOptionLocal,
    SecurityDefiner, SecurityInvoker,
};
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
    let mut gz =
        flate2::read::GzDecoder::new(std::fs::File::open(path).expect("infoschema_meta vectors"));
    let mut text = String::new();
    gz.read_to_string(&mut text).unwrap();
    let mut lines = text.lines();
    let header: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(header["domain"], "infoschema_meta");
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

struct Sm3PrivMgr {
    privs: HashMap<String, PrivilegeType>,
}

fn check_mask(granted: Option<&PrivilegeType>, required: PrivilegeType) -> bool {
    let Some(&g) = granted else {
        return false;
    };
    if g == PrivilegeType(0) {
        return false;
    }
    if required == mysql::AllPrivMask {
        return true;
    }
    (g & required) == required
}

impl PrivilegeManager for Sm3PrivMgr {
    fn request_verification(
        &self,
        _active_roles: &[RoleIdentity],
        db: &str,
        table: &str,
        _column: &str,
        priv_: PrivilegeType,
    ) -> bool {
        let db_l = db.to_lowercase();
        let tbl_l = table.to_lowercase();
        if db_l == "information_schema" {
            return true;
        }
        if check_mask(self.privs.get(&db_l), priv_) {
            return true;
        }
        !tbl_l.is_empty() && check_mask(self.privs.get(&format!("{db_l}.{tbl_l}")), priv_)
    }
    fn request_verification_with_user(
        &self,
        _db: &str,
        _table: &str,
        _column: &str,
        _priv_: PrivilegeType,
        _user: Option<&UserIdentity>,
    ) -> bool {
        false
    }
    fn request_dynamic_verification(
        &self,
        _active_roles: &[RoleIdentity],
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
    fn db_is_visible(&self, _active_roles: &[RoleIdentity], _db: &str) -> bool {
        true
    }
    fn find_edge(&self, _role: &RoleIdentity, _user: &UserIdentity) -> bool {
        false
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
        Err(Error::plain("govec_infoschema_meta: BuildPBContext unused"))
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
        Box::pin(async { Err(Error::plain("govec_infoschema_meta: Snapshot unused")) })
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

async fn build_fixture_is() -> InfoSchemaRef {
    let mk_col = |id: i64, offset: isize, name: &str, tp: u8| {
        let mut ft = new_field_type(tp);
        ft.set_flen(11);
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset,
            field_type: ft,
            state: StatePublic,
            ..ColumnInfo::default()
        })
    };

    let t_base = TableInfo {
        id: 601,
        dbid: 600,
        name: CIStr::new("t_base"),
        charset: mysql::DefaultCharset.to_owned(),
        collate: mysql::DefaultCollationName.to_owned(),
        state: StatePublic,
        pk_is_handle: true,
        columns: Some(vec![
            mk_col(1, 0, "id", mysql::TypeLong),
            mk_col(2, 1, "a", mysql::TypeLong),
            mk_col(3, 2, "b", mysql::TypeLong),
        ]),
        indices: Some(vec![
            Arc::new(IndexInfo {
                id: 1,
                name: CIStr::new("u_a"),
                unique: true,
                state: StatePublic,
                columns: Some(vec![IndexColumn {
                    name: CIStr::new("a"),
                    offset: 1,
                    length: -1,
                    use_changing_type: false,
                }]),
                ..IndexInfo::default()
            }),
            Arc::new(IndexInfo {
                id: 2,
                name: CIStr::new("idx_b"),
                unique: false,
                state: StatePublic,
                columns: Some(vec![IndexColumn {
                    name: CIStr::new("b"),
                    offset: 2,
                    length: -1,
                    use_changing_type: false,
                }]),
                ..IndexInfo::default()
            }),
        ]),
        foreign_keys: Some(vec![FKInfo {
            id: 1,
            name: CIStr::new("fk_b"),
            ref_table: CIStr::new("t_parent"),
            cols: Some(vec![CIStr::new("b")]),
            ref_cols: Some(vec![CIStr::new("id")]),
            state: StatePublic,
            ..FKInfo::default()
        }]),
        constraints: Some(vec![
            ConstraintInfo {
                id: 1,
                name: CIStr::new("t_base_chk_1"),
                table: CIStr::new("t_base"),
                expr_string: "`a` > 0".to_owned(),
                enforced: true,
                state: StatePublic,
                ..ConstraintInfo::default()
            },
            ConstraintInfo {
                id: 2,
                name: CIStr::new("t_base_chk_hidden"),
                table: CIStr::new("t_base"),
                expr_string: "`b` > 0".to_owned(),
                enforced: true,
                state: StateDeleteOnly,
                ..ConstraintInfo::default()
            },
        ]),
        ..TableInfo::default()
    };

    let t_common = TableInfo {
        id: 602,
        dbid: 600,
        name: CIStr::new("t_common"),
        charset: mysql::DefaultCharset.to_owned(),
        collate: mysql::DefaultCollationName.to_owned(),
        state: StatePublic,
        is_common_handle: true,
        columns: Some(vec![
            mk_col(1, 0, "k", mysql::TypeVarchar),
            mk_col(2, 1, "v", mysql::TypeLong),
        ]),
        indices: Some(vec![Arc::new(IndexInfo {
            id: 1,
            name: CIStr::new("PRIMARY"),
            primary: true,
            unique: true,
            state: StatePublic,
            columns: Some(vec![IndexColumn {
                name: CIStr::new("k"),
                offset: 0,
                length: -1,
                use_changing_type: false,
            }]),
            ..IndexInfo::default()
        })]),
        constraints: Some(vec![ConstraintInfo {
            id: 3,
            name: CIStr::new("t_common_chk_v"),
            table: CIStr::new("t_common"),
            expr_string: "`v` >= 10".to_owned(),
            enforced: true,
            state: StatePublic,
            ..ConstraintInfo::default()
        }]),
        ..TableInfo::default()
    };

    let v_default = TableInfo {
        id: 603,
        dbid: 600,
        name: CIStr::new("v_default"),
        charset: String::new(),
        collate: String::new(),
        state: StatePublic,
        view: Some(Box::new(ViewInfo {
            algorithm: AlgorithmUndefined,
            definer: Some(Box::new(UserIdentity {
                username: "root".to_owned(),
                hostname: "%".to_owned(),
                ..UserIdentity::default()
            })),
            security: SecurityDefiner,
            select_stmt: "SELECT `id` FROM `db_sm3`.`t_base`".to_owned(),
            check_option: CheckOptionCascaded,
            cols: Some(vec![CIStr::new("id")]),
        })),
        columns: Some(vec![mk_col(1, 0, "id", mysql::TypeLong)]),
        ..TableInfo::default()
    };

    let v_invoker = TableInfo {
        id: 604,
        dbid: 600,
        name: CIStr::new("v_invoker"),
        charset: "latin1".to_owned(),
        collate: "latin1_bin".to_owned(),
        state: StatePublic,
        view: Some(Box::new(ViewInfo {
            algorithm: AlgorithmMerge,
            definer: None,
            security: SecurityInvoker,
            select_stmt: "SELECT `a` FROM `db_sm3`.`t_base`".to_owned(),
            check_option: CheckOptionLocal,
            cols: Some(vec![CIStr::new("a")]),
        })),
        columns: Some(vec![mk_col(1, 0, "a", mysql::TypeLong)]),
        ..TableInfo::default()
    };

    let s_one = TableInfo {
        id: 605,
        dbid: 600,
        name: CIStr::new("seq_one"),
        charset: mysql::DefaultCharset.to_owned(),
        collate: mysql::DefaultCollationName.to_owned(),
        state: StatePublic,
        sequence: Some(Box::new(SequenceInfo {
            start: 1,
            cache: true,
            cycle: false,
            min_value: 1,
            max_value: 9223372036854775806,
            increment: 1,
            cache_value: 1000,
            comment: "first seq".to_owned(),
        })),
        ..TableInfo::default()
    };

    let s_cycle = TableInfo {
        id: 606,
        dbid: 600,
        name: CIStr::new("seq_cycle"),
        charset: mysql::DefaultCharset.to_owned(),
        collate: mysql::DefaultCollationName.to_owned(),
        state: StatePublic,
        sequence: Some(Box::new(SequenceInfo {
            start: 10,
            cache: false,
            cycle: true,
            min_value: -100,
            max_value: 100,
            increment: -5,
            cache_value: 0,
            comment: String::new(),
        })),
        ..TableInfo::default()
    };

    let mut db = DBInfo {
        id: 600,
        name: CIStr::new("db_sm3"),
        charset: mysql::DefaultCharset.to_owned(),
        collate: mysql::DefaultCollationName.to_owned(),
        state: StatePublic,
        ..DBInfo::default()
    };
    db.deprecated.tables = Some(vec![
        Arc::new(t_base),
        Arc::new(t_common),
        Arc::new(v_default),
        Arc::new(v_invoker),
        Arc::new(s_one),
        Arc::new(s_cycle),
    ]);

    let policies = vec![
        PolicyInfo {
            id: 701,
            name: CIStr::new("p_default_followers"),
            state: StatePublic,
            placement_settings: Some(Box::new(PlacementSettings {
                primary_region: "us-east-1".to_owned(),
                regions: "us-east-1,us-west-2".to_owned(),
                constraints: "[+region=us-east-1]".to_owned(),
                leader_constraints: "[+zone=z1]".to_owned(),
                follower_constraints: "[+zone=z2]".to_owned(),
                learner_constraints: "[+zone=z3]".to_owned(),
                schedule: "EVEN".to_owned(),
                followers: 0,
                learners: 1,
                ..PlacementSettings::default()
            })),
        },
        PolicyInfo {
            id: 702,
            name: CIStr::new("p_explicit"),
            state: StatePublic,
            placement_settings: Some(Box::new(PlacementSettings {
                primary_region: "eu-central-1".to_owned(),
                followers: 4,
                learners: 2,
                ..PlacementSettings::default()
            })),
        },
    ];

    let mut b = new_builder(None, None, new_data());
    b.init_with_db_infos(vec![db], policies, Vec::new(), 1)
        .await
        .expect("init SM3 fixture InfoSchemaV2");
    Arc::new(b.build(u64::MAX).await)
}

async fn run_query(arg: &Value, is: &InfoSchemaRef) -> Value {
    let sql = arg["sql"].as_str().unwrap();
    let priv_mode = arg.get("priv_mode").and_then(Value::as_str).unwrap_or("");
    let mut sess = new_session();
    sess.domain_is = Some(Arc::clone(is));
    sess.privilege_manager = match priv_mode {
        "" | "none" => None,
        "insert_t_base" => Some(Arc::new(Sm3PrivMgr {
            privs: HashMap::from([("db_sm3.t_base".to_owned(), mysql::InsertPriv)]),
        })),
        "select_t_base" => Some(Arc::new(Sm3PrivMgr {
            privs: HashMap::from([("db_sm3.t_base".to_owned(), mysql::SelectPriv)]),
        })),
        "select_v_default" => Some(Arc::new(Sm3PrivMgr {
            privs: HashMap::from([("db_sm3.v_default".to_owned(), mysql::SelectPriv)]),
        })),
        "select_seq_one" => Some(Arc::new(Sm3PrivMgr {
            privs: HashMap::from([("db_sm3.seq_one".to_owned(), mysql::SelectPriv)]),
        })),
        other => panic!("unknown priv_mode {other}"),
    };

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

#[tokio::test]
async fn govec_infoschema_meta_replay() {
    let path = format!(
        "{}/tests/vectors/v8.5.8/{GO_TARGET}/infoschema_meta.jsonl.gz",
        env!("CARGO_MANIFEST_DIR")
    );
    let records = read_records(&path);
    assert!(
        records.len() >= 24,
        "expected >= 24 infoschema_meta vectors, got {}",
        records.len()
    );

    let is = build_fixture_is().await;
    let mut diffs = Vec::new();

    for (idx, line) in records.iter().enumerate() {
        let rec: Value = serde_json::from_str(line).unwrap();
        let arg = &rec["args"][0];
        let expected = &rec["out"];
        assert!(
            rec["err"].is_null(),
            "record #{idx} had unexpected Go err: {}",
            rec["err"]
        );

        let actual = run_query(arg, &is).await;
        if &actual != expected {
            diffs.push(format!(
                "record #{idx} ({arg}):\n  expected: {expected}\n  actual:   {actual}"
            ));
        }
    }

    assert!(
        diffs.is_empty(),
        "infoschema_meta govec diffs ({}/{}):\n{}",
        diffs.len(),
        records.len(),
        diffs.into_iter().take(5).collect::<Vec<_>>().join("\n\n")
    );
}
