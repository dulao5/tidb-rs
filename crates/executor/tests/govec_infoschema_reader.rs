//! Replays the govec `infoschema_reader` vectors (tidb-rs-tracker
//! `govec/domains/infoschema_reader.go`, `D12.13 IS2`,
//! `specs/D12.13-infoschema-reader/spec.md` §3.4 & §4) against Go TiDB v8.5.8.
//!
//! Covers all 5 pure `InfoSchemaV2` tables (`SCHEMATA`, `STATISTICS`, `TIDB_INDEXES`,
//! `KEY_COLUMN_USAGE`, `REFERENTIAL_CONSTRAINTS`), including PKIsHandle, clustered common
//! handle, prefix/invisible/global/partial/expression hidden-column indexes, write-only index
//! skipping, foreign keys across `ReferOptionType`s, view skipping, `TempTableLocal` skipping,
//! column projection (`adjust_columns`), no-`ORDER BY` row order, cross-table `JOIN`, and
//! database/table/role privilege filtering.

use std::collections::{HashMap, HashSet};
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
    ColumnInfo, DBInfo, FKInfo, IndexColumn, IndexInfo, PolicyRefInfo, StatePublic, StateWriteOnly,
    TableInfo, TempTableLocal, ViewInfo,
};
use tidb_parser::auth::{RoleIdentity, UserIdentity};
use tidb_parser::model::{
    AlgorithmUndefined, CIStr, ReferOptionCascade, ReferOptionNoOption, ReferOptionRestrict,
    ReferOptionSetNull,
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
use tidb_types::field_type::{UnspecifiedLength, new_field_type};

const GO_TARGET: &str = if cfg!(target_arch = "x86_64") {
    "amd64"
} else if cfg!(target_arch = "aarch64") {
    "arm64"
} else {
    "unsupported"
};

fn read_records(path: &str) -> Vec<String> {
    let mut gz =
        flate2::read::GzDecoder::new(std::fs::File::open(path).expect("infoschema_reader vectors"));
    let mut text = String::new();
    gz.read_to_string(&mut text).unwrap();
    let mut lines = text.lines();
    let header: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(header["domain"], "infoschema_reader");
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

struct MockISPrivMgr {
    allowed_dbs: HashSet<String>,
    allowed_tables: HashSet<String>,
    role_dbs: HashMap<String, HashSet<String>>,
}

impl PrivilegeManager for MockISPrivMgr {
    fn request_verification(
        &self,
        active_roles: &[RoleIdentity],
        db: &str,
        table: &str,
        _column: &str,
        _priv_: PrivilegeType,
    ) -> bool {
        let db_l = db.to_lowercase();
        let tbl_l = table.to_lowercase();
        if db_l == "information_schema" {
            return true;
        }
        if self.allowed_dbs.contains(&db_l) {
            return true;
        }
        if tbl_l.is_empty() {
            let prefix = format!("{db_l}.");
            if self.allowed_tables.iter().any(|k| k.starts_with(&prefix)) {
                return true;
            }
        } else if self.allowed_tables.contains(&format!("{db_l}.{tbl_l}")) {
            return true;
        }
        for r in active_roles {
            if let Some(dbs) = self.role_dbs.get(&r.username)
                && dbs.contains(&db_l)
            {
                return true;
            }
        }
        false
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

    fn db_is_visible(&self, active_roles: &[RoleIdentity], db: &str) -> bool {
        self.request_verification(active_roles, db, "", "", mysql::AllPrivMask)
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
            "govec_infoschema_reader: BuildPBContext unused",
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
        Box::pin(async { Err(Error::plain("govec_infoschema_reader: Snapshot unused")) })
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

#[allow(clippy::too_many_arguments)]
fn mk_col(
    id: i64,
    offset: isize,
    name: &str,
    tp: u8,
    flen: isize,
    flag: usize,
    hidden: bool,
    gen_expr: &str,
) -> Arc<ColumnInfo> {
    let mut ft = new_field_type(tp);
    ft.set_flen(flen);
    ft.set_flag(flag);
    if tp == mysql::TypeVarchar || tp == mysql::TypeBlob {
        ft.set_charset(mysql::DefaultCharset);
        ft.set_collate(mysql::DefaultCollationName);
    }
    Arc::new(ColumnInfo {
        id,
        name: CIStr::new(name),
        offset,
        field_type: ft,
        state: StatePublic,
        hidden,
        generated_expr_string: gen_expr.to_owned(),
        ..ColumnInfo::default()
    })
}

fn mk_idx_col(name: &str, offset: isize, length: isize) -> IndexColumn {
    IndexColumn {
        name: CIStr::new(name),
        offset,
        length,
        use_changing_type: false,
    }
}

async fn build_fixture_is() -> InfoSchemaRef {
    let t_pk_handle = Arc::new(TableInfo {
        id: 201,
        dbid: 101,
        name: CIStr::new("t_pk_handle"),
        charset: mysql::DefaultCharset.to_owned(),
        collate: mysql::DefaultCollationName.to_owned(),
        state: StatePublic,
        pk_is_handle: true,
        columns: Some(vec![
            mk_col(
                1,
                0,
                "id",
                mysql::TypeLonglong,
                20,
                mysql::NotNullFlag | mysql::PriKeyFlag,
                false,
                "",
            ),
            mk_col(2, 1, "name", mysql::TypeVarchar, 64, 0, false, ""),
            mk_col(
                3,
                2,
                "val",
                mysql::TypeLong,
                11,
                mysql::NotNullFlag,
                false,
                "",
            ),
            mk_col(
                4,
                3,
                "_V$_expr_0",
                mysql::TypeLong,
                11,
                0,
                true,
                "(`val` + 1)",
            ),
        ]),
        indices: Some(vec![
            Arc::new(IndexInfo {
                id: 1,
                name: CIStr::new("uk_name_prefix"),
                table: CIStr::new("t_pk_handle"),
                columns: Some(vec![mk_idx_col("name", 1, 16)]),
                unique: true,
                comment: "prefix uk".to_owned(),
                state: StatePublic,
                ..IndexInfo::default()
            }),
            Arc::new(IndexInfo {
                id: 2,
                name: CIStr::new("idx_expr_inv"),
                table: CIStr::new("t_pk_handle"),
                columns: Some(vec![mk_idx_col("_V$_expr_0", 3, UnspecifiedLength)]),
                invisible: true,
                state: StatePublic,
                ..IndexInfo::default()
            }),
            Arc::new(IndexInfo {
                id: 3,
                name: CIStr::new("idx_partial_global"),
                table: CIStr::new("t_pk_handle"),
                columns: Some(vec![mk_idx_col("val", 2, UnspecifiedLength)]),
                global: true,
                condition_expr_string: "(`val` > 0)".to_owned(),
                state: StatePublic,
                ..IndexInfo::default()
            }),
            Arc::new(IndexInfo {
                id: 4,
                name: CIStr::new("idx_write_only"),
                table: CIStr::new("t_pk_handle"),
                columns: Some(vec![mk_idx_col("val", 2, UnspecifiedLength)]),
                state: StateWriteOnly,
                ..IndexInfo::default()
            }),
        ]),
        ..TableInfo::default()
    });

    let t_common_handle = Arc::new(TableInfo {
        id: 202,
        dbid: 101,
        name: CIStr::new("t_common_handle"),
        charset: mysql::DefaultCharset.to_owned(),
        collate: mysql::DefaultCollationName.to_owned(),
        state: StatePublic,
        is_common_handle: true,
        columns: Some(vec![
            mk_col(
                1,
                0,
                "k1",
                mysql::TypeVarchar,
                32,
                mysql::NotNullFlag | mysql::PriKeyFlag,
                false,
                "",
            ),
            mk_col(
                2,
                1,
                "k2",
                mysql::TypeVarchar,
                32,
                mysql::NotNullFlag | mysql::PriKeyFlag,
                false,
                "",
            ),
            mk_col(3, 2, "payload", mysql::TypeBlob, 65535, 0, false, ""),
            mk_col(
                4,
                3,
                "_V$_uk_hidden",
                mysql::TypeVarchar,
                64,
                0,
                true,
                "lower(`k1`)",
            ),
        ]),
        indices: Some(vec![
            Arc::new(IndexInfo {
                id: 1,
                name: CIStr::new("PRIMARY"),
                table: CIStr::new("t_common_handle"),
                primary: true,
                unique: true,
                columns: Some(vec![
                    mk_idx_col("k1", 0, UnspecifiedLength),
                    mk_idx_col("k2", 1, UnspecifiedLength),
                ]),
                state: StatePublic,
                ..IndexInfo::default()
            }),
            Arc::new(IndexInfo {
                id: 2,
                name: CIStr::new("uk_hidden_mix"),
                table: CIStr::new("t_common_handle"),
                unique: true,
                columns: Some(vec![
                    mk_idx_col("_V$_uk_hidden", 3, UnspecifiedLength),
                    mk_idx_col("k2", 1, UnspecifiedLength),
                ]),
                state: StatePublic,
                ..IndexInfo::default()
            }),
        ]),
        ..TableInfo::default()
    });

    let t_local_tmp = Arc::new(TableInfo {
        id: 205,
        dbid: 101,
        name: CIStr::new("t_local_tmp"),
        charset: mysql::DefaultCharset.to_owned(),
        collate: mysql::DefaultCollationName.to_owned(),
        state: StatePublic,
        pk_is_handle: true,
        temp_table_type: TempTableLocal,
        columns: Some(vec![mk_col(
            1,
            0,
            "id",
            mysql::TypeLonglong,
            20,
            mysql::NotNullFlag | mysql::PriKeyFlag,
            false,
            "",
        )]),
        ..TableInfo::default()
    });

    let t_fk_child = Arc::new(TableInfo {
        id: 203,
        dbid: 102,
        name: CIStr::new("t_fk_child"),
        charset: "latin1".to_owned(),
        collate: "latin1_bin".to_owned(),
        state: StatePublic,
        pk_is_handle: true,
        columns: Some(vec![
            mk_col(
                1,
                0,
                "id",
                mysql::TypeLonglong,
                20,
                mysql::NotNullFlag | mysql::PriKeyFlag,
                false,
                "",
            ),
            mk_col(
                2,
                1,
                "parent_id",
                mysql::TypeLonglong,
                20,
                mysql::NotNullFlag,
                false,
                "",
            ),
            mk_col(3, 2, "code", mysql::TypeVarchar, 32, 0, false, ""),
        ]),
        indices: Some(vec![Arc::new(IndexInfo {
            id: 1,
            name: CIStr::new("idx_parent"),
            table: CIStr::new("t_fk_child"),
            columns: Some(vec![mk_idx_col("parent_id", 1, UnspecifiedLength)]),
            comment: "parent ref".to_owned(),
            state: StatePublic,
            ..IndexInfo::default()
        })]),
        foreign_keys: Some(vec![
            FKInfo {
                id: 1,
                name: CIStr::new("fk_parent"),
                ref_schema: CIStr::new("db_alpha"),
                ref_table: CIStr::new("t_pk_handle"),
                ref_cols: Some(vec![CIStr::new("id")]),
                cols: Some(vec![CIStr::new("parent_id")]),
                on_update: ReferOptionCascade.0,
                on_delete: ReferOptionSetNull.0,
                state: StatePublic,
                version: 0,
            },
            FKInfo {
                id: 2,
                name: CIStr::new("fk_default_rule"),
                ref_schema: CIStr::new("db_alpha"),
                ref_table: CIStr::new("t_common_handle"),
                ref_cols: Some(vec![CIStr::new("k2")]),
                cols: Some(vec![CIStr::new("code")]),
                on_update: ReferOptionNoOption.0,
                on_delete: ReferOptionRestrict.0,
                state: StatePublic,
                version: 0,
            },
        ]),
        ..TableInfo::default()
    });

    let v_summary = Arc::new(TableInfo {
        id: 204,
        dbid: 102,
        name: CIStr::new("v_summary"),
        charset: "latin1".to_owned(),
        collate: "latin1_bin".to_owned(),
        state: StatePublic,
        view: Some(Box::new(ViewInfo {
            algorithm: AlgorithmUndefined,
            select_stmt: "SELECT 1".to_owned(),
            ..ViewInfo::default()
        })),
        columns: Some(vec![mk_col(
            1,
            0,
            "id",
            mysql::TypeLonglong,
            20,
            mysql::NotNullFlag,
            false,
            "",
        )]),
        ..TableInfo::default()
    });

    let mut db_beta = DBInfo {
        id: 102,
        name: CIStr::new("db_beta"),
        charset: "latin1".to_owned(),
        collate: "latin1_bin".to_owned(),
        state: StatePublic,
        placement_policy_ref: Some(Box::new(PolicyRefInfo {
            id: 501,
            name: CIStr::new("policy_gold"),
        })),
        ..DBInfo::default()
    };
    db_beta.deprecated.tables = Some(vec![t_fk_child, v_summary]);

    let mut db_alpha = DBInfo {
        id: 101,
        name: CIStr::new("db_alpha"),
        charset: String::new(),
        collate: String::new(),
        state: StatePublic,
        ..DBInfo::default()
    };
    db_alpha.deprecated.tables = Some(vec![t_pk_handle, t_common_handle, t_local_tmp]);

    let db_gamma = DBInfo {
        id: 103,
        name: CIStr::new("db_gamma"),
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_general_ci".to_owned(),
        state: StatePublic,
        ..DBInfo::default()
    };

    let data = new_data();
    let mut b = new_builder(None, None, data);
    b.init_with_db_infos(vec![db_beta, db_alpha, db_gamma], vec![], vec![], 1)
        .await
        .expect("init_with_db_infos");
    Arc::new(b.build(u64::MAX).await)
}

async fn replay_query(is: &InfoSchemaRef, arg: &Value) -> Value {
    let sql = arg["sql"].as_str().unwrap();
    let priv_mode = arg.get("priv_mode").and_then(Value::as_str).unwrap_or("");

    let mut sess = new_session();
    sess.domain_is = Some(Arc::clone(is));

    match priv_mode {
        "" | "none" => {}
        "user_alpha" => {
            sess.privilege_manager = Some(Arc::new(MockISPrivMgr {
                allowed_dbs: ["db_alpha".to_owned()].into_iter().collect(),
                allowed_tables: HashSet::new(),
                role_dbs: HashMap::new(),
            }));
        }
        "user_table_only" => {
            sess.privilege_manager = Some(Arc::new(MockISPrivMgr {
                allowed_dbs: HashSet::new(),
                allowed_tables: ["db_beta.t_fk_child".to_owned()].into_iter().collect(),
                role_dbs: HashMap::new(),
            }));
        }
        "role_inactive" => {
            let mut role_dbs = HashMap::new();
            role_dbs.insert(
                "r_beta".to_owned(),
                ["db_beta".to_owned()].into_iter().collect(),
            );
            sess.privilege_manager = Some(Arc::new(MockISPrivMgr {
                allowed_dbs: HashSet::new(),
                allowed_tables: HashSet::new(),
                role_dbs,
            }));
        }
        "role_active" => {
            sess.vars.active_roles = vec![RoleIdentity {
                username: "r_beta".to_owned(),
                hostname: "%".to_owned(),
            }];
            let mut role_dbs = HashMap::new();
            role_dbs.insert(
                "r_beta".to_owned(),
                ["db_beta".to_owned()].into_iter().collect(),
            );
            sess.privilege_manager = Some(Arc::new(MockISPrivMgr {
                allowed_dbs: HashSet::new(),
                allowed_tables: HashSet::new(),
                role_dbs,
            }));
        }
        other => panic!("unknown priv_mode {other}"),
    }

    let mut parsed = parse(sql, &ParseOptions::default()).expect("parse");
    let mut stmt = parsed.stmts.remove(0);
    let is_handle = InfoSchemaHandle(Arc::clone(is) as Arc<dyn InfoSchemaLookup>);
    let resolve_ctx = {
        let mut node = new_node_w(&mut stmt);
        let mut pp_opts = vec![with_preprocessor_return(PreprocessorReturn {
            info_schema: Some(is_handle.clone()),
            ..Default::default()
        })];
        if let Some(pm) = sess.privilege_manager.as_ref() {
            pp_opts.push(tidb_planner::core::preprocess::with_privilege_manager(
                Arc::clone(pm),
            ));
        }
        let (_, res) = preprocess(&mut sess.vars, &mut node, pp_opts);
        res.expect("preprocess");
        node.get_resolve_context()
    };

    let mut hp = new_qb_hint_handler();
    hp.accept(&stmt, Some(sess.vars.stmt_ctx()))
        .expect("hint accept");
    let mut builder = new_plan_builder(&[]);
    builder.init(&mut sess.vars, Some(is_handle), Some(Arc::new(hp)));
    builder.resolve_ctx = Some(resolve_ctx);

    let expr_ctx = Arc::clone(&sess.expr_ctx);
    let (out_names, phys) = {
        let mut pctx = PlanCtx::new(&mut sess.vars, expr_ctx);
        let lp = builder.build(&mut pctx, &stmt).expect("PlanBuilder::build");
        let out_names: Vec<String> = pctx
            .arena
            .get(lp)
            .output_names(&pctx.arena)
            .iter()
            .map(|n| n.col_name.o.clone())
            .collect();
        let flag = builder.get_opt_flag()
            & !(FlagCollectPredicateColumnsPoint | FlagSyncWaitStatsLoadPoint);
        let (phys, _) = do_optimize_plan(&mut pctx, flag, lp).expect("do_optimize_plan");
        (out_names, phys)
    };

    let mut eb = new_executor_builder(
        &sess,
        Some(Arc::clone(is)),
        Arc::new(TelemetryInfo::default()),
    );
    let exec_opt = eb.build(&mut sess, Some(&phys)).await;
    if let Some(err) = eb.err {
        panic!("ExecutorBuilder error for {sql}: {err:?}");
    }
    let mut exec_box = exec_opt.expect("MemTableReaderExec built");

    let ctx = ExecCtx::new(sess.vars.stmt_ctx_arc());
    exec::open(&ctx, exec_box.as_mut()).await.expect("open");
    let ret_types: Vec<_> = exec_box
        .ret_field_types()
        .iter()
        .map(|f| (**f).clone())
        .collect();
    let mut chk = new_chunk_with_capacity(&ret_types, 64);
    let mut rows: Vec<Value> = Vec::new();
    loop {
        exec_box.next(&ctx, &mut chk).await.expect("next");
        if chk.num_rows() == 0 {
            break;
        }
        for i in 0..chk.num_rows() {
            let r = chk.get_row(i);
            let mut vals = Vec::with_capacity(ret_types.len());
            for (c, ft) in ret_types.iter().enumerate() {
                if r.is_null(c) {
                    vals.push(Value::Null);
                } else {
                    let s = String::from_utf8(r.get_datum(c, ft).string()).unwrap();
                    vals.push(Value::String(s));
                }
            }
            rows.push(Value::Array(vals));
        }
    }
    exec_box.close().await.expect("close");

    let cols: Vec<Value> = (0..ret_types.len())
        .map(|i| Value::String(out_names.get(i).cloned().unwrap_or_default()))
        .collect();
    json!({
        "cols": cols,
        "rows": rows,
    })
}

#[tokio::test]
async fn govec_infoschema_reader_replay() {
    let path = format!("tests/vectors/v8.5.8/{GO_TARGET}/infoschema_reader.jsonl.gz");
    let records = read_records(&path);
    assert!(
        records.len() >= 50,
        "expected >= 50 infoschema_reader records, got {}",
        records.len()
    );
    let is = build_fixture_is().await;
    let mut diffs = 0usize;
    for (idx, line) in records.iter().enumerate() {
        let rec: Value = serde_json::from_str(line).unwrap();
        let op = rec["op"].as_str().unwrap();
        assert_eq!(op, "query");
        let args = rec["args"].as_array().unwrap();
        let expected = &rec["out"];
        let got = replay_query(&is, &args[0]).await;
        if &got != expected {
            diffs += 1;
            if diffs <= 5 {
                eprintln!(
                    "MISMATCH at record #{idx} ({} / {}):\n  expected: {expected}\n  got:      {got}",
                    rec["src"], args[0]
                );
            }
        }
    }
    assert_eq!(
        diffs,
        0,
        "{diffs}/{} infoschema_reader vectors differed from Go TiDB v8.5.8",
        records.len()
    );
}
