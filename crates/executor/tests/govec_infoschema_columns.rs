//! Replays the govec `infoschema_columns` vectors (tidb-rs-tracker
//! `govec/domains/infoschema_columns.go`, `D12.13 IS4`,
//! `specs/D12.13-infoschema-reader/spec.md` §2.2, §3.4 & §4) against Go TiDB v8.5.8.
//!
//! Covers:
//! - All MySQL column types (`INT`, `BIGINT UNSIGNED`, `DECIMAL`, `FLOAT`, `DOUBLE`, `VARCHAR`
//!   `utf8mb4` vs `latin1`, `CHAR`, `VARBINARY`, `BLOB`, `ENUM`, `SET`, `TIMESTAMP` literal /
//!   `CURRENT_TIMESTAMP` / zero datetime, `DATETIME(3)`, `BIT`, `JSON`, `VIRTUAL` / `STORED`
//!   generated columns, hidden column skipping with sequential `ORDINAL_POSITION`).
//! - Views (`v_simple`), nested views (`v_nested`), broken views (`v_broken_a`, `v_broken_b`)
//!   with exact warning order, unprivileged broken views producing ZERO warnings, and `InsertPriv`-
//!   only view visibility (`runWithSystemSession` with `privilege_manager = None`).
//! - Single-table >1,024-column batch non-splitting (`HugeMemTableRetriever`).
//! - Pre-`open()` `D09.2` `TypeTimestamp` expression-default guard (skipped for unprivileged
//!   callers, stopped before `open()` for privileged callers).

use std::collections::HashMap;
use std::io::Read;
use std::sync::Arc;
use std::time::SystemTime;

use futures::future::BoxFuture;
use serde_json::{Value, json};
use tidb_base::Error;
use tidb_base::contextutil::new_static_warn_handler;
use tidb_base::gostd::time::local;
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
use tidb_model::{AnyValue, ColumnInfo, DBInfo, StatePublic, TableInfo, ViewInfo};
use tidb_parser::auth::{RoleIdentity, UserIdentity};
use tidb_parser::model::{AlgorithmUndefined, CIStr};
use tidb_parser::types::FieldType;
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
use tidb_types::time::ZeroDatetimeStr;

const GO_TARGET: &str = if cfg!(target_arch = "x86_64") {
    "amd64"
} else if cfg!(target_arch = "aarch64") {
    "arm64"
} else {
    "unsupported"
};

fn read_records(path: &str) -> Vec<String> {
    let mut gz = flate2::read::GzDecoder::new(
        std::fs::File::open(path).expect("infoschema_columns vectors"),
    );
    let mut text = String::new();
    gz.read_to_string(&mut text).unwrap();
    let mut lines = text.lines();
    let header: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(header["domain"], "infoschema_columns");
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

struct Is4PrivMgr {
    privs: HashMap<String, PrivilegeType>,
    role_privs: HashMap<String, HashMap<String, PrivilegeType>>,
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

impl PrivilegeManager for Is4PrivMgr {
    fn request_verification(
        &self,
        active_roles: &[RoleIdentity],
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
        let check_map = |pm: &HashMap<String, PrivilegeType>| -> bool {
            if check_mask(pm.get(&db_l), priv_) {
                return true;
            }
            if !tbl_l.is_empty() && check_mask(pm.get(&format!("{db_l}.{tbl_l}")), priv_) {
                return true;
            }
            false
        };
        if check_map(&self.privs) {
            return true;
        }
        for r in active_roles {
            if let Some(pm) = self.role_privs.get(&r.username)
                && check_map(pm)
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
            "govec_infoschema_columns: BuildPBContext unused",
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
        Box::pin(async { Err(Error::plain("govec_infoschema_columns: Snapshot unused")) })
    }
}

fn new_session() -> MockSession {
    collate::set_new_collation_enabled_for_test(true);
    // Use the process local zone so legacy `col.version == 0` TIMESTAMP literal defaults
    // (`get_col_default_value` interprets them in `timeutil.SystemLocation() == local()`) convert
    // `local() -> local()` identically regardless of host `$TZ` (matching CI's `UTC -> UTC`).
    let loc = local();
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

fn mk_col(
    id: i64,
    offset: isize,
    name: &str,
    ft: FieldType,
    def_val: Option<&[u8]>,
    comment: &str,
) -> Arc<ColumnInfo> {
    Arc::new(ColumnInfo {
        id,
        name: CIStr::new(name),
        offset,
        field_type: ft,
        state: StatePublic,
        default_value: def_val
            .map(|b| AnyValue::GoString(b.to_vec()))
            .unwrap_or_default(),
        comment: comment.to_owned(),
        ..ColumnInfo::default()
    })
}

fn ft_int(tp: u8, flen: isize, flag: usize) -> FieldType {
    let mut ft = new_field_type(tp);
    ft.set_flen(flen);
    ft.set_decimal(0);
    ft.set_flag(flag);
    ft
}

fn ft_dec(flen: isize, dec: isize, flag: usize) -> FieldType {
    let mut ft = new_field_type(mysql::TypeNewDecimal);
    ft.set_flen(flen);
    ft.set_decimal(dec);
    ft.set_flag(flag);
    ft
}

fn ft_float(tp: u8, flen: isize, dec: isize) -> FieldType {
    let mut ft = new_field_type(tp);
    ft.set_flen(flen);
    ft.set_decimal(dec);
    ft
}

fn ft_str(tp: u8, flen: isize, cs: &str, coll: &str, flag: usize) -> FieldType {
    let mut ft = new_field_type(tp);
    ft.set_flen(flen);
    ft.set_charset(cs);
    ft.set_collate(coll);
    ft.set_flag(flag);
    ft
}

fn ft_bin(tp: u8, flen: isize) -> FieldType {
    let mut ft = new_field_type(tp);
    ft.set_flen(flen);
    ft.set_charset("binary");
    ft.set_collate("binary");
    ft.set_flag(mysql::BinaryFlag);
    ft
}

fn ft_enum_set(tp: u8, elems: &[&str], cs: &str, coll: &str) -> FieldType {
    let mut ft = new_field_type(tp);
    ft.set_elems(Some(elems.iter().map(|s| s.as_bytes().to_vec()).collect()));
    ft.set_charset(cs);
    ft.set_collate(coll);
    ft
}

fn ft_time(tp: u8, dec: isize, flag: usize) -> FieldType {
    let mut ft = new_field_type(tp);
    ft.set_decimal(dec);
    ft.set_flag(flag);
    ft
}

async fn build_fixture_is() -> InfoSchemaRef {
    let c_gen_virt = Arc::new(ColumnInfo {
        id: 15,
        name: CIStr::new("c_gen_virt"),
        offset: 14,
        field_type: ft_int(mysql::TypeLong, 11, 0),
        state: StatePublic,
        generated_expr_string: "`id` + 1".to_owned(),
        generated_stored: false,
        comment: "virtual col".to_owned(),
        ..ColumnInfo::default()
    });
    let c_gen_stored = Arc::new(ColumnInfo {
        id: 16,
        name: CIStr::new("c_gen_stored"),
        offset: 15,
        field_type: ft_int(mysql::TypeLong, 11, 0),
        state: StatePublic,
        generated_expr_string: "`id` * 2".to_owned(),
        generated_stored: true,
        comment: "stored col".to_owned(),
        ..ColumnInfo::default()
    });
    let c_hidden = Arc::new(ColumnInfo {
        id: 17,
        name: CIStr::new("_V$_hidden_0"),
        offset: 16,
        field_type: ft_int(mysql::TypeLong, 11, 0),
        state: StatePublic,
        hidden: true,
        generated_expr_string: "`id` + 10".to_owned(),
        ..ColumnInfo::default()
    });
    let c_ts_expr_now = Arc::new(ColumnInfo {
        id: 21,
        name: CIStr::new("c_ts_expr_now"),
        offset: 20,
        field_type: ft_time(mysql::TypeTimestamp, 0, mysql::OnUpdateNowFlag),
        state: StatePublic,
        default_value: AnyValue::Value(tidb_base::gostd::json::Value::String(
            "CURRENT_TIMESTAMP".to_owned(),
        )),
        default_is_expr: true,
        comment: "expr default ts".to_owned(),
        ..ColumnInfo::default()
    });

    let mut ft_bit = new_field_type(mysql::TypeBit);
    ft_bit.set_flen(8);
    ft_bit.set_decimal(0);

    let mut ft_json = new_field_type(mysql::TypeJSON);
    ft_json.set_charset("binary");
    ft_json.set_collate("binary");

    let t_types = Arc::new(TableInfo {
        id: 401,
        dbid: 101,
        name: CIStr::new("t_types"),
        charset: mysql::DefaultCharset.to_owned(),
        collate: mysql::DefaultCollationName.to_owned(),
        state: StatePublic,
        pk_is_handle: true,
        columns: Some(vec![
            mk_col(
                1,
                0,
                "id",
                ft_int(
                    mysql::TypeLonglong,
                    20,
                    mysql::NotNullFlag | mysql::PriKeyFlag | mysql::AutoIncrementFlag,
                ),
                None,
                "pk id",
            ),
            mk_col(
                2,
                1,
                "c_uint",
                ft_int(
                    mysql::TypeLonglong,
                    20,
                    mysql::UnsignedFlag | mysql::UniqueKeyFlag,
                ),
                Some(b"7"),
                "",
            ),
            mk_col(
                3,
                2,
                "c_dec",
                ft_dec(10, 2, mysql::MultipleKeyFlag),
                Some(b"12.34"),
                "decimal col",
            ),
            mk_col(
                4,
                3,
                "c_flt",
                ft_float(mysql::TypeFloat, UnspecifiedLength, UnspecifiedLength),
                None,
                "",
            ),
            mk_col(
                5,
                4,
                "c_dbl_fixed",
                ft_float(mysql::TypeDouble, 12, 4),
                None,
                "",
            ),
            mk_col(
                6,
                5,
                "c_vchar",
                ft_str(mysql::TypeVarchar, 64, "utf8mb4", "utf8mb4_bin", 0),
                Some(b"abc"),
                "utf8mb4 varchar",
            ),
            mk_col(
                7,
                6,
                "c_latin",
                ft_str(mysql::TypeString, 8, "latin1", "latin1_bin", 0),
                None,
                "",
            ),
            mk_col(8, 7, "c_varbin", ft_bin(mysql::TypeVarchar, 16), None, ""),
            mk_col(9, 8, "c_blob", ft_bin(mysql::TypeBlob, 65535), None, ""),
            mk_col(
                10,
                9,
                "c_enum",
                ft_enum_set(
                    mysql::TypeEnum,
                    &["a", "ab", "cdef"],
                    "utf8mb4",
                    "utf8mb4_bin",
                ),
                Some(b"ab"),
                "",
            ),
            mk_col(
                11,
                10,
                "c_set",
                ft_enum_set(
                    mysql::TypeSet,
                    &["a", "bc", "def", "ghij"],
                    "utf8mb4",
                    "utf8mb4_bin",
                ),
                None,
                "",
            ),
            mk_col(
                12,
                11,
                "c_ts_lit",
                ft_time(mysql::TypeTimestamp, 0, mysql::NotNullFlag),
                Some(b"2020-01-01 00:00:00"),
                "",
            ),
            mk_col(
                13,
                12,
                "c_ts_now",
                ft_time(mysql::TypeTimestamp, 3, mysql::OnUpdateNowFlag),
                Some(b"CURRENT_TIMESTAMP"),
                "",
            ),
            mk_col(
                14,
                13,
                "c_ts_zero",
                ft_time(mysql::TypeTimestamp, 0, 0),
                Some(ZeroDatetimeStr.as_bytes()),
                "",
            ),
            c_gen_virt,
            c_gen_stored,
            c_hidden,
            mk_col(
                18,
                17,
                "c_dt3",
                ft_time(mysql::TypeDatetime, 3, 0),
                None,
                "",
            ),
            mk_col(19, 18, "c_bit", ft_bit, Some(b"\x05"), ""),
            mk_col(20, 19, "c_json", ft_json, None, ""),
            c_ts_expr_now,
        ]),
        ..TableInfo::default()
    });

    let v_simple = Arc::new(TableInfo {
        id: 402,
        dbid: 101,
        name: CIStr::new("v_simple"),
        charset: mysql::DefaultCharset.to_owned(),
        collate: mysql::DefaultCollationName.to_owned(),
        state: StatePublic,
        view: Some(Box::new(ViewInfo {
            algorithm: AlgorithmUndefined,
            select_stmt: "SELECT `id`, `c_vchar`, (`id` + 1) AS `next_id` FROM `db_is4`.`t_types`"
                .to_owned(),
            cols: Some(vec![
                CIStr::new("id"),
                CIStr::new("c_vchar"),
                CIStr::new("next_id"),
            ]),
            ..ViewInfo::default()
        })),
        columns: Some(vec![
            mk_col(1, 0, "id", new_field_type(mysql::TypeNull), None, ""),
            mk_col(2, 1, "c_vchar", new_field_type(mysql::TypeNull), None, ""),
            mk_col(3, 2, "next_id", new_field_type(mysql::TypeNull), None, ""),
        ]),
        ..TableInfo::default()
    });

    let v_nested = Arc::new(TableInfo {
        id: 403,
        dbid: 101,
        name: CIStr::new("v_nested"),
        charset: mysql::DefaultCharset.to_owned(),
        collate: mysql::DefaultCollationName.to_owned(),
        state: StatePublic,
        view: Some(Box::new(ViewInfo {
            algorithm: AlgorithmUndefined,
            select_stmt: "SELECT `id`, `next_id` FROM `db_is4`.`v_simple`".to_owned(),
            cols: Some(vec![CIStr::new("id"), CIStr::new("next_id")]),
            ..ViewInfo::default()
        })),
        columns: Some(vec![
            mk_col(1, 0, "id", new_field_type(mysql::TypeNull), None, ""),
            mk_col(2, 1, "next_id", new_field_type(mysql::TypeNull), None, ""),
        ]),
        ..TableInfo::default()
    });

    let v_broken_a = Arc::new(TableInfo {
        id: 404,
        dbid: 101,
        name: CIStr::new("v_broken_a"),
        charset: mysql::DefaultCharset.to_owned(),
        collate: mysql::DefaultCollationName.to_owned(),
        state: StatePublic,
        view: Some(Box::new(ViewInfo {
            algorithm: AlgorithmUndefined,
            select_stmt: "SELECT `x` FROM `db_is4`.`missing_base_tbl`".to_owned(),
            cols: Some(vec![CIStr::new("x")]),
            ..ViewInfo::default()
        })),
        columns: Some(vec![mk_col(
            1,
            0,
            "x",
            new_field_type(mysql::TypeNull),
            None,
            "",
        )]),
        ..TableInfo::default()
    });

    let v_broken_b = Arc::new(TableInfo {
        id: 405,
        dbid: 101,
        name: CIStr::new("v_broken_b"),
        charset: mysql::DefaultCharset.to_owned(),
        collate: mysql::DefaultCollationName.to_owned(),
        state: StatePublic,
        view: Some(Box::new(ViewInfo {
            algorithm: AlgorithmUndefined,
            select_stmt: "SELECT `missing_col` FROM `db_is4`.`t_types`".to_owned(),
            cols: Some(vec![CIStr::new("missing_col")]),
            ..ViewInfo::default()
        })),
        columns: Some(vec![mk_col(
            1,
            0,
            "missing_col",
            new_field_type(mysql::TypeNull),
            None,
            "",
        )]),
        ..TableInfo::default()
    });

    let mut db_is4 = DBInfo {
        id: 101,
        name: CIStr::new("db_is4"),
        charset: mysql::DefaultCharset.to_owned(),
        collate: mysql::DefaultCollationName.to_owned(),
        state: StatePublic,
        ..DBInfo::default()
    };
    db_is4.deprecated.tables = Some(vec![t_types, v_simple, v_nested, v_broken_a, v_broken_b]);

    let mut builder = new_builder(None, None, new_data());
    builder
        .init_with_db_infos(vec![db_is4], vec![], vec![], 1)
        .await
        .expect("init_with_db_infos");
    Arc::new(builder.build(u64::MAX).await)
}

async fn run_query(arg: &Value, is: &InfoSchemaRef) -> Value {
    let sql = arg["sql"].as_str().expect("sql");
    let priv_mode = arg.get("priv_mode").and_then(Value::as_str).unwrap_or("");

    let mut sess = new_session();
    sess.domain_is = Some(Arc::clone(is));

    match priv_mode {
        "" | "none" => {}
        "all_privs" => {
            sess.privilege_manager = Some(Arc::new(Is4PrivMgr {
                privs: HashMap::from([(
                    "db_is4".to_owned(),
                    mysql::SelectPriv
                        | mysql::InsertPriv
                        | mysql::UpdatePriv
                        | mysql::ReferencesPriv,
                )]),
                role_privs: HashMap::new(),
            }));
        }
        "insert_only_view" => {
            sess.privilege_manager = Some(Arc::new(Is4PrivMgr {
                privs: HashMap::from([("db_is4.v_simple".to_owned(), mysql::InsertPriv)]),
                role_privs: HashMap::new(),
            }));
        }
        "select_no_broken" => {
            sess.privilege_manager = Some(Arc::new(Is4PrivMgr {
                privs: HashMap::from([
                    ("db_is4.t_types".to_owned(), mysql::SelectPriv),
                    ("db_is4.v_nested".to_owned(), mysql::SelectPriv),
                ]),
                role_privs: HashMap::new(),
            }));
        }
        "select_with_broken" => {
            sess.privilege_manager = Some(Arc::new(Is4PrivMgr {
                privs: HashMap::from([
                    ("db_is4.v_simple".to_owned(), mysql::SelectPriv),
                    ("db_is4.v_broken_a".to_owned(), mysql::SelectPriv),
                    ("db_is4.v_broken_b".to_owned(), mysql::SelectPriv),
                ]),
                role_privs: HashMap::new(),
            }));
        }
        "role_inactive" => {
            sess.privilege_manager = Some(Arc::new(Is4PrivMgr {
                privs: HashMap::new(),
                role_privs: HashMap::from([(
                    "r_col".to_owned(),
                    HashMap::from([(
                        "db_is4.t_types".to_owned(),
                        mysql::SelectPriv | mysql::UpdatePriv,
                    )]),
                )]),
            }));
        }
        "role_active" => {
            sess.vars.active_roles = vec![RoleIdentity {
                username: "r_col".to_owned(),
                hostname: "%".to_owned(),
            }];
            sess.privilege_manager = Some(Arc::new(Is4PrivMgr {
                privs: HashMap::new(),
                role_privs: HashMap::from([(
                    "r_col".to_owned(),
                    HashMap::from([(
                        "db_is4.t_types".to_owned(),
                        mysql::SelectPriv | mysql::UpdatePriv,
                    )]),
                )]),
            }));
        }
        other => panic!("unknown priv_mode {other:?}"),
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
    let mut pb = new_plan_builder(&[]);
    pb.init(&mut sess.vars, Some(is_handle), Some(Arc::new(hp)));
    pb.resolve_ctx = Some(resolve_ctx);

    let expr_ctx = Arc::clone(&sess.expr_ctx);
    let (out_names, phys) = {
        let mut pctx = PlanCtx::new(&mut sess.vars, expr_ctx);
        let lp = pb.build(&mut pctx, &stmt).expect("PlanBuilder::build");
        let out_names: Vec<String> = pctx
            .arena
            .get(lp)
            .output_names(&pctx.arena)
            .iter()
            .map(|n| n.col_name.o.clone())
            .collect();
        let flag =
            pb.get_opt_flag() & !(FlagCollectPredicateColumnsPoint | FlagSyncWaitStatsLoadPoint);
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

    let ectx = ExecCtx::new(sess.vars.stmt_ctx_arc());
    exec::open(&ectx, exec_box.as_mut()).await.expect("open");
    let ret_types: Vec<_> = exec_box
        .ret_field_types()
        .iter()
        .map(|f| (**f).clone())
        .collect();
    let mut chk = new_chunk_with_capacity(&ret_types, 64);
    let mut rows: Vec<Value> = Vec::new();
    loop {
        exec_box.next(&ectx, &mut chk).await.expect("next");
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
    let warns: Vec<Value> = sess
        .vars
        .stmt_ctx()
        .get_warnings()
        .into_iter()
        .map(|w| Value::String(w.err.to_string()))
        .collect();
    json!({
        "cols": cols,
        "rows": rows,
        "warnings": warns,
    })
}

#[tokio::test]
async fn govec_infoschema_columns_replay() {
    let path = format!(
        "{}/tests/vectors/v8.5.8/{GO_TARGET}/infoschema_columns.jsonl.gz",
        env!("CARGO_MANIFEST_DIR")
    );
    let records = read_records(&path);
    assert!(
        records.len() >= 20,
        "expected >= 20 infoschema_columns vectors, got {}",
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
        "infoschema_columns govec diffs ({}/{}):\n{}",
        diffs.len(),
        records.len(),
        diffs.into_iter().take(5).collect::<Vec<_>>().join("\n\n")
    );
}

#[test]
fn govec_infoschema_columns_replay_under_non_utc_tz() {
    if std::env::var_os("TIDB_RS_GOVEC_TZ_CHILD").is_some() {
        return;
    }
    let exe = std::env::current_exe().expect("current_exe");
    for tz in ["Asia/Tokyo", "America/New_York"] {
        let out = std::process::Command::new(&exe)
            .env("TZ", tz)
            .env("TIDB_RS_GOVEC_TZ_CHILD", "1")
            .args(["--exact", "govec_infoschema_columns_replay", "--nocapture"])
            .output()
            .unwrap_or_else(|e| panic!("spawn TZ={tz} child: {e}"));
        assert!(
            out.status.success(),
            "govec_infoschema_columns_replay failed under TZ={tz}:\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr),
        );
    }
}

#[tokio::test]
async fn huge_memtable_wide_table_never_splits_batch_and_preflights_d092() {
    // 1. Wide table with 1050 columns (> 1024 batch threshold) must be returned in ONE batch.
    let wide_cols: Vec<Arc<ColumnInfo>> = (0..1050isize)
        .map(|i| {
            mk_col(
                i as i64 + 1,
                i,
                &format!("c{i}"),
                ft_int(mysql::TypeLong, 11, 0),
                None,
                "",
            )
        })
        .collect();
    let t_wide = Arc::new(TableInfo {
        id: 501,
        dbid: 201,
        name: CIStr::new("t_wide"),
        charset: mysql::DefaultCharset.to_owned(),
        collate: mysql::DefaultCollationName.to_owned(),
        state: StatePublic,
        columns: Some(wide_cols),
        ..TableInfo::default()
    });

    // 2. Table with TypeTimestamp + default_is_expr = true (D09.2 boundary).
    let ts_expr_col = Arc::new(ColumnInfo {
        id: 1,
        name: CIStr::new("ts_expr"),
        offset: 0,
        field_type: ft_time(mysql::TypeTimestamp, 0, 0),
        state: StatePublic,
        default_value: AnyValue::Value(tidb_base::gostd::json::Value::String("now()".to_owned())),
        default_is_expr: true,
        ..ColumnInfo::default()
    });
    let t_ts_expr = Arc::new(TableInfo {
        id: 502,
        dbid: 201,
        name: CIStr::new("t_ts_expr"),
        charset: mysql::DefaultCharset.to_owned(),
        collate: mysql::DefaultCollationName.to_owned(),
        state: StatePublic,
        columns: Some(vec![ts_expr_col]),
        ..TableInfo::default()
    });

    let mut db = DBInfo {
        id: 201,
        name: CIStr::new("db_wide"),
        charset: mysql::DefaultCharset.to_owned(),
        collate: mysql::DefaultCollationName.to_owned(),
        state: StatePublic,
        ..DBInfo::default()
    };
    db.deprecated.tables = Some(vec![t_wide, t_ts_expr]);

    let mut b = new_builder(None, None, new_data());
    b.init_with_db_infos(vec![db], vec![], vec![], 1)
        .await
        .expect("init");
    let is = Arc::new(b.build(u64::MAX).await);

    // Part A: Wide table returns all 1050 columns in ONE single next() call!
    {
        let sql = "SELECT column_name FROM information_schema.columns WHERE table_schema = 'db_wide' AND table_name = 't_wide'";
        let mut sess = new_session();
        sess.domain_is = Some(Arc::clone(&is));
        let mut parsed = parse(sql, &ParseOptions::default()).unwrap();
        let mut stmt = parsed.stmts.remove(0);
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
            res.unwrap();
            node.get_resolve_context()
        };
        let mut hp = new_qb_hint_handler();
        hp.accept(&stmt, Some(sess.vars.stmt_ctx())).unwrap();
        let mut pb = new_plan_builder(&[]);
        pb.init(&mut sess.vars, Some(is_handle), Some(Arc::new(hp)));
        pb.resolve_ctx = Some(resolve_ctx);
        let expr_ctx = Arc::clone(&sess.expr_ctx);
        let phys = {
            let mut pctx = PlanCtx::new(&mut sess.vars, expr_ctx);
            let lp = pb.build(&mut pctx, &stmt).unwrap();
            let flag = pb.get_opt_flag()
                & !(FlagCollectPredicateColumnsPoint | FlagSyncWaitStatsLoadPoint);
            do_optimize_plan(&mut pctx, flag, lp).unwrap().0
        };
        let mut eb = new_executor_builder(
            &sess,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let mut exec_box = eb.build(&mut sess, Some(&phys)).await.expect("exec built");
        let ectx = ExecCtx::new(sess.vars.stmt_ctx_arc());
        exec::open(&ectx, exec_box.as_mut()).await.unwrap();
        let ret_types: Vec<_> = exec_box
            .ret_field_types()
            .iter()
            .map(|f| (**f).clone())
            .collect();
        let mut chk = new_chunk_with_capacity(&ret_types, 64);
        exec_box.next(&ectx, &mut chk).await.unwrap();
        assert_eq!(
            chk.num_rows(),
            1050,
            "single wide table (>1024 cols) must not be split across batches"
        );
        exec_box.next(&ectx, &mut chk).await.unwrap();
        assert_eq!(chk.num_rows(), 0);
        exec_box.close().await.unwrap();
    }

    // Part B: Unprivileged caller skips t_ts_expr without hitting D09.2!
    {
        let sql = "SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = 'db_wide'";
        let mut sess = new_session();
        sess.domain_is = Some(Arc::clone(&is));
        sess.privilege_manager = Some(Arc::new(Is4PrivMgr {
            privs: HashMap::from([("db_wide.t_wide".to_owned(), mysql::SelectPriv)]),
            role_privs: HashMap::new(),
        }));
        let mut parsed = parse(sql, &ParseOptions::default()).unwrap();
        let mut stmt = parsed.stmts.remove(0);
        let is_handle = InfoSchemaHandle(Arc::clone(&is) as Arc<dyn InfoSchemaLookup>);
        let resolve_ctx = {
            let mut node = new_node_w(&mut stmt);
            let (_, res) = preprocess(
                &mut sess.vars,
                &mut node,
                vec![
                    with_preprocessor_return(PreprocessorReturn {
                        info_schema: Some(is_handle.clone()),
                        ..Default::default()
                    }),
                    tidb_planner::core::preprocess::with_privilege_manager(Arc::clone(
                        sess.privilege_manager.as_ref().unwrap(),
                    )),
                ],
            );
            res.unwrap();
            node.get_resolve_context()
        };
        let mut hp = new_qb_hint_handler();
        hp.accept(&stmt, Some(sess.vars.stmt_ctx())).unwrap();
        let mut pb = new_plan_builder(&[]);
        pb.init(&mut sess.vars, Some(is_handle), Some(Arc::new(hp)));
        pb.resolve_ctx = Some(resolve_ctx);
        let expr_ctx = Arc::clone(&sess.expr_ctx);
        let phys = {
            let mut pctx = PlanCtx::new(&mut sess.vars, expr_ctx);
            let lp = pb.build(&mut pctx, &stmt).unwrap();
            let flag = pb.get_opt_flag()
                & !(FlagCollectPredicateColumnsPoint | FlagSyncWaitStatsLoadPoint);
            do_optimize_plan(&mut pctx, flag, lp).unwrap().0
        };
        let mut eb = new_executor_builder(
            &sess,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let exec_opt = eb.build(&mut sess, Some(&phys)).await;
        assert!(
            eb.err.is_none() && exec_opt.is_some(),
            "unprivileged caller must skip t_ts_expr without triggering D09.2: {:?}",
            eb.err
        );
    }

    // Part C: Privileged caller evaluates t_ts_expr (`now()`) via D09.2 `eval_simple_ast`.
    {
        tidb_planner::register_expression_hooks();
        let sql = "SELECT column_name FROM information_schema.columns WHERE table_schema = 'db_wide' AND table_name = 't_ts_expr'";
        let mut sess = new_session();
        sess.domain_is = Some(Arc::clone(&is));
        let mut parsed = parse(sql, &ParseOptions::default()).unwrap();
        let mut stmt = parsed.stmts.remove(0);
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
            res.unwrap();
            node.get_resolve_context()
        };
        let mut hp = new_qb_hint_handler();
        hp.accept(&stmt, Some(sess.vars.stmt_ctx())).unwrap();
        let mut pb = new_plan_builder(&[]);
        pb.init(&mut sess.vars, Some(is_handle), Some(Arc::new(hp)));
        pb.resolve_ctx = Some(resolve_ctx);
        let expr_ctx = Arc::clone(&sess.expr_ctx);
        let phys = {
            let mut pctx = PlanCtx::new(&mut sess.vars, expr_ctx);
            let lp = pb.build(&mut pctx, &stmt).unwrap();
            let flag = pb.get_opt_flag()
                & !(FlagCollectPredicateColumnsPoint | FlagSyncWaitStatsLoadPoint);
            do_optimize_plan(&mut pctx, flag, lp).unwrap().0
        };
        let mut eb = new_executor_builder(
            &sess,
            Some(Arc::clone(&is)),
            Arc::new(TelemetryInfo::default()),
        );
        let exec_opt = eb.build(&mut sess, Some(&phys)).await;
        assert!(
            eb.err.is_none() && exec_opt.is_some(),
            "privileged caller should evaluate t_ts_expr cleanly: {:?}",
            eb.err
        );
        let mut ex = exec_opt.unwrap();
        let exec_ctx = ExecCtx::new(sess.vars.stmt_ctx_arc());
        exec::open(&exec_ctx, ex.as_mut()).await.unwrap();
        let mut chk = exec::new_first_chunk(ex.as_ref());
        exec::next(&exec_ctx, ex.as_mut(), &mut chk).await.unwrap();
        assert_eq!(chk.num_rows(), 1);
        assert_eq!(chk.get_row(0).get_string(0), b"ts_expr");
        exec::close(ex.as_mut()).await.unwrap();
    }
}
