//! Replays the govec `stats_table_row_cache` vectors (tidb-rs-tracker
//! `govec/domains/stats_table_row_cache.go`, `D12.13 IS3`,
//! `specs/D12.13-infoschema-reader/spec.md` §3.4 & §4) against Go TiDB v8.5.8.
//!
//! Covers:
//! - `StatsTableRowCache` (`update_by_id` via `StatsStorageReader::open_snapshot(None)` for both
//!   filtered table IDs and full scan, `get_table_rows`, `get_col_length` including negative
//!   `tot_col_size` clamped to 0, `estimate_data_length`, `get_data_and_index_length` on base,
//!   partitioned with global+local+prefix indexes, non-public column/index, sequence, and empty
//!   tables).
//! - `INFORMATION_SCHEMA.TABLES` (`IterateAllTableItems` fast path, normal path, session
//!   `time_zone` conversion for `CREATE_TIME`, `VIEW`, `SEQUENCE`, `SYSTEM VIEW`, `cached=on`,
//!   `partitioned`, `AUTO_INCREMENT = 0`, `TIDB_ROW_ID_SHARDING_INFO`, `TIDB_PLACEMENT_POLICY_NAME`,
//!   `TIDB_TABLE_MODE`, `TIDB_AFFINITY`, `AllPrivMask` privilege & role filtering).
//! - `INFORMATION_SCHEMA.PARTITIONS` (non-partitioned + `RANGE` / `RANGE COLUMNS` / `LIST` /
//!   `LIST COLUMNS` / `HASH` / `KEY`, `HasPartitionPred`, `SelectPriv` vs `InsertPriv`-only
//!   privilege & role filtering).

use std::collections::HashMap;
use std::io::Read;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use futures::future::BoxFuture;
use serde_json::{Value, json};
use tidb_base::Error;
use tidb_base::contextutil::new_static_warn_handler;
use tidb_base::gostd::time::{fixed_zone, local, utc};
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
    ColumnInfo, DBInfo, IndexColumn, IndexInfo, PartitionDefinition, PartitionInfo, PolicyRefInfo,
    SchemaState, SequenceInfo, StatePublic, StateWriteOnly, TableAffinityInfo,
    TableCacheStatusEnable, TableInfo, TableModeNormal, ViewInfo,
};
use tidb_parser::auth::{RoleIdentity, UserIdentity};
use tidb_parser::model::{
    AlgorithmUndefined, CIStr, PartitionTypeHash, PartitionTypeKey, PartitionTypeList,
    PartitionTypeRange,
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
use tidb_statistics::handle::storage_read::{
    StatsBucketRow, StatsExtendedRow, StatsFMSketchRow, StatsHistogramRow, StatsMetaRow,
    StatsReadSnapshot, StatsStorageReader, StatsTopNRow,
};
use tidb_statistics::handle::{Handle, new_handle};
use tidb_types::collate;
use tidb_types::field_type::{UnspecifiedLength, new_field_type};

const GO_TARGET: &str = if cfg!(target_arch = "x86_64") {
    "amd64"
} else if cfg!(target_arch = "aarch64") {
    "arm64"
} else {
    "unsupported"
};

const FIXED_UPDATE_TS: u64 = 1_700_000_000_000u64 << 18;

fn read_records(path: &str) -> Vec<String> {
    let mut gz = flate2::read::GzDecoder::new(
        std::fs::File::open(path).expect("stats_table_row_cache vectors"),
    );
    let mut text = String::new();
    gz.read_to_string(&mut text).unwrap();
    let mut lines = text.lines();
    let header: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(header["domain"], "stats_table_row_cache");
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

struct MockStatsSnap {
    row_counts: HashMap<i64, i64>,
    col_sizes: HashMap<(i64, i64), i64>,
}

#[async_trait]
impl StatsReadSnapshot for MockStatsSnap {
    fn snapshot_ts(&self) -> u64 {
        1
    }

    async fn read_stats_meta_all(&self) -> Result<Vec<StatsMetaRow>, Error> {
        Ok(self
            .row_counts
            .iter()
            .map(|(&table_id, &count)| StatsMetaRow {
                table_id,
                count,
                ..StatsMetaRow::default()
            })
            .collect())
    }

    async fn read_stats_meta_since(
        &self,
        _last_version: u64,
        _table_ids: Option<&[i64]>,
    ) -> Result<Vec<StatsMetaRow>, Error> {
        Ok(Vec::new())
    }

    async fn read_stats_meta_by_table_id(
        &self,
        table_id: i64,
    ) -> Result<Option<StatsMetaRow>, Error> {
        Ok(self.row_counts.get(&table_id).map(|&count| StatsMetaRow {
            table_id,
            count,
            ..StatsMetaRow::default()
        }))
    }

    async fn read_stats_histograms(
        &self,
        _tid_range: Option<(i64, i64)>,
    ) -> Result<Vec<StatsHistogramRow>, Error> {
        Ok(self
            .col_sizes
            .iter()
            .map(|(&(table_id, hist_id), &tot_col_size)| StatsHistogramRow {
                table_id,
                is_index: 0,
                hist_id,
                tot_col_size,
                ..StatsHistogramRow::default()
            })
            .collect())
    }

    async fn read_stats_histograms_by_table_id(
        &self,
        table_id: i64,
    ) -> Result<Vec<StatsHistogramRow>, Error> {
        Ok(self
            .col_sizes
            .iter()
            .filter(|&(&(tid, _), _)| tid == table_id)
            .map(|(&(_, hist_id), &tot_col_size)| StatsHistogramRow {
                table_id,
                is_index: 0,
                hist_id,
                tot_col_size,
                ..StatsHistogramRow::default()
            })
            .collect())
    }

    async fn read_stats_histogram_meta(
        &self,
        _table_id: i64,
        _is_index: i64,
        _hist_id: i64,
    ) -> Result<Option<StatsHistogramRow>, Error> {
        Ok(None)
    }

    async fn read_stats_histogram_exists(
        &self,
        _table_id: i64,
        _is_index: i64,
        _hist_id: Option<i64>,
    ) -> Result<bool, Error> {
        Ok(false)
    }

    async fn read_stats_buckets_for_indexes(
        &self,
        _tid_range: Option<(i64, i64)>,
    ) -> Result<Vec<StatsBucketRow>, Error> {
        Ok(Vec::new())
    }

    async fn read_stats_buckets(
        &self,
        _table_id: i64,
        _is_index: i64,
        _hist_id: i64,
        _priority: isize,
    ) -> Result<Vec<StatsBucketRow>, Error> {
        Ok(Vec::new())
    }

    async fn read_stats_top_n_for_indexes(
        &self,
        _tid_range: Option<(i64, i64)>,
    ) -> Result<Vec<StatsTopNRow>, Error> {
        Ok(Vec::new())
    }

    async fn read_stats_top_n(
        &self,
        _table_id: i64,
        _is_index: i64,
        _hist_id: i64,
    ) -> Result<Vec<StatsTopNRow>, Error> {
        Ok(Vec::new())
    }

    async fn read_stats_fm_sketch_all(&self) -> Result<Vec<StatsFMSketchRow>, Error> {
        Ok(Vec::new())
    }

    async fn read_stats_fm_sketch(
        &self,
        _table_id: i64,
        _is_index: i64,
        _hist_id: i64,
    ) -> Result<Option<Vec<u8>>, Error> {
        Ok(None)
    }

    async fn read_stats_extended(
        &self,
        _table_id: i64,
        _last_version: u64,
    ) -> Result<Vec<StatsExtendedRow>, Error> {
        Ok(Vec::new())
    }
}

struct MockStatsReader {
    snap: Arc<MockStatsSnap>,
}

#[async_trait]
impl StatsStorageReader for MockStatsReader {
    async fn open_snapshot(
        &self,
        snapshot_ts: Option<u64>,
    ) -> Result<Arc<dyn StatsReadSnapshot>, Error> {
        assert!(
            snapshot_ts.is_none(),
            "StatsTableRowCache must request a fresh snapshot TSO (None)"
        );
        Ok(Arc::clone(&self.snap) as Arc<dyn StatsReadSnapshot>)
    }
}

fn build_stats_handle() -> Arc<Handle> {
    let row_counts = HashMap::from([
        (301, 100),
        (302, 999),
        (3021, 40),
        (3022, 60),
        (303, 10),
        (305, 0),
        (306, 0),
        (307, 5),
        (3081, 12),
        (3082, 8),
        (3091, 7),
        (3092, 3),
        (3101, 4),
        (3111, 9),
        (3112, 11),
        (3121, 6),
    ]);
    let col_sizes = HashMap::from([
        ((301, 2), 2500),
        ((301, 4), 500),
        ((302, 2), 9990),
        ((3021, 2), 400),
        ((3022, 2), 900),
        ((303, 2), 120),
        ((307, 2), -42),
        ((307, 3), 75),
    ]);
    let reader = Arc::new(MockStatsReader {
        snap: Arc::new(MockStatsSnap {
            row_counts,
            col_sizes,
        }),
    });
    new_handle(Duration::from_secs(3), reader, None).expect("new_handle")
}

struct Is3PrivMgr {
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

impl PrivilegeManager for Is3PrivMgr {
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
    stats_handle: Option<Arc<Handle>>,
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
            "govec_stats_table_row_cache: BuildPBContext unused",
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
            stats_handle: self.stats_handle.clone(),
            eval_subquery_first_row: None,
            plan_cache_stale_read: None,
        }
    }
    fn get_snapshot_with_stmt_read_ts(
        &mut self,
    ) -> BoxFuture<'_, Result<Arc<dyn Snapshot>, Error>> {
        Box::pin(async { Err(Error::plain("govec_stats_table_row_cache: Snapshot unused")) })
    }
}

fn new_session(tz_name: &str, stats_handle: Arc<Handle>) -> MockSession {
    collate::set_new_collation_enabled_for_test(true);
    let loc = if tz_name == "+08:00" {
        fixed_zone("+08:00", 8 * 3600)
    } else {
        utc()
    };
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
        stats_handle: Some(stats_handle),
    }
}

fn mk_col(
    id: i64,
    offset: isize,
    name: &str,
    tp: u8,
    flen: isize,
    flag: usize,
    state: SchemaState,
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
        state,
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

struct FixtureCatalog {
    is: InfoSchemaRef,
    tables: HashMap<String, Arc<TableInfo>>,
}

async fn build_fixture() -> FixtureCatalog {
    let t_base = Arc::new(TableInfo {
        id: 301,
        dbid: 101,
        name: CIStr::new("t_base"),
        charset: mysql::DefaultCharset.to_owned(),
        collate: mysql::DefaultCollationName.to_owned(),
        state: StatePublic,
        update_ts: FIXED_UPDATE_TS,
        pk_is_handle: true,
        comment: "base table comment".to_owned(),
        shard_row_id_bits: 4,
        placement_policy_ref: Some(Box::new(PolicyRefInfo {
            id: 601,
            name: CIStr::new("pol_base"),
        })),
        mode: TableModeNormal,
        affinity: Some(Box::new(TableAffinityInfo {
            level: "table".to_owned(),
        })),
        columns: Some(vec![
            mk_col(
                1,
                0,
                "id",
                mysql::TypeLonglong,
                20,
                mysql::NotNullFlag | mysql::PriKeyFlag | mysql::AutoIncrementFlag,
                StatePublic,
            ),
            mk_col(2, 1, "name", mysql::TypeVarchar, 64, 0, StatePublic),
            mk_col(
                3,
                2,
                "score",
                mysql::TypeLong,
                11,
                mysql::NotNullFlag,
                StatePublic,
            ),
            mk_col(4, 3, "note", mysql::TypeBlob, 65535, 0, StateWriteOnly),
        ]),
        indices: Some(vec![
            Arc::new(IndexInfo {
                id: 1,
                name: CIStr::new("idx_name_prefix"),
                table: CIStr::new("t_base"),
                columns: Some(vec![mk_idx_col("name", 1, 10)]),
                state: StatePublic,
                ..IndexInfo::default()
            }),
            Arc::new(IndexInfo {
                id: 2,
                name: CIStr::new("idx_score"),
                table: CIStr::new("t_base"),
                columns: Some(vec![mk_idx_col("score", 2, UnspecifiedLength)]),
                state: StatePublic,
                ..IndexInfo::default()
            }),
            Arc::new(IndexInfo {
                id: 3,
                name: CIStr::new("idx_wo"),
                table: CIStr::new("t_base"),
                columns: Some(vec![mk_idx_col("score", 2, UnspecifiedLength)]),
                state: StateWriteOnly,
                ..IndexInfo::default()
            }),
        ]),
        ..TableInfo::default()
    });

    let t_part_range = Arc::new(TableInfo {
        id: 302,
        dbid: 101,
        name: CIStr::new("t_part_range"),
        charset: mysql::DefaultCharset.to_owned(),
        collate: mysql::DefaultCollationName.to_owned(),
        state: StatePublic,
        update_ts: FIXED_UPDATE_TS,
        is_common_handle: true,
        affinity: Some(Box::new(TableAffinityInfo {
            level: "partition".to_owned(),
        })),
        columns: Some(vec![
            mk_col(
                1,
                0,
                "id",
                mysql::TypeLonglong,
                20,
                mysql::NotNullFlag | mysql::PriKeyFlag,
                StatePublic,
            ),
            mk_col(2, 1, "tag", mysql::TypeVarchar, 32, 0, StatePublic),
            mk_col(
                3,
                2,
                "k",
                mysql::TypeLong,
                11,
                mysql::NotNullFlag,
                StatePublic,
            ),
        ]),
        indices: Some(vec![
            Arc::new(IndexInfo {
                id: 1,
                name: CIStr::new("uk_global_tag"),
                table: CIStr::new("t_part_range"),
                unique: true,
                global: true,
                columns: Some(vec![mk_idx_col("tag", 1, UnspecifiedLength)]),
                state: StatePublic,
                ..IndexInfo::default()
            }),
            Arc::new(IndexInfo {
                id: 2,
                name: CIStr::new("idx_local_k"),
                table: CIStr::new("t_part_range"),
                columns: Some(vec![mk_idx_col("k", 2, UnspecifiedLength)]),
                state: StatePublic,
                ..IndexInfo::default()
            }),
            Arc::new(IndexInfo {
                id: 3,
                name: CIStr::new("idx_local_tag_pfx"),
                table: CIStr::new("t_part_range"),
                columns: Some(vec![mk_idx_col("tag", 1, 8)]),
                state: StatePublic,
                ..IndexInfo::default()
            }),
        ]),
        partition: Some(Box::new(PartitionInfo {
            type_: PartitionTypeRange,
            expr: "`k`".to_owned(),
            enable: true,
            definitions: Some(vec![
                PartitionDefinition {
                    id: 3021,
                    name: CIStr::new("p0"),
                    less_than: Some(vec!["100".to_owned()]),
                    in_values: None,
                    placement_policy_ref: Some(Box::new(PolicyRefInfo {
                        id: 602,
                        name: CIStr::new("pol_p0"),
                    })),
                    comment: "low range".to_owned(),
                },
                PartitionDefinition {
                    id: 3022,
                    name: CIStr::new("p1"),
                    less_than: Some(vec!["MAXVALUE".to_owned()]),
                    in_values: None,
                    placement_policy_ref: None,
                    comment: String::new(),
                },
            ]),
            ..PartitionInfo::default()
        })),
        ..TableInfo::default()
    });

    let t_cached = Arc::new(TableInfo {
        id: 303,
        dbid: 101,
        name: CIStr::new("t_cached"),
        charset: "latin1".to_owned(),
        collate: "latin1_bin".to_owned(),
        state: StatePublic,
        update_ts: FIXED_UPDATE_TS,
        table_cache_status_type: TableCacheStatusEnable,
        columns: Some(vec![
            mk_col(
                1,
                0,
                "id",
                mysql::TypeLong,
                11,
                mysql::NotNullFlag,
                StatePublic,
            ),
            mk_col(2, 1, "val", mysql::TypeVarchar, 16, 0, StatePublic),
        ]),
        ..TableInfo::default()
    });

    let v_is3 = Arc::new(TableInfo {
        id: 304,
        dbid: 101,
        name: CIStr::new("v_is3"),
        state: StatePublic,
        update_ts: FIXED_UPDATE_TS,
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
            StatePublic,
        )]),
        ..TableInfo::default()
    });

    let seq_is3 = Arc::new(TableInfo {
        id: 305,
        dbid: 101,
        name: CIStr::new("seq_is3"),
        state: StatePublic,
        update_ts: FIXED_UPDATE_TS,
        sequence: Some(Box::new(SequenceInfo {
            start: 1,
            increment: 1,
            cache: true,
            cache_value: 1000,
            ..SequenceInfo::default()
        })),
        ..TableInfo::default()
    });

    let t_empty = Arc::new(TableInfo {
        id: 306,
        dbid: 101,
        name: CIStr::new("t_empty"),
        state: StatePublic,
        update_ts: FIXED_UPDATE_TS,
        columns: Some(vec![mk_col(
            1,
            0,
            "id",
            mysql::TypeLonglong,
            20,
            mysql::NotNullFlag,
            StatePublic,
        )]),
        ..TableInfo::default()
    });

    let t_varlen_neg = Arc::new(TableInfo {
        id: 307,
        dbid: 101,
        name: CIStr::new("t_varlen_neg"),
        state: StatePublic,
        update_ts: FIXED_UPDATE_TS,
        columns: Some(vec![
            mk_col(
                1,
                0,
                "id",
                mysql::TypeLonglong,
                20,
                mysql::NotNullFlag,
                StatePublic,
            ),
            mk_col(2, 1, "neg_v", mysql::TypeVarchar, 64, 0, StatePublic),
            mk_col(3, 2, "pos_v", mysql::TypeVarchar, 64, 0, StatePublic),
        ]),
        ..TableInfo::default()
    });

    let t_part_rcols = Arc::new(TableInfo {
        id: 308,
        dbid: 102,
        name: CIStr::new("t_part_rcols"),
        state: StatePublic,
        update_ts: FIXED_UPDATE_TS,
        columns: Some(vec![
            mk_col(
                1,
                0,
                "a",
                mysql::TypeLong,
                11,
                mysql::NotNullFlag,
                StatePublic,
            ),
            mk_col(
                2,
                1,
                "b",
                mysql::TypeLong,
                11,
                mysql::NotNullFlag,
                StatePublic,
            ),
        ]),
        partition: Some(Box::new(PartitionInfo {
            type_: PartitionTypeRange,
            columns: Some(vec![CIStr::new("a"), CIStr::new("b")]),
            enable: true,
            definitions: Some(vec![
                PartitionDefinition {
                    id: 3081,
                    name: CIStr::new("p0"),
                    less_than: Some(vec!["10".to_owned(), "20".to_owned()]),
                    in_values: None,
                    placement_policy_ref: None,
                    comment: String::new(),
                },
                PartitionDefinition {
                    id: 3082,
                    name: CIStr::new("p1"),
                    less_than: Some(vec!["MAXVALUE".to_owned(), "MAXVALUE".to_owned()]),
                    in_values: None,
                    placement_policy_ref: None,
                    comment: String::new(),
                },
            ]),
            ..PartitionInfo::default()
        })),
        ..TableInfo::default()
    });

    let t_part_list = Arc::new(TableInfo {
        id: 309,
        dbid: 102,
        name: CIStr::new("t_part_list"),
        state: StatePublic,
        update_ts: FIXED_UPDATE_TS,
        columns: Some(vec![mk_col(
            1,
            0,
            "c",
            mysql::TypeLong,
            11,
            mysql::NotNullFlag,
            StatePublic,
        )]),
        partition: Some(Box::new(PartitionInfo {
            type_: PartitionTypeList,
            expr: "`c`".to_owned(),
            enable: true,
            definitions: Some(vec![
                PartitionDefinition {
                    id: 3091,
                    name: CIStr::new("p_a"),
                    less_than: None,
                    in_values: Some(vec![Some(vec!["1".to_owned()]), Some(vec!["2".to_owned()])]),
                    placement_policy_ref: None,
                    comment: String::new(),
                },
                PartitionDefinition {
                    id: 3092,
                    name: CIStr::new("p_b"),
                    less_than: None,
                    in_values: Some(vec![Some(vec!["3".to_owned()])]),
                    placement_policy_ref: None,
                    comment: String::new(),
                },
            ]),
            ..PartitionInfo::default()
        })),
        ..TableInfo::default()
    });

    let t_part_lcols = Arc::new(TableInfo {
        id: 310,
        dbid: 102,
        name: CIStr::new("t_part_lcols"),
        state: StatePublic,
        update_ts: FIXED_UPDATE_TS,
        columns: Some(vec![
            mk_col(
                1,
                0,
                "a",
                mysql::TypeLong,
                11,
                mysql::NotNullFlag,
                StatePublic,
            ),
            mk_col(
                2,
                1,
                "b",
                mysql::TypeLong,
                11,
                mysql::NotNullFlag,
                StatePublic,
            ),
        ]),
        partition: Some(Box::new(PartitionInfo {
            type_: PartitionTypeList,
            columns: Some(vec![CIStr::new("a"), CIStr::new("b")]),
            enable: true,
            definitions: Some(vec![PartitionDefinition {
                id: 3101,
                name: CIStr::new("p_x"),
                less_than: None,
                in_values: Some(vec![
                    Some(vec!["1".to_owned(), "2".to_owned()]),
                    Some(vec!["3".to_owned(), "4".to_owned()]),
                ]),
                placement_policy_ref: None,
                comment: String::new(),
            }]),
            ..PartitionInfo::default()
        })),
        ..TableInfo::default()
    });

    let t_part_hash = Arc::new(TableInfo {
        id: 311,
        dbid: 102,
        name: CIStr::new("t_part_hash"),
        state: StatePublic,
        update_ts: FIXED_UPDATE_TS,
        columns: Some(vec![mk_col(
            1,
            0,
            "id",
            mysql::TypeLonglong,
            20,
            mysql::NotNullFlag,
            StatePublic,
        )]),
        partition: Some(Box::new(PartitionInfo {
            type_: PartitionTypeHash,
            expr: "`id`".to_owned(),
            enable: true,
            num: 2,
            definitions: Some(vec![
                PartitionDefinition {
                    id: 3111,
                    name: CIStr::new("p0"),
                    less_than: None,
                    in_values: None,
                    placement_policy_ref: None,
                    comment: String::new(),
                },
                PartitionDefinition {
                    id: 3112,
                    name: CIStr::new("p1"),
                    less_than: None,
                    in_values: None,
                    placement_policy_ref: None,
                    comment: String::new(),
                },
            ]),
            ..PartitionInfo::default()
        })),
        ..TableInfo::default()
    });

    let t_part_key = Arc::new(TableInfo {
        id: 312,
        dbid: 102,
        name: CIStr::new("t_part_key"),
        state: StatePublic,
        update_ts: FIXED_UPDATE_TS,
        columns: Some(vec![
            mk_col(
                1,
                0,
                "k1",
                mysql::TypeLong,
                11,
                mysql::NotNullFlag,
                StatePublic,
            ),
            mk_col(
                2,
                1,
                "k2",
                mysql::TypeLong,
                11,
                mysql::NotNullFlag,
                StatePublic,
            ),
        ]),
        partition: Some(Box::new(PartitionInfo {
            type_: PartitionTypeKey,
            columns: Some(vec![CIStr::new("k1"), CIStr::new("k2")]),
            enable: true,
            num: 1,
            definitions: Some(vec![PartitionDefinition {
                id: 3121,
                name: CIStr::new("p0"),
                less_than: None,
                in_values: None,
                placement_policy_ref: None,
                comment: String::new(),
            }]),
            ..PartitionInfo::default()
        })),
        ..TableInfo::default()
    });

    let mut db_main = DBInfo {
        id: 101,
        name: CIStr::new("db_is3"),
        charset: mysql::DefaultCharset.to_owned(),
        collate: mysql::DefaultCollationName.to_owned(),
        state: StatePublic,
        ..DBInfo::default()
    };
    db_main.deprecated.tables = Some(vec![
        Arc::clone(&t_base),
        Arc::clone(&t_part_range),
        Arc::clone(&t_cached),
        Arc::clone(&v_is3),
        Arc::clone(&seq_is3),
        Arc::clone(&t_empty),
        Arc::clone(&t_varlen_neg),
    ]);

    let mut db_parts = DBInfo {
        id: 102,
        name: CIStr::new("db_parts"),
        charset: mysql::DefaultCharset.to_owned(),
        collate: mysql::DefaultCollationName.to_owned(),
        state: StatePublic,
        ..DBInfo::default()
    };
    db_parts.deprecated.tables = Some(vec![
        Arc::clone(&t_part_rcols),
        Arc::clone(&t_part_list),
        Arc::clone(&t_part_lcols),
        Arc::clone(&t_part_hash),
        Arc::clone(&t_part_key),
    ]);

    let mut builder = new_builder(None, None, new_data());
    builder
        .init_with_db_infos(vec![db_main, db_parts], vec![], vec![], 1)
        .await
        .expect("init_with_db_infos");
    let is = Arc::new(builder.build(u64::MAX).await);

    let tables = HashMap::from([
        ("t_base".to_owned(), t_base),
        ("t_part_range".to_owned(), t_part_range),
        ("t_cached".to_owned(), t_cached),
        ("v_is3".to_owned(), v_is3),
        ("seq_is3".to_owned(), seq_is3),
        ("t_empty".to_owned(), t_empty),
        ("t_varlen_neg".to_owned(), t_varlen_neg),
        ("t_part_rcols".to_owned(), t_part_rcols),
        ("t_part_list".to_owned(), t_part_list),
        ("t_part_lcols".to_owned(), t_part_lcols),
        ("t_part_hash".to_owned(), t_part_hash),
        ("t_part_key".to_owned(), t_part_key),
    ]);
    FixtureCatalog { is, tables }
}

async fn run_estimate(arg: &Value, fix: &FixtureCatalog) -> Value {
    let table_name = arg["table"].as_str().expect("table");
    let tbl = fix.tables.get(table_name).expect("fixture table");
    let handle = build_stats_handle();

    if arg
        .get("full_scan")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        handle
            .update_table_row_stats_cache(&[])
            .await
            .expect("full_scan update");
    } else {
        let ids: Vec<i64> = arg
            .get("update_ids")
            .and_then(Value::as_array)
            .map(|arr| arr.iter().map(|v| v.as_i64().unwrap()).collect())
            .unwrap_or_default();
        handle
            .update_table_row_stats_cache(&ids)
            .await
            .expect("filtered update");
    }

    let cache = handle.table_row_stats_cache();
    if let (Some(pid), Some(rc_arg)) = (
        arg.get("physical_id").and_then(Value::as_i64),
        arg.get("row_count_arg").and_then(Value::as_u64),
    ) {
        let (dl, il) = cache.get_data_and_index_length(tbl, pid, rc_arg);
        return json!({
            "table_rows": cache.get_table_rows(pid),
            "data_length": dl,
            "index_length": il,
        });
    }

    let (rc, avg, dl, il) = cache.estimate_data_length(tbl);
    json!({
        "row_count": rc,
        "avg_row_length": avg,
        "data_length": dl,
        "index_length": il,
    })
}

async fn run_query(arg: &Value, is: &InfoSchemaRef) -> Value {
    let sql = arg["sql"].as_str().expect("sql");
    let priv_mode = arg.get("priv_mode").and_then(Value::as_str).unwrap_or("");
    let tz = arg.get("tz").and_then(Value::as_str).unwrap_or("");

    let handle = build_stats_handle();
    let mut sess = new_session(tz, handle);
    sess.domain_is = Some(Arc::clone(is));

    match priv_mode {
        "" | "none" => {}
        "insert_only" => {
            sess.privilege_manager = Some(Arc::new(Is3PrivMgr {
                privs: HashMap::from([("db_is3".to_owned(), mysql::InsertPriv)]),
                role_privs: HashMap::new(),
            }));
        }
        "select_parts" => {
            sess.privilege_manager = Some(Arc::new(Is3PrivMgr {
                privs: HashMap::from([("db_parts".to_owned(), mysql::SelectPriv)]),
                role_privs: HashMap::new(),
            }));
        }
        "role_inactive" => {
            sess.privilege_manager = Some(Arc::new(Is3PrivMgr {
                privs: HashMap::new(),
                role_privs: HashMap::from([(
                    "r_reader".to_owned(),
                    HashMap::from([("db_parts".to_owned(), mysql::SelectPriv)]),
                )]),
            }));
        }
        "role_active" => {
            sess.vars.active_roles = vec![RoleIdentity {
                username: "r_reader".to_owned(),
                hostname: "%".to_owned(),
            }];
            sess.privilege_manager = Some(Arc::new(Is3PrivMgr {
                privs: HashMap::new(),
                role_privs: HashMap::from([(
                    "r_reader".to_owned(),
                    HashMap::from([("db_parts".to_owned(), mysql::SelectPriv)]),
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
    let is_partitions_query = sql
        .to_ascii_lowercase()
        .contains("information_schema.partitions");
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
                    let mut datum = r.get_datum(c, ft);
                    // Go `setDataFromPartitions` uses `table.GetUpdateTime()` directly in
                    // `time.Local` without `.In(loc)` (`infoschema_reader.go:1293`), so vectors
                    // recorded under TZ=UTC hold UTC instants. Normalize PARTITIONS.CREATE_TIME
                    // from `local()` to `utc()`, leaving TABLES.CREATE_TIME (which explicitly
                    // tests UTC and +08:00 session zones) untouched.
                    // NOTE: Any future govec vectors added here that include other `time.Local`
                    // timestamp columns must also be added to this normalization block.
                    let col_name = out_names.get(c).map(String::as_str).unwrap_or("");
                    if is_partitions_query
                        && col_name.eq_ignore_ascii_case("CREATE_TIME")
                        && datum.kind() == tidb_types::datum::KindMysqlTime
                    {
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
async fn govec_stats_table_row_cache() {
    let path = format!(
        "{}/tests/vectors/v8.5.8/{GO_TARGET}/stats_table_row_cache.jsonl.gz",
        env!("CARGO_MANIFEST_DIR")
    );
    let records = read_records(&path);
    assert!(
        records.len() >= 40,
        "expected >= 40 stats_table_row_cache vectors, got {}",
        records.len()
    );

    let fix = build_fixture().await;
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
            "estimate" => run_estimate(arg, &fix).await,
            "query" => run_query(arg, &fix.is).await,
            other => panic!("unexpected op {other:?}"),
        };

        if &actual != expected {
            diffs.push(format!(
                "record #{idx} ({op} {arg}):\n  expected: {expected}\n  actual:   {actual}"
            ));
        }
    }

    assert!(
        diffs.is_empty(),
        "stats_table_row_cache govec diffs ({}/{}):\n{}",
        diffs.len(),
        records.len(),
        diffs.into_iter().take(5).collect::<Vec<_>>().join("\n\n")
    );
}

#[test]
fn govec_stats_table_row_cache_under_non_utc_tz() {
    if std::env::var_os("TIDB_RS_GOVEC_TZ_CHILD").is_some() {
        return;
    }
    let exe = std::env::current_exe().expect("current_exe");
    for tz in ["Asia/Tokyo", "America/New_York"] {
        let out = std::process::Command::new(&exe)
            .env("TZ", tz)
            .env("TIDB_RS_GOVEC_TZ_CHILD", "1")
            .args(["--exact", "govec_stats_table_row_cache", "--nocapture"])
            .output()
            .unwrap_or_else(|e| panic!("spawn TZ={tz} child: {e}"));
        assert!(
            out.status.success(),
            "govec_stats_table_row_cache failed under TZ={tz}:\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr),
        );
    }
}
